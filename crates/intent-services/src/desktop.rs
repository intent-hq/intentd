//! Desktop authority is volatile and bound to one admitted execution connection.
//! Durable consent and terminal reports never restore execution after restart.
use super::Services;
use base64::Engine;
use intent_core::desktop::{
    DesktopConnection, DesktopError, DesktopExecutorCapabilities, DesktopResult, DesktopState,
    PENDING_HINT, RELEASE_HINT, STOP_HINT,
};
use intent_core::events::{
    DESKTOP_PERMISSION_CHANGED, DESKTOP_PERMISSION_REQUESTED, DESKTOP_PERMISSION_RESOLVED,
    DESKTOP_SESSION_CHANGED,
};
use intent_core::{AgentId, Caller, PrincipalId, WorkspaceId};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MAX_PUSHED_FRAME_DATA_BYTES: usize = 524_288;
const MAX_PUSHED_FRAME_JSON_BYTES: usize = 700_000;
const DEFAULT_STREAM_MAX_AGE_MS: u64 = 500;
const DESKTOP_OUTBOX_MIN_POLL: Duration = Duration::from_secs(5);
const DESKTOP_OUTBOX_MAX_POLL: Duration = Duration::from_secs(60);

#[derive(Clone)]
struct CachedStreamFrame {
    session_id: String,
    after_sequence: u64,
    layout_id: String,
    display_id: String,
    frame_id: Option<String>,
    received_at: Instant,
    result: Value,
}

#[derive(Default)]
pub struct Runtime {
    live: Mutex<HashMap<AgentId, Live>>,
    frame_cache: Mutex<HashMap<AgentId, CachedStreamFrame>>,
    last_observed_frame: Mutex<HashMap<AgentId, String>>,
    single_display_layout: Mutex<HashMap<AgentId, String>>,
    candidates: Mutex<HashMap<String, Vec<Binding>>>,
    original_candidates: Mutex<HashMap<String, Vec<Binding>>>,
    assignment_generations: Mutex<HashMap<WorkspaceId, String>>,
    revoked: Mutex<std::collections::HashSet<String>>,
    outbox_gate: tokio::sync::Mutex<()>,
    outbox_wake: tokio::sync::Notify,
    pub changed: tokio::sync::Notify,
    watchers: Mutex<HashMap<AgentId, String>>,
    gates: Mutex<HashMap<AgentId, Arc<tokio::sync::Mutex<()>>>>,
    #[cfg(test)]
    decision_barrier: Mutex<Option<Arc<intentd_test_support::PausePoint>>>,
    #[cfg(test)]
    action_barrier: Mutex<Option<Arc<intentd_test_support::PausePoint>>>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Binding {
    workspace_id: WorkspaceId,
    agent_id: AgentId,
    agent_name: String,
    #[serde(flatten)]
    connection: DesktopConnection,
    computer_id: String,
    computer_name: String,
    #[serde(default, skip_serializing_if = "is_default_capabilities")]
    capabilities: DesktopExecutorCapabilities,
}
fn is_default_capabilities(caps: &DesktopExecutorCapabilities) -> bool {
    *caps == DesktopExecutorCapabilities::default()
}
#[derive(Clone)]
struct Live {
    binding: Binding,
    phase: Phase,
}
#[derive(Clone)]
enum Phase {
    Pending {
        request_id: String,
        expires: Instant,
        expires_at: String,
        accepted: bool,
        claim_generation: Option<String>,
    },
    Active {
        session_id: String,
        sequence: u64,
        last_mutating_sequence: u64,
    },
}
impl Live {
    fn key(&self) -> &str {
        match &self.phase {
            Phase::Pending { request_id, .. } => request_id,
            Phase::Active { session_id, .. } => session_id,
        }
    }

    fn state(&self) -> DesktopState {
        match &self.phase {
            Phase::Pending {
                request_id,
                claim_generation,
                ..
            } => DesktopState::PendingPermission {
                request_id: request_id.clone(),
                computer_name: claim_generation
                    .is_none()
                    .then(|| self.binding.computer_name.clone()),
            },
            Phase::Active { session_id, .. } => DesktopState::Active {
                session_id: session_id.clone(),
                computer_name: self.binding.computer_name.clone(),
                hint: RELEASE_HINT.into(),
            },
        }
    }
    fn pending(&self) -> Option<Value> {
        match &self.phase {
            Phase::Pending {
                request_id,
                expires_at,
                claim_generation,
                ..
            } => Some(
                json!({"requestId":request_id,"workspaceId":self.binding.workspace_id,"agentId":self.binding.agent_id,"agentName":self.binding.agent_name,"computerId":self.binding.computer_id,"computerName":self.binding.computer_name,"expiresAt":expires_at,"claimsPrimary":claim_generation.is_some(),"options":[{"id":"allow_once","label":"Allow once"},{"id":"allow_future","label":"Allow future sessions for this agent"},{"id":"deny","label":"Deny"}]}),
            ),
            Phase::Active { .. } => None,
        }
    }
}
fn error(code: &str, detail: &str) -> DesktopError {
    DesktopError::new(code, detail)
}
fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}
fn hash(token: &str) -> String {
    use std::fmt::Write;
    Sha256::digest(token.as_bytes())
        .iter()
        .fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}
fn value<T: Serialize>(data: &T) -> Value {
    serde_json::to_value(data).expect("desktop serializable types")
}
fn string<'a>(args: &'a Value, key: &str) -> DesktopResult<&'a str> {
    args[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| error("invalid-params", "Missing desktop string argument"))
}
impl Runtime {
    fn assignment_generation(&self, workspace: &WorkspaceId) -> String {
        self.assignment_generations
            .lock()
            .expect("desktop assignment generations")
            .entry(workspace.clone())
            .or_insert_with(id)
            .clone()
    }
    #[expect(
        clippy::missing_panics_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn assignment_changed(&self, workspace: &WorkspaceId) {
        self.assignment_generations
            .lock()
            .expect("desktop assignment generations")
            .insert(workspace.clone(), id());
        self.changed.notify_waiters();
    }
    #[expect(
        clippy::missing_panics_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn active_client(&self, workspace: &WorkspaceId) -> Option<intent_core::ClientId> {
        self.live
            .lock()
            .expect("desktop state")
            .values()
            .find(|live| {
                &live.binding.workspace_id == workspace
                    && matches!(live.phase, Phase::Active { .. })
            })
            .map(|live| live.binding.connection.client_id.clone())
    }

    fn candidates(&self, request: &str) -> Vec<Binding> {
        self.candidates
            .lock()
            .expect("desktop candidates")
            .get(request)
            .cloned()
            .unwrap_or_default()
    }
    /// Commit against the current request and cohort together. Invalidation
    /// can remove them while a responder awaits storage; never insert a stale
    /// snapshot back into either map. False is a nonterminal candidate denial.
    fn commit_decision(
        &self,
        live: &mut Live,
        request: &str,
        decision: &str,
    ) -> DesktopResult<bool> {
        let stale = || {
            error(
                "desktop-stale-request",
                "Desktop request is stale or already answered",
            )
        };
        let mut states = self.live.lock().expect("desktop states");
        let current = states.get_mut(&live.binding.agent_id).ok_or_else(stale)?;
        match &current.phase {
            Phase::Pending {
                request_id,
                expires,
                accepted: false,
                claim_generation,
                ..
            } if request_id == request
                && *expires > Instant::now()
                && claim_generation.as_ref().is_none_or(|generation| {
                    generation == &self.assignment_generation(&live.binding.workspace_id)
                }) => {}
            _ => return Err(stale()),
        }
        let mut cohorts = self.candidates.lock().expect("desktop candidates");
        let candidates = cohorts.get_mut(request).ok_or_else(stale)?;
        if !candidates
            .iter()
            .any(|candidate| candidate.connection == live.binding.connection)
        {
            return Err(stale());
        }
        if decision == "deny" && candidates.len() > 1 {
            candidates.retain(|candidate| candidate.connection != live.binding.connection);
            current.binding = candidates[0].clone();
            return Ok(false);
        }
        current.binding = live.binding.clone();
        if let Phase::Pending { accepted, .. } = &mut current.phase {
            *accepted = true;
        }
        *live = current.clone();
        if decision == "deny" {
            states.remove(&live.binding.agent_id);
        }
        Ok(true)
    }
    fn cancel_decision(&self, agent: &AgentId, request: &str) {
        if let Some(current) = self.live.lock().expect("desktop states").get_mut(agent) {
            if let Phase::Pending {
                request_id,
                accepted,
                ..
            } = &mut current.phase
            {
                if request_id == request {
                    *accepted = false;
                }
            }
        }
    }
    fn get(&self, agent: &AgentId) -> Option<Live> {
        self.live.lock().expect("desktop state").get(agent).cloned()
    }
    /// Reserve only on the current session. Stop can remove authority while
    /// the caller awaits validation; a cloned Live must never restore it.
    fn reserve_command(&self, observed: &Live, mutating: bool) -> DesktopResult<(String, u64)> {
        let inactive = || error("desktop-not-active", "Desktop control is not active");
        let Phase::Active {
            session_id: expected,
            ..
        } = &observed.phase
        else {
            return Err(inactive());
        };
        // Match revocation's lock order so removal and reservation are atomic.
        let revoked = self.revoked.lock().expect("desktop revocations");
        if revoked.contains(expected) {
            return Err(inactive());
        }
        let mut states = self.live.lock().expect("desktop state");
        let current = states
            .get_mut(&observed.binding.agent_id)
            .ok_or_else(inactive)?;
        if current.binding.connection != observed.binding.connection {
            return Err(inactive());
        }
        let Phase::Active {
            session_id,
            sequence,
            last_mutating_sequence,
        } = &mut current.phase
        else {
            return Err(inactive());
        };
        if session_id != expected {
            return Err(inactive());
        }
        if *sequence >= 9_007_199_254_740_991 {
            return Err(error(
                "desktop-stale-command",
                "Desktop sequence exhausted; end control",
            ));
        }
        *sequence += 1;
        if mutating {
            *last_mutating_sequence = *sequence;
        }
        Ok((session_id.clone(), *sequence))
    }
    fn active_fencing(&self, observed: &Live) -> DesktopResult<(String, u64)> {
        let inactive = || error("desktop-not-active", "Desktop control is not active");
        let Phase::Active {
            session_id: expected,
            ..
        } = &observed.phase
        else {
            return Err(inactive());
        };
        let revoked = self.revoked.lock().expect("desktop revocations");
        if revoked.contains(expected) {
            return Err(inactive());
        }
        let states = self.live.lock().expect("desktop state");
        let current = states
            .get(&observed.binding.agent_id)
            .ok_or_else(inactive)?;
        if current.binding.connection != observed.binding.connection {
            return Err(inactive());
        }
        match &current.phase {
            Phase::Active {
                session_id,
                last_mutating_sequence,
                ..
            } if session_id == expected => Ok((session_id.clone(), *last_mutating_sequence)),
            _ => Err(inactive()),
        }
    }
    fn clear_frame_cache(&self, agent: &AgentId) {
        self.frame_cache
            .lock()
            .expect("desktop frame cache")
            .remove(agent);
        self.last_observed_frame
            .lock()
            .expect("desktop observed frames")
            .remove(agent);
        self.single_display_layout
            .lock()
            .expect("desktop single display layout")
            .remove(agent);
    }
    fn set_single_display_layout(&self, agent: &AgentId, layout_id: Option<String>) {
        let mut map = self
            .single_display_layout
            .lock()
            .expect("desktop single display layout");
        if let Some(id) = layout_id {
            map.insert(agent.clone(), id);
        } else {
            map.remove(agent);
        }
    }
    fn single_display_layout(&self, agent: &AgentId) -> Option<String> {
        self.single_display_layout
            .lock()
            .expect("desktop single display layout")
            .get(agent)
            .cloned()
    }
    fn record_observed_frame(&self, agent: &AgentId, frame_id: &str) {
        self.last_observed_frame
            .lock()
            .expect("desktop observed frames")
            .insert(agent.clone(), frame_id.to_string());
    }
    fn observed_frame(&self, agent: &AgentId) -> Option<String> {
        self.last_observed_frame
            .lock()
            .expect("desktop observed frames")
            .get(agent)
            .cloned()
    }
    /// Atomically verifies the session is still active on the expected connection
    /// and stores the frame under the strict lock order `revoked -> live -> frame_cache`.
    fn store_stream_frame_if_active(&self, observed: &Live, frame: CachedStreamFrame) -> bool {
        let Phase::Active {
            session_id: expected,
            ..
        } = &observed.phase
        else {
            return false;
        };
        let revoked = self.revoked.lock().expect("desktop revocations");
        if revoked.contains(expected) {
            return false;
        }
        let states = self.live.lock().expect("desktop state");
        let Some(current) = states.get(&observed.binding.agent_id) else {
            return false;
        };
        if current.binding.connection != observed.binding.connection {
            return false;
        }
        let active_matches = matches!(
            &current.phase,
            Phase::Active { session_id, .. } if session_id == expected
        );
        if !active_matches {
            return false;
        }
        let mut cache = self.frame_cache.lock().expect("desktop frame cache");
        if cache
            .get(&observed.binding.agent_id)
            .is_some_and(|existing| {
                existing.session_id == frame.session_id
                    && frame.after_sequence < existing.after_sequence
            })
        {
            return false;
        }
        cache.insert(observed.binding.agent_id.clone(), frame);
        true
    }
    fn cached_stream_frame(&self, agent: &AgentId) -> Option<CachedStreamFrame> {
        self.frame_cache
            .lock()
            .expect("desktop frame cache")
            .get(agent)
            .cloned()
    }
    /// Test seam: record an active desktop session of `workspace` running on
    /// `client`, the state `driving_client_target` reads for its desktop step.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn activate_for_test(&self, workspace: &WorkspaceId, client: intent_core::ClientId) {
        self.put(Live {
            binding: Binding {
                workspace_id: workspace.clone(),
                agent_id: AgentId::from_string("routing-fixture-agent"),
                agent_name: "routing fixture".into(),
                connection: DesktopConnection {
                    client_id: client,
                    principal_id: PrincipalId::new(),
                    connection_epoch: "routing-fixture".into(),
                },
                computer_id: "routing-fixture".into(),
                computer_name: "Routing fixture".into(),
                capabilities: DesktopExecutorCapabilities::default(),
            },
            phase: Phase::Active {
                session_id: id(),
                sequence: 0,
                last_mutating_sequence: 0,
            },
        });
    }
    /// Test seam: drop the session [`Self::activate_for_test`] recorded.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn deactivate_for_test(&self) {
        self.remove(&AgentId::from_string("routing-fixture-agent"));
    }
    fn put(&self, live: Live) {
        if matches!(live.phase, Phase::Active { .. }) {
            self.assignment_changed(&live.binding.workspace_id);
        }
        let agent = live.binding.agent_id.clone();
        let mut states = self.live.lock().expect("desktop state");
        states.insert(agent.clone(), live);
        self.clear_frame_cache(&agent);
    }
    fn remove(&self, agent: &AgentId) -> Option<Live> {
        let live = {
            let mut states = self.live.lock().expect("desktop state");
            let removed = states.remove(agent);
            self.clear_frame_cache(agent);
            removed
        };
        if let Some(live) = &live {
            if matches!(live.phase, Phase::Active { .. }) {
                self.assignment_changed(&live.binding.workspace_id);
            }
        }
        live
    }
    fn gate(&self, agent: &AgentId) -> Arc<tokio::sync::Mutex<()>> {
        self.gates
            .lock()
            .expect("desktop gates")
            .entry(agent.clone())
            .or_default()
            .clone()
    }
    pub(crate) fn state(&self, agent: &AgentId) -> DesktopState {
        self.get(agent)
            .map_or(DesktopState::Inactive, |s| s.state())
    }
}
impl Binding {
    fn params(&self, operation: &str) -> Value {
        json!({"operation":operation,"workspaceId":self.workspace_id,"agentId":self.agent_id,"principalId":self.connection.principal_id,"connectionEpoch":self.connection.connection_epoch,"computerId":self.computer_id})
    }
}
/// Browser driving-client resolution: core state (the workspace pin, the
/// desktop presence and the claimed tabs) that desktop control and the
/// runtime feature's browser routing both read.
impl Services {
    /// The [`ReverseTarget`] every agent `browser.exec` (and every routed
    /// claimed-tab request) for `workspace_id` dispatches to — the
    /// workspace's **driving client** (REV-2 rules 2–5): the explicit pin
    /// (`Pinned`), else the client of the workspace's active desktop
    /// session (`Client`), else the host of its oldest claimed tab
    /// (`Client`), else the first-connected eligible client (`Default`).
    /// Chief always resolves to `Default`; a workspace the store does not
    /// know is unpinned. The shared cases in
    /// `docs/protocol/fixtures/browser-routing/routing.json` pin this order
    /// (`browser_tabs/browser_routing_fixture_tests.rs`).
    #[doc(hidden)]
    pub async fn driving_client_target(
        &self,
        workspace_id: &WorkspaceId,
    ) -> intent_core::Result<intent_core::ReverseTarget> {
        Ok(self.driving_client_route(workspace_id).await?.0)
    }

    /// [`Self::driving_client_target`] plus which rule chose it:
    /// `"workspace"` (the pin), `"desktop"` (active desktop control),
    /// `"tabs"` (host of claimed tabs) or `"default"`.
    pub(crate) async fn driving_client_route(
        &self,
        workspace_id: &WorkspaceId,
    ) -> intent_core::Result<(intent_core::ReverseTarget, &'static str)> {
        use intent_core::{Error, ReverseTarget};

        if workspace_id.is_chief() {
            return Ok((ReverseTarget::Default, "default"));
        }
        match self.store().workspace_browser_client(workspace_id).await {
            Ok(Some(client_id)) => return Ok((ReverseTarget::Pinned(client_id), "workspace")),
            Ok(None) | Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        if let Some(client) = self.feature_desktop().active_client(workspace_id) {
            return Ok((ReverseTarget::Client(client), "desktop"));
        }
        let claimed_host = self
            .store()
            .list_browser_tabs(workspace_id)
            .await?
            .into_iter()
            .find(|tab| tab.owner_agent_id.is_some() && !tab.navigation_only)
            .map(|tab| tab.host_client_id);
        Ok(
            claimed_host.map_or((ReverseTarget::Default, "default"), |host| {
                (ReverseTarget::Client(host), "tabs")
            }),
        )
    }
}

impl Services {
    /// The [`ReverseTarget`](intent_core::ReverseTarget) an agent browser
    /// request for `workspace_id` dispatches to: the driving client
    /// ([`Self::driving_client_target`]), except that the unassigned
    /// fallback of a non-Chief workspace first prefers the clients that most
    /// recently focused it (REV-2 rule 5, intent-hq/intent#7855). Desktop
    /// control keeps reading the plain driving client, for which this
    /// preference is not an assignment.
    #[doc(hidden)]
    pub async fn browser_client_target(
        &self,
        workspace_id: &WorkspaceId,
    ) -> intent_core::Result<intent_core::ReverseTarget> {
        Ok(self.browser_client_route(workspace_id).await?.0)
    }

    /// [`Self::browser_client_target`] plus the rule label of
    /// [`Self::driving_client_route`], or `"focus"` for the preference.
    pub(crate) async fn browser_client_route(
        &self,
        workspace_id: &WorkspaceId,
    ) -> intent_core::Result<(intent_core::ReverseTarget, &'static str)> {
        let route = self.driving_client_route(workspace_id).await?;
        if workspace_id.is_chief() || !matches!(route.0, intent_core::ReverseTarget::Default) {
            return Ok(route);
        }
        let recent = self.presence_recent_focus_clients(workspace_id);
        if recent.is_empty() {
            return Ok(route);
        }
        Ok((intent_core::ReverseTarget::Preferred(recent), "focus"))
    }
}

impl Services {
    async fn desktop_validate_live(&self, live: &Live) -> DesktopResult<()> {
        if let Phase::Pending {
            request_id,
            accepted: false,
            claim_generation,
            ..
        } = &live.phase
        {
            if claim_generation.as_ref().is_some_and(|generation| {
                generation
                    != &self
                        .desktop
                        .assignment_generation(&live.binding.workspace_id)
            }) {
                return Err(error(
                    "desktop-stale-request",
                    "Workspace primary assignment changed",
                ));
            }
            let mut invalid = Vec::new();
            for candidate in self.desktop.candidates(request_id) {
                if self.desktop_validate(&candidate).await.is_err() {
                    invalid.push(candidate.connection);
                }
            }
            // Remove only the invalid incarnations observed in this pass.
            // A concurrent response may already have narrowed or removed the
            // live cohort; never restore it from the validation snapshot. Keep
            // original_candidates intact for the final correlated event.
            let viable = self
                .desktop
                .candidates
                .lock()
                .expect("desktop candidates")
                .get_mut(request_id)
                .is_some_and(|candidates| {
                    candidates.retain(|candidate| !invalid.contains(&candidate.connection));
                    !candidates.is_empty()
                });
            if viable {
                return Ok(());
            }
            return Err(error(
                "desktop-not-active",
                "No consent candidate remains eligible",
            ));
        }
        self.desktop_validate(&live.binding).await
    }
    async fn desktop_owner(
        &self,
        workspace: &WorkspaceId,
        agent: &AgentId,
    ) -> DesktopResult<(PrincipalId, String)> {
        self.require_member(workspace).await?;
        let session = self.store.get_agent_session_summary(agent).await?;
        if &session.workspace_id != workspace {
            return Err(error("not-found", "Desktop agent not found"));
        }
        self.store.get_workspace(workspace).await?;
        let owner = self
            .store
            .get_workspace_owner_principal_id(workspace)
            .await?
            .ok_or_else(|| error("forbidden", "Workspace has no owning principal"))?;
        Ok((owner, session.name.clone()))
    }
    async fn desktop_connection(
        &self,
        workspace: &WorkspaceId,
        principal: &PrincipalId,
    ) -> DesktopResult<DesktopConnection> {
        let dispatch = self
            .reverse_dispatch
            .as_ref()
            .ok_or_else(|| error("desktop-offline", "No primary desktop connected"))?;
        let target = self.driving_client_target(workspace).await?;
        dispatch.desktop_resolve(&target, principal)
    }
    async fn desktop_reverse(&self, binding: &Binding, params: Value) -> DesktopResult<Value> {
        self.reverse_dispatch
            .as_ref()
            .ok_or_else(|| error("desktop-offline", "No desktop connected"))?
            .desktop_dispatch(binding.connection.clone(), params)
            .await
    }
    async fn desktop_validate(&self, binding: &Binding) -> DesktopResult<()> {
        self.require_member(&binding.workspace_id).await?;
        let (session, workspace, owner, target) = tokio::try_join!(
            async {
                self.store
                    .get_agent_session_summary(&binding.agent_id)
                    .await
                    .map_err(DesktopError::from)
            },
            async {
                self.store
                    .get_workspace(&binding.workspace_id)
                    .await
                    .map_err(DesktopError::from)
            },
            async {
                self.store
                    .get_workspace_owner_principal_id(&binding.workspace_id)
                    .await
                    .map_err(DesktopError::from)
            },
            async {
                self.driving_client_target(&binding.workspace_id)
                    .await
                    .map_err(DesktopError::from)
            },
        )?;
        if session.workspace_id != binding.workspace_id {
            return Err(error("not-found", "Desktop agent not found"));
        }
        let principal =
            owner.ok_or_else(|| error("forbidden", "Workspace has no owning principal"))?;
        let target = if matches!(target, intent_core::ReverseTarget::Default) {
            intent_core::ReverseTarget::Client(binding.connection.client_id.clone())
        } else {
            target
        };
        let resolved = self
            .reverse_dispatch
            .as_ref()
            .ok_or_else(|| error("desktop-offline", "No desktop connected"))?
            .desktop_resolve(&target, &principal)?;
        if principal != binding.connection.principal_id || resolved != binding.connection {
            return Err(error(
                "desktop-not-active",
                "Workspace primary desktop changed",
            ));
        }
        if matches!(
            session.status,
            intent_core::AgentStatus::Completed
                | intent_core::AgentStatus::Deleted
                | intent_core::AgentStatus::Error
        ) || session.retired_at.is_some()
        {
            return Err(error("desktop-not-active", "Agent has terminated"));
        }
        if workspace.archived || workspace.is_retired() {
            return Err(error("desktop-not-active", "Workspace is archived"));
        }
        Ok(())
    }
    /// An archived or retired workspace never keeps desktop authority.
    async fn desktop_workspace_closed(&self, workspace: &WorkspaceId) -> bool {
        self.store
            .get_workspace(workspace)
            .await
            .is_ok_and(|ws| ws.archived || ws.is_retired())
    }
    async fn desktop_prepare(
        &self,
        workspace: &WorkspaceId,
        agent: &AgentId,
    ) -> DesktopResult<Binding> {
        let (principal, agent_name) = self.desktop_owner(workspace, agent).await?;
        let connection = self.desktop_connection(workspace, &principal).await?;
        self.desktop_prepare_connection(workspace, agent, agent_name, connection)
            .await
    }
    async fn desktop_prepare_connection(
        &self,
        workspace: &WorkspaceId,
        agent: &AgentId,
        agent_name: String,
        connection: DesktopConnection,
    ) -> DesktopResult<Binding> {
        let mut binding = Binding {
            workspace_id: workspace.clone(),
            agent_id: agent.clone(),
            agent_name,
            connection,
            computer_id: String::new(),
            computer_name: String::new(),
            capabilities: DesktopExecutorCapabilities::default(),
        };
        let mut params = binding.params("prepare");
        params.as_object_mut().unwrap().remove("computerId");
        let prepared = self.desktop_reverse(&binding, params).await?;
        if !matches!(prepared["platform"].as_str(), Some("macos" | "windows")) {
            return Err(error(
                "desktop-unsupported",
                "Primary desktop platform is unsupported",
            ));
        }
        binding.computer_id = string(&prepared, "computerId")?.into();
        binding.computer_name = string(&prepared, "computerName")?.into();
        if let Some(caps) = prepared.get("capabilities").filter(|v| v.is_object()) {
            if let Ok(parsed) = serde_json::from_value::<DesktopExecutorCapabilities>(caps.clone())
            {
                binding.capabilities = parsed;
            }
        }
        self.desktop_validate(&binding).await?;
        Ok(binding)
    }
    pub(crate) async fn desktop_agent_op(
        &self,
        workspace: WorkspaceId,
        method: String,
        args: Value,
    ) -> DesktopResult<Value> {
        let Some(Caller::Agent { agent_id }) = intent_core::current_caller() else {
            return Err(error(
                "forbidden",
                "Desktop methods require authenticated agent context",
            ));
        };
        let action = intent_core::desktop::validate_action(&method, &args)?;
        self.require_member(&workspace).await?;
        let session = self.store.get_agent_session_summary(&agent_id).await?;
        if session.workspace_id != workspace {
            return Err(error("not-found", "Desktop agent not found"));
        }
        if method != "endControl" && !self.session_agent_features(&session).desktop_control {
            return Err(error(
                "forbidden",
                "Desktop method is disabled in settings (agentFeatures.desktopControl = false)",
            ));
        }
        let gate = self.desktop.gate(&agent_id);
        let _guard = gate.lock().await;
        match method.as_str() {
            "startControl" => self.desktop_start(&workspace, &agent_id).await,
            "endControl" => self.desktop_end(&agent_id, "agent_end", false).await,
            _ => self
                .desktop_action(&workspace, &agent_id, action)
                .await
                .map_err(|mut e| {
                    if e.execution.is_none() {
                        e.execution = Some("not_started".into());
                    }
                    e
                }),
        }
    }
    async fn desktop_start(
        &self,
        workspace: &WorkspaceId,
        agent: &AgentId,
    ) -> DesktopResult<Value> {
        if let Some(live) = self.desktop.get(agent) {
            if self.desktop_validate_live(&live).await.is_ok() {
                match &live.phase {
                    Phase::Active { session_id, .. } => {
                        return Ok(
                            json!({"status":"active","sessionId":session_id,"alreadyGranted":true,"computerName":live.binding.computer_name,"message":"Control is already granted","hint":RELEASE_HINT}),
                        )
                    }
                    Phase::Pending {
                        request_id,
                        expires,
                        ..
                    } if *expires > Instant::now() => {
                        return Ok(
                            json!({"status":"pending_permission","requestId":request_id,"message":PENDING_HINT}),
                        )
                    }
                    Phase::Pending { .. } => {}
                }
            }
            self.desktop_end(agent, "primary_changed", true).await?;
        }
        let generation = self.desktop.assignment_generation(workspace);
        let unassigned = matches!(
            self.driving_client_target(workspace).await?,
            intent_core::ReverseTarget::Default
        );
        let mut candidates = Vec::new();
        if unassigned {
            let (owner, name) = self.desktop_owner(workspace, agent).await?;
            let connections = self
                .reverse_dispatch
                .as_ref()
                .ok_or_else(|| error("desktop-offline", "No desktop connected"))?
                .desktop_candidates(&owner);
            // request-scope: allow — joined in place; desktop.* methods are owner-only (desktop connections live in this process)
            let mut prepares = tokio::task::JoinSet::new();
            for connection in connections {
                let services = self.clone();
                let workspace = workspace.clone();
                let agent = agent.clone();
                let name = name.clone();
                prepares.spawn(intent_core::with_caller(Caller::Daemon, async move {
                    services
                        .desktop_prepare_connection(&workspace, &agent, name, connection)
                        .await
                }));
            }
            while let Some(result) = prepares.join_next().await {
                if let Ok(Ok(binding)) = result {
                    candidates.push(binding);
                }
            }
        } else {
            candidates.push(self.desktop_prepare(workspace, agent).await?);
        }
        let binding = candidates
            .first()
            .cloned()
            .ok_or_else(|| error("desktop-offline", "No eligible desktop connected"))?;
        if !unassigned
            && self
                .store
                .desktop_permission(
                    &binding.connection.principal_id,
                    workspace,
                    agent,
                    &binding.computer_id,
                )
                .await?
        {
            return self.desktop_activate(binding, None).await;
        }
        let request_id = id();
        let _pin = self.browser_client_pin_gate.lock().await;
        let _tabs = self.browser_tab_gate.lock().await;
        if generation != self.desktop.assignment_generation(workspace) {
            return Err(error(
                "desktop-stale-request",
                "Workspace primary changed during preparation",
            ));
        }
        let mut viable = Vec::new();
        for candidate in candidates {
            if self.desktop_validate(&candidate).await.is_ok() {
                viable.push(candidate);
            }
        }
        let candidates = viable;
        let binding = candidates.first().cloned().ok_or_else(|| {
            error(
                "desktop-offline",
                "Consent candidates disconnected during preparation",
            )
        })?;
        let expires_at = (chrono::Utc::now() + chrono::Duration::minutes(5))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let mut request_binding = value(&binding);
        request_binding["expiresAt"] = expires_at.clone().into();
        request_binding["assignmentGeneration"] = generation.clone().into();
        self.store
            .desktop_insert_request(&request_id, workspace, agent, &request_binding)
            .await?;
        let live = Live {
            binding,
            phase: Phase::Pending {
                request_id: request_id.clone(),
                expires: Instant::now() + Duration::from_secs(300),
                expires_at,
                accepted: false,
                claim_generation: unassigned.then_some(generation),
            },
        };
        self.desktop.put(live.clone());
        self.desktop
            .candidates
            .lock()
            .expect("desktop candidates")
            .insert(request_id.clone(), candidates.clone());
        self.desktop
            .original_candidates
            .lock()
            .expect("desktop candidates")
            .insert(request_id.clone(), candidates.clone());
        for binding in candidates {
            let candidate = Live {
                binding,
                phase: live.phase.clone(),
            };
            self.desktop_event(
                &candidate.binding,
                DESKTOP_PERMISSION_REQUESTED,
                candidate.pending().unwrap(),
            )
            .await?;
        }
        self.desktop_watch(agent.clone());
        Ok(json!({"status":"pending_permission","requestId":request_id,"message":PENDING_HINT}))
    }
    async fn desktop_activate(
        &self,
        binding: Binding,
        request: Option<&str>,
    ) -> DesktopResult<Value> {
        self.desktop_validate(&binding).await?;
        if let Some(request) = request {
            if !self.desktop.get(&binding.agent_id).is_some_and(|l| matches!(l.phase,Phase::Pending { ref request_id,expires,.. } if request_id == request && expires > Instant::now())) {
                return Err(error("desktop-stale-request", "Desktop request was withdrawn or expired"));
            }
        }
        let session_id = id();
        let mut entropy = Vec::with_capacity(32);
        entropy.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
        entropy.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
        entropy.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
        let entropy = Sha256::digest(entropy);
        let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(entropy);
        let mut journal_binding = value(&binding);
        if let Some(request) = request {
            journal_binding["requestId"] = request.into();
        }
        self.store
            .desktop_insert_terminal(
                &session_id,
                &binding.workspace_id,
                &binding.agent_id,
                &journal_binding,
                &hash(&token),
            )
            .await?;
        let mut params = binding.params("startControl");
        params["sessionId"] = session_id.clone().into();
        params["agentName"] = binding.agent_name.clone().into();
        params["leaseMs"] = 15000.into();
        params["stopReportToken"] = token.into();
        if binding.capabilities.frame_stream {
            params["frameStream"] = true.into();
        }
        let ready = self.desktop_reverse(&binding, params).await;
        let result = match ready {
            Ok(ready)
                if ready["ready"] == true
                    && ready["sessionId"] == session_id
                    && ready["computerId"] == binding.computer_id =>
            {
                self.desktop_validate(&binding).await.and_then(|()| {
                    if request.is_some_and(|request| !self.desktop.get(&binding.agent_id).is_some_and(|l| matches!(l.phase,Phase::Pending { ref request_id,expires,.. } if request_id == request && expires > Instant::now()))) {
                        Err(error("desktop-stale-request", "Desktop request was withdrawn or expired"))
                    } else { Ok(()) }
                })
            }
            Ok(_) => Err(error(
                "desktop-execution-failed",
                "Invalid desktop readiness acknowledgement",
            )),
            Err(e) => Err(e),
        };
        if let Err(e) = result {
            let mut params = binding.params("endControl");
            params["sessionId"] = session_id.clone().into();
            let _ = self.desktop_reverse(&binding, params).await;
            self.store
                .desktop_record_end(&session_id, "executor_failed", None, None)
                .await?;
            return Err(e);
        }
        let live = Live {
            binding: binding.clone(),
            phase: Phase::Active {
                session_id: session_id.clone(),
                sequence: 0,
                last_mutating_sequence: 0,
            },
        };
        {
            let revoked = self.desktop.revoked.lock().expect("desktop revocations");
            if revoked.contains(&session_id) {
                return Err(error(
                    "desktop-not-active",
                    "Desktop session stopped during activation",
                ));
            }
            self.desktop.put(live.clone());
        }
        self.desktop_event(&binding,DESKTOP_SESSION_CHANGED,json!({"workspaceId":binding.workspace_id,"agentId":binding.agent_id,"sessionId":session_id,"computerId":binding.computer_id,"computerName":binding.computer_name,"status":"active"})).await?;
        if let Some(request) = request {
            self.desktop_outcome(&live, request, "granted", None, None)
                .await?;
        } else {
            self.desktop_watch(binding.agent_id.clone());
        }
        Ok(
            json!({"status":"active","sessionId":session_id,"alreadyGranted":false,"computerName":binding.computer_name,"message":"Desktop control is active","hint":RELEASE_HINT}),
        )
    }
    async fn desktop_action(
        &self,
        _workspace: &WorkspaceId,
        agent: &AgentId,
        mut action: Value,
    ) -> DesktopResult<Value> {
        let validate_started = Instant::now();
        let live = self
            .desktop
            .get(agent)
            .ok_or_else(|| error("desktop-not-active", "Desktop control is not active"))?;
        self.desktop_validate(&live.binding).await?;
        let validate_ms = validate_started.elapsed().as_secs_f64() * 1000.0;
        #[cfg(test)]
        {
            let barrier = self.desktop.action_barrier.lock().unwrap().take();
            if let Some(pause) = barrier {
                pause.pause().await;
            }
        }
        let caps = &live.binding.capabilities;
        let unsupported = |detail: &str| {
            let mut e = error("desktop-unsupported-operation", detail);
            e.execution = Some("not_started".into());
            e
        };
        match action["kind"].as_str() {
            Some("batch") if !caps.batch => {
                return Err(unsupported(
                    "Batch desktop actions are unavailable on this client",
                ));
            }
            Some("uiTree") if !caps.ui_tree => {
                return Err(unsupported(
                    "Accessibility tree inspection is unavailable on this client",
                ));
            }
            Some("clickElement" | "setValue" | "pressMenu") if !caps.semantic_actions => {
                return Err(unsupported(
                    "Semantic accessibility actions are unavailable on this client",
                ));
            }
            Some("screenshot") if !caps.inline_screenshot => {
                let uses_fast_opts = action.as_object().is_some_and(|o| {
                    o.contains_key("maxEdge")
                        || o.contains_key("format")
                        || o.contains_key("quality")
                        || o.contains_key("inline")
                        || o.contains_key("saveAsset")
                        || o.contains_key("cropWindowId")
                        || o.contains_key("region")
                });
                if uses_fast_opts {
                    return Err(unsupported(
                        "Fast inline/cropped screenshots are unavailable on this client",
                    ));
                }
            }
            _ => {}
        }
        let uses_frame_diff = |obj: &serde_json::Map<String, Value>| {
            obj.contains_key("diffFrom") || obj.contains_key("diffMode")
        };
        let action_uses_frame_diff = match action["kind"].as_str() {
            Some("screenshot") => action.as_object().is_some_and(uses_frame_diff),
            Some("batch") => {
                action
                    .get("captureOptions")
                    .and_then(Value::as_object)
                    .is_some_and(uses_frame_diff)
                    || action
                        .get("steps")
                        .and_then(Value::as_array)
                        .is_some_and(|steps| {
                            steps.iter().any(|step| {
                                step["kind"] == "screenshot"
                                    && step.as_object().is_some_and(uses_frame_diff)
                            })
                        })
            }
            _ => false,
        };
        if !caps.frame_diff && action_uses_frame_diff {
            return Err(unsupported(
                "Diff-only screenshots are unavailable on this client",
            ));
        }
        if action["kind"] == "screenshot" && caps.frame_stream {
            if let Some(cached) =
                self.try_serve_cached_screenshot(&live, agent, &action, validate_ms)?
            {
                return Ok(cached);
            }
        }
        // Strip daemon-only maxAgeMs before dispatch (older executors reject unknown keys)
        // and resolve diffFrom:"latest" to the agent's actually observed frameId so
        // background stream ticks cannot mask unobserved screen changes.
        let observed_for_diff = self.desktop.observed_frame(agent);
        let rewrite_shot_opts = |obj: &mut serde_json::Map<String, Value>| {
            obj.remove("maxAgeMs");
            if let Some(obs) = observed_for_diff
                .as_deref()
                .filter(|_| obj.get("diffFrom").and_then(Value::as_str) == Some("latest"))
            {
                obj.insert("diffFrom".into(), Value::String(obs.to_string()));
            }
        };
        match action["kind"].as_str() {
            Some("screenshot") => {
                if let Some(obj) = action.as_object_mut() {
                    rewrite_shot_opts(obj);
                }
            }
            Some("batch") => {
                if let Some(opts) = action
                    .get_mut("captureOptions")
                    .and_then(Value::as_object_mut)
                {
                    rewrite_shot_opts(opts);
                }
                if let Some(steps) = action.get_mut("steps").and_then(Value::as_array_mut) {
                    for step in steps {
                        if let Some(obj) = step
                            .as_object_mut()
                            .filter(|o| o.get("kind").and_then(Value::as_str) == Some("screenshot"))
                        {
                            rewrite_shot_opts(obj);
                        }
                    }
                }
            }
            _ => {}
        }
        if caps.inline_screenshot {
            apply_fast_screenshot_defaults(&mut action);
        }
        let is_batch = action["kind"] == "batch";
        let is_mutating = !matches!(
            action["kind"].as_str(),
            Some("listDisplay" | "screenshot" | "uiTree")
        );
        let ttl_ms: u64 = if is_batch { 30_000 } else { 10_000 };
        let (session_id, sequence) = self.desktop.reserve_command(&live, is_mutating)?;
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_millis(ttl_ms);
        let command_id = id();
        let result_action = action.clone();
        let rpc_started = Instant::now();
        let response = if caps.execute_command {
            let mut exec_cmd = live.binding.params("executeCommand");
            exec_cmd["sessionId"] = session_id.clone().into();
            exec_cmd["commandId"] = command_id.clone().into();
            exec_cmd["sequence"] = sequence.into();
            exec_cmd["ttlMs"] = ttl_ms.into();
            exec_cmd["action"] = action;
            tokio::time::timeout_at(deadline, self.desktop_reverse(&live.binding, exec_cmd)).await
        } else {
            let mut prepare = live.binding.params("prepareCommand");
            prepare["sessionId"] = session_id.clone().into();
            prepare["commandId"] = command_id.clone().into();
            prepare["sequence"] = sequence.into();
            prepare["action"] = action;
            let ticket =
                tokio::time::timeout_at(deadline, self.desktop_reverse(&live.binding, prepare))
                    .await
                    .map_err(|_| {
                        let mut e = error(
                            "desktop-command-expired",
                            "Desktop command preparation timed out",
                        );
                        e.execution = Some("not_started".into());
                        e
                    })??;
            if ticket["commandId"] != command_id
                || ticket["sequence"] != sequence
                || ticket["expiresInMs"] != 10000
            {
                return Err(error("desktop-execution-failed", "Invalid command ticket"));
            }
            self.desktop_validate(&live.binding).await?;
            if !matches!(self.desktop.state(agent), DesktopState::Active { session_id: ref current,.. } if current == &session_id)
            {
                return Err(error("desktop-not-active", "Desktop session ended"));
            }
            let mut execute = live.binding.params("execute");
            execute["sessionId"] = session_id.clone().into();
            execute["commandId"] = command_id.clone().into();
            execute["sequence"] = sequence.into();
            execute["deadlineId"] = string(&ticket, "deadlineId")?.into();
            if tokio::time::Instant::now() >= deadline {
                return Err(error(
                    "desktop-command-expired",
                    "Desktop action budget expired before execution",
                ));
            }
            tokio::time::timeout_at(deadline, self.desktop_reverse(&live.binding, execute)).await
        };
        let rpc_ms = rpc_started.elapsed().as_secs_f64() * 1000.0;
        let result = match response {
            Ok(Ok(mut response))
                if response["commandId"] == command_id && response["sequence"] == sequence =>
            {
                if response
                    .get("telemetry")
                    .is_some_and(|t| !validate_telemetry(t))
                {
                    let mut e = error("desktop-execution-failed", "Invalid native desktop result");
                    e.execution = Some("unknown".into());
                    Err(e)
                } else {
                    validate_result(
                        &response["result"],
                        &result_action,
                        &live.binding.workspace_id,
                    )
                    .map(|()| {
                        let top_telemetry = response
                            .get_mut("telemetry")
                            .and_then(Value::as_object_mut)
                            .map(|t| {
                                t.insert("validateMs".into(), json!(validate_ms.round()));
                                t.insert("rpcMs".into(), json!(rpc_ms.round()));
                                Value::Object(t.clone())
                            });
                        if let Some(telemetry) = top_telemetry {
                            if let Some(obj) = response["result"].as_object_mut() {
                                obj.insert("telemetry".to_string(), telemetry);
                            }
                        } else if let Some(telemetry) = response["result"]
                            .get_mut("telemetry")
                            .and_then(Value::as_object_mut)
                        {
                            telemetry.insert("validateMs".into(), json!(validate_ms.round()));
                            telemetry.insert("rpcMs".into(), json!(rpc_ms.round()));
                        }
                        response["result"].clone()
                    })
                }
            }
            Ok(Err(e)) => Err(e),
            _ => {
                let mut e = error(
                    "desktop-outcome-unknown",
                    "Desktop execution could not be confirmed; do not retry",
                );
                e.execution = Some("unknown".into());
                Err(e)
            }
        };
        if let Err(e) = result {
            // A target mismatch reports exactly what ran (nothing, or the
            // steps before focus moved), so the session survives it and the
            // agent can focusWindow, re-screenshot and retry.
            let known_target_mismatch = e.code == intent_core::desktop::TARGET_MISMATCH
                && e.execution.as_deref() != Some("unknown");
            if e.code == "desktop-outcome-unknown"
                || e.execution.as_deref() == Some("unknown")
                || (e.execution.as_deref() == Some("partial") && !known_target_mismatch)
            {
                self.desktop.remove(agent);
                let services = self.clone();
                let ended = live.clone();
                intent_core::spawn_daemon(async move {
                    let _ = services
                        .desktop_finish_end(ended, "outcome_unknown", true)
                        .await;
                    services.desktop_flush_outbox().await;
                });
            }
            return Err(e);
        }
        self.desktop_validate(&live.binding)
            .await
            .map_err(|mut e| {
                e.execution = Some("unknown".into());
                e
            })?;
        if !matches!(self.desktop.state(agent),DesktopState::Active { session_id:ref current,.. } if current == &session_id)
        {
            let mut e = error(
                "desktop-not-active",
                "Desktop session ended before result delivery",
            );
            e.execution = Some("unknown".into());
            return Err(e);
        }
        if let Ok(ref value) = result {
            if result_action["kind"] == "listDisplay" {
                let single_layout = value["displays"]
                    .as_array()
                    .filter(|d| d.len() == 1)
                    .and_then(|_| value["layoutId"].as_str())
                    .map(str::to_string);
                self.desktop.set_single_display_layout(agent, single_layout);
            } else if let Some(lid) = value["layoutId"].as_str().filter(|_| {
                result_action["kind"] == "screenshot" && result_action.get("displayId").is_none()
            }) {
                self.desktop
                    .set_single_display_layout(agent, Some(lid.to_string()));
            }
            let shot = if is_batch {
                value.get("screenshot")
            } else if result_action["kind"] == "screenshot" {
                Some(value)
            } else {
                None
            };
            if let Some(frame_id) = shot
                .and_then(|s| s["displays"].as_array())
                .and_then(|d| d.first())
                .and_then(|d| d["frameId"].as_str())
                .filter(|s| !s.is_empty())
            {
                self.desktop.record_observed_frame(agent, frame_id);
            }
        }
        result
    }
    fn try_serve_cached_screenshot(
        &self,
        live: &Live,
        agent: &AgentId,
        action: &Value,
        validate_ms: f64,
    ) -> DesktopResult<Option<Value>> {
        let (session_id, last_mutating_sequence) = self.desktop.active_fencing(live)?;
        let max_age_ms = action
            .get("maxAgeMs")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_STREAM_MAX_AGE_MS);
        if max_age_ms == 0 {
            return Ok(None);
        }
        let default_profile = action.get("saveAsset").and_then(Value::as_bool) != Some(true)
            && action.get("inline").and_then(Value::as_bool) != Some(false)
            && action
                .get("format")
                .and_then(Value::as_str)
                .is_none_or(|f| f == "jpeg")
            && action.get("cropWindowId").is_none()
            && action.get("region").is_none()
            && action
                .get("maxEdge")
                .and_then(Value::as_u64)
                .is_none_or(|n| n == 1280)
            && action
                .get("quality")
                .and_then(Value::as_u64)
                .is_none_or(|n| n == 78);
        if !default_profile {
            return Ok(None);
        }
        let Some(cached) = self.desktop.cached_stream_frame(agent) else {
            return Ok(None);
        };
        if cached.session_id != session_id
            || cached.after_sequence < last_mutating_sequence
            || cached.received_at.elapsed() > Duration::from_millis(max_age_ms)
        {
            return Ok(None);
        }
        if action
            .get("layoutId")
            .and_then(Value::as_str)
            .is_some_and(|l| l != cached.layout_id)
        {
            return Ok(None);
        }
        if let Some(req_display_id) = action.get("displayId").and_then(Value::as_str) {
            if req_display_id != cached.display_id {
                return Ok(None);
            }
        } else if self.desktop.single_display_layout(agent).as_deref()
            != Some(cached.layout_id.as_str())
        {
            return Ok(None);
        }
        let diff_from = action.get("diffFrom").and_then(Value::as_str);
        if let Some(requested_base) = diff_from {
            let observed = self.desktop.observed_frame(agent);
            let effective_base = if requested_base == "latest" {
                observed.as_deref()
            } else {
                Some(requested_base)
            };
            if let Some(base) = effective_base.filter(|&b| cached.frame_id.as_deref() == Some(b)) {
                let mut out = cached.result.clone();
                if let Some(dobj) = out["displays"]
                    .as_array_mut()
                    .and_then(|a| a.first_mut())
                    .and_then(Value::as_object_mut)
                {
                    for k in [
                        "data",
                        "mimeType",
                        "assetId",
                        "url",
                        "imageWidth",
                        "imageHeight",
                        "cropOffset",
                        "cropWidth",
                        "cropHeight",
                        "changedRect",
                        "changedRatio",
                        "diffFallback",
                    ] {
                        dobj.remove(k);
                    }
                    dobj.insert("unchanged".into(), Value::Bool(true));
                    dobj.insert("diffOf".into(), Value::String(base.to_string()));
                    dobj.insert("changedRatio".into(), json!(0.0));
                }
                if let Some(obj) = out.as_object_mut() {
                    obj.insert(
                        "telemetry".into(),
                        json!({
                            "totalMs": 0,
                            "validateMs": validate_ms.round(),
                            "rpcMs": 0,
                        }),
                    );
                }
                return Ok(Some(out));
            }
            return Ok(None);
        }
        let is_full_image = cached.result["displays"]
            .as_array()
            .and_then(|a| a.first())
            .and_then(Value::as_object)
            .is_some_and(|d| d.contains_key("data") && !d.contains_key("cropOffset"));
        if !is_full_image {
            return Ok(None);
        }
        if let Some(frame_id) = cached.frame_id.as_deref() {
            self.desktop.record_observed_frame(agent, frame_id);
        }
        let mut out = cached.result;
        if let Some(dobj) = out["displays"]
            .as_array_mut()
            .and_then(|a| a.first_mut())
            .and_then(Value::as_object_mut)
        {
            dobj.remove("changedRect");
            dobj.remove("changedRatio");
        }
        if let Some(obj) = out.as_object_mut() {
            obj.insert(
                "telemetry".into(),
                json!({
                    "totalMs": 0,
                    "validateMs": validate_ms.round(),
                    "rpcMs": 0,
                }),
            );
        }
        Ok(Some(out))
    }
    async fn desktop_outcome(
        &self,
        live: &Live,
        request: &str,
        outcome: &str,
        failure: Option<&DesktopError>,
        reason: Option<&str>,
    ) -> DesktopResult<()> {
        let state = if outcome == "granted" {
            live.state()
        } else {
            DesktopState::Inactive
        };
        let message = match (outcome, failure) {
            ("granted", _) => RELEASE_HINT.to_string(),
            ("failed", Some(failure)) => format!(
                "Desktop permission failed; control is not active. Request {request}: {failure}"
            ),
            _ => format!("Desktop permission {outcome}; control is not active."),
        };
        let mut payload = json!({"type":"desktop_control","requestId":request,"outcome":outcome,"state":state,"message":message});
        if let Some(reason) = reason {
            annotate_wake_reason(&mut payload, reason);
        }
        if let Phase::Active { session_id, .. } = &live.phase {
            payload["sessionId"] = session_id.clone().into();
        }
        if let Some(e) = failure {
            payload["error"] = value(e);
        }
        if self
            .store
            .desktop_resolve_request(
                request,
                &live.binding.workspace_id,
                &live.binding.agent_id,
                outcome,
                &payload,
            )
            .await?
        {
            self.desktop.outbox_wake.notify_one();
            let mut event = json!({"workspaceId":live.binding.workspace_id,"agentId":live.binding.agent_id,"requestId":request,"outcome":outcome,"state":state});
            if let Some(e) = failure {
                event["error"] = value(e);
            }
            self.desktop
                .candidates
                .lock()
                .expect("desktop candidates")
                .remove(request);
            let candidates = self
                .desktop
                .original_candidates
                .lock()
                .expect("desktop candidates")
                .remove(request)
                .unwrap_or_else(|| vec![live.binding.clone()]);
            for binding in candidates {
                self.desktop_event(&binding, DESKTOP_PERMISSION_RESOLVED, event.clone())
                    .await?;
            }
        }
        Ok(())
    }
    async fn desktop_end(&self, agent: &AgentId, reason: &str, wake: bool) -> DesktopResult<Value> {
        let Some(live) = self.desktop.get(agent) else {
            return Ok(json!({"ended":false,"withdrawn":false}));
        };
        self.desktop_end_live(live, reason, wake).await
    }
    async fn desktop_end_live(&self, live: Live, reason: &str, wake: bool) -> DesktopResult<Value> {
        let agent = &live.binding.agent_id;
        {
            let mut states = self.desktop.live.lock().expect("desktop states");
            if states
                .get(agent)
                .is_none_or(|current| current.key() != live.key())
            {
                return Ok(json!({"ended":false,"withdrawn":false}));
            }
            states.remove(agent);
            self.desktop.clear_frame_cache(agent);
        }
        if matches!(live.phase, Phase::Active { .. }) {
            self.desktop.assignment_changed(&live.binding.workspace_id);
        }
        self.desktop_finish_end(live, reason, wake).await
    }
    async fn desktop_finish_end(
        &self,
        live: Live,
        reason: &str,
        wake: bool,
    ) -> DesktopResult<Value> {
        let agent = &live.binding.agent_id;
        match &live.phase {
            Phase::Pending { request_id, .. } => {
                self.desktop_outcome(
                    &live,
                    request_id,
                    if reason == "agent_end" {
                        "withdrawn"
                    } else if reason == "expired" {
                        "expired"
                    } else {
                        "invalidated"
                    },
                    None,
                    Some(reason),
                )
                .await?;
                Ok(json!({"ended":false,"withdrawn":true}))
            }
            Phase::Active { session_id, .. } => {
                let mut payload = wake.then(|| json!({"type":"desktop_control","sessionId":session_id,"outcome":"revoked","state":{"status":"inactive"},"message":"Desktop control ended; control is not active. Do not automatically restart."}));
                if let Some(payload) = &mut payload {
                    annotate_wake_reason(payload, reason);
                    if let Ok(Some(record)) = self.store.desktop_terminal(session_id).await {
                        if let Some(request) = record["requestId"].as_str() {
                            payload["requestId"] = request.into();
                        }
                    }
                }
                let changed = self
                    .store
                    .desktop_record_end(session_id, reason, None, payload.as_ref())
                    .await?;
                if changed && payload.is_some() {
                    self.desktop.outbox_wake.notify_one();
                }
                self.desktop_event(&live.binding,DESKTOP_SESSION_CHANGED,json!({"workspaceId":live.binding.workspace_id,"agentId":agent,"sessionId":session_id,"computerId":live.binding.computer_id,"computerName":live.binding.computer_name,"status":"ended","reason":reason})).await?;
                let mut params = live.binding.params("endControl");
                params["sessionId"] = session_id.clone().into();
                let result = self.desktop_reverse(&live.binding, params).await?;
                if result["sessionId"] != *session_id || !result["ended"].is_boolean() {
                    return Err(error(
                        "desktop-execution-failed",
                        "Desktop teardown was not confirmed",
                    ));
                }
                Ok(json!({"ended":true,"withdrawn":false}))
            }
        }
    }
}
impl Services {
    pub(crate) async fn desktop_client_op(
        &self,
        method: String,
        args: Value,
        connection: DesktopConnection,
    ) -> DesktopResult<Value> {
        let Some(Caller::Wire { principal_id, .. }) = intent_core::current_caller() else {
            return Err(error(
                "forbidden",
                "Desktop decisions require an authenticated desktop client",
            ));
        };
        if principal_id != connection.principal_id {
            return Err(error("forbidden", "Desktop caller mismatch"));
        }
        let workspace = WorkspaceId::from(string(&args, "workspaceId")?);
        self.require_member(&workspace).await?;
        let allowed: &[&str] = match method.as_str() {
            "getState" => &["workspaceId", "agentId"],
            "setPermission" => &["workspaceId", "agentId", "computerId", "allowed"],
            "respondPermission" => &["workspaceId", "requestId", "decision"],
            "revoke" => &["workspaceId", "sessionId", "reason", "stopReport"],
            "pushFrame" => &["workspaceId", "sessionId", "frame"],
            _ => return Err(error("invalid-params", "Unknown desktop control method")),
        };
        if args
            .as_object()
            .is_none_or(|o| o.keys().any(|k| !allowed.contains(&k.as_str())))
        {
            return Err(error("invalid-params", "Unknown desktop argument"));
        }
        if method == "revoke" {
            return self.desktop_revoke(&workspace, &args, &connection).await;
        }
        if method == "pushFrame" {
            return self
                .desktop_push_frame(&workspace, &args, &connection)
                .await;
        }
        let target = self.driving_client_target(&workspace).await?;
        let unassigned = matches!(target, intent_core::ReverseTarget::Default);
        let candidate_target = if unassigned {
            intent_core::ReverseTarget::Client(connection.client_id.clone())
        } else {
            target
        };
        let selected = self
            .reverse_dispatch
            .as_ref()
            .ok_or_else(|| error("desktop-offline", "No desktop connected"))?
            .desktop_resolve(&candidate_target, &principal_id)?;
        if selected != connection {
            return Err(error(
                if method == "respondPermission" {
                    "desktop-stale-request"
                } else {
                    "forbidden"
                },
                "Only the selected primary can grant desktop control",
            ));
        }
        if method == "respondPermission" {
            let request = string(&args, "requestId")?.to_string();
            let decision = string(&args, "decision")?.to_string();
            if !["allow_once", "allow_future", "deny"].contains(&decision.as_str()) {
                return Err(error(
                    "invalid-params",
                    "Unknown desktop permission decision",
                ));
            }
            let live = self.desktop.live.lock().expect("desktop state").values().find(|l| l.binding.workspace_id == workspace && matches!(&l.phase,Phase::Pending { request_id,.. } if request_id==&request)).cloned().ok_or_else(|| error("desktop-stale-request", "Desktop request is no longer pending"))?;
            let gate = self.desktop.gate(&live.binding.agent_id);
            let _guard = gate.lock().await;
            let _pin = self.browser_client_pin_gate.lock().await;
            let _tabs = self.browser_tab_gate.lock().await;
            let mut live = self
                .desktop
                .get(&live.binding.agent_id)
                .ok_or_else(|| error("desktop-stale-request", "Desktop request was withdrawn"))?;
            self.desktop_validate_live(&live).await?;
            let candidates = self.desktop.candidates(&request);
            let binding = candidates
                .iter()
                .find(|binding| binding.connection == connection)
                .cloned()
                .ok_or_else(|| {
                    error(
                        "desktop-stale-request",
                        "Desktop request belongs to another connection or was dismissed",
                    )
                })?;
            self.desktop_validate(&binding).await?;
            let session = self
                .store
                .get_agent_session_summary(&live.binding.agent_id)
                .await?;
            if !self.session_agent_features(&session).desktop_control {
                return Err(error(
                    "forbidden",
                    "Desktop method is disabled in settings (agentFeatures.desktopControl = false)",
                ));
            }
            #[cfg(test)]
            {
                let barrier = self.desktop.decision_barrier.lock().unwrap().take();
                if let Some(pause) = barrier {
                    pause.pause().await;
                }
            }
            live.binding = binding;
            let claim_generation = match &live.phase {
                Phase::Pending {
                    claim_generation, ..
                } => claim_generation.clone(),
                Phase::Active { .. } => None,
            };
            let claims_primary = claim_generation.is_some();
            if !self
                .desktop
                .commit_decision(&mut live, &request, &decision)?
            {
                return Ok(json!({"accepted":true,"requestId":request}));
            }
            if decision != "deny" && claims_primary {
                // Acceptance is reserved in the current runtime request before
                // awaiting the durable claim. A failed write may release that
                // reservation, but must never restore an invalidated request.
                let claimed: DesktopResult<()> = async {
                    self.desktop_validate(&live.binding).await?;
                    if claim_generation.as_ref()
                        != Some(&self.desktop.assignment_generation(&workspace))
                        || !matches!(
                            self.driving_client_target(&workspace).await?,
                            intent_core::ReverseTarget::Default
                        )
                        || !self
                            .store
                            .desktop_claim_primary(
                                &request,
                                &value(&live.binding),
                                claim_generation.as_deref().unwrap(),
                                decision == "allow_future",
                            )
                            .await?
                    {
                        return Err(error(
                            "desktop-stale-request",
                            "Workspace primary was assigned before this approval",
                        ));
                    }
                    Ok(())
                }
                .await;
                if let Err(error) = claimed {
                    self.desktop
                        .cancel_decision(&live.binding.agent_id, &request);
                    return Err(error);
                }
                self.desktop.assignment_changed(&workspace);
                crate::publish_event(
                    self.event_bus.as_ref(),
                    crate::workspace_updated_event(
                        &workspace,
                        &json!({"browserClientId":connection.client_id}),
                    ),
                )
                .await;
            }
            let services = self.clone();
            let gate = gate.clone();
            intent_core::spawn_daemon(async move {
                let _guard = gate.lock().await;
                let current = services.desktop.get(&live.binding.agent_id);
                if decision != "deny" && !current.is_some_and(|l| matches!(l.phase,Phase::Pending { ref request_id,.. } if request_id==&request)) { return; }
                let result: DesktopResult<()> = async {
                    if decision == "deny" {
                        services
                            .desktop_outcome(&live, &request, "denied", None, None)
                            .await?;
                    } else {
                        if decision == "allow_future" && !claims_primary {
                            services
                                .store
                                .desktop_set_permission(
                                    &principal_id,
                                    &workspace,
                                    &live.binding.agent_id,
                                    &live.binding.computer_id,
                                    true,
                                )
                                .await?;
                        }
                        services
                            .desktop_activate(live.binding.clone(), Some(&request))
                            .await?;
                    }
                    Ok(())
                }
                .await;
                if let Err(e) = result {
                    if decision != "deny" {
                        services.desktop.remove(&live.binding.agent_id);
                    }
                    let _ = services
                        .desktop_outcome(&live, &request, "failed", Some(&e), None)
                        .await;
                }
                services.desktop_flush_outbox().await;
            });
            return Ok(json!({"accepted":true,"requestId":args["requestId"]}));
        }
        let agent = AgentId::from(string(&args, "agentId")?);
        let (owner, _) = self.desktop_owner(&workspace, &agent).await?;
        if owner != principal_id {
            return Err(error(
                "forbidden",
                "Only the owning principal can grant consent",
            ));
        }
        let binding = self
            .desktop_prepare_connection(
                &workspace,
                &agent,
                self.store
                    .get_agent_session_summary(&agent)
                    .await?
                    .name
                    .clone(),
                connection.clone(),
            )
            .await?;
        if binding.connection != connection {
            return Err(error(
                "forbidden",
                "Primary connection changed during preparation",
            ));
        }
        let gate = self.desktop.gate(&agent);
        let _guard = gate.lock().await;
        if method == "setPermission" {
            if string(&args, "computerId")? != binding.computer_id {
                return Err(error(
                    "desktop-stale-request",
                    "Permission menu refers to another computer",
                ));
            }
            let allowed = args["allowed"]
                .as_bool()
                .ok_or_else(|| error("invalid-params", "allowed must be a boolean"))?;
            self.store
                .desktop_set_permission(
                    &principal_id,
                    &workspace,
                    &agent,
                    &binding.computer_id,
                    allowed,
                )
                .await?;
        }
        let allowed = self
            .store
            .desktop_permission(&principal_id, &workspace, &agent, &binding.computer_id)
            .await?;
        let permission = json!({"computerId":binding.computer_id,"computerName":binding.computer_name,"allowed":allowed});
        if method == "setPermission" {
            self.desktop_event(
                &binding,
                DESKTOP_PERMISSION_CHANGED,
                json!({"workspaceId":workspace,"agentId":agent,"permission":permission}),
            )
            .await?;
            return Ok(json!({"permission":permission}));
        }
        let mut result =
            json!({"state":self.desktop_current_state(&agent).await,"permission":permission});
        if let Some(mut live) = self.desktop.get(&agent) {
            if let Phase::Pending { ref request_id, .. } = live.phase {
                if let Some(candidate) = self
                    .desktop
                    .candidates(request_id)
                    .into_iter()
                    .find(|binding| binding.connection == connection)
                {
                    live.binding = candidate;
                    result["pending"] = live.pending().unwrap();
                }
            }
        }
        Ok(result)
    }
    async fn desktop_push_frame(
        &self,
        workspace: &WorkspaceId,
        args: &Value,
        connection: &DesktopConnection,
    ) -> DesktopResult<Value> {
        let session = string(args, "sessionId")?;
        let Some(mut frame_obj) = args.get("frame").and_then(Value::as_object).cloned() else {
            return Err(error("invalid-params", "Invalid desktop frame"));
        };
        let after_sequence = frame_obj
            .remove("afterSequence")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| error("invalid-params", "Missing afterSequence"))?;
        let live = {
            let states = self.desktop.live.lock().expect("desktop state");
            states
                .values()
                .find(|l| {
                    &l.binding.workspace_id == workspace
                        && matches!(&l.phase, Phase::Active { session_id, .. } if session_id == session)
                })
                .cloned()
        };
        let Some(live) = live else {
            return Ok(json!({ "accepted": false }));
        };
        if live.binding.connection != *connection || !live.binding.capabilities.frame_stream {
            return Ok(json!({ "accepted": false }));
        }
        if self.desktop_validate(&live.binding).await.is_err() {
            return Ok(json!({ "accepted": false }));
        }
        let frame_value = Value::Object(frame_obj);
        if frame_value.to_string().len() > MAX_PUSHED_FRAME_JSON_BYTES {
            return Err(error("invalid-params", "Desktop frame exceeds size limit"));
        }
        let Some(first_display) = frame_value["displays"]
            .as_array()
            .and_then(|a| a.first())
            .and_then(Value::as_object)
        else {
            return Err(error("invalid-params", "Invalid desktop frame"));
        };
        if first_display.get("unchanged") == Some(&Value::Bool(true))
            || first_display.contains_key("cropOffset")
            || first_display.get("mimeType").and_then(Value::as_str) != Some("image/jpeg")
        {
            return Err(error(
                "invalid-params",
                "Streamed desktop frames must be full uncropped JPEG images",
            ));
        }
        let Some(data_str) = first_display.get("data").and_then(Value::as_str) else {
            return Err(error("invalid-params", "Desktop frame missing image data"));
        };
        if data_str.is_empty() || data_str.len() > MAX_PUSHED_FRAME_DATA_BYTES {
            return Err(error(
                "invalid-params",
                "Desktop frame image exceeds 512 KiB limit",
            ));
        }
        let dummy_action = json!({ "kind": "screenshot", "inline": true, "saveAsset": false });
        if validate_screenshot_result(&frame_value, &dummy_action, workspace).is_err() {
            return Err(error("invalid-params", "Invalid desktop frame"));
        }
        let layout_id = frame_value["layoutId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let display_id = frame_value["displays"][0]["displayId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let frame_id = frame_value["displays"][0]
            .get("frameId")
            .and_then(Value::as_str)
            .map(str::to_string);
        // Atomically re-check session activity under revoked -> live -> frame_cache
        // so concurrent Stop/endControl cannot leave a stale frame in volatile memory.
        let accepted = self.desktop.store_stream_frame_if_active(
            &live,
            CachedStreamFrame {
                session_id: session.to_string(),
                after_sequence,
                layout_id,
                display_id,
                frame_id,
                received_at: Instant::now(),
                result: frame_value,
            },
        );
        Ok(json!({ "accepted": accepted }))
    }
    async fn desktop_revoke(
        &self,
        workspace: &WorkspaceId,
        args: &Value,
        connection: &DesktopConnection,
    ) -> DesktopResult<Value> {
        let session = string(args, "sessionId")?;
        let reason = string(args, "reason")?;
        if ![
            "user_stop",
            "screen_locked",
            "os_permission_lost",
            "lease_expired",
            "executor_failed",
            "unsupported_environment",
        ]
        .contains(&reason)
        {
            return Err(error("invalid-params", "Unknown desktop revocation reason"));
        }
        let record = self
            .store
            .desktop_terminal(session)
            .await?
            .ok_or_else(|| error("not-found", "Desktop session not found"))?;
        let binding: Binding = serde_json::from_value(record.clone()).map_err(|_| {
            error(
                "desktop-execution-failed",
                "Invalid terminal desktop record",
            )
        })?;
        if &binding.workspace_id != workspace {
            return Err(error("not-found", "Desktop session not found"));
        }
        if binding.connection.principal_id != connection.principal_id {
            return Err(error(
                "forbidden",
                "Desktop session belongs to another principal",
            ));
        }
        let report = if reason == "user_stop" {
            let report = &args["stopReport"];
            if report.as_object().is_none_or(|o| o.len() != 4)
                || string(report, "computerId")? != binding.computer_id
                || string(report, "connectionEpoch")? != binding.connection.connection_epoch
                || hash(string(report, "stopReportToken")?) != string(&record, "tokenHash")?
            {
                return Err(error("forbidden", "Invalid desktop Stop credential"));
            }
            let report_id = string(report, "reportId")?;
            if uuid::Uuid::parse_str(report_id).is_err() {
                return Err(error("invalid-params", "Stop report ID must be a UUID"));
            }
            Some(report_id)
        } else {
            if args.get("stopReport").is_some() {
                return Err(error(
                    "invalid-params",
                    "Only user Stop carries a report credential",
                ));
            }
            if binding.connection != *connection {
                return Err(error(
                    "forbidden",
                    "Revocation requires the bound executor connection",
                ));
            }
            None
        };
        let active = {
            let mut revoked = self.desktop.revoked.lock().expect("desktop revocations");
            revoked.insert(session.to_string());
            let mut states = self.desktop.live.lock().expect("desktop states");
            let active = states.get(&binding.agent_id).is_some_and(
                |live| matches!(&live.phase,Phase::Active { session_id,.. } if session_id==session),
            );
            if active {
                states.remove(&binding.agent_id);
                self.desktop.clear_frame_cache(&binding.agent_id);
            }
            active
        };
        let successor = matches!(self.desktop.state(&binding.agent_id),DesktopState::Active { session_id: ref current,.. } if current != session);
        let message = if report.is_some() {
            if successor {
                format!("{STOP_HINT} Stopped session {session}; the newer explicit session is unchanged.")
            } else {
                STOP_HINT.to_string()
            }
        } else {
            "Desktop control ended; control is not active. Do not automatically restart.".into()
        };
        let mut payload = json!({"type":"desktop_control","sessionId":session,"outcome":"revoked","state":{"status":"inactive"},"message":message});
        annotate_wake_reason(&mut payload, reason);
        if let Some(request) = record["requestId"].as_str() {
            payload["requestId"] = request.into();
        }
        if let Some(report) = report {
            payload["reportId"] = report.into();
        }
        let changed = self
            .store
            .desktop_record_end(session, reason, report, Some(&payload))
            .await?;
        if changed {
            self.desktop.outbox_wake.notify_one();
            if let Some(request) = record["requestId"].as_str() {
                if let Some(pending) = self.desktop.get(&binding.agent_id).filter(|live| matches!(&live.phase,Phase::Pending { request_id,.. } if request_id==request)) {
                    self.desktop.remove(&binding.agent_id);
                    self.desktop_event(&pending.binding, DESKTOP_PERMISSION_RESOLVED, json!({"workspaceId":workspace,"agentId":binding.agent_id,"requestId":request,"outcome":"invalidated","state":{"status":"inactive"}})).await?;
                }
            }
            let mut event = json!({"workspaceId":workspace,"agentId":binding.agent_id,"sessionId":session,"computerId":binding.computer_id,"computerName":binding.computer_name,"status":"ended","reason":reason});
            if let Some(report) = report {
                event["reportId"] = report.into();
            }
            self.desktop_event(&binding, DESKTOP_SESSION_CHANGED, event)
                .await?;
        }
        self.desktop_flush_outbox().await;
        Ok(json!({"revoked":active && changed,"reported":report.is_some() && changed}))
    }
    async fn desktop_event(
        &self,
        binding: &Binding,
        event_type: &str,
        data: Value,
    ) -> DesktopResult<()> {
        if let Some(bus) = &self.event_bus {
            bus.publish(&intent_store::NewEvent { workspace_id:binding.workspace_id.clone(),timestamp:intent_core::now_iso(),event_type:event_type.into(),actor:intent_core::EventActor { actor_type:intent_core::ActorType::System,id:None,name:None,..Default::default() },session_id:None,correlation_id:None,parent_event_id:None,metadata:Some(json!({"desktopPrincipalId":binding.connection.principal_id,"desktopConnectionEpoch":if event_type==DESKTOP_SESSION_CHANGED {Value::Null} else {binding.connection.connection_epoch.clone().into()}})),data }).await?;
        }
        Ok(())
    }
    fn desktop_watch(&self, agent: AgentId) {
        let watch = id();
        self.desktop
            .watchers
            .lock()
            .expect("desktop watchers")
            .insert(agent.clone(), watch.clone());
        let services = self.clone();
        intent_core::spawn_daemon(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(5));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                if services
                    .desktop
                    .watchers
                    .lock()
                    .expect("desktop watchers")
                    .get(&agent)
                    != Some(&watch)
                {
                    break;
                }
                let change = services
                    .reverse_dispatch
                    .as_ref()
                    .and_then(|dispatch| dispatch.desktop_changes());
                tokio::select! {
                    _ = timer.tick() => {},
                    () = services.desktop.changed.notified() => {},
                    () = async { if let Some(change) = change { change.notified().await; } else { std::future::pending::<()>().await; } } => {},
                }
                services.desktop_flush_outbox().await;
                let Some(live) = services.desktop.get(&agent) else {
                    break;
                };
                if services.desktop_validate_live(&live).await.is_err() {
                    let _ = services
                        .desktop_end_live(
                            live.clone(),
                            services.desktop_invalid_reason(&live.binding).await,
                            true,
                        )
                        .await;
                    continue;
                }
                match &live.phase {
                    Phase::Pending {
                        request_id,
                        expires,
                        ..
                    } if *expires <= Instant::now() => {
                        let gate = services.desktop.gate(&agent);
                        let _guard = gate.lock().await;
                        if services.desktop.get(&agent).is_some_and(|l| matches!(l.phase,Phase::Pending { request_id:ref r,.. } if r==request_id)) {
                            services.desktop.remove(&agent);
                            let _ = services.desktop_outcome(&live,request_id,"expired",None,Some("expired")).await;
                        }
                    }
                    Phase::Active { session_id, .. } => {
                        let mut params = live.binding.params("renew");
                        params["sessionId"] = session_id.clone().into();
                        params["leaseMs"] = 15000.into();
                        let renewed = services.desktop_reverse(&live.binding, params).await;
                        if !renewed
                            .is_ok_and(|v| v["renewed"] == true && v["sessionId"] == *session_id)
                        {
                            let _ = services
                                .desktop_end_live(live.clone(), "disconnected", true)
                                .await;
                        }
                    }
                    Phase::Pending { .. } => {}
                }
            }
            services.desktop_flush_outbox().await;
        });
    }
    async fn desktop_flush_outbox(&self) -> bool {
        let _guard = self.desktop.outbox_gate.lock().await;
        let Ok(entries) = self.store.desktop_outbox().await else {
            return true;
        };
        if entries.is_empty() {
            return false;
        }
        for (id, workspace, agent, mut payload) in entries {
            match self.store.desktop_wake_exists(&agent, &id).await {
                Ok(true) => {
                    let _ = self.store.desktop_outbox_delivered(&id).await;
                    continue;
                }
                Err(_) => continue,
                Ok(false) => {}
            }
            // Generic wake delivery may fall back to a memory-only queue after
            // a write failure. Adopt that entry on retries, including while a
            // drain owns it, instead of enqueueing another copy.
            let pending_in_memory = {
                let draining = self.draining_queue_entries.lock().expect("draining queue");
                let queues = self.agent_queues.lock().expect("agent queues");
                draining
                    .get(&agent)
                    .into_iter()
                    .flatten()
                    .chain(queues.get(&agent).into_iter().flatten())
                    .any(|entry| {
                        entry
                            .message_metadata
                            .as_ref()
                            .is_some_and(|metadata| metadata["desktopWakeId"] == id)
                    })
            };
            if pending_in_memory {
                self.persist_queue_snapshot(&agent).await;
                if self
                    .store
                    .desktop_wake_exists(&agent, &id)
                    .await
                    .is_ok_and(|exists| exists)
                {
                    let _ = self.store.desktop_outbox_delivered(&id).await;
                }
                continue;
            }
            if payload["outcome"] == "revoked" {
                let changed = {
                    let mut queues = self.agent_queues.lock().expect("agent queues");
                    if let Some(queue) = queues.get_mut(&agent) {
                        let before = queue.len();
                        queue.retain(|entry| {
                            !entry.message_metadata.as_ref().is_some_and(|m| {
                                m["type"] == "desktop_control"
                                    && m["sessionId"] == payload["sessionId"]
                            })
                        });
                        before != queue.len()
                    } else {
                        false
                    }
                };
                if changed {
                    self.persist_queue_snapshot(&agent).await;
                    self.publish_queue_updated(&agent).await;
                }
            }
            if payload["outcome"] == "granted"
                && !matches!(self.desktop.state(&agent),DesktopState::Active { ref session_id,.. } if payload["sessionId"] == *session_id)
            {
                payload["outcome"] = "invalidated".into();
                payload["state"] = json!({"status":"inactive"});
                payload["message"] =
                    "Desktop control is no longer active. Do not automatically restart.".into();
                if let Some(session) = payload["sessionId"].as_str() {
                    if let Ok(Some(record)) = self.store.desktop_terminal(session).await {
                        if let Some(reason) = record["reason"].as_str() {
                            annotate_wake_reason(&mut payload, reason);
                        }
                    }
                }
            }
            let message = payload["message"]
                .as_str()
                .unwrap_or("Desktop control is not active.")
                .to_string();
            payload["desktopWakeId"] = id.clone().into();
            let terminal = self
                .store
                .get_agent_session_summary(&agent)
                .await
                .is_ok_and(|session| {
                    session.retired_at.is_some()
                        || matches!(
                            session.status,
                            intent_core::AgentStatus::Completed
                                | intent_core::AgentStatus::Deleted
                                | intent_core::AgentStatus::Error
                        )
                });
            if terminal {
                if self
                    .store
                    .append_agent_message_with_metadata(
                        &agent,
                        "system",
                        &json!(message),
                        Some(&payload),
                        &intent_core::now_iso(),
                    )
                    .await
                    .is_ok()
                {
                    let _ = self.store.desktop_outbox_delivered(&id).await;
                }
                continue;
            }
            if self
                .deliver_wake_message(&workspace, &agent, &message, Some(&payload))
                .await
                .is_ok()
            {
                self.persist_queue_snapshot(&agent).await;
                if self
                    .store
                    .desktop_wake_exists(&agent, &id)
                    .await
                    .is_ok_and(|exists| exists)
                {
                    let _ = self.store.desktop_outbox_delivered(&id).await;
                }
            }
        }
        true
    }
}
impl Services {
    /// Run after agent queues are rehydrated; active desktop authority starts empty.
    ///
    /// # Errors
    /// Returns the store error if durable restart reconciliation cannot commit.
    pub async fn desktop_recover(&self) -> intent_core::Result<()> {
        self.store.desktop_invalidate_restart().await?;
        let initial_work = self.desktop_flush_outbox().await;
        let services = self.clone();
        // An orchestrator tenant's store has a fence: the loop ends with the
        // tenant, so it does not keep the stopped tenant's `Services` alive.
        let fence = self.store.tenant_fence();
        intent_core::spawn_daemon(async move {
            let fenced = async {
                match &fence {
                    Some(fence) => fence.fenced().await,
                    None => std::future::pending().await,
                }
            };
            tokio::pin!(fenced);
            let mut backoff = if initial_work {
                DESKTOP_OUTBOX_MIN_POLL
            } else {
                DESKTOP_OUTBOX_MAX_POLL / 2
            };
            loop {
                tokio::select! {
                    biased;
                    () = services.settings_tasks.closed() => break,
                    () = &mut fenced => break,
                    () = services.desktop.outbox_wake.notified() => {
                        backoff = DESKTOP_OUTBOX_MIN_POLL;
                    }
                    () = tokio::time::sleep(backoff) => {}
                }
                if services
                    .draining_shutdown
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    break;
                }
                let had_work = services.desktop_flush_outbox().await;
                if had_work {
                    backoff = DESKTOP_OUTBOX_MIN_POLL;
                } else {
                    backoff = backoff.saturating_mul(2).min(DESKTOP_OUTBOX_MAX_POLL);
                }
            }
        });
        Ok(())
    }
    pub(crate) async fn desktop_refresh_wake(
        &self,
        agent: &AgentId,
        entry: &mut crate::agent_ops::QueuedMessage,
    ) {
        let Some(payload) = entry
            .message_metadata
            .as_mut()
            .filter(|p| p["type"] == "desktop_control")
        else {
            return;
        };
        let Some(session) = payload["sessionId"].as_str().map(str::to_string) else {
            return;
        };
        if payload["outcome"] == "granted"
            && !matches!(self.desktop.state(agent),DesktopState::Active {ref session_id,..} if session_id==&session)
        {
            payload["outcome"] = "invalidated".into();
            payload["state"] = json!({"status":"inactive"});
            payload["message"] =
                "Desktop control is no longer active. Do not automatically restart.".into();
        }
        if let Ok(Some(record)) = self.store.desktop_terminal(&session).await {
            if payload["outcome"] == "invalidated" || payload["outcome"] == "revoked" {
                if let Some(reason) = record["reason"].as_str() {
                    annotate_wake_reason(payload, reason);
                }
            }
            if record["reason"] == "user_stop" {
                payload["reason"] = "user_stop".into();
                payload["outcome"] = "revoked".into();
                payload["state"] = json!({"status":"inactive"});
                payload["reportId"] = record["reportId"].clone();
                let successor = matches!(self.desktop.state(agent),DesktopState::Active {ref session_id,..} if session_id!=&session);
                payload["message"] = if successor {format!("{STOP_HINT} Stopped session {session}; the newer explicit session is unchanged.")} else {STOP_HINT.into()}.into();
            }
        }
        entry.content = payload["message"]
            .as_str()
            .unwrap_or("Desktop control is not active.")
            .into();
    }
    pub(crate) async fn desktop_terminate_agent(&self, agent: &AgentId) {
        let _ = self.desktop_end(agent, "agent_terminated", false).await;
    }
    /// End every agent's desktop control and pending consent prompt in a
    /// workspace that is being archived or retired, the caller included.
    pub(crate) async fn desktop_terminate_workspace(&self, workspace: &WorkspaceId) {
        let agents: Vec<AgentId> = self
            .desktop
            .live
            .lock()
            .expect("desktop states")
            .iter()
            .filter(|(_, live)| &live.binding.workspace_id == workspace)
            .map(|(agent, _)| agent.clone())
            .collect();
        for agent in agents {
            self.desktop_terminate_agent(&agent).await;
        }
    }
}
#[cfg(test)]
pub(crate) mod tests;

impl Services {
    pub(crate) async fn desktop_current_state(&self, agent: &AgentId) -> DesktopState {
        if let Some(live) = self.desktop.get(agent) {
            if matches!(live.phase, Phase::Pending {expires,..} if expires <= Instant::now()) {
                let _ = self.desktop_end_live(live.clone(), "expired", true).await;
            } else if self.desktop_validate_live(&live).await.is_err() {
                let reason = self.desktop_invalid_reason(&live.binding).await;
                let _ = self.desktop_end_live(live, reason, true).await;
            }
        }
        self.desktop.state(agent)
    }
}

impl Services {
    async fn desktop_invalid_reason(&self, binding: &Binding) -> &'static str {
        if self
            .store
            .get_workspace_owner_principal_id(&binding.workspace_id)
            .await
            .is_ok_and(|owner| owner.as_ref() != Some(&binding.connection.principal_id))
        {
            return "owner_changed";
        }
        if self.desktop_workspace_closed(&binding.workspace_id).await {
            return "agent_terminated";
        }
        if self
            .store
            .get_agent_session_summary(&binding.agent_id)
            .await
            .is_ok_and(|session| {
                session.retired_at.is_some()
                    || matches!(
                        session.status,
                        intent_core::AgentStatus::Completed
                            | intent_core::AgentStatus::Deleted
                            | intent_core::AgentStatus::Error
                    )
            })
        {
            return "agent_terminated";
        }
        if self
            .desktop_connection(&binding.workspace_id, &binding.connection.principal_id)
            .await
            .is_err_and(|e| e.code == "desktop-offline")
        {
            return "disconnected";
        }
        "primary_changed"
    }
}

fn apply_fast_screenshot_defaults_obj(obj: &mut serde_json::Map<String, Value>) {
    let inline = obj.get("inline").and_then(Value::as_bool).unwrap_or(true);
    obj.entry("inline".to_string())
        .or_insert(Value::Bool(inline));
    if inline {
        let format = obj
            .get("format")
            .and_then(Value::as_str)
            .unwrap_or("jpeg")
            .to_string();
        obj.entry("format".to_string())
            .or_insert_with(|| Value::String(format.clone()));
        if format == "jpeg" {
            obj.entry("quality".to_string()).or_insert(json!(78));
        }
        obj.entry("maxEdge".to_string()).or_insert(json!(1280));
        obj.entry("saveAsset".to_string())
            .or_insert(Value::Bool(false));
    }
}

fn apply_fast_screenshot_defaults(action: &mut Value) {
    let Some(obj) = action.as_object_mut() else {
        return;
    };
    match obj.get("kind").and_then(Value::as_str) {
        Some("screenshot") => apply_fast_screenshot_defaults_obj(obj),
        Some("batch") => {
            if let Some(steps) = obj.get_mut("steps").and_then(Value::as_array_mut) {
                for step in steps {
                    if step["kind"] == "screenshot" {
                        if let Some(step_obj) = step.as_object_mut() {
                            apply_fast_screenshot_defaults_obj(step_obj);
                        }
                    }
                }
            }
            if obj.get("captureAfter").and_then(Value::as_bool) == Some(true) {
                let entry = obj
                    .entry("captureOptions".to_string())
                    .or_insert_with(|| json!({}));
                if let Some(opts) = entry.as_object_mut() {
                    apply_fast_screenshot_defaults_obj(opts);
                }
            }
        }
        _ => {}
    }
}

fn validate_telemetry(v: &Value) -> bool {
    let Some(obj) = v.as_object() else {
        return false;
    };
    let allowed = [
        "totalMs",
        "validateMs",
        "rpcMs",
        "captureMs",
        "encodeMs",
        "inputMs",
        "assetMs",
    ];
    obj.keys().all(|k| allowed.contains(&k.as_str()))
        && obj
            .values()
            .all(|val| val.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0))
}

fn validate_screenshot_result(
    result: &Value,
    action: &Value,
    workspace: &WorkspaceId,
) -> Result<(), ()> {
    let Some(obj) = result.as_object() else {
        return Err(());
    };
    let allowed_top = [
        "capturedAt",
        "layoutId",
        "displays",
        "frontmost",
        "windows",
        "telemetry",
    ];
    if obj.keys().any(|k| !allowed_top.contains(&k.as_str()))
        || (result.get("frontmost").is_some() && result.get("windows").is_none())
        || string(result, "layoutId").is_err()
        || !result["capturedAt"].as_str().is_some_and(|s| {
            chrono::DateTime::parse_from_rfc3339(s).is_ok_and(|t| t.offset().local_minus_utc() == 0)
        })
        || result
            .get("telemetry")
            .is_some_and(|t| !validate_telemetry(t))
    {
        return Err(());
    }
    let displays = result["displays"].as_array().ok_or(())?;
    if displays.len() != 1
        || action
            .get("layoutId")
            .is_some_and(|layout| layout != &result["layoutId"])
        || action
            .get("displayId")
            .is_some_and(|id| id != &displays[0]["displayId"])
    {
        return Err(());
    }
    let display = &displays[0];
    let Some(dobj) = display.as_object() else {
        return Err(());
    };
    let allowed_display = [
        "displayId",
        "width",
        "height",
        "originX",
        "originY",
        "scaleFactor",
        "mimeType",
        "assetId",
        "url",
        "data",
        "imageWidth",
        "imageHeight",
        "cropOffset",
        "cropWidth",
        "cropHeight",
        "frameId",
        "unchanged",
        "diffOf",
        "changedRect",
        "changedRatio",
        "diffFallback",
    ];
    let unchanged = dobj
        .get("unchanged")
        .map(|v| v.as_bool().ok_or(()))
        .transpose()?
        .unwrap_or(false);
    if dobj.keys().any(|k| !allowed_display.contains(&k.as_str()))
        || string(display, "displayId").is_err()
        || !["width", "height"]
            .iter()
            .all(|key| display[key].as_u64().is_some_and(|n| n > 0))
        || !["originX", "originY"]
            .iter()
            .all(|key| display[key].as_i64().is_some())
        || !display["scaleFactor"]
            .as_f64()
            .is_some_and(|n| n.is_finite() && n > 0.0)
        || dobj
            .get("frameId")
            .is_some_and(|v| v.as_str().is_none_or(str::is_empty))
        || dobj
            .get("diffOf")
            .is_some_and(|v| v.as_str().is_none_or(str::is_empty))
        || dobj.get("changedRatio").is_some_and(|v| {
            !v.as_f64()
                .is_some_and(|n| n.is_finite() && (0.0..=1.0).contains(&n))
        })
        || dobj
            .get("diffFallback")
            .is_some_and(|v| !matches!(v.as_str(), Some("full" | "stale_base" | "area_threshold")))
    {
        return Err(());
    }
    let has_asset = dobj.contains_key("assetId") || dobj.contains_key("url");
    let has_data = dobj.contains_key("data");
    if unchanged {
        if has_asset || has_data || dobj.contains_key("mimeType") {
            return Err(());
        }
    } else if !matches!(
        display["mimeType"].as_str(),
        Some("image/png" | "image/jpeg")
    ) || (!has_asset && !has_data)
    {
        return Err(());
    }
    if let Some(rect) = dobj.get("changedRect") {
        let Some(rmap) = rect.as_object() else {
            return Err(());
        };
        let dw = display["width"].as_u64().ok_or(())?;
        let dh = display["height"].as_u64().ok_or(())?;
        let rx = rmap.get("x").and_then(Value::as_u64).ok_or(())?;
        let ry = rmap.get("y").and_then(Value::as_u64).ok_or(())?;
        let rw = rmap
            .get("width")
            .and_then(Value::as_u64)
            .filter(|&n| n > 0)
            .ok_or(())?;
        let rh = rmap
            .get("height")
            .and_then(Value::as_u64)
            .filter(|&n| n > 0)
            .ok_or(())?;
        if rmap.len() != 4 || rx.saturating_add(rw) > dw || ry.saturating_add(rh) > dh {
            return Err(());
        }
    }
    if has_asset {
        let asset = string(display, "assetId").map_err(|_| ())?;
        if display["url"] != format!("workspace-asset://{workspace}/{asset}") {
            return Err(());
        }
    }
    if has_data && display["data"].as_str().is_none_or(str::is_empty) {
        return Err(());
    }
    if dobj.contains_key("imageWidth") != dobj.contains_key("imageHeight") {
        return Err(());
    }
    if dobj.contains_key("imageWidth")
        && (display["imageWidth"].as_u64().is_none_or(|n| n == 0)
            || display["imageHeight"].as_u64().is_none_or(|n| n == 0))
    {
        return Err(());
    }
    let has_crop_offset = dobj.contains_key("cropOffset");
    let has_crop_w = dobj.contains_key("cropWidth");
    let has_crop_h = dobj.contains_key("cropHeight");
    if has_crop_offset != has_crop_w || has_crop_offset != has_crop_h {
        return Err(());
    }
    if let Some(offset) = dobj.get("cropOffset") {
        let Some(omap) = offset.as_object() else {
            return Err(());
        };
        let Some(ox) = omap.get("x").and_then(Value::as_u64) else {
            return Err(());
        };
        let Some(oy) = omap.get("y").and_then(Value::as_u64) else {
            return Err(());
        };
        let Some(cw) = display["cropWidth"].as_u64().filter(|&n| n > 0) else {
            return Err(());
        };
        let Some(ch) = display["cropHeight"].as_u64().filter(|&n| n > 0) else {
            return Err(());
        };
        let dw = display["width"].as_u64().ok_or(())?;
        let dh = display["height"].as_u64().ok_or(())?;
        if omap.len() != 2 || ox.saturating_add(cw) > dw || oy.saturating_add(ch) > dh {
            return Err(());
        }
    }
    if result.get("windows").is_some() {
        validate_windows(result, display)?;
    }
    Ok(())
}

fn validate_ui_tree_result(result: &Value) -> Result<(), ()> {
    let Some(obj) = result.as_object() else {
        return Err(());
    };
    let allowed = [
        "windowId",
        "appName",
        "title",
        "capturedAt",
        "nodes",
        "truncated",
        "telemetry",
    ];
    if obj.keys().any(|k| !allowed.contains(&k.as_str()))
        || string(result, "windowId").is_err()
        || string(result, "appName").is_err()
        || result
            .get("title")
            .is_some_and(|v| v.as_str().is_none_or(str::is_empty))
        || result["capturedAt"].as_str().is_none_or(str::is_empty)
        || !result["truncated"].is_boolean()
        || result
            .get("telemetry")
            .is_some_and(|t| !validate_telemetry(t))
    {
        return Err(());
    }
    let nodes = result["nodes"].as_array().ok_or(())?;
    let node_allowed = [
        "elementId",
        "role",
        "title",
        "label",
        "value",
        "enabled",
        "focused",
        "bounds",
        "actions",
        "depth",
    ];
    for node in nodes {
        let Some(nobj) = node.as_object() else {
            return Err(());
        };
        if nobj.keys().any(|k| !node_allowed.contains(&k.as_str()))
            || string(node, "elementId").is_err()
            || string(node, "role").is_err()
            || !node["enabled"].is_boolean()
            || node["depth"].as_u64().is_none()
        {
            return Err(());
        }
    }
    Ok(())
}

fn validate_result(result: &Value, action: &Value, workspace: &WorkspaceId) -> DesktopResult<()> {
    let invalid = || {
        let mut e = error("desktop-execution-failed", "Invalid native desktop result");
        e.execution = Some("unknown".into());
        e
    };
    match action["kind"].as_str() {
        Some("screenshot") => {
            validate_screenshot_result(result, action, workspace).map_err(|()| invalid())
        }
        Some("listDisplay") => {
            let expected = 2 + usize::from(result.get("telemetry").is_some());
            if result.as_object().is_none_or(|o| o.len() != expected)
                || string(result, "layoutId").is_err()
                || result
                    .get("telemetry")
                    .is_some_and(|t| !validate_telemetry(t))
            {
                return Err(invalid());
            }
            let displays = result["displays"].as_array().ok_or_else(invalid)?;
            let mut ids = std::collections::HashSet::new();
            for display in displays {
                if display.as_object().is_none_or(|o| o.len() != 6)
                    || string(display, "displayId").is_err()
                    || !ids.insert(display["displayId"].as_str())
                    || !["width", "height"]
                        .iter()
                        .all(|key| display[key].as_u64().is_some_and(|n| n > 0))
                    || !["originX", "originY"]
                        .iter()
                        .all(|key| display[key].as_i64().is_some())
                    || !display["scaleFactor"]
                        .as_f64()
                        .is_some_and(|n| n.is_finite() && n > 0.0)
                {
                    return Err(invalid());
                }
            }
            Ok(())
        }
        Some("batch") => {
            let Some(obj) = result.as_object() else {
                return Err(invalid());
            };
            let allowed = ["ok", "completedSteps", "screenshot", "telemetry"];
            if obj.keys().any(|k| !allowed.contains(&k.as_str()))
                || result["ok"] != Value::Bool(true)
                || result["completedSteps"].as_u64().is_none()
                || result
                    .get("telemetry")
                    .is_some_and(|t| !validate_telemetry(t))
            {
                return Err(invalid());
            }
            if let Some(shot) = result.get("screenshot") {
                let mut shot_action = json!({"kind": "screenshot"});
                if action["captureAfter"] == Value::Bool(true) {
                    if let Some(d) = action
                        .get("captureOptions")
                        .and_then(|c| c.get("displayId"))
                        .or_else(|| action.get("displayId"))
                        .cloned()
                    {
                        shot_action["displayId"] = d;
                    }
                    if let Some(l) = action
                        .get("captureOptions")
                        .and_then(|c| c.get("layoutId"))
                        .or_else(|| action.get("layoutId"))
                        .cloned()
                    {
                        shot_action["layoutId"] = l;
                    }
                }
                validate_screenshot_result(shot, &shot_action, workspace)
                    .map_err(|()| invalid())?;
            }
            Ok(())
        }
        Some("uiTree") => validate_ui_tree_result(result).map_err(|()| invalid()),
        Some("clickElement") => {
            let Some(obj) = result.as_object() else {
                return Err(invalid());
            };
            let allowed = ["ok", "method", "telemetry"];
            if obj.keys().any(|k| !allowed.contains(&k.as_str()))
                || result["ok"] != Value::Bool(true)
                || !matches!(result["method"].as_str(), Some("ax" | "coordinate"))
                || result
                    .get("telemetry")
                    .is_some_and(|t| !validate_telemetry(t))
            {
                return Err(invalid());
            }
            Ok(())
        }
        _ => {
            let Some(obj) = result.as_object() else {
                return Err(invalid());
            };
            let allowed = ["ok", "telemetry"];
            if obj.keys().any(|k| !allowed.contains(&k.as_str()))
                || result["ok"] != Value::Bool(true)
                || result
                    .get("telemetry")
                    .is_some_and(|t| !validate_telemetry(t))
            {
                return Err(invalid());
            }
            Ok(())
        }
    }
}

/// Check screenshot window metadata against the documented shape: frames in
/// image pixels that intersect the captured display, unique IDs, and at most
/// one focused window, which must be the frontmost application's.
fn validate_windows(result: &Value, display: &Value) -> Result<(), ()> {
    let text = |v: &Value, key: &str| v[key].as_str().is_some_and(|s| !s.is_empty());
    let optional_text = |v: &Value, key: &str| v.get(key).is_none() || text(v, key);
    let pid = |v: &Value| {
        v["pid"]
            .as_u64()
            .is_some_and(|n| n > 0 && u32::try_from(n).is_ok())
    };
    let only = |v: &Value, allowed: &[&str]| {
        v.as_object()
            .is_some_and(|o| o.keys().all(|k| allowed.contains(&k.as_str())))
    };
    let frontmost = result.get("frontmost");
    if let Some(app) = frontmost {
        if !only(app, &["appName", "bundleId", "pid", "windowId"])
            || !text(app, "appName")
            || !optional_text(app, "bundleId")
            || !optional_text(app, "windowId")
            || !pid(app)
        {
            return Err(());
        }
    }
    let windows = result["windows"].as_array().ok_or(())?;
    let (image_width, image_height) = (
        display["width"].as_i64().ok_or(())?,
        display["height"].as_i64().ok_or(())?,
    );
    let mut ids = std::collections::HashSet::new();
    let mut focused = None;
    for window in windows {
        let allowed = [
            "windowId", "appName", "bundleId", "pid", "title", "x", "y", "width", "height",
            "focused",
        ];
        if !only(window, &allowed)
            || !text(window, "windowId")
            || !ids.insert(window["windowId"].as_str())
            || !text(window, "appName")
            || !optional_text(window, "bundleId")
            || !optional_text(window, "title")
            || !pid(window)
        {
            return Err(());
        }
        let (Some(x), Some(y), Some(width), Some(height)) = (
            window["x"].as_i64(),
            window["y"].as_i64(),
            window["width"].as_i64().filter(|n| *n > 0),
            window["height"].as_i64().filter(|n| *n > 0),
        ) else {
            return Err(());
        };
        if x >= image_width
            || y >= image_height
            || x.saturating_add(width) <= 0
            || y.saturating_add(height) <= 0
        {
            return Err(());
        }
        match window["focused"].as_bool() {
            Some(true) if focused.is_none() => focused = Some(window),
            Some(false) => {}
            _ => return Err(()),
        }
    }
    if let Some(window) = focused {
        let app = frontmost.ok_or(())?;
        if app.get("windowId") != Some(&window["windowId"]) || app["pid"] != window["pid"] {
            return Err(());
        }
    } else if frontmost
        .and_then(|app| app["windowId"].as_str())
        .is_some_and(|id| ids.contains(&Some(id)))
    {
        // A listed frontmost window must be the one marked focused.
        return Err(());
    }
    Ok(())
}

// Only stable public reason codes belong in model-visible diagnostics. Journal
// contents never authorize a new session, and unknown values stay private.
fn annotate_wake_reason(payload: &mut Value, reason: &str) {
    if ![
        "user_stop",
        "screen_locked",
        "os_permission_lost",
        "lease_expired",
        "executor_failed",
        "outcome_unknown",
        "unsupported_environment",
        "owner_changed",
        "agent_terminated",
        "disconnected",
        "primary_changed",
        "agent_end",
        "expired",
    ]
    .contains(&reason)
    {
        return;
    }
    payload["reason"] = reason.into();
    if reason != "user_stop" {
        let suffix = format!(" Reason: {reason}.");
        let message = payload["message"]
            .as_str()
            .unwrap_or("Desktop control is not active.");
        if !message.ends_with(&suffix) {
            payload["message"] = format!("{message}{suffix}").into();
        }
    }
}

#[cfg(test)]
mod outbox_wake_tests {
    use super::*;
    use intent_core::{AgentSession, AgentStatus, Workspace};
    use intent_store::Store;

    #[tokio::test]
    async fn desktop_flush_outbox_reports_empty_and_recover_wakes_on_notify() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("desktop-outbox.db"))
            .await
            .unwrap();
        let services = Services::new_isolated(store.clone());

        assert!(
            !services.desktop_flush_outbox().await,
            "empty outbox must report no work so desktop_recover backs off"
        );

        let ws = WorkspaceId("ws-desktop-wake".into());
        let agent = AgentId("agent-desktop-wake".into());
        let now = intent_core::now_iso();
        store
            .insert_workspace(&Workspace {
                id: ws.clone(),
                title: "Desktop Wake WS".into(),
                branch: "main".into(),
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        store
            .insert_agent_session(&AgentSession {
                id: agent.clone(),
                workspace_id: ws.clone(),
                name: "Desktop Wake Agent".into(),
                status: AgentStatus::Error,
                created_at: now.clone(),
                updated_at: now,
                ..AgentSession::default()
            })
            .await
            .unwrap();

        // Start recovery while empty: loop backs off to 30 s.
        services.desktop_recover().await.unwrap();

        // Insert an outbox entry and notify; the loop must flush it well
        // before the 30 s backed-off fallback timer expires.
        let outbox_key = "desktop.v1/outbox/request:req-wake-1";
        let outbox_val = json!({
            "workspaceId": ws.as_str(),
            "agentId": agent.as_str(),
            "delivered": false,
            "payload": {
                "type": "desktop_control",
                "requestId": "req-wake-1",
                "outcome": "denied",
                "state": { "status": "inactive" },
                "message": "Desktop control request was denied."
            }
        });
        store
            .set_setting(outbox_key, &outbox_val.to_string())
            .await
            .unwrap();
        assert_eq!(store.desktop_outbox().await.unwrap().len(), 1);
        services.desktop.outbox_wake.notify_one();

        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(2)),
            async {
                loop {
                    if store.desktop_outbox().await.unwrap().is_empty() {
                        break;
                    }
                    // timing-guard: wait for wake-triggered desktop outbox flush
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            },
        )
        .await
        .expect("outbox_wake must wake backed-off desktop_recover loop immediately");

        services.settings_tasks.close();
    }
}
