//! Workspace presence and the per-note viewer / caret channel (multiplayer
//! w5): who is online, where they are, and (per note) where their caret is.
//!
//! Everything here is **ephemeral**: one in-memory table keyed by
//! (principal, connection), fed by the transport's connection lifecycle
//! (`client.hello` → [`Services::presence_connect_op`], close / heartbeat
//! reap → [`Services::presence_disconnect_op`]) and the `presence.update` /
//! `note.presence.*` fast paths. Nothing is persisted and every event is
//! published transiently, so `event.query` never returns a presence row.
//!
//! - **Workspace presence** — `presence:changed { workspaceId, members }` is
//!   the roster of the workspace's currently-online members (a member is
//!   online while it has at least one hello'd connection), each with the
//!   focus items *in that workspace* aggregated over its connections and one
//!   `typing` entry per connection typing to an agent there — keyed by an
//!   opaque, daemon-minted per-connection *typing source* (random, never
//!   derived from the client id, host or device) so a receiver can suppress
//!   its own keystrokes and expire each source independently. Freshness is
//!   the entry's `pulse`: a per-connection counter bumped by every
//!   `presence.update` that names a typing agent (the client's throttled
//!   keystroke pulse) and left alone when another connection's update, a
//!   hello or a focus change merely re-projects the roster — a receiver
//!   restarts its expiry timer on a `(source, pulse)` it has not seen and
//!   never compares wall clocks; `since` is the episode start only. The
//!   connection learns its own handle from the `presence.update` reply.
//!   Human rosters also carry `discussionTyping` entries for the workspace
//!   discussion, sharing the same source with a separate pulse counter. Agent/daemon
//!   snapshots omit that human-only field.
//!   Emitted per workspace on every transition that can change the
//!   roster: a principal's first hello'd connection / last connection gone
//!   (to every member workspace), and a `presence.update` (to the workspaces
//!   it left and entered). `presence.snapshot` reads the same roster on
//!   demand for a client that attached its subscription after its hello.
//! - **Note presence** — a `note.presence.subscribe` holds a *lease* on a
//!   note for its connection; a principal is a viewer while any of its
//!   leases is live. `note:presence { kind: joined | updated | left }`
//!   deltas carry the viewer's profile and caret. Caret updates run through
//!   a per-(principal, note) [`CursorThrottle`]: at most one `updated` per
//!   [`CURSOR_MIN_INTERVAL`], always ending on the latest position.
//!
//! Membership: a `presence.update` focus target, a `note.presence` subscribe
//! and every caret update are Member+ (`require_member`, `NotFound` for a
//! non-member) — a lease outlives a membership removal, so the update gate
//! runs on every call and a deferred caret is re-gated when its flush fires;
//! the events are workspace-scoped so the collaborator fan-out gate narrows
//! them like any other row. Profiles (login / avatar) are read once per
//! principal from the store and cached while the principal is present; a
//! profile persisted later (the lazy `principal.me` identity refresh or a
//! `github.connect` on a fresh install) is pushed into the cache by
//! [`Services::presence_profile_changed`], which re-projects every roster
//! carrying it so the member is renamed without a reconnect; a first-sight
//! read racing that write re-reads the row instead of installing the stale
//! one.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use intent_core::events::{NOTE_PRESENCE, PRESENCE_CHANGED};
use intent_core::{
    current_caller, now_iso, AgentId, Caller, ClientId, Error, EventActor, NoteId, Principal,
    PrincipalId, Result, WorkspaceId,
};
use intent_store::NewEvent;
use serde_json::{json, Value};

use crate::{publish_event_transient, Services};

/// Floor between two `note:presence { kind: "updated" }` deliveries for one
/// (principal, note): ≤10 deliveries per second.
pub const CURSOR_MIN_INTERVAL: Duration = Duration::from_millis(100);

/// Whether someone is at a computer with Intent open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Desk {
    /// A window is visible and the computer is in use.
    InUse,
    /// A window is visible, but nobody has used the computer for a while.
    Idle,
    /// No window is visible.
    Away,
}

/// What a [`CursorThrottle::offer`] decided for the offered caret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offer {
    /// Publish the offered caret now.
    Publish,
    /// Hold it: the caller must schedule a [`CursorThrottle::flush`] after
    /// this delay (a trailing edge so the stream always ends on the latest
    /// position).
    Defer(Duration),
    /// A flush is already scheduled; the offered caret replaced the pending
    /// one (last writer wins) and rides that flush.
    Absorbed,
}

/// Leading-edge + trailing-edge coalescer for one caret stream. Pure (time is
/// injected) so it is unit-testable; the async driver lives in
/// [`Services::note_presence_update_op`].
#[derive(Debug, Default)]
pub struct CursorThrottle {
    last_publish: Option<Instant>,
    pending: Option<Value>,
    armed: bool,
}

impl CursorThrottle {
    /// Offer a new caret at `now`.
    pub fn offer(&mut self, cursor: Value, now: Instant) -> Offer {
        if self.armed {
            self.pending = Some(cursor);
            return Offer::Absorbed;
        }
        match self.last_publish {
            Some(last) if now.duration_since(last) < CURSOR_MIN_INTERVAL => {
                self.pending = Some(cursor);
                self.armed = true;
                Offer::Defer(CURSOR_MIN_INTERVAL.saturating_sub(now.duration_since(last)))
            }
            _ => {
                self.last_publish = Some(now);
                Offer::Publish
            }
        }
    }

    /// The trailing flush: the latest pending caret (marked published at
    /// `now`), or `None` when nothing was absorbed since the deferral.
    pub fn flush(&mut self, now: Instant) -> Option<Value> {
        self.armed = false;
        let pending = self.pending.take();
        if pending.is_some() {
            self.last_publish = Some(now);
        }
        pending
    }
}

/// The cached profile fields of a present principal (what
/// `workspace.members.list` already exposes).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Profile {
    login: Option<String>,
    display_name: Option<String>,
    avatar_url: Option<String>,
    identity: Option<intent_core::PrincipalIdentity>,
    host_role: Option<intent_core::HostRole>,
}

impl From<Principal> for Profile {
    fn from(p: Principal) -> Self {
        Self {
            identity: p.identity_key(),
            host_role: Some(if p.is_primary {
                intent_core::HostRole::Owner
            } else {
                intent_core::HostRole::Guest
            }),
            login: p.login,
            display_name: p.display_name,
            avatar_url: p.avatar_url,
        }
    }
}

/// One `presence.update` focus item: `{ workspaceId, agentId?, noteId? }`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Focus {
    workspace: String,
    agent: Option<String>,
    note: Option<String>,
}

impl Focus {
    fn to_json(&self) -> Value {
        let mut v = json!({ "workspaceId": self.workspace });
        if let Some(a) = &self.agent {
            v["agentId"] = json!(a);
        }
        if let Some(n) = &self.note {
            v["noteId"] = json!(n);
        }
        v
    }
}

/// The connection's typing target: `agent` (in `workspace`) since `since`
/// (ISO-8601 episode start, kept across repeated `presence.update`s naming
/// the same agent) at activity `pulse` (the connection's typing-pulse count
/// when this entry was last asserted — the receiver's freshness signal).
#[derive(Debug, Clone, PartialEq, Eq)]
struct Typing {
    agent: String,
    workspace: String,
    since: String,
    pulse: u64,
}

/// A connection typing in a workspace discussion; no draft text is retained.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DiscussionTyping {
    workspace: String,
    conversation: String,
    since: String,
    pulse: u64,
}

/// One live connection's presence row.
#[derive(Debug)]
struct Conn {
    principal: PrincipalId,
    /// `client.hello` completed: the connection counts towards "online".
    hello: bool,
    /// The connection's opaque typing source handle: a fresh random id per
    /// connection, unrelated to the client id, host or device.
    typing_source: String,
    /// Agent activity counter, unchanged by discussion typing.
    typing_pulses: u64,
    /// Discussion activity counter, never reset on clearing or workspace changes.
    discussion_typing_pulses: u64,
    focus: Vec<Focus>,
    /// The client reports nobody at the computer: no input for a while, or
    /// a locked screen. Never shown on the roster.
    idle: bool,
    typing: Option<Typing>,
    discussion_typing: Option<DiscussionTyping>,
    /// Note-presence leases held by this connection: lease id → note.
    leases: HashMap<String, (WorkspaceId, NoteId)>,
    /// The logical client this connection hello'd as, once bound.
    client: Option<ClientId>,
    /// Focus history for browser routing (intent-hq/intent#7855), as
    /// [`State::focus_clock`] ticks: when each workspace now in `focus`
    /// entered it, and when each workspace that left it last did.
    focus_since: HashMap<String, u64>,
    focus_left: HashMap<String, u64>,
}

/// Workspaces whose focus departure a connection remembers; the oldest
/// departure is forgotten first.
const FOCUS_HISTORY_LIMIT: usize = 64;

impl Conn {
    fn new(principal: PrincipalId) -> Self {
        Self {
            principal,
            hello: false,
            typing_source: format!("ts-{}", uuid::Uuid::new_v4().simple()),
            typing_pulses: 0,
            discussion_typing_pulses: 0,
            focus: Vec::new(),
            idle: false,
            typing: None,
            discussion_typing: None,
            leases: HashMap::new(),
            client: None,
            focus_since: HashMap::new(),
            focus_left: HashMap::new(),
        }
    }

    /// Replace the focus set at `tick`, keeping the routing history: every
    /// workspace in the new set is marked focused as of now (a repeated
    /// update is fresh activity in this client), one leaving it records now.
    fn set_focus(&mut self, focus: Vec<Focus>, tick: u64) {
        let now: HashSet<String> = focus.iter().map(|f| f.workspace.clone()).collect();
        self.focus_since.retain(|workspace, _| {
            let stays = now.contains(workspace);
            if !stays {
                self.focus_left.insert(workspace.clone(), tick);
            }
            stays
        });
        for workspace in now {
            self.focus_left.remove(&workspace);
            self.focus_since.insert(workspace, tick);
        }
        while self.focus_left.len() > FOCUS_HISTORY_LIMIT {
            let oldest = self
                .focus_left
                .iter()
                .min_by_key(|(_, tick)| **tick)
                .map(|(workspace, _)| workspace.clone());
            match oldest {
                Some(workspace) => self.focus_left.remove(&workspace),
                None => break,
            };
        }
        self.focus = focus;
    }

    /// This connection's routing rank for `workspace`: focusing it now
    /// outranks any past focus; within each, the later tick (latest update
    /// still naming it, or latest departure) wins.
    fn focus_rank(&self, workspace: &str) -> Option<(bool, u64)> {
        self.focus_since
            .get(workspace)
            .map(|tick| (true, *tick))
            .or_else(|| self.focus_left.get(workspace).map(|tick| (false, *tick)))
    }

    /// The workspaces this connection's focus / typing state touches.
    fn workspaces(&self) -> HashSet<String> {
        self.focus
            .iter()
            .map(|f| f.workspace.clone())
            .chain(self.typing.iter().map(|t| t.workspace.clone()))
            .chain(self.discussion_typing.iter().map(|t| t.workspace.clone()))
            .collect()
    }

    /// Whether the row carries nothing worth keeping once its last lease
    /// is gone (an anonymous, never-hello'd connection).
    fn is_empty(&self) -> bool {
        !self.hello
            && self.focus.is_empty()
            && self.typing.is_none()
            && self.discussion_typing.is_none()
            && self.leases.is_empty()
    }
}

/// One principal's viewer entry on a note.
#[derive(Debug)]
struct Viewer {
    /// Fences the coalescer's trailing-flush tasks: a task armed for one
    /// viewer never flushes its replacement (the principal left and rejoined
    /// before the old deadline), whose own timer runs on its own schedule.
    generation: u64,
    cursor: Option<Value>,
    throttle: CursorThrottle,
    /// `(connection id, lease id)` pairs keeping the principal on the note.
    leases: HashSet<(String, String)>,
}

impl Default for Viewer {
    fn default() -> Self {
        static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);
        Self {
            generation: NEXT_GENERATION.fetch_add(1, Ordering::Relaxed),
            cursor: None,
            throttle: CursorThrottle::default(),
            leases: HashSet::new(),
        }
    }
}

#[derive(Debug, Default)]
struct State {
    focus_generation: u64,
    /// Monotonic tick of `presence.update` focus changes; orders the focus
    /// history browser routing reads.
    focus_clock: u64,
    conns: HashMap<String, Conn>,
    profiles: HashMap<PrincipalId, Profile>,
    /// Bumped by every [`Services::presence_profile_changed`], cached entry
    /// or not: a first-sight read that started before the bump is stale
    /// and must not be installed (see [`Services::ensure_profile`]).
    profile_epoch: u64,
    viewers: HashMap<(WorkspaceId, NoteId), HashMap<PrincipalId, Viewer>>,
}

impl State {
    fn is_online(&self, principal: &PrincipalId) -> bool {
        self.conns
            .values()
            .any(|c| c.hello && &c.principal == principal)
    }

    fn profile(&self, principal: &PrincipalId) -> Profile {
        self.profiles.get(principal).cloned().unwrap_or_default()
    }

    /// Drop the cached profile once the principal is present nowhere.
    fn gc_profile(&mut self, principal: &PrincipalId) {
        let present = self.conns.values().any(|c| &c.principal == principal)
            || self
                .viewers
                .values()
                .any(|viewers| viewers.contains_key(principal));
        if !present {
            self.profiles.remove(principal);
        }
    }

    /// The `presence:changed` roster of `workspace_id`: its online members
    /// (`members` is the store's membership list) with their focus items in
    /// this workspace aggregated over connections and one typing entry
    /// `{ source, agentId, since, pulse }` per typing connection (never
    /// merged: two clients of one person stay two sources).
    fn roster(
        &self,
        workspace_id: &str,
        members: &[intent_store::EffectiveWorkspaceMember],
        include_discussion_typing: bool,
    ) -> Vec<Value> {
        members
            .iter()
            .filter(|m| self.is_online(&m.principal.id))
            .map(|m| {
                let p = &m.principal.id;
                let mut focus: Vec<Focus> = Vec::new();
                let mut typing: Vec<(&str, &Typing)> = Vec::new();
                let mut discussion_typing: Vec<(&str, &DiscussionTyping)> = Vec::new();
                for c in self.conns.values().filter(|c| &c.principal == p) {
                    for f in c.focus.iter().filter(|f| f.workspace == workspace_id) {
                        if !focus.contains(f) {
                            focus.push(f.clone());
                        }
                    }
                    if let Some(t) = c.typing.as_ref().filter(|t| t.workspace == workspace_id) {
                        typing.push((c.typing_source.as_str(), t));
                    }
                    if include_discussion_typing {
                        if let Some(t) = c
                            .discussion_typing
                            .as_ref()
                            .filter(|t| t.workspace == workspace_id)
                        {
                            discussion_typing.push((c.typing_source.as_str(), t));
                        }
                    }
                }
                typing.sort_by(|a, b| a.0.cmp(b.0));
                let typing: Vec<Value> = typing
                    .into_iter()
                    .map(|(source, t)| {
                        json!({
                            "source": source,
                            "agentId": t.agent,
                            "since": t.since,
                            "pulse": t.pulse,
                        })
                    })
                    .collect();
                let profile = Profile::from(m.principal.clone());
                let mut row = json!({
                    "principalId": p,
                    "login": profile.login,
                    "displayName": profile.display_name,
                    "avatarUrl": profile.avatar_url,
                    "hostRole": m.host_role,
                    "focus": focus.iter().map(Focus::to_json).collect::<Vec<_>>(),
                    "typing": typing,
                });
                if include_discussion_typing {
                    discussion_typing.sort_by(|a, b| a.0.cmp(b.0));
                    row["discussionTyping"] = json!(discussion_typing
                        .into_iter()
                        .map(|(source, t)| {
                            json!({"source":source,"since":t.since,"pulse":t.pulse,"conversationId":t.conversation})
                        })
                        .collect::<Vec<_>>());
                }
                if let Some(identity) = &profile.identity {
                    row["identity"] = json!(identity);
                }
                row
            })
            .collect()
    }

    /// Release lease `(conn, lease)` of `principal` on a note; `true` when it
    /// was the principal's last lease there (the viewer left).
    fn release_lease(
        &mut self,
        key: &(WorkspaceId, NoteId),
        principal: &PrincipalId,
        conn: &str,
        lease: &str,
    ) -> bool {
        let Some(viewers) = self.viewers.get_mut(key) else {
            return false;
        };
        let Some(viewer) = viewers.get_mut(principal) else {
            return false;
        };
        viewer.leases.remove(&(conn.to_string(), lease.to_string()));
        if !viewer.leases.is_empty() {
            return false;
        }
        viewers.remove(principal);
        if viewers.is_empty() {
            self.viewers.remove(key);
        }
        true
    }
}

/// The daemon-wide presence table. Shared by every `Services` clone and by
/// the trailing-flush tasks the caret coalescer spawns.
#[derive(Debug, Default)]
pub struct PresenceRegistry {
    state: Mutex<State>,
    /// Test seam: parks the next profile/role read between its store
    /// fetch and its cache install so a test can interleave an identity
    /// change deterministically. Consumed by the first read that hits it.
    #[cfg(test)]
    pub(crate) focus_fetch_pause: Mutex<Option<std::sync::Arc<intentd_test_support::PausePoint>>>,
    #[cfg(test)]
    pub(crate) profile_fetch_pause: Mutex<Option<std::sync::Arc<intentd_test_support::PausePoint>>>,
}

impl PresenceRegistry {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The wire principal of the current request. Presence is a client-connection
/// concern: agent / daemon callers and unbound requests are refused.
fn wire_principal(what: &str) -> Result<PrincipalId> {
    match current_caller() {
        Some(Caller::Wire { principal_id, .. }) => Ok(principal_id),
        Some(_) => Err(Error::Forbidden(format!(
            "{what} is only available to client connections"
        ))),
        None => Err(Error::Forbidden(format!("{what}: no caller is bound"))),
    }
}

fn presence_changed_event(workspace_id: &str, members: &[Value]) -> NewEvent {
    NewEvent {
        workspace_id: WorkspaceId::from(workspace_id),
        timestamp: now_iso(),
        event_type: PRESENCE_CHANGED.to_string(),
        actor: EventActor::default(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({ "workspaceId": workspace_id, "members": members }),
    }
}

fn viewer_row(principal: &PrincipalId, profile: &Profile, cursor: Option<&Value>) -> Value {
    let mut row = json!({
        "principalId": principal,
        "login": profile.login,
        "displayName": profile.display_name,
        "avatarUrl": profile.avatar_url,
        "hostRole": profile.host_role.unwrap_or(intent_core::HostRole::Guest),
        "cursor": cursor,
    });
    if let Some(identity) = &profile.identity {
        row["identity"] = json!(identity);
    }
    row
}

fn note_presence_event(
    key: &(WorkspaceId, NoteId),
    principal: &PrincipalId,
    profile: &Profile,
    kind: &str,
    cursor: Option<&Value>,
) -> NewEvent {
    let (workspace_id, note_id) = key;
    let mut data = viewer_row(principal, profile, cursor);
    data["workspaceId"] = json!(workspace_id);
    data["noteId"] = json!(note_id);
    data["kind"] = json!(kind);
    NewEvent {
        workspace_id: workspace_id.clone(),
        timestamp: now_iso(),
        event_type: NOTE_PRESENCE.to_string(),
        actor: EventActor::default(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    }
}

/// Parse `presence.update` params: `focus` (required array of
/// `{ workspaceId, agentId?, noteId? }`) and `typing` (optional
/// `{ agentId }` or `null`).
fn parse_update(params: &Value) -> Result<(Vec<Focus>, Option<String>)> {
    let invalid = |m: &str| Error::InvalidParams(format!("presence.update: {m}"));
    let obj = params
        .as_object()
        .ok_or_else(|| invalid("params must be an object"))?;
    let focus = obj
        .get("focus")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("focus must be an array"))?;
    let non_empty_str = |v: Option<&Value>, what: &str| -> Result<Option<String>> {
        match v {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) if !s.is_empty() => Ok(Some(s.clone())),
            Some(_) => Err(invalid(&format!("{what} must be a non-empty string"))),
        }
    };
    let mut items = Vec::with_capacity(focus.len());
    for item in focus {
        let item = item
            .as_object()
            .ok_or_else(|| invalid("focus items must be objects"))?;
        let workspace_id = non_empty_str(item.get("workspaceId"), "focus[].workspaceId")?
            .ok_or_else(|| invalid("focus[].workspaceId is required"))?;
        let parsed = Focus {
            workspace: workspace_id,
            agent: non_empty_str(item.get("agentId"), "focus[].agentId")?,
            note: non_empty_str(item.get("noteId"), "focus[].noteId")?,
        };
        if !items.contains(&parsed) {
            items.push(parsed);
        }
    }
    let typing = match obj.get("typing") {
        None | Some(Value::Null) => None,
        Some(Value::Object(t)) => Some(
            non_empty_str(t.get("agentId"), "typing.agentId")?
                .ok_or_else(|| invalid("typing.agentId is required"))?,
        ),
        Some(_) => return Err(invalid("typing must be an object or null")),
    };
    Ok((items, typing))
}

/// Discussion typing replaces the connection's prior target on every update.
fn parse_discussion_typing(params: &Value) -> Result<Option<(String, String)>> {
    let Some(target) = params.get("discussionTyping").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let workspace = target
        .get("workspaceId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::InvalidParams("discussionTyping.workspaceId must be a non-empty string".into())
        })?;
    let conversation = match target.get("conversationId") {
        None => "default",
        Some(value) => value.as_str().filter(|s| !s.is_empty()).ok_or_else(|| {
            Error::InvalidParams(
                "discussionTyping.conversationId must be a non-empty string".into(),
            )
        })?,
    };
    Ok(Some((workspace.into(), conversation.into())))
}

/// Parse a `note.presence.update` caret: `{ rev, anchor, head }`, each a
/// non-negative integer.
fn parse_cursor(params: &Value) -> Result<Value> {
    let field = |name: &str| -> Result<u64> {
        params.get(name).and_then(Value::as_u64).ok_or_else(|| {
            Error::InvalidParams(format!(
                "note.presence.update: {name} must be a non-negative integer"
            ))
        })
    };
    Ok(json!({ "rev": field("rev")?, "anchor": field("anchor")?, "head": field("head")? }))
}

impl Services {
    fn publish_presence(&self, event: &NewEvent) {
        publish_event_transient(self.event_bus.as_ref(), event);
    }

    /// Cache `principal`'s profile on first sight (one store read per present
    /// principal). The read is not atomic with the install, so an identity
    /// persisted in between ([`Self::presence_profile_changed`] finding
    /// nothing cached yet) would otherwise be overwritten by the stale row
    /// and stick until the principal leaves: the miss records the profile
    /// epoch and the install is retried from a fresh read whenever the
    /// epoch moved while the row was in flight.
    async fn ensure_profile(&self, principal: &PrincipalId) -> Result<()> {
        loop {
            let (cached, epoch) = {
                let state = self.presence.lock();
                (state.profiles.get(principal).cloned(), state.profile_epoch)
            };
            let mut profile = match cached {
                Some(profile) => profile,
                None => Profile::from(self.store.get_principal(principal).await?),
            };
            profile.host_role = Some(self.store.get_host_role(principal).await?);
            #[cfg(test)]
            {
                let pause = self.presence.profile_fetch_pause.lock().unwrap().take();
                if let Some(pause) = pause {
                    pause.pause().await;
                }
            }
            let mut state = self.presence.lock();
            if state.profile_epoch == epoch {
                state.profiles.insert(principal.clone(), profile);
                return Ok(());
            }
        }
    }

    /// Refresh `principal`'s cached profile after its row was persisted with
    /// new profile fields. Every call moves the profile epoch so a
    /// first-sight read in flight re-reads the row ([`Self::ensure_profile`]).
    /// A principal presence has never seen (nothing cached) and an unchanged
    /// profile emit nothing; otherwise every roster carrying the stale
    /// fields is re-projected: `note:presence { kind: "updated" }` (the
    /// current caret) for each note the principal views and
    /// `presence:changed` to each workspace it is online in.
    pub(crate) async fn presence_profile_changed(&self, principal: &Principal) {
        let mut profile = Profile::from(principal.clone());
        let Ok(role) = self.store.get_host_role(&principal.id).await else {
            return;
        };
        profile.host_role = Some(role);
        if let Some(devices) = &self.reverse_dispatch {
            devices.client_profile_changed(&principal.id);
        }
        let (online, updated) = {
            let mut state = self.presence.lock();
            state.profile_epoch += 1;
            match state.profiles.get_mut(&principal.id) {
                None => return,
                Some(cached) if *cached == profile => return,
                Some(cached) => *cached = profile.clone(),
            }
            let mut viewed: Vec<(&(WorkspaceId, NoteId), &Viewer)> = state
                .viewers
                .iter()
                .filter_map(|(key, viewers)| viewers.get(&principal.id).map(|v| (key, v)))
                .collect();
            viewed.sort_by(|a, b| {
                (a.0 .0.as_str(), a.0 .1.as_str()).cmp(&(b.0 .0.as_str(), b.0 .1.as_str()))
            });
            let updated: Vec<NewEvent> = viewed
                .into_iter()
                .map(|(key, viewer)| {
                    note_presence_event(
                        key,
                        &principal.id,
                        &profile,
                        "updated",
                        viewer.cursor.as_ref(),
                    )
                })
                .collect();
            (state.is_online(&principal.id), updated)
        };
        for event in &updated {
            self.publish_presence(event);
        }
        if online {
            self.emit_presence_for_memberships(&principal.id).await;
        }
    }

    pub(crate) async fn presence_host_member_removed(
        &self,
        principal: &PrincipalId,
        workspaces: &[WorkspaceId],
    ) {
        let connections: Vec<_> = {
            let mut state = self.presence.lock();
            state.profile_epoch += 1;
            state
                .conns
                .iter()
                .filter(|(_, c)| &c.principal == principal)
                .map(|(id, _)| id.clone())
                .collect()
        };
        for connection in connections {
            self.presence_disconnect_op(connection).await;
        }
        for workspace in workspaces {
            self.emit_presence_changed(workspace.as_str()).await;
        }
    }

    /// Publish `presence:changed` for `workspace_id` from the current table
    /// (one membership read).
    async fn emit_presence_changed(&self, workspace_id: &str) {
        let members = match self
            .store
            .list_effective_workspace_members(&WorkspaceId::from(workspace_id))
            .await
        {
            Ok(members) => members,
            Err(e) => {
                tracing::warn!(workspace_id, error = %e, "presence: membership read failed");
                return;
            }
        };
        let roster = self.presence.lock().roster(workspace_id, &members, true);
        self.publish_presence(&presence_changed_event(workspace_id, &roster));
    }

    /// Publish `presence:changed` to every workspace `principal` belongs to
    /// after an online/offline transition or an effective membership addition.
    pub(super) async fn emit_presence_for_memberships(&self, principal: &PrincipalId) {
        let memberships = match self
            .store
            .effective_principal_workspace_ids(principal)
            .await
        {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(%principal, error = %e, "presence: memberships read failed");
                return;
            }
        };
        for m in memberships {
            self.emit_presence_changed(m.as_str()).await;
        }
    }

    /// See [`intent_core::WorkspaceApi::presence_connect`].
    pub(crate) async fn presence_connect_op(&self, connection_id: String) -> Result<()> {
        let principal = wire_principal("presence")?;
        self.ensure_profile(&principal).await?;
        let newly_online = {
            let mut state = self.presence.lock();
            let was_online = state.is_online(&principal);
            let conn = state
                .conns
                .entry(connection_id)
                .or_insert_with(|| Conn::new(principal.clone()));
            conn.hello = true;
            !was_online
        };
        if newly_online {
            self.emit_presence_for_memberships(&principal).await;
        }
        Ok(())
    }

    /// See [`intent_core::WorkspaceApi::presence_update`].
    pub(crate) async fn presence_update_op(
        &self,
        connection_id: String,
        params: Value,
    ) -> Result<Value> {
        let principal = wire_principal("presence.update")?;
        let (focus, typing) = parse_update(&params)?;
        let discussion_typing = parse_discussion_typing(&params)?;
        let idle = match params.get("idle") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(idle)) => *idle,
            Some(_) => {
                return Err(Error::InvalidParams(
                    "presence.update: idle must be a boolean".into(),
                ))
            }
        };
        let hello = self
            .presence
            .lock()
            .conns
            .get(&connection_id)
            .is_some_and(|c| c.hello && c.principal == principal);
        if !hello {
            return Err(Error::InvalidParams(
                "presence.update requires a completed client.hello on this connection".to_string(),
            ));
        }
        let mut targets: HashSet<String> = focus.iter().map(|f| f.workspace.clone()).collect();
        let typing = match typing {
            Some(agent_id) => {
                let workspace_id = self
                    .agent_workspace(&AgentId::from(agent_id.as_str()))
                    .await?;
                targets.insert(workspace_id.as_str().to_string());
                Some((agent_id, workspace_id.as_str().to_string()))
            }
            None => None,
        };
        if let Some((workspace, _)) = &discussion_typing {
            targets.insert(workspace.clone());
        }
        for workspace_id in &targets {
            self.require_member(&WorkspaceId::from(workspace_id.as_str()))
                .await?;
        }
        if let Some((workspace, conversation)) = &discussion_typing {
            self.discussion_access(&WorkspaceId::from(workspace.as_str()), conversation)
                .await?;
        }
        let (affected, typing_source): (HashSet<String>, String) = {
            let mut state = self.presence.lock();
            state.focus_generation = state.focus_generation.wrapping_add(1);
            state.focus_clock += 1;
            let tick = state.focus_clock;
            let Some(conn) = state.conns.get_mut(&connection_id) else {
                return Err(Error::InvalidParams(
                    "presence.update: the connection is no longer registered".to_string(),
                ));
            };
            let before = conn.workspaces();
            conn.set_focus(focus, tick);
            conn.idle = idle;
            conn.typing = typing.map(|(agent, workspace)| {
                // Every update naming a typing agent is a keystroke pulse:
                // it bumps this connection's `pulse` (the receiver's
                // freshness signal) while the same target keeps its
                // episode-start `since`.
                conn.typing_pulses += 1;
                let since = match &conn.typing {
                    Some(t) if t.agent == agent => t.since.clone(),
                    _ => now_iso(),
                };
                Typing {
                    agent,
                    workspace,
                    since,
                    pulse: conn.typing_pulses,
                }
            });
            conn.discussion_typing = discussion_typing.map(|(workspace, conversation)| {
                conn.discussion_typing_pulses += 1;
                let since = match &conn.discussion_typing {
                    Some(t) if t.workspace == workspace && t.conversation == conversation => {
                        t.since.clone()
                    }
                    _ => now_iso(),
                };
                DiscussionTyping {
                    workspace,
                    conversation,
                    since,
                    pulse: conn.discussion_typing_pulses,
                }
            });
            (
                before.union(&conn.workspaces()).cloned().collect(),
                conn.typing_source.clone(),
            )
        };
        for workspace_id in affected {
            self.emit_presence_changed(&workspace_id).await;
        }
        Ok(json!({ "ok": true, "typingSource": typing_source }))
    }

    /// Whether any of `principals` is at a computer with Intent open. Only
    /// desktop and web clients send `presence.update`; they clear focus
    /// while hidden and set `idle` once nobody is using the computer.
    pub(crate) fn presence_desk(&self, principals: &HashSet<PrincipalId>) -> Desk {
        let state = self.presence.lock();
        let visible = state
            .conns
            .values()
            .filter(|c| c.hello && !c.focus.is_empty() && principals.contains(&c.principal));
        let mut desk = Desk::Away;
        for conn in visible {
            if !conn.idle {
                return Desk::InUse;
            }
            desk = Desk::Idle;
        }
        desk
    }

    /// See [`intent_core::WorkspaceApi::presence_bind_client`].
    pub(crate) fn presence_bind_client_op(&self, connection_id: &str, client_id: ClientId) {
        if let Some(conn) = self.presence.lock().conns.get_mut(connection_id) {
            conn.client = Some(client_id);
        }
    }

    /// The clients whose hello'd connections most recently focused
    /// `workspace_id`, best first (REV-2 rule 5, intent-hq/intent#7855):
    /// clients focusing it now (latest update naming it first), then clients
    /// whose focus left it (latest departure first). Each client appears
    /// once, at its best connection's rank; unbound connections are skipped.
    pub(crate) fn presence_recent_focus_clients(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Vec<ClientId> {
        let state = self.presence.lock();
        let mut best: HashMap<&ClientId, (bool, u64)> = HashMap::new();
        for conn in state.conns.values().filter(|conn| conn.hello) {
            let (Some(client), Some(rank)) =
                (conn.client.as_ref(), conn.focus_rank(workspace_id.as_str()))
            else {
                continue;
            };
            let entry = best.entry(client).or_insert(rank);
            *entry = (*entry).max(rank);
        }
        let mut ranked: Vec<(&ClientId, (bool, u64))> = best.into_iter().collect();
        ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.as_str().cmp(b.0.as_str())));
        ranked
            .into_iter()
            .map(|(client, _)| client.clone())
            .collect()
    }

    /// Test seam for the shared routing fixture: make `clients` (best first)
    /// the workspace's focus history through hello'd, bound synthetic
    /// connections whose focus entered and then left the workspace.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn presence_record_focus_for_test(&self, workspace_id: &WorkspaceId, clients: &[ClientId]) {
        let mut state = self.presence.lock();
        for client in clients.iter().rev() {
            state.focus_clock += 1;
            let entered = state.focus_clock;
            state.focus_clock += 1;
            let left = state.focus_clock;
            let mut conn = Conn::new(PrincipalId::new());
            conn.hello = true;
            conn.client = Some(client.clone());
            let focus = Focus {
                workspace: workspace_id.as_str().to_string(),
                agent: None,
                note: None,
            };
            conn.set_focus(vec![focus], entered);
            conn.set_focus(Vec::new(), left);
            state.conns.insert(
                format!(
                    "focus-fixture-{}-{}",
                    workspace_id.as_str(),
                    client.as_str()
                ),
                conn,
            );
        }
    }

    /// The store checks caller, person, every destination and resource in one
    /// statement. Focus changes during that await invalidate the collected set.
    pub(crate) async fn presence_focus_snapshot_op(
        &self,
        workspace_id: WorkspaceId,
        principal_id: PrincipalId,
    ) -> Result<Value> {
        let viewer = wire_principal("presence.focus.subscribe")?;
        for _ in 0..4 {
            let (generation, candidates) = {
                let state = self.presence.lock();
                let candidates: Vec<Value> = state
                    .conns
                    .values()
                    .filter(|conn| conn.hello && conn.principal == principal_id)
                    .flat_map(|conn| conn.focus.iter().map(Focus::to_json))
                    .collect();
                (state.focus_generation, candidates)
            };
            let target = self
                .store
                .authorized_presence_focus(&workspace_id, &viewer, &principal_id, &candidates)
                .await?;
            #[cfg(test)]
            {
                let pause = self.presence.focus_fetch_pause.lock().unwrap().take();
                if let Some(pause) = pause {
                    pause.pause().await;
                }
            }
            if self.presence.lock().focus_generation != generation {
                continue;
            }
            return Ok(
                json!({"workspaceId":workspace_id,"principalId":principal_id,"target":target}),
            );
        }
        // Sustained focus churn is neutral rather than an unbounded read. The
        // queued invalidation will retry the channel once the writer catches up.
        Ok(json!({"workspaceId":workspace_id,"principalId":principal_id,"target":null}))
    }

    /// See [`intent_core::WorkspaceApi::presence_snapshot`].
    pub(crate) async fn presence_snapshot_op(&self, workspace_id: WorkspaceId) -> Result<Value> {
        self.require_member(&workspace_id).await?;
        self.store.get_workspace(&workspace_id).await?;
        let members = self
            .store
            .list_effective_workspace_members(&workspace_id)
            .await?;
        let human = matches!(current_caller(), Some(Caller::Wire { .. }));
        let roster = self
            .presence
            .lock()
            .roster(workspace_id.as_str(), &members, human);
        let mut data = json!({ "workspaceId": workspace_id.as_str(), "members": roster });
        self.project_discussion_typing(&workspace_id, &mut data)
            .await?;
        Ok(data)
    }

    /// See [`intent_core::WorkspaceApi::presence_disconnect`].
    pub(crate) async fn presence_disconnect_op(&self, connection_id: String) {
        let (conn, left, went_offline) = {
            let mut state = self.presence.lock();
            state.focus_generation = state.focus_generation.wrapping_add(1);
            let Some(conn) = state.conns.remove(&connection_id) else {
                return;
            };
            let mut left = Vec::new();
            for (lease, key) in &conn.leases {
                if state.release_lease(key, &conn.principal, &connection_id, lease) {
                    let profile = state.profile(&conn.principal);
                    left.push(note_presence_event(
                        key,
                        &conn.principal,
                        &profile,
                        "left",
                        None,
                    ));
                }
            }
            let went_offline = conn.hello && !state.is_online(&conn.principal);
            state.gc_profile(&conn.principal);
            (conn, left, went_offline)
        };
        for event in &left {
            self.publish_presence(event);
        }
        if went_offline {
            self.emit_presence_for_memberships(&conn.principal).await;
        } else {
            for workspace_id in conn.workspaces() {
                self.emit_presence_changed(&workspace_id).await;
            }
        }
    }

    /// See [`intent_core::WorkspaceApi::note_presence_join`].
    pub(crate) async fn note_presence_join_op(
        &self,
        connection_id: String,
        lease_id: String,
        workspace_id: WorkspaceId,
        note_id: NoteId,
    ) -> Result<Value> {
        let principal = wire_principal("note.presence.subscribe")?;
        self.require_member(&workspace_id).await?;
        self.ensure_profile(&principal).await?;
        let profiles: HashMap<PrincipalId, Profile> = self
            .store
            .list_effective_workspace_members(&workspace_id)
            .await?
            .into_iter()
            .map(|m| {
                let id = m.principal.id.clone();
                let mut profile = Profile::from(m.principal);
                profile.host_role = Some(m.host_role);
                (id, profile)
            })
            .collect();
        let key = (workspace_id, note_id);
        let (snapshot, joined) = {
            let mut guard = self.presence.lock();
            let state = &mut *guard;
            let conn = state
                .conns
                .entry(connection_id.clone())
                .or_insert_with(|| Conn::new(principal.clone()));
            conn.leases.insert(lease_id.clone(), key.clone());
            let viewers = state.viewers.entry(key.clone()).or_default();
            let joined = !viewers.contains_key(&principal);
            viewers
                .entry(principal.clone())
                .or_default()
                .leases
                .insert((connection_id, lease_id));
            let mut present: Vec<(&PrincipalId, &Viewer)> = viewers.iter().collect();
            present.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
            let rows: Vec<Value> = present
                .into_iter()
                .filter_map(|(p, v)| {
                    profiles
                        .get(p)
                        .map(|profile| viewer_row(p, profile, v.cursor.as_ref()))
                })
                .collect();
            let joined = joined.then(|| {
                note_presence_event(&key, &principal, &state.profile(&principal), "joined", None)
            });
            (rows, joined)
        };
        if let Some(event) = &joined {
            self.publish_presence(event);
        }
        Ok(json!({ "viewers": snapshot }))
    }

    /// See [`intent_core::WorkspaceApi::note_presence_leave`].
    pub(crate) fn note_presence_leave_op(&self, connection_id: &str, lease_id: &str) {
        let left = {
            let mut state = self.presence.lock();
            let Some(conn) = state.conns.get_mut(connection_id) else {
                return;
            };
            let Some(key) = conn.leases.remove(lease_id) else {
                return;
            };
            let principal = conn.principal.clone();
            if conn.is_empty() {
                state.conns.remove(connection_id);
            }
            let left = state
                .release_lease(&key, &principal, connection_id, lease_id)
                .then(|| {
                    note_presence_event(&key, &principal, &state.profile(&principal), "left", None)
                });
            state.gc_profile(&principal);
            left
        };
        if let Some(event) = &left {
            self.publish_presence(event);
        }
    }

    /// See [`intent_core::WorkspaceApi::note_presence_update`].
    pub(crate) async fn note_presence_update_op(
        &self,
        connection_id: &str,
        workspace_id: WorkspaceId,
        note_id: NoteId,
        cursor: &Value,
    ) -> Result<Value> {
        let principal = wire_principal("note.presence.update")?;
        self.require_member(&workspace_id).await?;
        self.ensure_profile(&principal).await?;
        let cursor = parse_cursor(cursor)?;
        let key = (workspace_id, note_id);
        let publish = {
            let mut state = self.presence.lock();
            let subscribed = state
                .conns
                .get(connection_id)
                .is_some_and(|c| c.principal == principal && c.leases.values().any(|k| *k == key));
            if !subscribed {
                return Err(Error::InvalidParams(
                    "note.presence.update: not subscribed to this note (note.presence.subscribe first)"
                        .to_string(),
                ));
            }
            let profile = state.profile(&principal);
            let Some(viewer) = state
                .viewers
                .get_mut(&key)
                .and_then(|v| v.get_mut(&principal))
            else {
                return Err(Error::InvalidParams(
                    "note.presence.update: not subscribed to this note (note.presence.subscribe first)"
                        .to_string(),
                ));
            };
            viewer.cursor = Some(cursor.clone());
            match viewer.throttle.offer(cursor.clone(), Instant::now()) {
                Offer::Publish => Some(note_presence_event(
                    &key,
                    &principal,
                    &profile,
                    "updated",
                    Some(&cursor),
                )),
                Offer::Defer(delay) => {
                    spawn_trailing_flush(
                        self.clone(),
                        current_caller(),
                        key,
                        principal,
                        viewer.generation,
                        delay,
                    );
                    None
                }
                Offer::Absorbed => None,
            }
        };
        if let Some(event) = &publish {
            self.publish_presence(event);
        }
        Ok(json!({ "ok": true }))
    }
}

/// The coalescer's trailing edge: after `delay`, publish the latest caret
/// absorbed for `(principal, note)` — if the viewer of `generation` is still
/// there and `caller` (the request that armed the flush) is still a member:
/// a removal that lands inside the window drops the pending caret instead of
/// letting it out after the gate closed.
fn spawn_trailing_flush(
    services: Services,
    caller: Option<Caller>,
    key: (WorkspaceId, NoteId),
    principal: PrincipalId,
    generation: u64,
    delay: Duration,
) {
    intent_core::spawn_daemon(async move {
        tokio::time::sleep(delay).await;
        let member = match caller {
            Some(caller) => intent_core::with_caller(caller, services.require_member(&key.0))
                .await
                .is_ok(),
            None => false,
        };
        let event = {
            let mut state = services.presence.lock();
            let profile = state.profile(&principal);
            state
                .viewers
                .get_mut(&key)
                .and_then(|v| v.get_mut(&principal))
                .filter(|viewer| viewer.generation == generation)
                .and_then(|viewer| viewer.throttle.flush(Instant::now()))
                .filter(|_| member)
                .map(|cursor| {
                    note_presence_event(&key, &principal, &profile, "updated", Some(&cursor))
                })
        };
        if let Some(event) = &event {
            publish_event_transient(services.event_bus.as_ref(), event);
        }
    });
}

#[cfg(test)]
mod tests;
