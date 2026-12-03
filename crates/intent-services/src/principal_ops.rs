//! `principal.*` service logic and caller resolution (multiplayer w1).
//!
//! Every request reaches the service layer with a [`Caller`] bound by its
//! entry point (`intent_core::caller`). This module turns that binding into
//! a principal: a wire caller IS its principal; agents and hook runs act
//! for the daemon and resolve to the primary principal. An absent caller is
//! forbidden — never the primary user.
//!
//! The forge identity of the primary principal is attached lazily and off
//! the read path (stale-while-revalidate): a `principal.me` read for the
//! primary user (or a `workspace.members.list` / `principal.list` by the
//! primary user, or daemon startup, while the row has no login yet) serves
//! the cached `principal` row and, at most once per
//! [`IDENTITY_REFRESH_INTERVAL`] per process, spawns a bounded background
//! refresh from the forge the `identity.provider` setting selects (github
//! `GET /user` or gitlab `GET /api/v4/user`; see
//! [`Services::resolve_identity_forge`]) when that forge's auth is
//! configured. An offline daemon keeps serving the cache, and a roster that
//! predates the forge connection does not stay nameless until the next
//! `principal.me` (intent-hq/intent#5534).

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use intent_core::{
    current_caller, is_human_authored_metadata, lift_from_principal_id, now_iso, Caller, Error,
    InviteErrorKind, Principal, PrincipalId, PrincipalIdentity, Result, Workspace, WorkspaceId,
    FROM_PRINCIPAL_ID_KEY,
};
use intent_sourcecontrol::gitlab_auth::{GitlabHost, GitlabUser};
use intent_sourcecontrol::UserIdentity;
use intent_store::{IdentityWriteCheck, Store};
use serde_json::{json, Value};
use tokio::sync::OnceCell;
use tokio::time::Instant;

use crate::{source_control_auth_ops, Services};

/// Minimum spacing between two forge profile refreshes of the primary
/// principal within one daemon process.
const IDENTITY_REFRESH_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// Bound on the network round trip; an offline daemon serves the cache.
const IDENTITY_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);

/// A forge account as an identity refresh resolves it: the provider-neutral
/// triple (`None` when the forge reported no stable account id — an
/// unverifiable account) plus the cached profile fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ForgeUser {
    pub(crate) identity: Option<PrincipalIdentity>,
    pub(crate) login: String,
    pub(crate) display_name: Option<String>,
    pub(crate) avatar_url: Option<String>,
}

impl ForgeUser {
    /// A github.com account (`GET /user` / `GET /users/{login}`).
    pub(crate) fn github(user: &UserIdentity) -> Self {
        Self {
            identity: user
                .id
                .and_then(|id| i64::try_from(id).ok())
                .map(PrincipalIdentity::github),
            login: user.login.clone(),
            display_name: user.name.clone(),
            avatar_url: user.avatar_url.clone(),
        }
    }

    /// An account on the GitLab instance `host` (`GET /api/v4/user`,
    /// `GET /api/v4/users?username=`).
    pub(crate) fn gitlab(host: &str, user: &GitlabUser) -> Self {
        Self {
            identity: Some(PrincipalIdentity {
                provider: source_control_auth_ops::Provider::Gitlab
                    .as_wire()
                    .to_string(),
                host: host.to_string(),
                external_user_id: user.id.to_string(),
            }),
            login: user.username.clone(),
            display_name: user.name.clone(),
            avatar_url: user.avatar_url.clone(),
        }
    }

    /// Any account on the forge `provider` / `host` with the stable id
    /// `external_user_id` and the profile fields given.
    pub(crate) fn on(
        provider: &str,
        host: &str,
        external_user_id: &str,
        login: &str,
        avatar_url: Option<String>,
    ) -> Self {
        Self {
            identity: Some(PrincipalIdentity {
                provider: provider.to_string(),
                host: host.to_string(),
                external_user_id: external_user_id.to_string(),
            }),
            login: login.to_string(),
            display_name: None,
            avatar_url,
        }
    }
}

/// How one forge answers an identity probe: the account its credential
/// resolves to, no usable credential at all (none configured, or the forge
/// rejected it), or a forge that could not be asked right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ForgeLink {
    Connected(ForgeUser),
    NotConnected,
    Unreachable,
}

impl ForgeLink {
    fn connected(self) -> Option<ForgeUser> {
        match self {
            Self::Connected(user) => Some(user),
            Self::NotConnected | Self::Unreachable => None,
        }
    }
}

/// The settings path that selects the primary identity's forge.
pub(crate) const IDENTITY_PROVIDER_SETTING: &str = "identity.provider";

/// The `identity.provider` resolution (protocol 10.8): the setting names
/// the forge when it is connected; unset, the only connected forge is it;
/// with both connected the current identity's forge is kept (github when
/// there is none yet). `None` when no forge is connected — or when the
/// setting names one that is not, so an explicit choice never falls back to
/// the other forge behind the user's back.
pub(crate) fn choose_identity(
    setting: Option<&str>,
    github: Option<ForgeUser>,
    gitlab: Option<ForgeUser>,
    current: Option<&PrincipalIdentity>,
) -> Option<ForgeUser> {
    match setting {
        Some("github") => github,
        Some("gitlab") => gitlab,
        Some(_) => None,
        None => match (github, gitlab) {
            (Some(g), None) => Some(g),
            (None, Some(l)) => Some(l),
            (Some(g), Some(l)) => {
                if current.is_some_and(|c| c.provider == "gitlab") {
                    Some(l)
                } else {
                    Some(g)
                }
            }
            (None, None) => None,
        },
    }
}

/// Last successful/attempted identity refresh instant, shared across clones.
pub(crate) type IdentityRefreshState = Arc<tokio::sync::Mutex<Option<Instant>>>;

/// Serialises the primary identity transition (multiplayer w4). The
/// reconnect guard's "is the identity locked?" read and its row write are
/// two awaits, and an invite is what locks the identity — so without this,
/// `workspace.invite.create` could commit an invite between the two and the
/// switch would land on an identity a fresh link was just minted from.
/// [`Services::apply_primary_identity`] holds it across check + write;
/// invite minting holds it across its own identity revalidation + insert.
pub(crate) type IdentityTransitionLock = Arc<tokio::sync::Mutex<()>>;

/// The `identity.provider` re-key generation: bumped by every write of the
/// setting, captured by the re-key that write spawns (and by every ordinary
/// refresh) before its forge probe, and compared — together with the
/// selected provider — under the [`IdentityTransitionLock`] before the
/// outcome commits. A probe that outlives the next write is superseded: its
/// result, a rejected credential as much as a connected account, says
/// nothing about the newer choice and is dropped, so it can neither unlink
/// the identity that choice applied nor overwrite it.
pub(crate) type IdentityRekeyGeneration = Arc<std::sync::atomic::AtomicU64>;

/// The forbidden error for a request with no bound caller.
pub(crate) fn no_caller() -> Error {
    Error::Internal("forbidden: request is not bound to a principal".to_string())
}

/// The refusal for an executor credential reaching a principal-scoped
/// operation: it may only send executor link frames.
pub(crate) fn executor_forbidden() -> Error {
    Error::Forbidden("executor credentials may only run remote agents".into())
}

/// Resolve the current request's caller to a principal id. `None` when no
/// caller is bound, or for an executor credential.
pub(crate) async fn caller_principal_id(store: &Store) -> Result<Option<PrincipalId>> {
    match current_caller() {
        // An executor credential is not a person and acts for no principal.
        None | Some(Caller::Executor { .. } | Caller::App(_)) => Ok(None),
        Some(Caller::Wire { principal_id, .. }) => Ok(Some(principal_id)),
        Some(Caller::Agent { .. } | Caller::Daemon) => {
            Ok(Some(store.get_primary_principal().await?.id))
        }
    }
}

/// The principal a human-authored message is stamped with: the bound wire
/// caller's principal. Agents and the daemon are not people and stamp
/// nothing; so does an absent caller.
fn stamping_principal_id() -> Option<PrincipalId> {
    match current_caller() {
        Some(Caller::Wire { principal_id, .. }) => Some(principal_id),
        Some(Caller::Agent { .. } | Caller::Daemon | Caller::Executor { .. } | Caller::App(_))
        | None => None,
    }
}

/// The bound wire principal — the owner over UDS or its own wire
/// credential as much as a collaborator — whose requests the daemon
/// attributes authoritatively (multiplayer w4): comment authorship and
/// every non-agent-actored event. Agents, the daemon and an absent caller
/// are not people and attribute nothing.
pub(crate) fn attributed_caller_id() -> Option<PrincipalId> {
    stamping_principal_id()
}

/// The name a principal is attributed by: GitHub login, else display name,
/// else the principal id.
pub(crate) fn principal_attribution_name(principal: &Principal) -> String {
    principal
        .login
        .clone()
        .or_else(|| principal.display_name.clone())
        .unwrap_or_else(|| principal.id.0.clone())
}

/// Daemon-authoritative principal stamp on a user-origin message payload
/// (multiplayer w2). Entry points that start a turn reach it only through
/// [`Services::attribute_turn_sender`], BEFORE the payload is persisted or
/// enqueued, so direct persists, queue entries and
/// their drain/redrive all carry the same [`FROM_PRINCIPAL_ID_KEY`]: a wire
/// caller's principal overwrites whatever the client supplied; an agent /
/// daemon / absent caller strips the key instead. A human also cannot supply
/// reserved agent-sender fields; unrelated metadata passes through untouched.
/// A non-object payload cannot carry the stamp and is
/// rejected with `InvalidParams` (the same rule `agent.queueMessage` and
/// `userAppMessageId` already apply) — a human send must never be credited
/// to the workspace fallback because its metadata had the wrong shape.
/// Metadata only — this stamp never touches the content. The one content
/// annotation a human message receives is the sender preamble, applied
/// with the stamp by the same helper and only for a host member or a
/// collaborator guest; the owner's (and every UDS / legacy-token) prompt
/// stays byte-identical.
///
/// Private to this module: every caller goes through
/// [`Services::attribute_turn_sender`] or [`QueuedEditSender::attribute`],
/// which apply the stamp and the preamble together, so a sender cannot be
/// half-attached (intentd#3905). Tests outside this module use
/// `stamp_principal_attribution_for_test`.
fn stamp_principal_attribution(message_metadata: Option<Value>) -> Result<Option<Value>> {
    let mut obj = match message_metadata {
        None if stamping_principal_id().is_none() => return Ok(None),
        None => serde_json::Map::new(),
        Some(Value::Object(obj)) => obj,
        Some(_) => {
            return Err(Error::InvalidParams(
                "messageMetadata must be an object".to_string(),
            ))
        }
    };
    // Canonical metadata is round-tripped by Retry. Preserve answer/custom tags,
    // but authenticate each contribution exactly as the enclosing message.
    if let Some(contributions) = obj.get_mut(crate::agent_ops::MERGED_MESSAGE_METADATA_KEY) {
        let entries = contributions.as_array_mut().ok_or_else(|| {
            Error::InvalidParams("mergedMessageMetadata must be an array of objects or null".into())
        })?;
        for entry in entries {
            match entry {
                Value::Object(contribution) => {
                    contribution.remove(crate::agent_ops::MERGED_MESSAGE_METADATA_KEY);
                    stamp_metadata_object(contribution);
                }
                Value::Null => {}
                _ => {
                    return Err(Error::InvalidParams(
                        "mergedMessageMetadata must be an array of objects or null".into(),
                    ))
                }
            }
        }
    }
    stamp_metadata_object(&mut obj);
    Ok(Some(Value::Object(obj)))
}

fn stamp_metadata_object(obj: &mut serde_json::Map<String, Value>) {
    obj.remove("submissionIds");
    obj.remove("recoverySources");
    obj.remove(intent_core::human_author::HUMAN_AUTHOR_KEY);
    match stamping_principal_id() {
        Some(principal_id) => {
            obj.remove("fromAgentId");
            obj.remove("fromAgentName");
            obj.insert(
                FROM_PRINCIPAL_ID_KEY.to_string(),
                Value::String(principal_id.0),
            );
        }
        None => {
            obj.remove(FROM_PRINCIPAL_ID_KEY);
        }
    }
}

/// [`stamp_principal_attribution`] for tests outside this module that build
/// the metadata a stamped send would carry. Production code reaches the
/// stamp only through the shared sender steps.
#[cfg(test)]
pub(crate) fn stamp_principal_attribution_for_test(
    message_metadata: Option<Value>,
) -> Result<Option<Value>> {
    stamp_principal_attribution(message_metadata)
}

/// `true` when a queue entry / message payload carries the daemon's human
/// principal stamp — the authoritative "a person wrote this" marker,
/// independent of the entry's lifecycle origin (a human wake delivered
/// through `deliver_wake_message` is enqueued as `Automatic`, yet stamped).
pub(crate) fn carries_principal_stamp(message_metadata: Option<&Value>) -> bool {
    lift_from_principal_id(message_metadata).is_some()
}

/// Strip a client-supplied [`FROM_PRINCIPAL_ID_KEY`] without stamping — for
/// payloads that are not human-authored regardless of who submitted them
/// (a non-user-origin send, a non-`user` transcript row).
/// Metadata a caller appends as a non-`user` row: no person stamp and none of
/// the sender fields only a composed send may carry.
pub(crate) fn strip_appended_attribution(message_metadata: Option<Value>) -> Option<Value> {
    let mut metadata = strip_principal_attribution(message_metadata);
    if let Some(Value::Object(obj)) = metadata.as_mut() {
        drop_composed_sender_fields(obj, None);
    }
    metadata
}

pub(crate) fn strip_principal_attribution(message_metadata: Option<Value>) -> Option<Value> {
    match message_metadata {
        Some(Value::Object(mut obj)) => {
            obj.remove("submissionIds");
            obj.remove("recoverySources");
            obj.remove(FROM_PRINCIPAL_ID_KEY);
            obj.remove(intent_core::human_author::HUMAN_AUTHOR_KEY);
            obj.remove(crate::agent_ops::MERGED_MESSAGE_METADATA_KEY);
            Some(Value::Object(obj))
        }
        other => other,
    }
}

/// Prepend `preamble` (+ blank line) to a collaborator's message content.
/// Idempotency is **exact-match**, like the A2A header
/// (`agent_ops::annotate_sender_attribution`): the caller rebuilds the
/// preamble from the bound principal's row and this skips only when the
/// content already starts with exactly that preamble + blank line, so the
/// layered front doors (`agent.editAndRegenerate` → `agent_send_message_op`)
/// annotate once and a caller-authored lookalike first line never
/// suppresses the genuine preamble.
fn prepend_collaborator_preamble(content: &mut String, preamble: &str) {
    let annotated_head = format!("{preamble}\n\n");
    if content.starts_with(&annotated_head) {
        return;
    }
    *content = format!("{annotated_head}{content}");
}

/// [`prepend_collaborator_preamble`] over a transcript row's `content`
/// `Value` (`agent.appendMessage`): a string is annotated in place; a
/// content-block array is annotated on its first `type: "text"` block, or
/// gains a leading text block carrying the preamble in its canonical
/// `{preamble}\n\n` shape when it has none (image / file-only rows) so the
/// model still sees the sender and a second pass recognises that block as
/// already annotated. Any other shape carries no text the daemon can
/// annotate and is left unchanged.
fn prepend_collaborator_preamble_value(content: &mut Value, preamble: &str) {
    match content {
        Value::String(text) => prepend_collaborator_preamble(text, preamble),
        Value::Array(blocks) => {
            let first_text = blocks.iter_mut().find_map(|block| {
                (block.get("type").and_then(Value::as_str) == Some("text"))
                    .then(|| block.get_mut("text"))
                    .flatten()
            });
            if let Some(Value::String(text)) = first_text {
                prepend_collaborator_preamble(text, preamble);
            } else {
                let mut text = String::new();
                prepend_collaborator_preamble(&mut text, preamble);
                blocks.insert(0, json!({ "type": "text", "text": text }));
            }
        }
        _ => {}
    }
}

/// Only a bound human wire caller can carry a human sender preamble.
/// Current durable role, never a cached admission role, selects its text.
fn is_human_wire_caller() -> bool {
    matches!(current_caller(), Some(Caller::Wire { .. }))
}

tokio::task_local! {
    /// Set while the daemon sends a message whose sender it built itself.
    static COMPOSED_SENDER: ();
}

/// Run `send` as a message whose metadata already names its sender: the
/// daemon built it after checking the caller (`app.agents.send`: the chief
/// as "Assistant", with its source link), so
/// [`Services::attribute_turn_sender`] keeps the supplied agent fields.
pub(crate) async fn with_composed_sender<F: std::future::Future>(send: F) -> F::Output {
    COMPOSED_SENDER.scope((), send).await
}

/// Message types only the daemon composes (inside [`with_composed_sender`]):
/// the app shows them as from another workspace or from the Assistant.
const COMPOSED_SENDER_TYPES: [&str; 2] = ["lineage_message", "chief_message"];

/// Drop the sender fields only a composed send may carry: `fromWorkspaceId`,
/// `senderVerified`, and a composed `type`, which becomes `replacement` (or is
/// removed).
fn drop_composed_sender_fields(
    obj: &mut serde_json::Map<String, Value>,
    replacement: Option<&str>,
) {
    obj.remove("fromWorkspaceId");
    obj.remove("senderVerified");
    let composed = obj
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| COMPOSED_SENDER_TYPES.contains(&kind));
    if composed {
        match replacement {
            Some(kind) => {
                obj.insert("type".to_string(), json!(kind));
            }
            None => {
                obj.remove("type");
            }
        }
    }
}

/// Who a message that starts or steers an agent turn is from. Built only
/// from the bound caller, so an entry point cannot name a sender the
/// request does not carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TurnSender {
    kind: TurnSenderKind,
    /// A person typed it (or the front door is human-only). Picks the strict
    /// metadata rule ([`stamp_principal_attribution`]) over the lenient
    /// strip for automatic deliveries.
    user_origin: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TurnSenderKind {
    /// The bound wire caller.
    Person,
    Agent(intent_core::AgentId),
    /// The daemon, an executor, an app, an absent caller, or a person's
    /// automatic delivery.
    Nobody,
}

impl TurnSender {
    /// The bound caller of a human front door.
    pub(crate) fn current() -> Self {
        Self::for_origin(true)
    }

    /// The bound caller of `agent.sendMessage`: a person's automatic
    /// delivery is not their words, so it credits nobody.
    pub(crate) fn for_origin(user_origin: bool) -> Self {
        let kind = match current_caller() {
            Some(Caller::Wire { .. }) if user_origin => TurnSenderKind::Person,
            Some(Caller::Agent { agent_id }) => TurnSenderKind::Agent(agent_id),
            _ => TurnSenderKind::Nobody,
        };
        Self { kind, user_origin }
    }

    /// An agent's delegation is from the delegating parent; without one,
    /// the bound caller.
    pub(crate) fn delegation(parent: Option<&intent_core::AgentId>) -> Self {
        match parent {
            Some(parent) => Self {
                kind: TurnSenderKind::Agent(parent.clone()),
                user_origin: true,
            },
            None => Self::current(),
        }
    }
}

/// Where a turn goes: its workspace, or an agent whose workspace is read
/// only when a person's preamble needs it.
#[derive(Clone, Copy)]
pub(crate) enum TurnTarget<'a> {
    Workspace(&'a WorkspaceId),
    Agent(&'a intent_core::AgentId),
}

/// The text a turn starts with.
pub(crate) enum TurnText<'a> {
    /// The caller's own words.
    Caller(&'a mut String),
    /// The caller's own words as a transcript `content` value.
    CallerValue(&'a mut Value),
    /// Text the daemon derived (a task note's body). It is still from the
    /// sender, but not a person's words, so it gets no preamble.
    Derived,
}

impl Services {
    /// The one sender step for every entry point that starts or steers an
    /// agent turn, applied BEFORE the message is persisted or enqueued
    /// (intentd#3890). It returns the message metadata and annotates the
    /// text in place:
    /// - a person: the principal stamp ([`stamp_principal_attribution`])
    ///   plus, for a host member or a collaborator guest, the sender
    ///   preamble ([`Self::collaborator_sender_preamble`]);
    /// - an agent: `fromAgentId` / `fromAgentName`, daemon-stamped over any
    ///   supplied values, and no person stamp;
    /// - nobody: no person stamp and no agent fields (supplied ones are
    ///   stripped, so the message cannot pose as an agent).
    ///
    /// Inside [`with_composed_sender`], an agent's send whose supplied
    /// `fromAgentId` is that agent keeps its supplied sender, minus any
    /// person stamp.
    pub(crate) async fn attribute_turn_sender(
        &self,
        sender: &TurnSender,
        target: TurnTarget<'_>,
        text: TurnText<'_>,
        metadata: Option<Value>,
    ) -> Result<Option<Value>> {
        let sanitize = |metadata| {
            if sender.user_origin {
                stamp_principal_attribution(metadata)
            } else {
                Ok(strip_principal_attribution(metadata))
            }
        };
        // Only the composing agent's own send keeps its supplied sender.
        if let TurnSenderKind::Agent(agent_id) = &sender.kind {
            let supplied = metadata
                .as_ref()
                .and_then(|m| m.get("fromAgentId"))
                .and_then(Value::as_str);
            if COMPOSED_SENDER.try_with(|()| ()).is_ok() && supplied == Some(agent_id.as_str()) {
                return Ok(strip_principal_attribution(metadata));
            }
        }
        let mut metadata = metadata;
        if !matches!(sender.kind, TurnSenderKind::Agent(_)) {
            if let Some(Value::Object(obj)) = metadata.as_mut() {
                drop_composed_sender_fields(obj, None);
            }
        }
        match (&sender.kind, text) {
            (TurnSenderKind::Person, TurnText::Derived) => stamp_principal_attribution(metadata),
            (TurnSenderKind::Nobody, _) => {
                let mut metadata = sanitize(metadata)?;
                if let Some(Value::Object(obj)) = metadata.as_mut() {
                    let contributions = obj
                        .get_mut(crate::agent_ops::MERGED_MESSAGE_METADATA_KEY)
                        .and_then(Value::as_array_mut);
                    for entry in contributions.into_iter().flatten() {
                        if let Value::Object(contribution) = entry {
                            contribution.remove("fromAgentId");
                            contribution.remove("fromAgentName");
                        }
                    }
                    obj.remove("fromAgentId");
                    obj.remove("fromAgentName");
                }
                Ok(metadata)
            }
            (TurnSenderKind::Person, text) => {
                let metadata = stamp_principal_attribution(metadata)?;
                let preamble = match target {
                    TurnTarget::Workspace(workspace_id) => {
                        self.collaborator_sender_preamble(workspace_id).await?
                    }
                    TurnTarget::Agent(agent_id) => {
                        self.collaborator_sender_preamble_for_agent(agent_id)
                            .await?
                    }
                };
                if let Some(preamble) = preamble {
                    match text {
                        TurnText::Caller(text) => prepend_collaborator_preamble(text, &preamble),
                        TurnText::CallerValue(content) => {
                            prepend_collaborator_preamble_value(content, &preamble);
                        }
                        TurnText::Derived => {}
                    }
                }
                Ok(metadata)
            }
            (TurnSenderKind::Agent(agent_id), _) => {
                // A failed lookup names nobody rather than failing the send.
                let name = self
                    .store
                    .get_agent_session_summary(agent_id)
                    .await
                    .ok()
                    .map(|session| session.name.clone());
                // A non-object value cannot carry the tag: the pure tag
                // replaces it.
                let metadata = metadata.filter(Value::is_object);
                let mut obj = match sanitize(metadata)? {
                    Some(Value::Object(obj)) => obj,
                    _ => serde_json::Map::from_iter([("type".to_string(), json!("agent_message"))]),
                };
                obj.remove(FROM_PRINCIPAL_ID_KEY);
                drop_composed_sender_fields(&mut obj, Some("agent_message"));
                obj.insert("fromAgentId".to_string(), json!(agent_id.as_str()));
                obj.insert("fromAgentName".to_string(), json!(name));
                Ok(Some(Value::Object(obj)))
            }
        }
    }

    /// The collaborator sender preamble for a human message into
    /// `workspace_id` (multiplayer): `Some(text)` only when the bound caller
    /// is a durable host member in an ordinary workspace or a guest whose
    /// explicit workspace role is `collaborator`. The owner (the administrator, UDS
    /// and legacy-token callers), agents, the daemon and an absent caller
    /// get `None`. The text is
    /// [`crate::harness::Harness::collaborator_sender_preamble`] rendered
    /// from the principal row's `login` / `display_name` (a vanished row
    /// falls back to the principal id).
    async fn collaborator_sender_preamble(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<String>> {
        let Some(Caller::Wire { principal_id, .. }) = current_caller() else {
            return Ok(None);
        };
        let host_member = match self.store.get_host_role(&principal_id).await {
            Ok(intent_core::HostRole::Member) => {
                if workspace_id.is_chief() {
                    return Ok(None);
                }
                self.store.get_workspace(workspace_id).await?;
                true
            }
            Ok(intent_core::HostRole::Guest) => {
                let role = self
                    .store
                    .get_workspace_member_role(workspace_id, &principal_id)
                    .await?;
                if !matches!(
                    role,
                    Some(
                        intent_core::WorkspaceRole::Collaborator
                            | intent_core::WorkspaceRole::Manager
                    )
                ) {
                    return Ok(None);
                }
                false
            }
            Ok(intent_core::HostRole::Owner) | Err(Error::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let principal = match self.store.get_principal(&principal_id).await {
            Ok(principal) => Some(principal),
            Err(Error::NotFound(_)) => None,
            Err(e) => return Err(e),
        };
        let login = principal.as_ref().and_then(|p| p.login.as_deref());
        let display_name = principal.as_ref().and_then(|p| p.display_name.as_deref());
        if host_member {
            let identity = principal.as_ref().and_then(Principal::identity_key);
            return Ok(Some(crate::harness::latest().host_member_sender_preamble(
                crate::harness::HostMemberSender {
                    login,
                    display_name,
                    principal_id: principal_id.as_str(),
                    identity: identity.as_ref(),
                },
            )));
        }
        Ok(Some(crate::harness::latest().collaborator_sender_preamble(
            login,
            display_name,
            &principal_id.0,
        )))
    }

    /// [`Self::collaborator_sender_preamble`] for tests outside this module.
    /// Production code applies the preamble only through the shared sender
    /// steps, together with the principal stamp.
    #[cfg(test)]
    pub(crate) async fn collaborator_sender_preamble_for_test(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<String>> {
        self.collaborator_sender_preamble(workspace_id).await
    }

    /// [`Self::collaborator_sender_preamble`] keyed by the target agent
    /// ([`TurnTarget::Agent`], [`Self::queued_edit_sender`]): resolves the
    /// agent's workspace with one metadata-only read, bound human wire
    /// callers only.
    async fn collaborator_sender_preamble_for_agent(
        &self,
        agent_id: &intent_core::AgentId,
    ) -> Result<Option<String>> {
        if !is_human_wire_caller() {
            return Ok(None);
        }
        let workspace_id = self.agent_workspace(agent_id).await?;
        self.collaborator_sender_preamble(&workspace_id).await
    }
}

/// What a queued edit does to the entry's metadata.
#[derive(Debug, PartialEq)]
pub(crate) enum QueuedEditMetadata {
    /// Leave the entry's metadata as it is.
    Keep,
    /// Replace it with the restamped metadata.
    Replace(Option<Value>),
}

/// The sender step for `agent.editQueuedMessage`, split around the queue
/// lock: [`Services::queued_edit_sender`] resolves the editor (and their
/// preamble, one store read) before the lock is taken, and
/// [`Self::attribute`] applies it to the entry under the lock. The stamp and
/// the preamble are applied together here, as in
/// [`Services::attribute_turn_sender`].
pub(crate) struct QueuedEditSender {
    /// The editor is a bound human wire caller.
    person: bool,
    /// The editor's sender preamble (host member or collaborator guest).
    preamble: Option<String>,
}

impl QueuedEditSender {
    /// Attribute an edit of `entry` whose replacement text is `content`.
    ///
    /// Only an entry a person wrote is re-attributed: human authorship is
    /// the entry's principal stamp (or a user-origin lifecycle), NOT
    /// `user_origin` alone, since a human wake parked by
    /// `deliver_wake_message` and a direct send that fell into the
    /// append-failure auto-queue are both enqueued as `Automatic` yet carry
    /// the author's stamp. A person's edit of such an entry makes the editor
    /// its author: the metadata is restamped (each combined contribution
    /// keeps its own stamp) and the editor's preamble heads `content`. An
    /// agent / daemon edit, or an edit of an automatic entry, changes
    /// neither.
    ///
    /// Returns the restamped metadata, or [`QueuedEditMetadata::Keep`] when
    /// the entry's metadata stays as it is. The restamp is the one fallible step (a durable
    /// pre-attribution entry may carry scalar metadata, which the stamp
    /// rejects), so it runs on a copy before `content` is touched and
    /// nothing on the entry moves: the caller replaces the metadata only
    /// once the whole edit is accepted.
    pub(crate) fn attribute(
        &self,
        entry: &crate::agent_ops::QueuedMessage,
        content: &mut String,
    ) -> Result<QueuedEditMetadata> {
        let human_authored =
            entry.user_origin || carries_principal_stamp(entry.message_metadata.as_ref());
        if !self.person || !human_authored {
            return Ok(QueuedEditMetadata::Keep);
        }
        let mut metadata = stamp_principal_attribution(entry.message_metadata.clone())?;
        if let Some(contributions) = entry
            .message_metadata
            .as_ref()
            .and_then(|m| m.get(crate::agent_ops::MERGED_MESSAGE_METADATA_KEY))
        {
            if let Some(Value::Object(md)) = metadata.as_mut() {
                md.insert(
                    crate::agent_ops::MERGED_MESSAGE_METADATA_KEY.into(),
                    contributions.clone(),
                );
            }
        }
        if let Some(preamble) = self.preamble.as_deref() {
            prepend_collaborator_preamble(content, preamble);
        }
        Ok(QueuedEditMetadata::Replace(metadata))
    }
}

impl Services {
    /// Resolve the editor of a queued message for
    /// [`QueuedEditSender::attribute`]; call it BEFORE taking the queue lock.
    pub(crate) async fn queued_edit_sender(
        &self,
        agent_id: &intent_core::AgentId,
    ) -> Result<QueuedEditSender> {
        let person = is_human_wire_caller();
        let preamble = if person {
            self.collaborator_sender_preamble_for_agent(agent_id)
                .await?
        } else {
            None
        };
        Ok(QueuedEditSender { person, preamble })
    }
}

/// The serve-time `author` projection of a user message:
/// `{ principalId, login, displayName, avatarUrl }`. Profile fields are
/// `null` when the principal row is gone (the id is still what the row
/// says).
fn author_to_wire(principal_id: &PrincipalId, principal: Option<&Principal>) -> Value {
    let row = json!({
        "principalId": principal_id,
        "login": principal.and_then(|p| p.login.clone()),
        "displayName": principal.and_then(|p| p.display_name.clone()),
        "avatarUrl": principal.and_then(|p| p.avatar_url.clone()),
    });
    match principal {
        Some(p) => with_principal_identity(row, p),
        None => row,
    }
}

/// Serve-time author resolution for the user messages of one workspace
/// (multiplayer w2): the stamped [`FROM_PRINCIPAL_ID_KEY`], else the
/// workspace's `legacy_author_principal_id`, else its current owner. One
/// resolver per read: the workspace fallback is loaded at most once and a
/// page's distinct authors are fetched in ONE batched statement by
/// [`Self::prefetch`] (RPC cost contract: a transcript page costs a bounded
/// number of statements, never one per distinct author).
pub(crate) struct MessageAuthorResolver<'a> {
    services: &'a Services,
    workspace_id: &'a WorkspaceId,
    /// Memoized workspace fallback (`legacy_author_principal_id`, else
    /// `owner_principal_id`); the inner `None` means the workspace resolves
    /// no fallback author.
    fallback: OnceCell<Option<PrincipalId>>,
    principals: HashMap<PrincipalId, Option<Principal>>,
    /// Principal-table round trips issued so far (batched or single).
    #[cfg(test)]
    principal_lookups: usize,
}

impl<'a> MessageAuthorResolver<'a> {
    pub(crate) fn new(services: &'a Services, workspace_id: &'a WorkspaceId) -> Self {
        Self {
            services,
            workspace_id,
            fallback: OnceCell::new(),
            principals: HashMap::new(),
            #[cfg(test)]
            principal_lookups: 0,
        }
    }

    /// Warm the cache for one page: every distinct stamped principal in
    /// `stamps` (the lifted stamp of each user row, `None` when unstamped)
    /// plus the workspace fallback when any row is unstamped, in a single
    /// `get_principals` statement. Only ids not already cached are fetched;
    /// a failed batch leaves the cache untouched and [`Self::resolve`] falls
    /// back to single lookups.
    async fn prefetch(&mut self, stamps: Vec<Option<PrincipalId>>) {
        let mut wanted: Vec<PrincipalId> = Vec::new();
        let mut needs_fallback = false;
        for stamp in stamps {
            match stamp {
                Some(id) => {
                    if !self.principals.contains_key(&id) && !wanted.contains(&id) {
                        wanted.push(id);
                    }
                }
                None => needs_fallback = true,
            }
        }
        if needs_fallback {
            if let Some(id) = self.fallback_principal_id().await {
                if !self.principals.contains_key(&id) && !wanted.contains(&id) {
                    wanted.push(id);
                }
            }
        }
        if wanted.is_empty() {
            return;
        }
        #[cfg(test)]
        {
            self.principal_lookups += 1;
        }
        match self.services.store.get_principals(&wanted).await {
            Ok(found) => {
                for p in found {
                    self.principals.insert(p.id.clone(), Some(p));
                }
                for id in wanted {
                    self.principals.entry(id).or_insert(None);
                }
            }
            Err(e) => {
                tracing::debug!(error = %e, "message author: batched principal read failed");
            }
        }
    }

    /// The workspace fallback author for unstamped human rows (the legacy
    /// author, else the owner); `None` when the workspace has none or the
    /// read fails. Cached for the resolver's lifetime.
    pub(crate) async fn fallback_principal_id(&self) -> Option<PrincipalId> {
        self.fallback
            .get_or_init(|| async {
                match self
                    .services
                    .store
                    .get_workspace_author_fallback(self.workspace_id)
                    .await
                {
                    Ok(Some(fb)) => fb.legacy_author_principal_id.or(fb.owner_principal_id),
                    Ok(None) => None,
                    Err(e) => {
                        tracing::debug!(error = %e, "message author: workspace fallback read failed");
                        None
                    }
                }
            })
            .await
            .clone()
    }

    /// The `author` value for a user row with `metadata`; `None` when nothing
    /// resolves (no stamp and a workspace without principal columns). A
    /// failed principal-table read keeps the identity and drops only the
    /// profile fields (`principalId` set, `login` / `displayName` /
    /// `avatarUrl` null): the per-principal queue visibility keys on
    /// `author.principalId`, so a transient store fault must never render a
    /// stamped entry as author-less (which would expose it to every guest).
    pub(crate) async fn resolve(&mut self, metadata: Option<&Value>) -> Option<Value> {
        if let Some(author) = intent_core::human_author::historical_human_author(metadata) {
            return Some(author.to_wire());
        }
        let principal_id = match lift_from_principal_id(metadata) {
            Some(id) => id,
            None if is_human_authored_metadata(metadata) => self.fallback_principal_id().await?,
            None => return None,
        };
        if !self.principals.contains_key(&principal_id) {
            #[cfg(test)]
            {
                self.principal_lookups += 1;
            }
            let loaded = match self.services.store.get_principal(&principal_id).await {
                Ok(p) => Some(p),
                Err(Error::NotFound(_)) => None,
                Err(e) => {
                    tracing::debug!(error = %e, principal = %principal_id, "message author: principal read failed");
                    return Some(author_to_wire(&principal_id, None));
                }
            };
            self.principals.insert(principal_id.clone(), loaded);
        }
        Some(author_to_wire(
            &principal_id,
            self.principals.get(&principal_id).and_then(Option::as_ref),
        ))
    }

    /// Set `author` on EVERY entry of a queue snapshot (`agent.getQueue` /
    /// `agent:queue:updated`): the key is always present so a client can
    /// treat it as authoritative — the projection resolved from the entry's
    /// `messageMetadata` in the same order as a transcript user row (stamp,
    /// else workspace fallback) and the same batched shape, or an explicit
    /// `null`. A stamped entry always resolves (the stamp is the daemon's own
    /// "a person submitted this" marker) — with null profile fields when the
    /// principal row is unreadable, never as `null` author, since the
    /// per-principal visibility ([`intent_core::queue_visible_to`]) keys on
    /// `author.principalId`; an unstamped entry gets the workspace fallback
    /// only when its metadata still reads as human-authored
    /// ([`is_human_authored_metadata`]) — agent-sent and automatic (hook /
    /// monitor / system) entries are `null`, as is a human-origin entry the
    /// workspace cannot resolve. That last case is NOT public: the
    /// visibility predicate re-reads a `null`-author entry's own
    /// `messageMetadata` ([`intent_core::queue_entry_attribution`]) and
    /// withholds an unattributable human entry from every guest.
    pub(crate) async fn attach_queue(&mut self, entries: &mut [Value]) {
        let candidates: Vec<(usize, Option<PrincipalId>)> = entries
            .iter()
            .enumerate()
            .filter_map(|(i, e)| {
                let md = e.get("messageMetadata");
                let stamp = lift_from_principal_id(md);
                (stamp.is_some()
                    || intent_core::human_author::historical_human_author(md).is_some()
                    || is_human_authored_metadata(md))
                .then_some((i, stamp))
            })
            .collect();
        self.prefetch(
            candidates
                .iter()
                .filter(|(i, _)| {
                    intent_core::human_author::historical_human_author(
                        entries[*i].get("messageMetadata"),
                    )
                    .is_none()
                })
                .map(|(_, s)| s.clone())
                .collect(),
        )
        .await;
        for entry in entries.iter_mut() {
            if let Some(obj) = entry.as_object_mut() {
                obj.insert("author".to_string(), Value::Null);
            }
        }
        for (i, _) in candidates {
            let metadata = entries[i].get("messageMetadata").cloned();
            if let Some(author) = self.resolve(metadata.as_ref()).await {
                entries[i]["author"] = author;
            }
        }
    }

    /// Attach `author` to every `user`-role row of a transcript page
    /// (`agent.getConversation`, `agent.getSession`) before it is serialized,
    /// so the slim page budget counts the profile bytes. Non-user rows keep
    /// `author: None`, which the wire shape omits.
    pub(crate) async fn attach_typed(&mut self, messages: &mut [intent_core::AgentMessage]) {
        let stamps = messages
            .iter()
            .filter(|m| m.role == "user")
            .filter(|m| {
                lift_from_principal_id(m.metadata.as_ref()).is_some()
                    || is_human_authored_metadata(m.metadata.as_ref())
            })
            .filter(|m| {
                intent_core::human_author::historical_human_author(m.metadata.as_ref()).is_none()
            })
            .map(|m| lift_from_principal_id(m.metadata.as_ref()))
            .collect();
        self.prefetch(stamps).await;
        for message in messages.iter_mut() {
            if message.role != "user" {
                continue;
            }
            message.author = self.resolve(message.metadata.as_ref()).await;
        }
    }
}

/// Attach the additive `identity` triple (`{ provider, host, externalUserId }`)
/// to a principal-shaped wire row when the principal is linked; an unlinked
/// principal carries no `identity` key at all. Shared by `principal.me`,
/// `principal.list` rows and `workspace.members.list` Member rows.
pub(crate) fn with_principal_identity(mut row: Value, p: &Principal) -> Value {
    if let (Some(identity), Some(obj)) = (p.identity_key(), row.as_object_mut()) {
        obj.insert("identity".to_string(), json!(identity));
    }
    row
}

/// `principal.me` wire shape.
pub(crate) fn principal_to_wire(
    p: &Principal,
    host_role: intent_core::HostRole,
    revision: u64,
) -> Value {
    with_principal_identity(
        json!({
            "id": p.id,
            "login": p.login,
            "displayName": p.display_name,
            "avatarUrl": p.avatar_url,
            "isAdministrator": host_role == intent_core::HostRole::Owner,
            "hostRole": host_role,
            "hostMembershipRevision": revision,
        }),
        p,
    )
}

pub(crate) struct CommentAuthor {
    pub author: Option<String>,
    pub author_type: Option<String>,
    pub principal_id: Option<PrincipalId>,
    pub identity: Option<intent_core::PrincipalIdentity>,
}

impl Services {
    /// Authoritative `(author, authorType)` for a comment written by a
    /// bound wire principal: its attribution name and `"user"`, replacing
    /// whatever the client supplied so nobody signs as someone else or as
    /// an agent. The one pass-through is the primary principal with no
    /// GitHub identity attached — a single-user daemon that never connected
    /// GitHub keeps rendering the author its client always supplied.
    /// Agents and the daemon are not people; their supplied values pass.
    pub(crate) async fn attribute_comment_author(
        &self,
        author: Option<String>,
        author_type: Option<String>,
    ) -> Result<CommentAuthor> {
        let Some(principal_id) = attributed_caller_id() else {
            return Ok(CommentAuthor {
                author,
                author_type,
                principal_id: None,
                identity: None,
            });
        };
        let principal = self.store.get_principal(&principal_id).await?;
        let (author, author_type) = if principal.is_primary && principal.login.is_none() {
            (author, author_type)
        } else {
            (
                Some(principal_attribution_name(&principal)),
                Some("user".to_string()),
            )
        };
        let human = author_type.as_deref() == Some("user");
        Ok(CommentAuthor {
            author,
            author_type,
            principal_id: human.then_some(principal_id),
            identity: human.then(|| principal.identity_key()).flatten(),
        })
    }

    /// `principal.me`: see [`intent_core::WorkspaceApi::principal_me`].
    pub(crate) async fn principal_me_op(&self) -> Result<Value> {
        let caller = current_caller().ok_or_else(no_caller)?;
        let principal = match &caller {
            Caller::Wire { principal_id, .. } => self.store.get_principal(principal_id).await?,
            Caller::Agent { .. } | Caller::Daemon => self.store.get_primary_principal().await?,
            Caller::Executor { .. } => return Err(executor_forbidden()),
            // An attached app connection (PROTOCOL §5.60): its own app
            // shape, never a person record.
            Caller::App(app) => return Ok(crate::app_ops::app_principal_me(app)),
        };
        if principal.is_primary {
            self.spawn_primary_identity_refresh(principal.clone()).await;
        }
        // Fence the role with its durable revision. A removal between the
        // reads must not pair an old member role with the new revision and
        // leave a reconnecting client believing it is already up to date.
        for _ in 0..3 {
            let before = self.store.host_membership_state().await?;
            let role = self.store.get_host_role(&principal.id).await?;
            let after = self.store.host_membership_state().await?;
            if before.revision == after.revision {
                // Additive `kind` (PROTOCOL §5.60): a missing `kind` means
                // "person" on daemons without Intent apps.
                let mut me = principal_to_wire(&principal, role, after.revision);
                if let Some(obj) = me.as_object_mut() {
                    obj.insert("kind".into(), json!("person"));
                }
                return Ok(me);
            }
        }
        Err(Error::Forbidden(
            "host membership changed; retry principal.me".into(),
        ))
    }

    /// `principal.list`: see [`intent_core::WorkspaceApi::principal_list`].
    /// Sharing directory for the owner and active host members. Ordinary
    /// guests cannot discover other people outside their workspace rosters.
    ///
    /// Lists credentialed non-primary people. The primary is read only to decide whether
    /// to spawn the off-path identity refresh: exactly one extra primary-row
    /// SELECT in the foreground, no network (intent-hq/intent#5534).
    pub(crate) async fn principal_list_op(&self) -> Result<Value> {
        self.require_host_execution("principal.list").await?;
        match self.store.get_primary_principal().await {
            Ok(primary) => self.refresh_primary_identity_if_unlinked(&primary).await,
            Err(e) => tracing::debug!(error = %e, "principal.list: primary row unavailable"),
        }
        let principals: Vec<Value> = self
            .store
            .list_sharing_principals()
            .await?
            .iter()
            .map(|(p, host_role)| {
                with_principal_identity(
                    json!({
                        "principalId": p.id,
                        "login": p.login,
                        "displayName": p.display_name,
                        "avatarUrl": p.avatar_url,
                        "githubUserId": p.github_user_id,
                        "hostRole": host_role,
                    }),
                    p,
                )
            })
            .collect();
        Ok(json!({ "principals": principals }))
    }

    /// A primary row that predates the GitHub connection stays `login: null`
    /// until something calls `principal.me`. When the primary row is still
    /// unlinked and the caller acts for the primary user (the owner's wire
    /// caller, an agent, or the daemon itself — the same gate
    /// `workspace.members.list` applies), spawn the same off-path refresh
    /// `principal.me` does — one refresh per [`IDENTITY_REFRESH_INTERVAL`]
    /// across all trigger sites, bounded; a linked row costs nothing
    /// (intent-hq/intent#5534). Callers: `principal.list` and startup (each
    /// one primary-row SELECT); `workspace.members.list` has the primary row
    /// in hand and spawns directly.
    pub(crate) async fn refresh_primary_identity_if_unlinked(&self, primary: &Principal) {
        if !primary.is_primary || primary.login.is_some() {
            return;
        }
        let caller_is_primary = match current_caller() {
            Some(Caller::Wire { principal_id, .. }) => principal_id == primary.id,
            Some(Caller::Agent { .. } | Caller::Daemon) => true,
            Some(Caller::Executor { .. } | Caller::App(_)) | None => false,
        };
        if caller_is_primary {
            self.spawn_primary_identity_refresh(primary.clone()).await;
        }
    }

    /// Daemon boot: when the primary row is still unlinked (`login: None`),
    /// spawn the same off-path refresh the roster reads use so the identity
    /// is populated without waiting for a client to call `principal.me`
    /// (intent-hq/intent#5534). Runs under the composition root's
    /// `Caller::Daemon` binding. Foreground cost is exactly one primary-row
    /// SELECT; never blocks on the network and never fails startup: a store
    /// error is logged at debug, and without GitHub auth the spawned refresh
    /// is a no-op (its own auth gate).
    pub async fn refresh_primary_identity_at_startup(&self) {
        match self.store.get_primary_principal().await {
            Ok(primary) => self.refresh_primary_identity_if_unlinked(&primary).await,
            Err(e) => tracing::debug!(
                error = %e,
                "startup primary identity refresh skipped: primary row unavailable"
            ),
        }
    }

    /// Spawn a bounded background refresh of the primary principal's GitHub
    /// identity from `GET /user` — one refresh per
    /// [`IDENTITY_REFRESH_INTERVAL`] across all trigger sites (`principal.me`,
    /// the roster reads, startup). Detached: the read that triggered it never
    /// waits, and any failure (not configured, offline, timeout) leaves the
    /// cached row untouched. A refresh is one `GET /user` on the real forge
    /// (`get_user` via [`Self::github_link`]; no `check_auth` probe).
    pub(crate) async fn spawn_primary_identity_refresh(&self, principal: Principal) {
        {
            let mut last = self.principal_identity_refreshed_at.lock().await;
            if last.is_some_and(|at| at.elapsed() < IDENTITY_REFRESH_INTERVAL) {
                return;
            }
            *last = Some(Instant::now());
        }
        let mut this = self.clone();
        let owner = async move {
            this.primary_auth_admitted = true;
            if let Err(e) = this.refresh_primary_identity(principal).await {
                tracing::debug!(error = %e, "primary github identity refresh skipped");
            }
        };
        if self.primary_auth_admitted {
            let _ = self.store_tasks.spawn_draining(owner);
        } else {
            let _ = self.settings_tasks.spawn_draining(owner);
        }
    }

    /// Refresh the primary principal's cached forge profile from the forge
    /// [`Self::resolve_identity_forge`] selects and persist it. Returns the
    /// (possibly unchanged) row; fails when no forge is connected.
    ///
    /// An existing identity is refreshed only from the same provider,
    /// instance and account. Repository reconnection is not an identity
    /// choice; a different account leaves the cached row intact even on a
    /// single-user daemon. An unlinked legacy principal may still acquire
    /// its initial identity. Explicit choices use `identity.select` or the
    /// `identity.provider` write hook, with the same generation fence.
    pub(crate) async fn refresh_primary_identity(&self, principal: Principal) -> Result<Principal> {
        let generation = self.identity_rekey_generation.load(Ordering::SeqCst);
        self.refresh_primary_identity_at(principal, generation)
            .await
    }

    /// [`Self::refresh_primary_identity`] for the re-key generation the
    /// caller observed before starting: the fetched account is applied
    /// under the [`IdentityTransitionLock`] only while that generation and
    /// the selected provider are still current (see
    /// [`IdentityRekeyGeneration`]); a superseded refresh fails without
    /// touching the row.
    async fn refresh_primary_identity_at(
        &self,
        principal: Principal,
        generation: u64,
    ) -> Result<Principal> {
        let setting = self.identity_provider_setting();
        let fetched = tokio::time::timeout(
            IDENTITY_REFRESH_TIMEOUT,
            self.resolve_identity_forge(principal.identity_key().as_ref()),
        )
        .await
        .map_err(|_| Error::Internal("identity refresh timed out".to_string()))??
        .ok_or_else(|| Error::Internal("no forge identity is connected".to_string()))?;
        let _transition = self.identity_transition.lock().await;
        self.check_rekey_current(generation, setting.as_deref())?;
        let current = self.store.get_principal(&principal.id).await?;
        if current.identity_key().is_some() && current.identity_key() != fetched.identity {
            return Ok(current);
        }
        self.apply_primary_forge_identity_locked(principal, &fetched)
            .await
    }

    /// Whether a re-key that started at `generation`, when the setting read
    /// `setting`, may still commit: fails once a later `identity.provider`
    /// write moved either. Call under the [`IdentityTransitionLock`].
    fn check_rekey_current(&self, generation: u64, setting: Option<&str>) -> Result<()> {
        let current = self.identity_rekey_generation.load(Ordering::SeqCst);
        if current != generation || self.identity_provider_setting().as_deref() != setting {
            return Err(Error::Internal(format!(
                "identity re-key superseded by a later identity.provider write \
                 (generation {generation} -> {current})"
            )));
        }
        Ok(())
    }

    /// The effective `identity.provider` setting (`None` when unset).
    pub(crate) fn identity_provider_setting(&self) -> Option<String> {
        self.effective_settings()
            .identity
            .provider
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
    }

    /// The github.com account the daemon's GitHub credential resolves to
    /// (`GET /user`): [`ForgeLink::NotConnected`] when no credential
    /// resolves or github.com does not accept it, [`ForgeLink::Unreachable`]
    /// on any other failure.
    pub(crate) async fn github_link(&self) -> ForgeLink {
        let Ok(sc) = self.identity_source_control().await else {
            return ForgeLink::NotConnected;
        };
        // Only the typed `GET /user` failure decides: a rejected credential
        // is not a connection, an outage is. (`check_auth` folds every
        // failure into "not authenticated" and would unlink on an outage.)
        match sc.get_user().await {
            Ok(user) => ForgeLink::Connected(ForgeUser::github(&user)),
            Err(
                intent_sourcecontrol::Error::NotConfigured(_)
                | intent_sourcecontrol::Error::Auth(_),
            ) => ForgeLink::NotConnected,
            Err(e) => {
                tracing::debug!(error = %e, "github identity probe failed");
                ForgeLink::Unreachable
            }
        }
    }

    /// The github.com account the daemon's GitHub credential resolves to,
    /// `None` when GitHub is not connected (or unreachable).
    pub(crate) async fn github_identity(&self) -> Option<ForgeUser> {
        self.github_link().await.connected()
    }

    /// The bound GitLab instance (`sourceControl.gitlab.host`) when it
    /// parses.
    #[expect(
        clippy::must_use_candidate,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn bound_gitlab_host(&self) -> Option<GitlabHost> {
        self.resolve_source_control_target("gitlab", None)
            .ok()
            .and_then(|t| match t {
                source_control_auth_ops::Target::Gitlab { host } => Some(host),
                source_control_auth_ops::Target::Github => None,
            })
    }

    /// The account the daemon's GitLab credential for the bound instance
    /// resolves to (`GET /api/v4/user`, with the device-grant refresh policy
    /// of [`source_control_auth_ops::probe_gitlab`]):
    /// [`ForgeLink::NotConnected`] when no instance is bound, no credential
    /// resolves or the instance rejects it, [`ForgeLink::Unreachable`] when
    /// the probe itself fails.
    pub(crate) async fn gitlab_link(&self) -> ForgeLink {
        let Some(host) = self.bound_gitlab_host() else {
            return ForgeLink::NotConnected;
        };
        match source_control_auth_ops::probe_gitlab(self, &host).await {
            Ok(source_control_auth_ops::ProbeOutcome::Configured { user, .. }) => {
                ForgeLink::Connected(ForgeUser::gitlab(host.host(), &user))
            }
            Ok(_) => ForgeLink::NotConnected,
            Err(e) => {
                tracing::debug!(error = %e, host = host.host(), "gitlab identity probe failed");
                ForgeLink::Unreachable
            }
        }
    }

    /// The account the daemon's GitLab credential for the bound instance
    /// resolves to; `None` when GitLab is not connected (or unreachable).
    pub(crate) async fn gitlab_identity(&self) -> Option<ForgeUser> {
        self.gitlab_link().await.connected()
    }

    /// Which connected forge account the primary identity comes from right
    /// now, per [`choose_identity`] over the `identity.provider` setting and
    /// the live connectivity of both forges (`current` is the cached
    /// identity, the tie-breaker when both are connected and nothing is
    /// set). `None` when none qualifies.
    pub(crate) async fn resolve_identity_forge(
        &self,
        current: Option<&PrincipalIdentity>,
    ) -> Result<Option<ForgeUser>> {
        let setting = self.identity_provider_setting();
        let (github, gitlab) = match setting.as_deref() {
            Some("github") => (self.github_identity().await, None),
            Some("gitlab") => (None, self.gitlab_identity().await),
            _ => tokio::join!(self.github_identity(), self.gitlab_identity()),
        };
        Ok(choose_identity(setting.as_deref(), github, gitlab, current))
    }

    /// How many identity re-keys `on_settings_applied` started in this
    /// process (each bumps the re-key generation).
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    #[must_use]
    pub fn identity_rekeys_started(&self) -> u64 {
        self.identity_rekey_generation.load(Ordering::SeqCst)
    }

    /// The `identity.provider` write hook: when an applied settings batch
    /// (`[{ path, value, .. }]`, as `settings:changed` carries it) moved the
    /// setting, re-key the primary principal per
    /// [`Self::rekey_primary_identity_from_setting`] right away, detached
    /// from the write (best-effort — an unreachable forge leaves the row
    /// as is; retry the explicit choice once it becomes reachable).
    pub(crate) fn on_settings_applied(&self, applied: &[Value]) {
        if applied.iter().any(|c| {
            c.get("path").and_then(Value::as_str).is_some_and(|p| {
                p.starts_with("sourceControl.github.") || p == "sourceControl.activeProvider"
            })
        }) {
            intent_sourcecontrol::cache_scope::invalidate_authorization();
        }
        // A replica adopts the setting; the lease holder re-keys the
        // identity (two re-keys would race).
        if self.is_replica() {
            return;
        }
        let changed = applied
            .iter()
            .any(|c| c.get("path").and_then(Value::as_str) == Some(IDENTITY_PROVIDER_SETTING));
        if !changed {
            return;
        }
        // Bumped before the spawn, on the writer's thread: every re-key in
        // flight for an earlier write is superseded from here on.
        let generation = self
            .identity_rekey_generation
            .fetch_add(1, Ordering::SeqCst)
            + 1;
        let mut this = self.clone();
        let owner = async move {
            this.primary_auth_admitted = true;
            let primary = match this.store.get_primary_principal().await {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(error = %e, "identity.provider changed: primary principal unavailable");
                    return;
                }
            };
            if let Err(e) = this
                .rekey_primary_identity_from_setting(primary, generation)
                .await
            {
                tracing::warn!(error = %e, "identity.provider changed: identity re-key deferred");
            }
        };
        // A committed reload callback can outlive early root closure. Its
        // watcher is joined before the finite derived tail lane is drained.
        if self.primary_auth_admitted || crate::config_watcher::owns_admitted_callback() {
            let _ = self.store_tasks.spawn_draining(owner);
        } else {
            let _ = self.settings_tasks.spawn_draining(owner);
        }
    }

    /// The explicit re-key an `identity.provider` write performs (protocol
    /// 10.8, settings.md / §6.5): the setting naming a **connected** forge
    /// applies that forge's account; naming a forge that is **not
    /// connected** leaves the primary unlinked — the cached triple is
    /// cleared and `principal:identity-changed { identity: null }` is
    /// published — until it connects. A forge that merely cannot be
    /// reached defers the re-key (the row stays; an explicit retry is needed),
    /// so a transient outage never unlinks anyone. Unset (`null`) is the
    /// implied resolution, i.e. an ordinary [`Self::refresh_primary_identity`].
    ///
    /// `generation` is the [`IdentityRekeyGeneration`] the write that
    /// spawned this re-key produced: the probe runs unlocked (a forge round
    /// trip), and its outcome — link or unlink alike — commits only if,
    /// under the [`IdentityTransitionLock`], that generation and the
    /// selected provider are still current. A later write supersedes the
    /// probe: a `401` that lands after the user switched to another
    /// connected forge must not unlink the account that switch applied, and
    /// a connected result that lands late must not overwrite it.
    pub(crate) async fn rekey_primary_identity_from_setting(
        &self,
        principal: Principal,
        generation: u64,
    ) -> Result<()> {
        let Some(setting) = self.identity_provider_setting() else {
            return self
                .refresh_primary_identity_at(principal, generation)
                .await
                .map(|_| ());
        };
        let link = match setting.as_str() {
            "github" => self.github_link().await,
            "gitlab" => self.gitlab_link().await,
            other => {
                return Err(Error::Internal(format!(
                    "identity.provider names an unknown forge {other:?}"
                )));
            }
        };
        let connected = match link {
            ForgeLink::Connected(user) => Some(user),
            ForgeLink::NotConnected => None,
            ForgeLink::Unreachable => {
                return Err(Error::Internal(format!(
                    "the selected forge ({setting}) is unreachable"
                )));
            }
        };
        let _transition = self.identity_transition.lock().await;
        self.check_rekey_current(generation, Some(&setting))?;
        match connected {
            Some(user) => self
                .select_primary_forge_identity_locked(principal, &user)
                .await
                .map(|_| ()),
            None => self.unlink_primary_identity_locked(principal).await,
        }
    }

    /// Explicit identity choice; unlike a repository refresh it may replace
    /// the triple, but never merge a different local principal or rotate sessions.
    pub(crate) async fn select_primary_forge_identity_locked(
        &self,
        mut primary: Principal,
        user: &ForgeUser,
    ) -> Result<Principal> {
        let identity = user.identity.clone().ok_or(Error::IdentityMismatch)?;
        if self
            .store
            .find_principal_by_identity(&identity)
            .await?
            .is_some_and(|p| p.id != primary.id)
        {
            return Err(Error::IdentityInUse);
        }
        // The identity the row holds now; the write lands only while it
        // still does (another process may switch it before the write).
        let previous = self.store.get_principal(&primary.id).await?.identity_key();
        primary.set_identity(identity.clone());
        primary.login = Some(user.login.clone());
        primary.display_name = user.display_name.clone();
        primary.avatar_url = user.avatar_url.clone();
        primary.updated_at = now_iso();
        let check = IdentityWriteCheck {
            expected: previous.clone(),
            refuse_if_locked: false,
        };
        if let Err(e) = self.store.upsert_principal_checked(&primary, &check).await {
            // Invite redemption can bind this account while the provider
            // probe is in flight. The unique index prevents any merge; keep
            // the same typed refusal if it wins after our initial lookup.
            if self
                .store
                .find_principal_by_identity(&identity)
                .await?
                .is_some_and(|p| p.id != primary.id)
            {
                return Err(Error::IdentityInUse);
            }
            return Err(e);
        }
        self.presence_profile_changed(&primary).await;
        if previous.as_ref() != Some(&identity) {
            crate::publish_event(
                self.event_bus.as_ref(),
                crate::principal_identity_changed_event(&primary.id, Some(&identity)),
            )
            .await;
        }
        Ok(primary)
    }

    /// Unlink the primary principal: clear its identity triple (and the
    /// legacy github projection) together with the cached profile fields
    /// that belonged to that account, and publish
    /// `principal:identity-changed { identity: null }`. A row that is not
    /// linked stays as is and publishes nothing. The caller holds the
    /// [`IdentityTransitionLock`] like every identity write (and has
    /// revalidated the re-key under it); being the explicit re-key the
    /// setting authorises, it is admitted while the identity is locked.
    async fn unlink_primary_identity_locked(&self, principal: Principal) -> Result<()> {
        let principal = self.store.get_principal(&principal.id).await?;
        if principal.identity_key().is_none() {
            return Ok(());
        }
        let mut updated = principal.clone();
        updated.set_github_user_id(None);
        updated.login = None;
        updated.display_name = None;
        updated.avatar_url = None;
        updated.updated_at = now_iso();
        let check = IdentityWriteCheck {
            expected: principal.identity_key(),
            refuse_if_locked: false,
        };
        self.store
            .upsert_principal_checked(&updated, &check)
            .await?;
        self.presence_profile_changed(&updated).await;
        crate::publish_event(
            self.event_bus.as_ref(),
            crate::principal_identity_changed_event(&updated.id, None),
        )
        .await;
        Ok(())
    }

    /// True once the primary identity is load-bearing: another principal
    /// row exists or an invite is open (multiplayer w4).
    pub(crate) async fn primary_identity_locked(&self) -> Result<bool> {
        Ok(self.store.count_principals().await? > 1
            || self.store.count_open_workspace_invites().await? > 0)
    }

    /// The pre-persist hook `github.connect` installs on its device flow
    /// (multiplayer w4): the granted token's account is resolved through
    /// the token-bound client before the engine writes the token. An
    /// existing identity stays selected; the legacy same-provider account
    /// swap guard still refuses another account while the identity is
    /// locked. A previously unlinked primary may acquire its initial
    /// identity. A failed `GET /user` refuses the
    /// grant only while locked: unverifiable is unsafe exactly when there is
    /// something to protect. Every other failure — the lock state or the
    /// principal row unreadable, the initial apply failing — refuses too.
    ///
    /// The whole decision runs under the [`IdentityTransitionLock`], and an
    /// admission hands that lock back to the flow as its
    /// [`IdentityLease`](intent_sourcecontrol::device_flow::IdentityLease),
    /// held until the token write completes: the lock state consulted here
    /// (including by the failed-`GET /user` fallback) cannot change, and no
    /// other switch can interleave, between the verdict and the credential
    /// landing on disk.
    pub(crate) fn connect_identity_guard(
        &self,
    ) -> intent_sourcecontrol::device_flow::IdentityGuard {
        let this = self.clone();
        Arc::new(
            move |client: Arc<dyn intent_sourcecontrol::SourceControl>| {
                let this = this.clone();
                Box::pin(async move {
                    let transition = (*this.identity_transition).clone().lock_owned().await;
                    let primary = this
                        .store
                        .get_primary_principal()
                        .await
                        .map_err(|e| format!("primary principal unavailable: {e}"))?;
                    let lease: intent_sourcecontrol::device_flow::IdentityLease =
                        Box::new(transition);
                    match client.get_user().await {
                        Ok(user) => {
                            if let Some(current) = primary.identity_key() {
                                // Repository reconnection does not select a new
                                // collaboration identity. Retain the existing
                                // same-forge reconnect refusal while load-bearing.
                                if current.provider == "github"
                                    && Some(current) != ForgeUser::github(&user).identity
                                    && this
                                        .primary_identity_locked()
                                        .await
                                        .map_err(|e| e.to_string())?
                                {
                                    return Err("repository account differs from the locked primary identity".into());
                                }
                                return Ok(lease);
                            }
                            match this.apply_primary_identity_locked(primary, &user).await {
                                Ok(_) => Ok(lease),
                                Err(Error::Invite(InviteErrorKind::IdentityLocked)) => {
                                    Err(format!(
                                "authorized as GitHub account {} while collaborators or open \
                             invites depend on the current identity; disconnect them first",
                                user.login
                            ))
                                }
                                Err(e) => {
                                    tracing::warn!(error = %e, "github.connect: identity apply failed");
                                    Err(format!(
                                        "could not apply the authorized GitHub identity: {e}"
                                    ))
                                }
                            }
                        }
                        Err(e) => {
                            if this.primary_identity_locked().await.unwrap_or(true) {
                                Err(format!(
                                    "could not verify the authorized GitHub account ({e}) while \
                                 the primary identity is locked"
                                ))
                            } else {
                                Ok(lease)
                            }
                        }
                    }
                })
            },
        )
    }

    /// Persist a fetched GitHub profile onto the primary principal's row,
    /// subject to the reconnect guard described on
    /// [`Self::refresh_primary_identity`]. While locked, only a profile
    /// carrying the cached stable account id is applied: a different id
    /// and a missing one (an unverifiable account) are both refused, and a
    /// lock state that cannot be read propagates as an error rather than
    /// admitting the change. The lock check and the write run under the
    /// [`IdentityTransitionLock`], so no invite is minted in between, and
    /// the cached identity is re-read under that lock: `principal` is the
    /// caller's snapshot, which a switch that landed while `GET /user` was
    /// in flight may have outdated, and a stale snapshot never decides the
    /// same-account check. Past the lock check, when the re-read row names
    /// an account that matches neither the snapshot nor the fetched
    /// profile, the row moved to another account while `GET /user` was in
    /// flight and the profile describes the old one: nothing is written
    /// and the current row is returned unchanged (intent-hq/intent#5551).
    /// A stale snapshot whose fetched profile *is* the current account
    /// still refreshes it.
    /// A persisted change is pushed into the presence profile cache
    /// ([`Self::presence_profile_changed`]) so a roster that already lists
    /// the principal is renamed without a reconnect.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) async fn apply_primary_identity(
        &self,
        principal: Principal,
        user: &UserIdentity,
    ) -> Result<Principal> {
        self.apply_primary_forge_identity(principal, &ForgeUser::github(user))
            .await
    }

    /// [`Self::apply_primary_identity`] for a caller that already holds the
    /// [`IdentityTransitionLock`] (the connect guard, which keeps it across
    /// the token write). Re-reads the current row under that lock exactly
    /// as the locking variant does. The connect guard reads its snapshot
    /// under the same lock immediately before `GET /user`, so the moved-row
    /// check below is a no-op for it.
    pub(crate) async fn apply_primary_identity_locked(
        &self,
        principal: Principal,
        user: &intent_sourcecontrol::UserIdentity,
    ) -> Result<Principal> {
        self.apply_primary_forge_identity_locked(principal, &ForgeUser::github(user))
            .await
    }

    /// [`Self::apply_primary_identity`] for an account on any forge.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) async fn apply_primary_forge_identity(
        &self,
        principal: Principal,
        user: &ForgeUser,
    ) -> Result<Principal> {
        let _transition = self.identity_transition.lock().await;
        self.apply_primary_forge_identity_locked(principal, user)
            .await
    }

    /// Whether replacing the cached `current` identity by `fetched` is the
    /// explicit re-key the `identity.provider` setting authorises: the
    /// setting names the fetched forge and the cached identity is on another
    /// one (or there is none). A same-forge account swap is never explicit —
    /// the identity lock keeps blocking it.
    fn is_explicit_rekey(
        &self,
        current: Option<&PrincipalIdentity>,
        fetched: &PrincipalIdentity,
    ) -> bool {
        self.identity_provider_setting()
            .is_some_and(|setting| setting == fetched.provider)
            && current.is_none_or(|c| c.provider != fetched.provider)
    }

    /// [`Self::apply_primary_forge_identity`] for a caller that already
    /// holds the [`IdentityTransitionLock`]. A replaced triple (a linked
    /// identity gave way to a different one) publishes
    /// `principal:identity-changed`.
    pub(crate) async fn apply_primary_forge_identity_locked(
        &self,
        principal: Principal,
        user: &ForgeUser,
    ) -> Result<Principal> {
        let snapshot = principal.identity_key();
        let principal = self.store.get_principal(&principal.id).await?;
        let current = principal.identity_key();
        let same_account = current.is_some() && current == user.identity;
        // Applied only while the identity is unlocked, unless it keeps the
        // account or is the explicit re-key the setting authorises.
        let needs_unlocked = !same_account
            && !user
                .identity
                .as_ref()
                .is_some_and(|fetched| self.is_explicit_rekey(current.as_ref(), fetched));
        if needs_unlocked && self.primary_identity_locked().await? {
            tracing::warn!(
                cached_identity = ?current,
                fetched_identity = ?user.identity,
                "primary identity changed or is unverifiable while other \
                 principals or open invites exist; keeping the cached identity"
            );
            return Err(Error::Invite(InviteErrorKind::IdentityLocked));
        }
        if current != snapshot && current != user.identity {
            tracing::info!(
                snapshot_identity = ?snapshot,
                current_identity = ?current,
                fetched_identity = ?user.identity,
                "primary identity changed while the forge user fetch was in flight; \
                 keeping the current identity"
            );
            return Ok(principal);
        }
        let mut updated = principal.clone();
        match user.identity.clone() {
            Some(identity) => updated.set_identity(identity),
            None => updated.set_github_user_id(None),
        }
        updated.login = Some(user.login.clone());
        updated.display_name = user.display_name.clone();
        updated.avatar_url = user.avatar_url.clone();
        if updated == principal {
            return Ok(principal);
        }
        updated.updated_at = now_iso();
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(park) = self.delivery_guards.identity.write.get() {
            park.pause().await;
        }
        // The lock state and the row are checked again in the write's own
        // transaction: the identity lock orders this process only, and
        // another process may mint an invite or switch the row meanwhile.
        let check = IdentityWriteCheck {
            expected: current.clone(),
            refuse_if_locked: needs_unlocked,
        };
        self.store
            .upsert_principal_checked(&updated, &check)
            .await?;
        self.presence_profile_changed(&updated).await;
        // A replaced triple publishes; so does the first link when the
        // `identity.provider` setting selected it (re-linking an unlinked
        // primary). The implied first link of a fresh daemon does not.
        if updated.identity != current {
            if let Some(identity) = &updated.identity {
                if current.is_some() || self.is_explicit_rekey(None, identity) {
                    crate::publish_event(
                        self.event_bus.as_ref(),
                        crate::principal_identity_changed_event(&updated.id, Some(identity)),
                    )
                    .await;
                }
            }
        }
        Ok(updated)
    }

    /// Attach the membership summary to one `workspace.get` row, relative
    /// to the current caller (one SQL query; a failure omits the fields),
    /// and on an orchestrator its home (one more).
    pub(crate) async fn attach_workspace_membership(&self, ws: &mut Workspace) {
        let viewer = caller_principal_id(&self.store).await.ok().flatten();
        match self
            .store
            .workspace_membership_summaries(viewer.as_ref(), std::slice::from_ref(&ws.id))
            .await
        {
            Ok(mut map) => ws.membership = map.remove(&ws.id),
            Err(e) => tracing::debug!(error = %e, "workspace.get: membership summary failed"),
        }
        if self.workspace_homes() {
            match self.store.get_shown_workspace_home(&ws.id).await {
                Ok(home) => {
                    ws.home = home.map(|mut home| {
                        // The one request-safe read of the setup status
                        // (the row a workspace write replies with); every
                        // other access still trips `home_setups`. A replica
                        // opens no home, so its row carries no setup in
                        // progress (`home_setup_status`): the owner's
                        // events carry it.
                        if !self.is_replica() {
                            intent_core::request_scope::ProcessLocal::accepted_read(
                                &self.home_setups,
                                "home_setup_status",
                            )
                            .attach(&ws.id, &mut home, false);
                        }
                        Box::new(home)
                    });
                }
                Err(e) => tracing::debug!(error = %e, "workspace.get: home failed"),
            }
        }
    }

    /// Attach membership summaries to `workspace.list` rows in one query
    /// scoped to exactly the rows being returned (an empty list issues none),
    /// and on an orchestrator their homes (one more).
    pub(crate) async fn attach_workspace_memberships(&self, list: &mut [Workspace]) {
        if list.is_empty() {
            return;
        }
        let viewer = caller_principal_id(&self.store).await.ok().flatten();
        let ids: Vec<WorkspaceId> = list.iter().map(|ws| ws.id.clone()).collect();
        match self
            .store
            .workspace_membership_summaries(viewer.as_ref(), &ids)
            .await
        {
            Ok(mut map) => {
                for ws in list.iter_mut() {
                    ws.membership = map.remove(&ws.id);
                }
            }
            Err(e) => tracing::debug!(error = %e, "workspace.list: membership summary failed"),
        }
        if self.workspace_homes() {
            match self.store.list_shown_workspace_homes().await {
                Ok(mut homes) => {
                    for ws in list.iter_mut() {
                        ws.home = homes.remove(&ws.id).map(|mut home| {
                            self.home_setups.attach(&ws.id, &mut home, false);
                            Box::new(home)
                        });
                    }
                }
                Err(e) => tracing::debug!(error = %e, "workspace.list: homes failed"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::pr::StubForge;
    use crate::tests::{workspace, TempDb};
    use intent_core::{with_caller, AgentId};
    use std::sync::atomic::Ordering;

    fn wire(principal_id: &PrincipalId) -> Caller {
        Caller::Wire {
            principal_id: principal_id.clone(),
            host_role: intent_core::HostRole::Guest,
        }
    }

    fn queued_entry(user_origin: bool, metadata: Option<Value>) -> crate::agent_ops::QueuedMessage {
        let mut entry: crate::agent_ops::QueuedMessage = serde_json::from_value(json!({
            "id": "qm-edit",
            "turnId": "qm-edit",
            "content": "draft",
            "queuedAt": now_iso(),
            "editing": false,
            "persisted": false,
            "requeuedAfterFailure": false,
            "interruptPriority": false,
        }))
        .expect("queued entry");
        entry.user_origin = user_origin;
        entry.message_metadata = metadata;
        entry
    }

    /// The queued-edit sender step keeps the edit path's rule: only a
    /// person's edit of an entry a person wrote is restamped and annotated,
    /// each combined contribution keeps its own stamp, a rejected restamp
    /// leaves the replacement text untouched, and the preamble is applied
    /// once.
    #[tokio::test]
    async fn queued_edit_sender_restamps_and_annotates_only_human_entries() {
        let editor = PrincipalId::new();
        let contributions = json!([{ "fromPrincipalId": "earlier-author" }]);
        let human = queued_entry(
            false,
            Some(json!({
                FROM_PRINCIPAL_ID_KEY: "original-author",
                "fromAgentId": "spoofed",
                crate::agent_ops::MERGED_MESSAGE_METADATA_KEY: contributions.clone(),
            })),
        );
        let person = QueuedEditSender {
            person: true,
            preamble: Some("[From Editor]".into()),
        };
        with_caller(wire(&editor), async {
            let mut content = "edited".to_string();
            let QueuedEditMetadata::Replace(Some(metadata)) =
                person.attribute(&human, &mut content).expect("restamp")
            else {
                panic!("a human entry is restamped");
            };
            assert_eq!(metadata[FROM_PRINCIPAL_ID_KEY], json!(editor.as_str()));
            assert!(metadata.get("fromAgentId").is_none());
            assert_eq!(
                metadata[crate::agent_ops::MERGED_MESSAGE_METADATA_KEY],
                contributions
            );
            assert_eq!(content, "[From Editor]\n\nedited");
            person.attribute(&human, &mut content).expect("again");
            assert_eq!(content, "[From Editor]\n\nedited", "preamble applied once");

            let automatic = queued_entry(false, Some(json!({ "source": "system" })));
            let mut content = "edited".to_string();
            assert_eq!(
                person.attribute(&automatic, &mut content).expect("ok"),
                QueuedEditMetadata::Keep
            );
            assert_eq!(content, "edited");

            let scalar = queued_entry(true, Some(json!("legacy")));
            let mut content = "edited".to_string();
            assert!(person.attribute(&scalar, &mut content).is_err());
            assert_eq!(
                content, "edited",
                "a rejected restamp leaves the text alone"
            );
        })
        .await;

        let owner = QueuedEditSender {
            person: true,
            preamble: None,
        };
        with_caller(wire(&editor), async {
            let mut content = "edited".to_string();
            let QueuedEditMetadata::Replace(Some(metadata)) =
                owner.attribute(&human, &mut content).expect("restamp")
            else {
                panic!("an owner's edit of a human entry is restamped");
            };
            assert_eq!(metadata[FROM_PRINCIPAL_ID_KEY], json!(editor.as_str()));
            assert_eq!(content, "edited", "the owner gets no preamble");
        })
        .await;

        let not_person = QueuedEditSender {
            person: false,
            preamble: None,
        };
        let mut content = "edited".to_string();
        assert_eq!(
            not_person.attribute(&human, &mut content).expect("ok"),
            QueuedEditMetadata::Keep
        );
        assert_eq!(content, "edited");
    }

    fn principal(login: &str) -> Principal {
        Principal {
            id: PrincipalId::new(),
            identity: None,
            github_user_id: None,
            login: Some(login.to_string()),
            display_name: Some(format!("{login} name")),
            avatar_url: Some(format!("https://example.test/{login}.png")),
            is_primary: false,
            created_at: now_iso(),
            updated_at: now_iso(),
        }
    }

    /// `principal.list`: the daemon (and the administrator) get every
    /// non-primary principal with an active credential — full profile
    /// fields, `githubUserId` and the neutral `identity` triple included
    /// (the store dual-writes the github triple for a `github_user_id`-only
    /// upsert), oldest first — while the primary
    /// principal and a guest whose credentials were all revoked are omitted.
    /// A guest wire caller is `Forbidden`, whatever its workspace roles;
    /// an agent passes like the daemon.
    #[intent_test_macros::daemon_test]
    async fn principal_list_lists_credentialed_people_and_refuses_guests() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let primary = store.get_primary_principal().await.expect("primary");
        store
            .insert_principal_credential(&primary.id, &"0".repeat(64))
            .await
            .expect("primary credential");
        let mut active = principal("active");
        active.github_user_id = Some(42);
        let mut revoked = principal("revoked");
        revoked.created_at = "2026-01-01T00:00:00Z".to_string();
        let uncredentialed = principal("never");
        for p in [&active, &revoked, &uncredentialed] {
            store.upsert_principal(p).await.expect("upsert");
        }
        store
            .insert_principal_credential(&active.id, &"1".repeat(64))
            .await
            .expect("active credential");
        store
            .insert_principal_credential(&revoked.id, &"2".repeat(64))
            .await
            .expect("revoked credential");
        store
            .revoke_all_principal_credentials(&revoked.id)
            .await
            .expect("revoke");
        let services = Services::new_isolated(store);

        let listed = services.principal_list_op().await.expect("daemon lists");
        assert_eq!(
            listed,
            json!({ "principals": [{
                "principalId": active.id.0,
                "login": "active",
                "displayName": "active name",
                "avatarUrl": "https://example.test/active.png",
                "githubUserId": 42,
                "hostRole": "guest",
                "identity": {
                    "provider": "github",
                    "host": "github.com",
                    "externalUserId": "42",
                },
            }] })
        );

        let administrator = Caller::Wire {
            principal_id: primary.id.clone(),
            host_role: intent_core::HostRole::Owner,
        };
        let as_admin = with_caller(administrator, services.principal_list_op()).await;
        assert_eq!(as_admin.expect("administrator lists"), listed);
        let agent = Caller::Agent {
            agent_id: AgentId::new(),
        };
        let as_agent = with_caller(agent, services.principal_list_op()).await;
        assert_eq!(as_agent.expect("agent lists"), listed);

        let refused = with_caller(wire(&active.id), services.principal_list_op())
            .await
            .unwrap_err();
        assert!(
            matches!(refused, Error::Forbidden(ref m) if m.contains("principal.list")),
            "{refused:?}"
        );
        assert_eq!(refused.code(), -32003);
    }

    /// Only the daemon's own composed sends may name a lineage sender: a
    /// caller-supplied `lineage_message` / `chief_message` type or
    /// `fromWorkspaceId` is dropped from an agent's or nobody's send, while
    /// the composed send keeps them.
    #[tokio::test]
    async fn turn_sender_drops_caller_supplied_lineage_attribution() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let primary = store.get_primary_principal().await.expect("primary");
        let services = Services::new_isolated(store);
        let agent = AgentId::new();
        let forged = |kind: &str| {
            json!({
                "type": kind,
                "fromAgentId": agent.as_str(),
                "fromAgentName": "Builder, workspace other \"Elsewhere\"",
                "fromWorkspaceId": "other",
                "senderVerified": true,
                "keep": 1,
            })
        };
        let (services, ws) = (&services, &ws);
        let attribute = |metadata: Value| async move {
            let sender = TurnSender::for_origin(false);
            services
                .attribute_turn_sender(
                    &sender,
                    TurnTarget::Workspace(ws),
                    TurnText::Derived,
                    Some(metadata),
                )
                .await
        };
        let as_agent = Caller::Agent {
            agent_id: agent.clone(),
        };

        for kind in ["lineage_message", "chief_message"] {
            let sent = with_caller(as_agent.clone(), attribute(forged(kind)))
                .await
                .expect("agent send")
                .expect("metadata");
            assert_eq!(sent["type"], json!("agent_message"), "{kind}: {sent}");
            assert!(sent.get("fromWorkspaceId").is_none(), "{kind}: {sent}");
            assert!(sent.get("senderVerified").is_none(), "{kind}: {sent}");
            assert_eq!(sent["fromAgentId"], json!(agent.as_str()));
            assert_eq!(sent["keep"], json!(1));

            let sent = attribute(forged(kind))
                .await
                .expect("unbound send")
                .expect("metadata");
            assert!(sent.get("type").is_none(), "{kind}: {sent}");
            assert!(sent.get("fromWorkspaceId").is_none(), "{kind}: {sent}");
            assert!(sent.get("fromAgentId").is_none(), "{kind}: {sent}");
            assert!(sent.get("senderVerified").is_none(), "{kind}: {sent}");
            assert_eq!(sent["keep"], json!(1));

            let person = with_caller(wire(&primary.id), async {
                services
                    .attribute_turn_sender(
                        &TurnSender::current(),
                        TurnTarget::Workspace(ws),
                        TurnText::Derived,
                        Some(forged(kind)),
                    )
                    .await
            })
            .await
            .expect("person send")
            .expect("metadata");
            assert!(person.get("type").is_none(), "{kind}: {person}");
            assert!(person.get("fromWorkspaceId").is_none(), "{kind}: {person}");
            assert!(person.get("senderVerified").is_none(), "{kind}: {person}");

            let appended = strip_appended_attribution(Some(forged(kind))).expect("metadata");
            assert!(appended.get("type").is_none(), "{kind}: {appended}");
            assert!(
                appended.get("fromWorkspaceId").is_none(),
                "{kind}: {appended}"
            );
            assert!(
                appended.get("senderVerified").is_none(),
                "{kind}: {appended}"
            );
            assert_eq!(appended["keep"], json!(1));
        }

        let composed = with_caller(
            as_agent,
            with_composed_sender(attribute(forged("lineage_message"))),
        )
        .await
        .expect("composed send")
        .expect("metadata");
        assert_eq!(composed["type"], json!("lineage_message"));
        assert_eq!(composed["fromWorkspaceId"], json!("other"));
        assert_eq!(composed["senderVerified"], json!(true));
    }

    // --- primary identity refresh from roster reads (intent-hq/intent#5534) --

    /// A store whose primary row predates the GitHub connection (`login`
    /// `None`), one workspace the primary owns, and a `Services` talking to
    /// `sc` for identity reads.
    async fn unlinked_primary_fixture(sc: Arc<StubForge>) -> (TempDb, Services, WorkspaceId) {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let primary = store.get_primary_principal().await.expect("primary");
        assert!(primary.login.is_none(), "fixture precondition: {primary:?}");
        let services = Services::new_isolated(store).with_source_control(sc);
        (tmp, services, ws)
    }

    fn administrator(primary: &PrincipalId) -> Caller {
        Caller::Wire {
            principal_id: primary.clone(),
            host_role: intent_core::HostRole::Owner,
        }
    }

    /// Poll the primary row until the background refresh linked it (bounded;
    /// no fixed sleep — the poll yields to the spawned task each round).
    async fn wait_until_linked(store: &Store) -> Principal {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                loop {
                    let primary = store.get_primary_principal().await.expect("primary");
                    if primary.login.is_some() {
                        return primary;
                    }
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("primary identity refresh linked the row within the bound")
    }

    /// Poll until `probe` is true (bounded; yields to spawned tasks).
    async fn wait_until(probe: impl Fn() -> bool) {
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            async {
                while !probe() {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("observable outcome within the bound");
    }

    fn assert_linked_to_octocat(primary: &Principal) {
        assert_eq!(primary.login.as_deref(), Some("octocat"));
        assert_eq!(primary.display_name.as_deref(), Some("The Octocat"));
        assert_eq!(
            primary.avatar_url.as_deref(),
            Some("https://avatars.example/u/1")
        );
        assert_eq!(primary.github_user_id, Some(583_231));
    }

    /// `principal.list` (administrator) triggers the same refresh
    /// `workspace.members.list` does even though its rows never include the
    /// primary: the cached (empty) roster is served and the primary row is
    /// then persisted with the `GET /user` profile.
    #[tokio::test]
    async fn principal_list_refreshes_unlinked_primary_identity_off_path() {
        let sc = Arc::new(StubForge::default());
        let (_tmp, services, _ws) = unlinked_primary_fixture(sc.clone()).await;
        let primary_id = services
            .store
            .get_primary_principal()
            .await
            .expect("primary")
            .id;

        let listed = with_caller(administrator(&primary_id), services.principal_list_op())
            .await
            .expect("principal.list");
        assert_eq!(listed, json!({ "principals": [] }));

        let linked = wait_until_linked(&services.store).await;
        assert_linked_to_octocat(&linked);
        assert_eq!(sc.get_user_calls.load(Ordering::SeqCst), 1);
    }

    /// One refresh per [`IDENTITY_REFRESH_INTERVAL`] across all trigger
    /// sites: after `principal.list` spawned it, a `workspace.members.list`
    /// and a second `principal.list` inside the window (with the row forced
    /// back to unlinked, so the trigger condition holds again) do not
    /// refresh, and the first trigger stamped the refresh instant. (The stub
    /// counts `get_user` calls, one per refresh, as on the real forge.)
    #[intent_test_macros::daemon_test]
    async fn roster_identity_refresh_is_rate_limited_per_process() {
        let sc = Arc::new(StubForge::default());
        let (_tmp, services, ws) = unlinked_primary_fixture(sc.clone()).await;
        let primary_id = services
            .store
            .get_primary_principal()
            .await
            .expect("primary")
            .id;

        with_caller(administrator(&primary_id), services.principal_list_op())
            .await
            .expect("principal.list");
        let stamped_at = *services.principal_identity_refreshed_at.lock().await;
        assert!(stamped_at.is_some(), "first trigger stamps the instant");
        let mut linked = wait_until_linked(&services.store).await;
        assert_eq!(sc.get_user_calls.load(Ordering::SeqCst), 1);

        linked.login = None;
        services
            .store
            .upsert_principal(&linked)
            .await
            .expect("unlink again");
        with_caller(
            administrator(&linked.id),
            services.workspace_members_list_op(&ws),
        )
        .await
        .expect("members.list within the window");
        with_caller(administrator(&linked.id), services.principal_list_op())
            .await
            .expect("principal.list within the window");
        tokio::task::yield_now().await;
        assert_eq!(
            sc.get_user_calls.load(Ordering::SeqCst),
            1,
            "no second fetch inside the refresh window"
        );
        assert_eq!(
            *services.principal_identity_refreshed_at.lock().await,
            stamped_at,
            "the stamp is untouched by rate-limited triggers"
        );
        assert!(services
            .store
            .get_primary_principal()
            .await
            .expect("primary")
            .login
            .is_none());
    }

    /// An already-linked primary triggers nothing from either read.
    #[intent_test_macros::daemon_test]
    async fn roster_reads_skip_refresh_for_linked_primary() {
        let sc = Arc::new(StubForge::default());
        let (_tmp, services, ws) = unlinked_primary_fixture(sc.clone()).await;
        let mut primary = services
            .store
            .get_primary_principal()
            .await
            .expect("primary");
        primary.login = Some("already".into());
        services
            .store
            .upsert_principal(&primary)
            .await
            .expect("link");

        with_caller(
            administrator(&primary.id),
            services.workspace_members_list_op(&ws),
        )
        .await
        .expect("members.list");
        with_caller(administrator(&primary.id), services.principal_list_op())
            .await
            .expect("principal.list");
        tokio::task::yield_now().await;

        assert_eq!(sc.get_user_calls.load(Ordering::SeqCst), 0);
        assert_eq!(sc.check_auth_calls.load(Ordering::SeqCst), 0);
        assert!(services
            .principal_identity_refreshed_at
            .lock()
            .await
            .is_none());
        assert_eq!(
            services
                .store
                .get_primary_principal()
                .await
                .expect("primary")
                .login
                .as_deref(),
            Some("already")
        );
    }

    /// GitHub auth not configured: `principal.list` spawns the refresh (the
    /// instant is stamped, the typed `GET /user` probe rejected as
    /// `NotConnected`; `check_auth` is not consulted) and the row stays
    /// unlinked — the read itself is unaffected.
    #[intent_test_macros::daemon_test]
    async fn principal_list_leaves_primary_unlinked_without_github_auth() {
        let sc = Arc::new(StubForge::unauthenticated());
        let (_tmp, services, _ws) = unlinked_primary_fixture(sc.clone()).await;
        let primary_id = services
            .store
            .get_primary_principal()
            .await
            .expect("primary")
            .id;

        with_caller(administrator(&primary_id), services.principal_list_op())
            .await
            .expect("principal.list");
        assert!(services
            .principal_identity_refreshed_at
            .lock()
            .await
            .is_some());
        wait_until(|| sc.get_user_calls.load(Ordering::SeqCst) >= 1).await;
        assert_eq!(sc.check_auth_calls.load(Ordering::SeqCst), 0);
        let primary = services
            .store
            .get_primary_principal()
            .await
            .expect("primary");
        assert!(primary.login.is_none(), "{primary:?}");
        assert!(primary.github_user_id.is_none());
    }

    // --- primary identity refresh at daemon startup (intent-hq/intent#5534) --

    /// The composition root runs startup work under `Caller::Daemon`.
    async fn boot(services: &Services) {
        with_caller(
            Caller::Daemon,
            services.refresh_primary_identity_at_startup(),
        )
        .await;
    }

    /// Boot with an unlinked primary: the startup entry point spawns the
    /// refresh and the row is persisted with the `GET /user` profile without
    /// any RPC op being called.
    #[intent_test_macros::daemon_test]
    async fn startup_refreshes_unlinked_primary_identity_off_path() {
        let sc = Arc::new(StubForge::default());
        let (_tmp, services, _ws) = unlinked_primary_fixture(sc.clone()).await;

        boot(&services).await;
        assert!(
            services
                .principal_identity_refreshed_at
                .lock()
                .await
                .is_some(),
            "startup trigger stamps the refresh instant"
        );

        let linked = wait_until_linked(&services.store).await;
        assert_linked_to_octocat(&linked);
        assert_eq!(sc.get_user_calls.load(Ordering::SeqCst), 1);
    }

    /// GitHub auth not configured at boot: the typed `GET /user` probe is
    /// rejected as `NotConnected` (`check_auth` is not consulted) and the
    /// row stays unlinked; startup itself is unaffected.
    #[intent_test_macros::daemon_test]
    async fn startup_leaves_primary_unlinked_without_github_auth() {
        let sc = Arc::new(StubForge::unauthenticated());
        let (_tmp, services, _ws) = unlinked_primary_fixture(sc.clone()).await;

        boot(&services).await;
        wait_until(|| sc.get_user_calls.load(Ordering::SeqCst) >= 1).await;
        assert_eq!(sc.check_auth_calls.load(Ordering::SeqCst), 0);
        let primary = services
            .store
            .get_primary_principal()
            .await
            .expect("primary");
        assert!(primary.login.is_none(), "{primary:?}");
        assert!(primary.github_user_id.is_none());
    }

    /// An already-linked primary spawns nothing at boot.
    #[intent_test_macros::daemon_test]
    async fn startup_skips_refresh_for_linked_primary() {
        let sc = Arc::new(StubForge::default());
        let (_tmp, services, _ws) = unlinked_primary_fixture(sc.clone()).await;
        let mut primary = services
            .store
            .get_primary_principal()
            .await
            .expect("primary");
        primary.login = Some("already".into());
        services
            .store
            .upsert_principal(&primary)
            .await
            .expect("link");

        boot(&services).await;
        tokio::task::yield_now().await;

        assert!(services
            .principal_identity_refreshed_at
            .lock()
            .await
            .is_none());
        assert_eq!(sc.get_user_calls.load(Ordering::SeqCst), 0);
        assert_eq!(sc.check_auth_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            services
                .store
                .get_primary_principal()
                .await
                .expect("primary")
                .login
                .as_deref(),
            Some("already")
        );
    }

    /// The startup trigger and the roster reads share the one refresh per
    /// [`IDENTITY_REFRESH_INTERVAL`]: a `workspace.members.list` inside the
    /// window refreshes nothing more — exactly one refresh (one stub
    /// `get_user`) in total.
    #[intent_test_macros::daemon_test]
    async fn startup_and_members_list_share_one_refresh_per_interval() {
        let sc = Arc::new(StubForge::default());
        let (_tmp, services, ws) = unlinked_primary_fixture(sc.clone()).await;

        boot(&services).await;
        let stamped_at = *services.principal_identity_refreshed_at.lock().await;
        assert!(stamped_at.is_some());
        let mut linked = wait_until_linked(&services.store).await;
        assert_eq!(sc.get_user_calls.load(Ordering::SeqCst), 1);

        linked.login = None;
        services
            .store
            .upsert_principal(&linked)
            .await
            .expect("unlink again");
        with_caller(
            administrator(&linked.id),
            services.workspace_members_list_op(&ws),
        )
        .await
        .expect("members.list within the window");
        tokio::task::yield_now().await;
        assert_eq!(
            sc.get_user_calls.load(Ordering::SeqCst),
            1,
            "members.list inside the startup refresh window does not fetch again"
        );
        assert_eq!(
            *services.principal_identity_refreshed_at.lock().await,
            stamped_at
        );
    }

    /// A wire caller's principal overwrites a client-supplied stamp, is
    /// added to a bare payload, and materializes an absent one; every other
    /// key passes through.
    #[tokio::test]
    async fn stamp_overwrites_client_value_under_wire_caller() {
        let me = PrincipalId::new();
        let (spoofed, bare, absent) = with_caller(wire(&me), async {
            (
                stamp_principal_attribution(Some(
                    json!({ "fromPrincipalId": "someone-else", "kind": "reply" }),
                ))
                .unwrap(),
                stamp_principal_attribution(Some(json!({ "kind": "reply" }))).unwrap(),
                stamp_principal_attribution(None).unwrap(),
            )
        })
        .await;
        assert_eq!(
            spoofed,
            Some(json!({ "fromPrincipalId": me.0, "kind": "reply" }))
        );
        assert_eq!(
            bare,
            Some(json!({ "fromPrincipalId": me.0, "kind": "reply" }))
        );
        assert_eq!(absent, Some(json!({ "fromPrincipalId": me.0 })));
    }

    /// A non-object payload cannot carry the stamp: it is rejected as
    /// `InvalidParams` for every caller kind instead of slipping past the
    /// stamp (which would credit a human send to the workspace fallback).
    #[tokio::test]
    async fn stamp_rejects_non_object_metadata_for_every_caller() {
        let me = PrincipalId::new();
        for payload in [json!("x"), json!([]), json!(7), json!(true)] {
            let wire_err = with_caller(wire(&me), {
                let payload = payload.clone();
                async move { stamp_principal_attribution(Some(payload)) }
            })
            .await;
            assert!(
                matches!(wire_err, Err(Error::InvalidParams(ref m)) if m == "messageMetadata must be an object"),
                "wire caller, payload {payload}: {wire_err:?}"
            );
            let daemon_err = with_caller(Caller::Daemon, {
                let payload = payload.clone();
                async move { stamp_principal_attribution(Some(payload)) }
            })
            .await;
            assert!(
                matches!(daemon_err, Err(Error::InvalidParams(_))),
                "daemon caller, payload {payload}: {daemon_err:?}"
            );
            assert!(
                matches!(
                    stamp_principal_attribution(Some(payload.clone())),
                    Err(Error::InvalidParams(_))
                ),
                "unbound caller, payload {payload}"
            );
        }
        assert!(carries_principal_stamp(Some(
            &json!({ "fromPrincipalId": me.0 })
        )));
        assert!(!carries_principal_stamp(Some(
            &json!({ "fromAgentId": "a" })
        )));
        assert!(!carries_principal_stamp(None));
    }

    /// Agents, the daemon and an unbound context are not people: a
    /// client-supplied stamp is stripped and nothing is added.
    #[tokio::test]
    async fn stamp_strips_for_agent_daemon_and_unbound_callers() {
        let spoofed = || {
            Some(
                json!({ "fromPrincipalId": "someone-else", "kind": "reply", "fromAgentId":"agent-sender", "fromAgentName":"Sender" }),
            )
        };
        let agent = with_caller(
            Caller::Agent {
                agent_id: AgentId::new(),
            },
            async { stamp_principal_attribution(spoofed()).unwrap() },
        )
        .await;
        let daemon = with_caller(Caller::Daemon, async {
            stamp_principal_attribution(spoofed()).unwrap()
        })
        .await;
        let unbound = stamp_principal_attribution(spoofed()).unwrap();
        for (label, got) in [("agent", agent), ("daemon", daemon), ("unbound", unbound)] {
            assert_eq!(
                got,
                Some(
                    json!({ "kind": "reply", "fromAgentId":"agent-sender", "fromAgentName":"Sender" })
                ),
                "{label}"
            );
        }
        assert_eq!(
            with_caller(Caller::Daemon, async {
                stamp_principal_attribution(None).unwrap()
            })
            .await,
            None
        );
        assert_eq!(
            strip_principal_attribution(spoofed()),
            Some(
                json!({ "kind": "reply", "fromAgentId":"agent-sender", "fromAgentName":"Sender" })
            )
        );
    }

    /// Serve-time resolution: a stamped row credits the stamped principal
    /// (profile attached, `null`s for a vanished principal); an unstamped
    /// row credits the workspace's `legacy_author_principal_id`, else its
    /// owner. Non-user rows are never annotated.
    #[tokio::test]
    async fn resolver_prefers_stamp_then_legacy_author_then_owner() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let primary = store.get_primary_principal().await.expect("primary");
        let guest = principal("guest");
        store.upsert_principal(&guest).await.expect("guest");
        let services = Services::new_isolated(store);

        let stamped = json!({ "fromPrincipalId": guest.id.0 });
        let mut resolver = MessageAuthorResolver::new(&services, &ws);
        assert_eq!(
            resolver.resolve(Some(&stamped)).await,
            Some(json!({
                "principalId": guest.id.0,
                "login": "guest",
                "displayName": "guest name",
                "avatarUrl": "https://example.test/guest.png",
            }))
        );
        // Unstamped, no legacy author: the owner (primary by trigger).
        let owner = resolver.resolve(None).await.expect("owner fallback");
        assert_eq!(owner["principalId"], primary.id.0);
        // A stamp naming a vanished principal keeps the id, nulls the profile.
        let gone = resolver
            .resolve(Some(&json!({ "fromPrincipalId": "gone" })))
            .await
            .expect("vanished stamp still resolves");
        assert_eq!(
            gone,
            json!({ "principalId": "gone", "login": null, "displayName": null, "avatarUrl": null })
        );

        // Legacy author wins over the owner for unstamped rows.
        services
            .store
            .set_workspace_legacy_author_principal_id(&ws, Some(&guest.id))
            .await
            .expect("set legacy author");
        let mut resolver = MessageAuthorResolver::new(&services, &ws);
        let legacy = resolver.resolve(None).await.expect("legacy fallback");
        assert_eq!(legacy["principalId"], guest.id.0);

        // `attach_typed` annotates user rows only — stamped, legacy-fallback
        // and non-user alike.
        let typed_row = |role: &str, metadata: Option<Value>| intent_core::AgentMessage {
            id: format!("m-{role}"),
            agent_id: AgentId::from("agent-typed"),
            seq: 0,
            role: role.to_string(),
            content: json!([]),
            metadata,
            app_message_id: None,
            author: None,
            created_at: now_iso(),
        };
        let mut typed = vec![
            typed_row("user", Some(json!({ "fromPrincipalId": primary.id.0 }))),
            typed_row("assistant", None),
            typed_row("user", None),
        ];
        resolver.attach_typed(&mut typed).await;
        assert_eq!(
            typed[0].author.as_ref().map(|a| a["principalId"].clone()),
            Some(json!(primary.id.0))
        );
        assert_eq!(typed[1].author, None);
        assert_eq!(
            typed[2].author.as_ref().map(|a| a["principalId"].clone()),
            Some(json!(guest.id.0))
        );
        let serialized = serde_json::to_value(&typed[1]).expect("serialize");
        assert!(
            serialized.get("author").is_none(),
            "an unresolved author is omitted from the wire shape: {serialized}"
        );
    }

    /// RPC cost contract: a transcript page with D distinct authors (stamped
    /// and unstamped, known and vanished) costs ONE principal statement, not
    /// D — and rows the batch already answered never trigger a single lookup.
    #[tokio::test]
    async fn resolver_batches_a_page_into_one_principal_lookup() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let primary = store.get_primary_principal().await.expect("primary");
        let guests: Vec<Principal> = (0..3).map(|i| principal(&format!("g{i}"))).collect();
        for g in &guests {
            store.upsert_principal(g).await.expect("guest");
        }
        let services = Services::new_isolated(store);

        let row = |role: &str, metadata: Option<Value>| intent_core::AgentMessage {
            id: "m".to_string(),
            agent_id: AgentId::from("agent-typed"),
            seq: 0,
            role: role.to_string(),
            content: json!([]),
            metadata,
            app_message_id: None,
            author: None,
            created_at: now_iso(),
        };
        let author_of =
            |m: &intent_core::AgentMessage, key: &str| m.author.as_ref().map(|a| a[key].clone());

        let mut page = Vec::new();
        for g in &guests {
            for _ in 0..2 {
                page.push(row("user", Some(json!({ "fromPrincipalId": g.id.0 }))));
            }
        }
        page.push(row("user", Some(json!({ "fromPrincipalId": "gone" }))));
        page.push(row("user", None));
        page.push(row("assistant", None));
        page.push(row(
            "user",
            Some(json!({ "fromPrincipalId": primary.id.0 })),
        ));

        let mut resolver = MessageAuthorResolver::new(&services, &ws);
        resolver.attach_typed(&mut page).await;
        assert_eq!(
            resolver.principal_lookups, 1,
            "one batched statement for the whole page"
        );
        for (i, g) in guests.iter().enumerate() {
            assert_eq!(author_of(&page[2 * i], "principalId"), Some(json!(g.id.0)));
            assert_eq!(
                author_of(&page[2 * i], "login"),
                Some(json!(format!("g{i}")))
            );
        }
        assert_eq!(
            page[6].author,
            Some(
                json!({ "principalId": "gone", "login": null, "displayName": null, "avatarUrl": null })
            )
        );
        assert_eq!(
            author_of(&page[7], "principalId"),
            Some(json!(primary.id.0))
        );
        assert_eq!(page[8].author, None);
        assert_eq!(
            author_of(&page[9], "principalId"),
            Some(json!(primary.id.0))
        );

        // An empty / non-user page issues no principal statement at all.
        let mut resolver = MessageAuthorResolver::new(&services, &ws);
        resolver.attach_typed(&mut [row("assistant", None)]).await;
        assert_eq!(resolver.principal_lookups, 0);
    }

    /// Queue snapshots carry `author` on EVERY entry, resolved from
    /// `messageMetadata` with the transcript's order and shape in one batched
    /// statement: a stamped entry is its principal, an unstamped human entry
    /// (no metadata, or the user-authored `question_answers` tag) falls back
    /// to the workspace author, and agent-sent (`fromAgentId`), automatic
    /// (string `type`) and `source: "system"` entries are an explicit `null`
    /// — never an absent key.
    #[tokio::test]
    async fn resolver_attaches_author_to_queue_entries() {
        let tmp = TempDb::new();
        let store = Store::open(&tmp.path).await.expect("open store");
        let ws = WorkspaceId::new();
        store.insert_workspace(&workspace(&ws)).await.expect("ws");
        let primary = store.get_primary_principal().await.expect("primary");
        let guest = principal("guest");
        store.upsert_principal(&guest).await.expect("guest");
        let services = Services::new_isolated(store);

        let mut queue = vec![
            json!({ "id": "q1", "content": "hi", "queuedAt": now_iso(), "position": 0,
                    "messageMetadata": { "fromPrincipalId": guest.id.0 } }),
            json!({ "id": "q2", "content": "legacy", "queuedAt": now_iso(), "position": 1 }),
            json!({ "id": "q3", "content": "from agent", "queuedAt": now_iso(), "position": 2,
                    "messageMetadata": { "fromAgentId": "agent-x", "fromAgentName": "X" } }),
            json!({ "id": "q4", "content": "wake", "queuedAt": now_iso(), "position": 3,
                    "messageMetadata": { "type": "hook_dispatch" } }),
            json!({ "id": "q5", "content": "answers", "queuedAt": now_iso(), "position": 4,
                    "messageMetadata": { "type": "question_answers" } }),
            json!({ "id": "q6", "content": "dismissed", "queuedAt": now_iso(), "position": 5,
                    "messageMetadata": { "source": "system" } }),
        ];
        let mut resolver = MessageAuthorResolver::new(&services, &ws);
        resolver.attach_queue(&mut queue).await;
        assert_eq!(resolver.principal_lookups, 1, "one batched statement");
        assert!(
            queue.iter().all(|e| e.get("author").is_some()),
            "every entry carries the key: {}",
            json!(queue)
        );
        assert_eq!(
            queue[0]["author"],
            json!({ "principalId": guest.id.0, "login": "guest", "displayName": "guest name",
                    "avatarUrl": "https://example.test/guest.png" })
        );
        assert_eq!(queue[1]["author"]["principalId"], primary.id.0);
        assert_eq!(
            queue[2]["author"],
            Value::Null,
            "agent-sent entry is an explicit null: {}",
            queue[2]
        );
        assert_eq!(
            queue[3]["author"],
            Value::Null,
            "automatic wake is an explicit null: {}",
            queue[3]
        );
        assert_eq!(queue[4]["author"]["principalId"], primary.id.0);
        assert_eq!(queue[5]["author"], Value::Null, "{}", queue[5]);
        assert_eq!(
            queue[0]["messageMetadata"]["fromPrincipalId"], guest.id.0,
            "the stamp itself is untouched"
        );

        // A workspace that resolves no fallback (unknown row: no owner, no
        // legacy author) still emits the key.
        let unknown_ws = WorkspaceId::new();
        let mut queue = vec![
            json!({ "id": "q7", "content": "legacy", "queuedAt": now_iso(),
                                     "position": 0 }),
        ];
        let mut resolver = MessageAuthorResolver::new(&services, &unknown_ws);
        resolver.attach_queue(&mut queue).await;
        assert_eq!(
            queue[0]["author"],
            Value::Null,
            "unresolvable: {}",
            queue[0]
        );
    }
}
