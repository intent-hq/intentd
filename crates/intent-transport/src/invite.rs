//! Invite links and the guest join (multiplayer w4).
//!
//! Two fast paths share this module:
//!
//! - `workspace.invite.create` — served on every authenticated connection
//!   (UDS and `/ws`). The service half mints the invite; this half wraps it
//!   into the tunnel-only `intent://invite?…` link: port / fingerprint /
//!   `tc` (no `host`, **never the bearer token**) plus `inviteId` and
//!   `secret`; without a tunnel address the create is refused
//!   (`tunnel-down`). It needs the listener's own pairing
//!   snapshot ([`ServerPairingInfo`]), which the JSON-RPC router has no
//!   access to — hence a fast path, like `pairing.getInfo`.
//! - `invite.challenge` / `invite.prove` — served on the unauthenticated
//!   `/invite` endpoint ([`crate::ws`]): the gist identity proof, for a
//!   guest whose GitHub session lives in its own Intent app (the host never
//!   runs a device flow for it): `{ inviteId, secret }` previews the link
//!   and issues a short-lived nonce; `{ inviteId, secret, nonce, gistId,
//!   login }` joins once the host has read a gist owned by `login` whose
//!   proof file starts with that nonce, returning the collaborator
//!   credential exactly once in the `authorized` shape.
//! - `invite.inspect` / `invite.accept` — the other two `/invite` methods,
//!   for a guest that already holds a credential for this host:
//!   `{ inviteId, secret }` previews the link (same validation as a
//!   challenge, no nonce) and `{ inviteId, secret, credential }` joins with
//!   that credential as proof of identity, answering the same `authorized`
//!   shape. Nothing else is reachable through `/invite`.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::control::SystemControl;
use crate::events::{error_frame, error_frame_with_data, success_frame};
use crate::host_env::HostEnvironment;
use crate::pairing::encode_query_value;
use crate::server::ServerPairingInfo;
use intent_core::{
    Error, InviteErrorKind, InviteLinkBuilder, InviteLinkEnvelope, InvitePin, InviteProofClaim,
    InviteScope, ResolvedInviteLinkEnvelope, Result, WorkspaceApi, WorkspaceId,
};

/// Version of the `intent://invite` payload format (`v` query parameter and
/// the `version` field of the `workspace.invite.create` result).
pub(crate) const INVITE_PAYLOAD_VERSION: u32 = 1;

/// Human message paired with the `-32001` an `/invite` connection gets for
/// any method other than the invite methods.
pub(crate) const INVITE_ENDPOINT_ONLY_MESSAGE: &str = "the /invite endpoint serves invite.inspect, invite.accept, invite.challenge and invite.prove only";

/// Build the tunnel-only invite link:
/// `intent://invite?v=1&port=<p>&fp=<sha256>&inviteId=<id>&secret=<s>&tc=<addr>`.
/// No `host` parameter (an invite is dialed through the tunnel only); same
/// encoding rules as [`crate::pairing::build_pairing_uri`]; never carries the
/// daemon bearer token.
pub(crate) fn build_invite_uri(
    port: u16,
    fingerprint: &str,
    invite_id: &str,
    secret: &str,
    tc_address: &str,
) -> String {
    format!(
        "intent://invite?v={INVITE_PAYLOAD_VERSION}&port={port}&fp={}&inviteId={}&secret={}&tc={}",
        encode_query_value(fingerprint),
        encode_query_value(invite_id),
        encode_query_value(secret),
        encode_query_value(tc_address)
    )
}

/// Build a direct invite link for a server with public addresses and no
/// tunnel (the orchestrator):
/// `intent://invite?v=1&host=<host[,host...]>&port=<p>&fp=<sha256>&inviteId=<id>&secret=<s>`.
/// The hosts are the server's configured public names, never its bind or
/// LAN addresses.
pub(crate) fn build_direct_invite_uri(
    hosts: &[String],
    port: u16,
    fingerprint: &str,
    invite_id: &str,
    secret: &str,
) -> String {
    let hosts = hosts
        .iter()
        .map(|h| encode_query_value(h))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "intent://invite?v={INVITE_PAYLOAD_VERSION}&host={hosts}&port={port}&fp={}&inviteId={}&secret={}",
        encode_query_value(fingerprint),
        encode_query_value(invite_id),
        encode_query_value(secret),
    )
}

/// Which invite fast path a frame names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InviteMethod {
    Create,
    HostCreate,
    Inspect,
    Accept,
    Challenge,
    Prove,
}

impl InviteMethod {
    /// Served on the unauthenticated `/invite` endpoint (everything but
    /// `workspace.invite.create`, which needs an authenticated owner).
    pub(crate) fn on_invite_endpoint(self) -> bool {
        !matches!(self, InviteMethod::Create | InviteMethod::HostCreate)
    }
}

/// A classified invite request awaiting handling by the connection task.
pub(crate) struct InviteRequest {
    pub method: InviteMethod,
    pub id_present: bool,
    pub id_echo: Value,
    pub params: Value,
}

/// Classify a parsed frame as an invite fast-path request, or `None` to fall
/// through. Mirrors `pairing::classify`.
pub(crate) fn classify(value: &Value) -> Option<InviteRequest> {
    let obj = value.as_object()?;
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return None;
    }
    let method = obj.get("method").and_then(Value::as_str)?;
    let id_member = obj.get("id");
    if let Some(v) = id_member {
        if !v.is_null() && !v.is_string() && !v.is_number() {
            return None;
        }
    }
    let method = match method {
        "workspace.invite.create" => InviteMethod::Create,
        "host.invite.create" => InviteMethod::HostCreate,
        "invite.inspect" => InviteMethod::Inspect,
        "invite.accept" => InviteMethod::Accept,
        "invite.challenge" => InviteMethod::Challenge,
        "invite.prove" => InviteMethod::Prove,
        _ => return None,
    };
    Some(InviteRequest {
        method,
        id_present: id_member.is_some(),
        id_echo: id_member.cloned().unwrap_or(Value::Null),
        params: obj.get("params").cloned().unwrap_or(Value::Null),
    })
}

/// Frame a handler outcome for the request (`None` for a notification).
/// Invite refusals carry `error.data.code = <InviteErrorKind>` so a client
/// routes "expired" / "pin mismatch" / "denied" without matching on prose.
fn respond(req: &InviteRequest, result: Result<Value>) -> Option<String> {
    if !req.id_present {
        return None;
    }
    Some(match result {
        Ok(v) => success_frame(&req.id_echo, &v),
        Err(e @ Error::Invite(kind)) => error_frame_with_data(
            &req.id_echo,
            e.code(),
            &e.to_string(),
            &json!({ "code": kind.as_str() }),
        ),
        Err(e @ Error::ListenerDown) => error_frame_with_data(
            &req.id_echo,
            e.code(),
            &e.to_string(),
            &json!({ "code": "listener-down" }),
        ),
        Err(e @ Error::TunnelDown) => error_frame_with_data(
            &req.id_echo,
            e.code(),
            &e.to_string(),
            &json!({ "code": "tunnel-down" }),
        ),
        // Identity-proof refusal (host half, protocol 10.8): `data.host`
        // names the instance the host has no connection to.
        Err(ref e @ Error::IdentityUnverifiable { ref host }) => error_frame_with_data(
            &req.id_echo,
            e.code(),
            &e.to_string(),
            &json!({ "code": "identity-unverifiable", "host": host }),
        ),
        Err(e @ Error::InvalidParams(_)) => error_frame_with_data(
            &req.id_echo,
            e.code(),
            &e.to_string(),
            &json!({"code":"invalid-params"}),
        ),
        Err(e) => error_frame(&req.id_echo, e.code(), &e.to_string()),
    })
}

/// Refuse an `/invite` request the connection will not run because it
/// already has its per-connection quota of requests in flight (`flow-busy`,
/// same code the daemon-wide flow cap answers with). `None` for a
/// notification.
pub(crate) fn refuse_busy(req: &InviteRequest) -> Option<String> {
    respond(req, Err(Error::Invite(InviteErrorKind::FlowBusy)))
}

/// Secret-hashing `/invite` requests the listener admits in one burst before
/// the throttle engages. Legitimate use is a challenge and a prove per
/// invitee (a retry or two at most); the burst keeps a handful of
/// near-simultaneous joins from tripping it.
pub(crate) const INVITE_START_BURST: u32 = 8;

/// One start token is restored per this interval once the burst is spent
/// (a sustained 12 attempts per minute across every `/invite` peer).
pub(crate) const INVITE_START_REFILL: Duration = Duration::from_secs(5);

/// Listener-wide token bucket over the `/invite` requests that hash a
/// secret against the store — `invite.inspect`, `invite.accept`,
/// `invite.challenge` and `invite.prove` (which also reads GitHub).
/// The per-connection in-flight quota bounds concurrency only; this bounds
/// the *rate*, so a peer cannot enumerate links or churn nonces by
/// serialising attempts or reconnecting: the bucket lives on the listener,
/// not the connection.
#[derive(Debug)]
pub(crate) struct RedeemThrottle {
    tokens: u32,
    last_refill: Instant,
}

impl RedeemThrottle {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            tokens: INVITE_START_BURST,
            last_refill: now,
        }
    }

    /// Take one start token, refilling first for the whole intervals that
    /// elapsed since the last refill. `false` while the bucket is empty.
    pub(crate) fn try_take(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.last_refill);
        let refilled = u32::try_from(elapsed.as_millis() / INVITE_START_REFILL.as_millis())
            .unwrap_or(u32::MAX);
        if refilled > 0 {
            self.tokens = self.tokens.saturating_add(refilled).min(INVITE_START_BURST);
            self.last_refill = if self.tokens == INVITE_START_BURST {
                now
            } else {
                self.last_refill + INVITE_START_REFILL * refilled
            };
        }
        if self.tokens == 0 {
            return false;
        }
        self.tokens -= 1;
        true
    }
}

/// Shared handle to the listener's [`RedeemThrottle`].
pub(crate) type SharedRedeemThrottle = Arc<Mutex<RedeemThrottle>>;

pub(crate) fn new_redeem_throttle() -> SharedRedeemThrottle {
    Arc::new(Mutex::new(RedeemThrottle::new(Instant::now())))
}

/// True for the `/invite` requests the [`RedeemThrottle`] counts: every
/// request that hashes a secret against the store — an `invite.inspect`, an
/// `invite.accept`, an `invite.challenge`, an `invite.prove`.
pub(crate) fn hashes_secret(req: &InviteRequest) -> bool {
    match req.method {
        InviteMethod::Inspect
        | InviteMethod::Accept
        | InviteMethod::Challenge
        | InviteMethod::Prove => true,
        InviteMethod::Create | InviteMethod::HostCreate => false,
    }
}

/// Apply the start throttle to a classified `/invite` request *before* any
/// store or upstream work: `Some(frame)` is the `flow-busy` refusal to send
/// instead of running the request (`None` also for a throttled
/// notification, which is simply dropped); `Ok(())` admits it.
pub(crate) fn admit_redeem(
    req: &InviteRequest,
    throttle: &SharedRedeemThrottle,
    now: Instant,
) -> std::result::Result<(), Option<String>> {
    if !hashes_secret(req) {
        return Ok(());
    }
    let admitted = throttle
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .try_take(now);
    if admitted {
        Ok(())
    } else {
        Err(refuse_busy(req))
    }
}

fn str_param(params: &Value, key: &str) -> Result<String> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| Error::InvalidParams(format!("missing or invalid `{key}`")))
}

fn opt_str_param(params: &Value, key: &str) -> Result<Option<String>> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(Error::InvalidParams(format!("`{key}` must be a string"))),
    }
}

fn opt_u64_param(params: &Value, key: &str) -> Result<Option<u64>> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| Error::InvalidParams(format!("`{key}` must be a non-negative integer"))),
    }
}

/// The link envelope of this listener: port, fingerprint and the route
/// every `intent://invite?…` link of the daemon shares. The listener's bind
/// addresses are never part of it: the route is the tunnel address, or, on
/// a server with no tunnel, its public addresses
/// ([`ServerPairingInfo::invite_hosts`]).
/// [`link_envelope`] resolves it; [`InviteLinkEnvelope::invite_url`] formats
/// one invite's link from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LinkEnvelope {
    pub port: u16,
    pub fingerprint: String,
    pub route: InviteRoute,
}

/// How a guest dials the invite link's server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InviteRoute {
    /// Through the tailcat tunnel (`tc=`).
    Tunnel(String),
    /// Directly, to the server's public addresses (`host=`).
    Public(Vec<String>),
}

impl LinkEnvelope {
    fn hosts(&self) -> &[String] {
        match &self.route {
            InviteRoute::Tunnel(_) => &[],
            InviteRoute::Public(hosts) => hosts,
        }
    }

    fn tc_address(&self) -> Option<&str> {
        match &self.route {
            InviteRoute::Tunnel(tc) => Some(tc),
            InviteRoute::Public(_) => None,
        }
    }
}

impl InviteLinkEnvelope for LinkEnvelope {
    fn invite_url(&self, invite_id: &str, secret: &str) -> String {
        match &self.route {
            InviteRoute::Tunnel(tc) => {
                build_invite_uri(self.port, &self.fingerprint, invite_id, secret, tc)
            }
            InviteRoute::Public(hosts) => {
                build_direct_invite_uri(hosts, self.port, &self.fingerprint, invite_id, secret)
            }
        }
    }
}

/// Resolve the listener's [`LinkEnvelope`]. On `workspace.invite.create`
/// this runs BEFORE the invite is minted so a daemon nobody can dial never
/// stores an invite that cannot be redeemed: no TCP listener is
/// [`Error::ListenerDown`] (`error.data.code = "listener-down"`, like
/// `pairing.getInfo`), and neither a tunnel address nor a public address is
/// [`Error::TunnelDown`] (`error.data.code = "tunnel-down"`) — a LAN bind
/// address does not make an invite dialable.
async fn link_envelope(provider: Option<&Arc<dyn ServerPairingInfo>>) -> Result<LinkEnvelope> {
    let provider = provider.ok_or_else(|| {
        Error::Unsupported("invite links are unavailable on this listener".to_string())
    })?;
    let snapshot = provider.pairing_snapshot().await;
    let port = snapshot.port.ok_or(Error::ListenerDown)?;
    let route = if let Some(tc) = snapshot.tc_address {
        InviteRoute::Tunnel(tc)
    } else {
        let hosts = provider.invite_hosts();
        if hosts.is_empty() {
            return Err(Error::TunnelDown);
        }
        InviteRoute::Public(hosts)
    };
    let fingerprint = match provider.cert_fingerprint_override() {
        Some(fp) => fp,
        None => crate::ensure_tls_certificate(provider.data_dir())?.fingerprint256,
    };
    Ok(LinkEnvelope {
        port,
        fingerprint,
        route,
    })
}

/// The services layer's [`InviteLinkBuilder`] over a listener's pairing
/// provider: the same [`link_envelope`] `workspace.invite.create` resolves,
/// so a link rebuilt for `workspace.invite.list` is byte-identical to the
/// one minted. Resolution failures (listener down, tunnel down) are `None`
/// here — a read never fails for them.
pub struct InviteLinkResolver {
    provider: Arc<dyn ServerPairingInfo>,
}

impl InviteLinkResolver {
    #[must_use]
    pub fn new(provider: Arc<dyn ServerPairingInfo>) -> Self {
        Self { provider }
    }
}

impl InviteLinkBuilder for InviteLinkResolver {
    fn invite_link_envelope(
        &self,
    ) -> Pin<Box<dyn Future<Output = ResolvedInviteLinkEnvelope> + Send + '_>> {
        Box::pin(async move {
            link_envelope(Some(&self.provider))
                .await
                .ok()
                .map(|env| Box::new(env) as Box<dyn InviteLinkEnvelope>)
        })
    }
}

/// Handle a classified `workspace.invite.create`: params
/// `{ workspaceId, pinLogin?, expiresInSecs? }` → the service result
/// (`{ invite, secret }`) extended with `url`, `hosts` (`[]` on a tunnel
/// link; the public addresses on a direct one), `port`,
/// `fingerprint`, `version` and `tcAddress`. Owner-only in the service layer
/// (`-32003` otherwise); the secret appears exactly once, here.
/// The envelope is resolved exactly once per create and the one link it
/// formats is stamped as both the top-level `url` and `invite.url`, so the
/// two are identical by construction.
pub(crate) async fn handle_create(
    req: InviteRequest,
    api: &Arc<dyn WorkspaceApi>,
    provider: Option<&Arc<dyn ServerPairingInfo>>,
) -> Option<String> {
    let result = create_scoped_json(
        &req.params,
        api,
        provider,
        if req.method == InviteMethod::HostCreate {
            InviteScope::Host
        } else {
            InviteScope::Workspace
        },
    )
    .await;
    respond(&req, result)
}

async fn create_scoped_json(
    params: &Value,
    api: &Arc<dyn WorkspaceApi>,
    provider: Option<&Arc<dyn ServerPairingInfo>>,
    scope: InviteScope,
) -> Result<Value> {
    let (workspace_id, pin, expires_in_secs) = if scope == InviteScope::Host {
        if params.get("workspaceId").is_some() || params.get("expiresInSecs").is_some() {
            return Err(Error::InvalidParams(
                "host invitations do not accept workspaceId or expiresInSecs".into(),
            ));
        }
        (
            None,
            Some(InvitePin {
                login: str_param(params, "pinLogin")?,
                provider: Some(str_param(params, "pinProvider")?),
                host: opt_str_param(params, "pinHost")?,
            }),
            None,
        )
    } else {
        (
            Some(WorkspaceId::from(
                str_param(params, "workspaceId")?.as_str(),
            )),
            workspace_pin(params)?,
            opt_u64_param(params, "expiresInSecs")?,
        )
    };
    let envelope = link_envelope(provider).await?;
    let mut result = match workspace_id {
        Some(workspace_id) => {
            api.workspace_invite_create(workspace_id, pin, expires_in_secs)
                .await?
        }
        None => {
            api.host_invite_create(pin.expect("host pin was validated"))
                .await?
        }
    };
    let invite_id = result
        .pointer("/invite/id")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Internal("invite result carries no invite.id".to_string()))?
        .to_string();
    let secret = result
        .get("secret")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Internal("invite result carries no secret".to_string()))?
        .to_string();
    let url = envelope.scoped_invite_url(&invite_id, &secret, scope);
    result
        .pointer_mut("/invite")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| Error::Internal("invite result carries no invite object".to_string()))?
        .insert("url".into(), url.clone().into());
    let obj = result
        .as_object_mut()
        .ok_or_else(|| Error::Internal("invite result is not an object".to_string()))?;
    obj.insert("url".into(), url.into());
    obj.insert("hosts".into(), json!(envelope.hosts()));
    obj.insert("port".into(), envelope.port.into());
    obj.insert("fingerprint".into(), envelope.fingerprint.clone().into());
    obj.insert("version".into(), INVITE_PAYLOAD_VERSION.into());
    obj.insert("tcAddress".into(), json!(envelope.tc_address()));
    Ok(result)
}

/// The host identity stamped on `/invite` results: the cached
/// [`HostEnvironment`] behind `system.status` / `server.pairingInfo`
/// (refreshed by the composition root off the RPC path) from the listener's
/// control surface, else its pairing provider; the OS probes run only when
/// neither is wired (test harnesses), never on a production request.
pub(crate) fn host_identity(
    control: Option<&Arc<dyn SystemControl>>,
    provider: Option<&Arc<dyn ServerPairingInfo>>,
) -> HostEnvironment {
    control
        .map(|control| control.host_environment())
        .or_else(|| provider.map(|provider| provider.host_environment()))
        .unwrap_or_else(|| HostEnvironment {
            hostname: crate::local_hostname(),
            pretty_hostname: crate::pretty_hostname(),
            device_kind: None,
            hardware_model: None,
        })
}

/// Stamp a service result with the host's `hostname` / `prettyHostname`
/// from `host` (the cached identity `system.status` / `server.pairingInfo`
/// report — see [`host_identity`]), so the guest's consent prompt can name
/// the machine before the authenticated connect.
fn with_host_identity(mut result: Value, what: &str, host: HostEnvironment) -> Result<Value> {
    let obj = result
        .as_object_mut()
        .ok_or_else(|| Error::Internal(format!("{what} result is not an object")))?;
    obj.insert("hostname".into(), host.hostname.into());
    obj.insert("prettyHostname".into(), host.pretty_hostname.into());
    Ok(result)
}

/// Handle a classified `invite.inspect` on the `/invite` endpoint: params
/// `{ inviteId, secret }` → the service result `{ workspaceId,
/// workspaceTitle, pinIdentity }` extended with the host's `hostname` / `prettyHostname`
/// exactly like an `invite.challenge`, without issuing a nonce.
pub(crate) async fn handle_inspect(
    req: InviteRequest,
    api: &Arc<dyn WorkspaceApi>,
    host: HostEnvironment,
) -> Option<String> {
    let result = inspect_json(&req.params, api, host).await;
    respond(&req, result)
}

fn workspace_pin(params: &Value) -> Result<Option<InvitePin>> {
    let pin = if let Some(login) = opt_str_param(params, "pinLogin")? {
        Some(InvitePin {
            login,
            provider: opt_str_param(params, "pinProvider")?,
            host: opt_str_param(params, "pinHost")?,
        })
    } else {
        if params.get("pinProvider").is_some_and(|v| !v.is_null())
            || params.get("pinHost").is_some_and(|v| !v.is_null())
        {
            return Err(Error::InvalidParams(
                "`pinProvider` / `pinHost` require `pinLogin`".to_string(),
            ));
        }
        None
    };
    Ok(pin)
}

fn invite_scope(params: &Value) -> Result<InviteScope> {
    match params.get("scope") {
        None => Ok(InviteScope::Workspace),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|_| Error::InvalidParams("scope must be workspace or host".into())),
    }
}

async fn inspect_json(
    params: &Value,
    api: &Arc<dyn WorkspaceApi>,
    host: HostEnvironment,
) -> Result<Value> {
    let invite_id = str_param(params, "inviteId")?;
    let secret = str_param(params, "secret")?;
    let result = api
        .invite_inspect(invite_id, secret, invite_scope(params)?)
        .await?;
    with_host_identity(result, "invite.inspect", host)
}

/// Handle a classified `invite.accept` on the `/invite` endpoint: params
/// `{ inviteId, secret, credential }` → the `authorized` shape
/// `{ status, token, principalId, login, workspaceId }` as the service
/// answers it (no host identity: the client already saw it on inspect).
pub(crate) async fn handle_accept(
    req: InviteRequest,
    api: &Arc<dyn WorkspaceApi>,
) -> Option<String> {
    let result = accept_json(&req.params, api).await;
    respond(&req, result)
}

async fn accept_json(params: &Value, api: &Arc<dyn WorkspaceApi>) -> Result<Value> {
    let invite_id = str_param(params, "inviteId")?;
    let secret = str_param(params, "secret")?;
    let credential = str_param(params, "credential")?;
    api.invite_accept(invite_id, secret, invite_scope(params)?, credential)
        .await
}

/// Handle a classified `invite.challenge` on the `/invite` endpoint: params
/// `{ inviteId, secret }` → the `invite.inspect` result plus `{ nonce,
/// nonceExpiresAt }`, extended with the host's `hostname` /
/// `prettyHostname` like an inspect.
pub(crate) async fn handle_challenge(
    req: InviteRequest,
    api: &Arc<dyn WorkspaceApi>,
    host: HostEnvironment,
) -> Option<String> {
    let result = challenge_json(&req.params, api, host).await;
    respond(&req, result)
}

async fn challenge_json(
    params: &Value,
    api: &Arc<dyn WorkspaceApi>,
    host: HostEnvironment,
) -> Result<Value> {
    let invite_id = str_param(params, "inviteId")?;
    let secret = str_param(params, "secret")?;
    let result = api
        .invite_challenge(invite_id, secret, invite_scope(params)?)
        .await?;
    with_host_identity(result, "invite.challenge", host)
}

/// Handle a classified `invite.prove` on the `/invite` endpoint: params
/// `{ inviteId, secret, nonce, login, gistId? | proofId?, provider?, host? }`
/// (`proofId` aliases `gistId`, exactly one of the two — never both, even
/// spelling the same id; `provider` defaults in the service layer to
/// github, `host` to the forge's default instance — protocol 10.8) → the
/// `authorized` shape
/// `{ status, token, principalId, login, workspaceId }` as the service
/// answers it (no host identity: the client already saw it on the
/// challenge).
pub(crate) async fn handle_prove(
    req: InviteRequest,
    api: &Arc<dyn WorkspaceApi>,
) -> Option<String> {
    let result = prove_json(&req.params, api).await;
    respond(&req, result)
}

async fn prove_json(params: &Value, api: &Arc<dyn WorkspaceApi>) -> Result<Value> {
    let invite_id = str_param(params, "inviteId")?;
    let secret = str_param(params, "secret")?;
    let nonce = str_param(params, "nonce")?;
    let login = str_param(params, "login")?;
    let proof_id = match (
        opt_str_param(params, "proofId")?,
        opt_str_param(params, "gistId")?,
    ) {
        (Some(proof_id), None) | (None, Some(proof_id)) => proof_id,
        (Some(_), Some(_)) => {
            return Err(Error::InvalidParams(
                "`proofId` and `gistId` are aliases; pass exactly one".to_string(),
            ));
        }
        (None, None) => {
            return Err(Error::InvalidParams(
                "`proofId` (or its alias `gistId`) is required".to_string(),
            ));
        }
    };
    let claim = InviteProofClaim {
        proof_id,
        login,
        provider: opt_str_param(params, "provider")?,
        host: opt_str_param(params, "host")?,
    };
    api.invite_prove(invite_id, secret, invite_scope(params)?, nonce, claim)
        .await
}

/// Handle any classified `/invite` request
/// ([`InviteMethod::on_invite_endpoint`]); `workspace.invite.create` is
/// refused like every other non-invite method there.
pub(crate) async fn handle_invite_endpoint(
    req: InviteRequest,
    api: &Arc<dyn WorkspaceApi>,
    host: HostEnvironment,
) -> Option<String> {
    match req.method {
        InviteMethod::Inspect => handle_inspect(req, api, host).await,
        InviteMethod::Accept => handle_accept(req, api).await,
        InviteMethod::Challenge => handle_challenge(req, api, host).await,
        InviteMethod::Prove => handle_prove(req, api).await,
        InviteMethod::Create | InviteMethod::HostCreate => req
            .id_present
            .then(|| error_frame(&req.id_echo, -32001, INVITE_ENDPOINT_ONLY_MESSAGE)),
    }
}

/// The frame an `/invite` connection gets for any method other than the
/// invite methods: `-32001` (the endpoint is unauthenticated, so nothing
/// else is reachable through it). `None` for a notification.
pub(crate) fn refuse_non_invite(value: &Value) -> Option<String> {
    let obj = value.as_object()?;
    let id = obj.get("id")?;
    Some(error_frame(id, -32001, INVITE_ENDPOINT_ONLY_MESSAGE))
}

#[cfg(test)]
mod tests;
