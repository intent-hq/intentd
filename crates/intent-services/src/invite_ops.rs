//! Workspace invite links and the gist identity-proof join (multiplayer
//! w4): `workspace.invite.create` / `.list` / `.revoke` on the owner side,
//! `invite.inspect`, `invite.challenge` / `invite.prove` and
//! `invite.accept` on the unauthenticated `/invite` side, plus
//! `workspace.members.leave` / `principal.revokeSelf`.
//!
//! An invite is an expiring `(id, secret)` pair; a join matches the hex
//! SHA-256 of the secret, and the plaintext is kept only so the owner can
//! copy the link again (`invites[].url` on `.list`, built through the
//! transport's [`intent_core::InviteLinkBuilder`]; the secret itself never
//! serialises). An unpinned invite is **reusable**: any number of distinct
//! GitHub accounts may redeem it until it expires or is revoked (each join
//! is one more collaborator, a member re-joining is idempotent); a pinned
//! invite is single-use and closes on its redemption. The daemon learns
//! *who* the invitee is (stable `github_user_id`) and nothing else. The
//! joined principal is minted (or reused, keyed by `github_user_id`), added
//! as a `collaborator`, and issued a fresh per-principal credential that is
//! returned exactly once.
//!
//! A first-time guest proves its identity from its **own** daemon (gist
//! identity proof): `invite.challenge` issues a single-use nonce bound to
//! the invite ([`NONCE_TTL`]); the guest publishes it in a secret gist with
//! its own token and `invite.prove` reads the gist back (`GET /gists/{id}`
//! with the host's stored token, anonymously otherwise), checks owner /
//! content / creation time, resolves the account (`GET /users/{login}`) and
//! commits the join. The host never issues a device code and never sees the
//! guest's token.
//!
//! A guest that already holds such a credential for this host skips the
//! proof on later invites: `invite.inspect` previews the link (same
//! validation, no nonce) and `invite.accept` joins with the credential as
//! proof of identity — the principal it resolves to is the one whose GitHub
//! account was proven earlier, so the join commits with the stored identity
//! and GitHub is never contacted. Valid credentials are rechecked and reused.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use intent_core::{
    current_caller, iso_ms_from_now, now_iso, Caller, Error, HostInvite, HostRole, InviteErrorKind,
    InviteLinkEnvelope, InvitePin, InviteProofClaim, InviteScope, Principal, PrincipalId,
    PrincipalIdentity, Result, WorkspaceId, WorkspaceInvite, WorkspaceRole,
};
use intent_sourcecontrol::identity_proof::provider::ProofProvider;
use intent_sourcecontrol::identity_proof::provider::ProofView;
use intent_sourcecontrol::identity_proof::IdentityProofError;
use intent_sourcecontrol::{gitlab_auth, SourceControl};
use intent_store::{
    HostInviteJoinOutcome, HostJoinCredential, InviteInsertOutcome, InviteJoinOutcome, InviteNonce,
    InviteNonceCaps, QuotaWrite,
};

mod account_search;
mod host;
use host::ScopedInvite;
use serde_json::{json, Value};
use tokio::sync::broadcast;

use crate::principal_ops::{ForgeLink, ForgeUser};
use crate::source_control_auth_ops::{Provider, Target};
use crate::{github_auth_ops, pr_ops, Services};

/// Default invite lifetime (7 days) when `expiresInSecs` is omitted.
pub(crate) const DEFAULT_INVITE_TTL_SECS: u64 = 7 * 24 * 60 * 60;

/// Longest lifetime a client may request (30 days).
pub(crate) const MAX_INVITE_TTL_SECS: u64 = 30 * 24 * 60 * 60;

/// Env override for the GitHub API base the identity reads (`invite.prove`'s
/// gist / account lookups, the primary's `GET /user` refresh) talk to — the
/// spawned-daemon test seam (e2e points it at a local mock). Honored under
/// the same loopback-or-https rule as the login host.
pub(crate) const API_BASE_URI_ENV: &str = "INTENTD_GITHUB_API_BASE_URI";

/// Lifetime of an `invite.challenge` nonce: the guest has this long to
/// publish the gist and call `invite.prove`.
pub(crate) const NONCE_TTL: Duration = Duration::from_secs(10 * 60);

/// Outstanding (issued, not yet consumed or expired) nonces one invite may
/// have at once: a retry or two per invitee is legitimate; an anonymous
/// peer holding one valid link cannot grow the store past this.
pub(crate) const MAX_NONCES_PER_INVITE: usize = 8;

/// Outstanding nonces of the tenant (the whole daemon on `SQLite`):
/// nonces are rows, counted under the tenant's quota lock when one is
/// issued ([`intent_store::Store::issue_invite_nonce`]), so the bound holds
/// across processes however many links are open.
pub(crate) const MAX_OUTSTANDING_NONCES: usize = 256;

/// The caps a challenge issues its nonce under.
const NONCE_CAPS: InviteNonceCaps = InviteNonceCaps {
    per_invite: MAX_NONCES_PER_INVITE as u64,
    total: MAX_OUTSTANDING_NONCES as u64,
};

/// Unix milliseconds of `at` (0 before the epoch).
fn unix_ms(at: SystemTime) -> i64 {
    at.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// A claimed nonce the prove has not settled yet: dropped while armed (the
/// prove's future was cancelled), it spends the nonce in the background.
struct ClaimedNonce {
    /// `Some` while armed.
    store: Option<intent_store::Store>,
    key: String,
}

impl Drop for ClaimedNonce {
    fn drop(&mut self) {
        let Some(store) = self.store.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let key = std::mem::take(&mut self.key);
        // caller-binding: allow — a Drop guard spending its own invite nonce; binds no caller, as the runtime.spawn it replaces
        intent_core::caller::spawn_detached_on(&runtime, async move {
            if let Err(e) = store.delete_invite_nonce(&key).await {
                tracing::warn!(error = %e, "invite.prove: could not spend a cancelled prove's nonce");
            }
        });
    }
}

/// What [`Services::verify_invite_proof`] checks a claimed nonce's proof
/// with.
struct VerifyProof<'a> {
    invite: &'a ScopedInvite,
    slot: &'a InviteNonce,
    scope: InviteScope,
    target: Target,
    provider: Provider,
    proof_provider: &'a ProofProvider,
    login: &'a str,
    proof_id: &'a str,
    nonce: &'a str,
    retry: &'a mut bool,
}

/// 32 random bytes (two `UUIDv4`s, OS randomness) as unpadded base64url —
/// the `invite.challenge` nonce, safe on a gist line and in a URL.
pub(crate) fn random_nonce() -> String {
    use base64::Engine as _;
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// Whether a proof gist created at `created_at` (RFC 3339, as GitHub reports
/// it) is no older than the nonce issued at `issued_at`. Unparseable input
/// never passes.
fn gist_created_after(created_at: &str, issued_at: SystemTime) -> bool {
    let Ok(created) = chrono::DateTime::parse_from_rfc3339(created_at) else {
        return false;
    };
    let Ok(issued) = issued_at.duration_since(SystemTime::UNIX_EPOCH) else {
        return false;
    };
    created.timestamp() >= i64::try_from(issued.as_secs()).unwrap_or(i64::MAX)
}

/// The `invite.prove` verdict on a proof (gist / snippet): owned by the
/// claimed `login` (case-insensitively), its proof file starts with the
/// nonce, and it was created no earlier than the nonce was issued.
fn proof_matches(proof: &ProofView, login: &str, nonce: &str, issued_at: SystemTime) -> bool {
    // repo-slug-fold: allow — a forge user login (case-insensitive on GitHub and GitLab), not a repo slug
    proof.owner.login.eq_ignore_ascii_case(login)
        && proof.proof_first_line.as_deref() == Some(nonce)
        && gist_created_after(&proof.created_at, issued_at)
}

/// A login as `invite.prove` / `pinLogin` may claim it on `provider`, so it
/// is safe in a request path: 1–39 ASCII alphanumerics or hyphens on GitHub
/// (its own rule); on GitLab up to 255 ASCII alphanumerics, `.`, `_` or `-`.
fn valid_login(login: &str, provider: Provider) -> bool {
    match provider {
        Provider::Github => {
            !login.is_empty()
                && login.len() <= 39
                && login.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        }
        Provider::Gitlab => {
            !login.is_empty()
                && login.len() <= 255
                && login
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        }
    }
}

/// The wire name of the forge an identity triple lives on, when known.
fn identity_provider(identity: &PrincipalIdentity) -> Option<Provider> {
    Provider::parse(&identity.provider).ok()
}

/// Live feed of principal ids whose credentials were just revoked; the
/// transport closes the connections still bound to them.
pub(crate) type PrincipalRevocations = broadcast::Sender<intent_core::PrincipalRevocation>;

/// Broadcast capacity: revocations are rare and a lagging listener only
/// misses closes for connections that fail on their next RPC anyway.
pub(crate) const REVOCATION_CHANNEL_CAPACITY: usize = 64;

/// 64 lowercase hex chars from two `UUIDv4`s (OS randomness, 244 random bits):
/// the invite secret and the minted credential share this shape with the
/// legacy file token so the transport's hashing treats them alike.
pub(crate) fn random_hex_secret() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

/// Hex SHA-256 of a secret — the only form the store ever sees.
pub(crate) fn hash_secret(secret: &str) -> String {
    use sha2::Digest as _;
    use std::fmt::Write as _;
    sha2::Sha256::digest(secret.as_bytes()).iter().fold(
        String::with_capacity(64),
        |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        },
    )
}

/// The invite's wire shape (`secret` / `secretHash` never included), plus
/// `reusable` (derived from the pin, see [`WorkspaceInvite::is_reusable`])
/// and `url` when the row still holds its secret and a link envelope
/// resolved.
pub(crate) fn invite_to_wire(
    invite: &WorkspaceInvite,
    envelope: Option<&dyn InviteLinkEnvelope>,
) -> Value {
    let mut wire = serde_json::to_value(invite).unwrap_or_else(|_| json!({ "id": invite.id }));
    if let Some(obj) = wire.as_object_mut() {
        obj.insert("scope".into(), json!("workspace"));
        obj.insert("reusable".into(), invite.is_reusable().into());
        if let (Some(env), Some(secret)) = (envelope, invite.secret.as_deref()) {
            obj.insert("url".into(), env.invite_url(&invite.id, secret).into());
        }
    }
    wire
}

/// RFC-3339 UTC timestamp `secs` seconds from now (same formatter as every
/// other timestamp column, so lexical comparison stays valid).
fn iso_after(secs: u64) -> String {
    iso_ms_from_now(secs.saturating_mul(1000))
}

/// Map a resolved forge account onto a principal row (fresh or existing):
/// the identity triple and its `github_user_id` projection together.
fn apply_identity(p: &mut Principal, user: &ForgeUser, identity: PrincipalIdentity) {
    p.set_identity(identity);
    p.login = Some(user.login.clone());
    p.display_name.clone_from(&user.display_name);
    p.avatar_url.clone_from(&user.avatar_url);
    p.updated_at = now_iso();
}

/// Constant-time equality of two hex digests (both sides are hashes, so the
/// lengths are public).
fn hashes_match(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The terminal [`InviteErrorKind`] for an invite that is not open at `now`
/// (`None` when it is open). `Redeemed` is reachable only for a pinned,
/// single-use invite: a reusable one is never closed by its redemptions.
fn closed_kind(invite: &WorkspaceInvite, now: &str) -> Option<InviteErrorKind> {
    if invite.revoked_at.is_some() {
        Some(InviteErrorKind::Revoked)
    } else if !invite.is_reusable() && invite.redeemed_at.is_some() {
        Some(InviteErrorKind::Redeemed)
    } else if invite.expires_at.as_str() <= now {
        Some(InviteErrorKind::Expired)
    } else {
        None
    }
}

impl Services {
    /// The bound non-administrator wire principal, for the self-directed
    /// ops (`members.leave`, `principal.revokeSelf`). Administrators, agents
    /// and the daemon resolve to the primary principal.
    async fn self_principal(&self) -> Result<(PrincipalId, bool)> {
        match current_caller() {
            None => Err(crate::principal_ops::no_caller()),
            Some(Caller::Wire {
                principal_id,
                host_role,
            }) => Ok((principal_id, host_role == intent_core::HostRole::Owner)),
            Some(Caller::Agent { .. } | Caller::Daemon) => {
                Ok((self.store.get_primary_principal().await?.id, true))
            }
            Some(Caller::Executor { .. } | Caller::App(_)) => {
                Err(crate::principal_ops::executor_forbidden())
            }
        }
    }

    /// Issuance authority comes from Intent, independently of repository auth.
    async fn inviting_principal(&self) -> Result<Principal> {
        let id = crate::principal_ops::caller_principal_id(&self.store)
            .await?
            .ok_or_else(crate::principal_ops::no_caller)?;
        self.store.get_principal(&id).await
    }

    /// Sharing requires a connected owner forge: the host's GitHub
    /// credential or its bound GitLab instance must answer for a live
    /// account right now (the same probes the primary identity refresh
    /// uses; both run concurrently). A cached profile or a rejected
    /// credential does not qualify, so with neither forge connected no
    /// invite is minted and no open invite is redeemed —
    /// [`InviteErrorKind::GithubIdentityRequired`]. When neither is
    /// connected but one could not be reached, the owner may well be
    /// connected, so the refusal is [`InviteErrorKind::GithubUnreachable`]
    /// (retryable) instead. Guests who already joined keep their access;
    /// this gates new admissions only.
    ///
    /// The probes run as the daemon: this is the host checking its own
    /// connection, and the unauthenticated `/invite` redemption calls bind
    /// no caller (the GitLab probe refuses to run without one).
    pub(crate) async fn require_owner_forge(&self) -> Result<()> {
        let (github, gitlab) = intent_core::with_caller(Caller::Daemon, async {
            tokio::join!(self.github_link(), self.gitlab_link())
        })
        .await;
        match (github, gitlab) {
            (ForgeLink::Connected(_), _) | (_, ForgeLink::Connected(_)) => Ok(()),
            (ForgeLink::Unreachable, _) | (_, ForgeLink::Unreachable) => {
                Err(Error::Invite(InviteErrorKind::GithubUnreachable))
            }
            (ForgeLink::NotConnected, ForgeLink::NotConnected) => {
                Err(Error::Invite(InviteErrorKind::GithubIdentityRequired))
            }
        }
    }

    /// The `(provider, host)` a forge-scoped invite param names, with the
    /// github.com host spelled out accepted for `provider: "github"` (the
    /// GitHub side has no instance selection).
    pub(crate) fn resolve_forge_target(
        &self,
        provider: Provider,
        host: Option<&str>,
    ) -> Result<Target> {
        if host.is_some_and(|h| h.trim().is_empty()) {
            return Err(Error::InvalidParams("host must not be blank".into()));
        }
        let host = host.map(str::trim);
        let host = match provider {
            Provider::Github
                if host.is_some_and(|h| h.eq_ignore_ascii_case(PrincipalIdentity::GITHUB_HOST)) =>
            {
                None
            }
            _ => host,
        };
        let target = self.resolve_source_control_target(provider.as_wire(), host)?;
        self.isolate_gitlab_target(target)
    }

    /// Resolve a `workspace.invite.create` pin to the account it names: the
    /// stable identity triple plus the canonical login. `pin.provider` /
    /// `pin.host` default to the linked primary identity's forge. With no
    /// primary identity, the provider must be explicit and its public instance
    /// is the default. A login unknown on that forge — or one
    /// the forge cannot resolve to a stable id — is
    /// [`InviteErrorKind::PinUnknown`]; an unreachable forge propagates.
    async fn resolve_pin(
        &self,
        own: Option<PrincipalIdentity>,
        pin: InvitePin,
    ) -> Result<(PrincipalIdentity, String)> {
        let provider = match pin.provider.as_deref().map(str::trim) {
            Some(p) if !p.is_empty() => Provider::parse(p)?,
            _ => own.as_ref().and_then(identity_provider).ok_or_else(|| {
                Error::InvalidParams(
                    "pinProvider is required without a linked primary identity".into(),
                )
            })?,
        };
        let host = pin
            .host
            .clone()
            .or_else(|| {
                own.as_ref()
                    .filter(|o| identity_provider(o) == Some(provider))
                    .map(|o| o.host.clone())
            })
            .or_else(|| (provider == Provider::Gitlab).then(|| "gitlab.com".to_string()));
        let login = pin.login.trim();
        if !valid_login(login, provider) {
            return Err(Error::Invite(InviteErrorKind::PinUnknown));
        }
        match self.resolve_forge_target(provider, host.as_deref())? {
            Target::Github => {
                // A public read: a host with no GitHub credential of its own
                // (a GitLab-identity host pinning a GitHub login) still gets
                // the forge's answer, and an unknown login is `PinUnknown`
                // rather than "source control not configured".
                let sc = self.proof_source_control()?;
                match sc.get_user_by_login(login).await {
                    Ok(user) => match user.id.and_then(|id| i64::try_from(id).ok()) {
                        Some(id) => Ok((PrincipalIdentity::github(id), user.login)),
                        None => Err(Error::Invite(InviteErrorKind::PinUnknown)),
                    },
                    Err(intent_sourcecontrol::Error::NotFound(_)) => {
                        Err(Error::Invite(InviteErrorKind::PinUnknown))
                    }
                    Err(e) => Err(pr_ops::map_sc_err(e)),
                }
            }
            Target::Gitlab { host } => {
                let egress_policy = self.egress_policy();
                let mut lookup = gitlab_auth::lookup_user_by_username_with_egress(
                    &host,
                    None,
                    login,
                    &egress_policy,
                )
                .await;
                if matches!(lookup, Err(intent_sourcecontrol::Error::Auth(_))) {
                    if let Some(token) = self.own_gitlab_token(&host).await {
                        lookup = gitlab_auth::lookup_user_by_username_with_egress(
                            &host,
                            Some(&token),
                            login,
                            &egress_policy,
                        )
                        .await;
                    }
                }
                match lookup {
                    Ok(user) => {
                        let user = ForgeUser::gitlab(host.host(), &user);
                        let identity = user
                            .identity
                            .clone()
                            .ok_or(Error::Invite(InviteErrorKind::PinUnknown))?;
                        Ok((identity, user.login))
                    }
                    Err(intent_sourcecontrol::Error::NotFound(_)) => {
                        Err(Error::Invite(InviteErrorKind::PinUnknown))
                    }
                    Err(intent_sourcecontrol::Error::Auth(_)) => Err(Error::IdentityUnverifiable {
                        host: host.host().to_string(),
                    }),
                    Err(e) => Err(pr_ops::map_sc_err(e)),
                }
            }
        }
    }

    /// The forge used for authenticated identity lookups — the primary's
    /// `GET /user` refresh and `github.getUser`: the injected engine when
    /// one is wired, else the active provider built from defaults with the
    /// API-base override applied, so every identity read talks to the same
    /// host (the e2e mock in tests, `api.github.com` in production). Fails
    /// `NotConfigured` when the host holds no GitHub token; public reads go
    /// through [`Self::proof_source_control`] instead.
    pub(crate) async fn identity_source_control(
        &self,
    ) -> Result<Arc<dyn intent_sourcecontrol::SourceControl>> {
        if let Some(reason) = self
            .secrets
            .forge_quarantine_reason(crate::settings::ForgeCredentialGroup::Github)
        {
            tracing::warn!(%reason, "refusing quarantined GitHub credential for identity lookup");
            return Err(Error::SourceControlUnauthorized {
                provider: "github".to_string(),
                host: crate::source_control_auth_ops::GITHUB_HOST.to_string(),
            });
        }
        if let Some(sc) = self.source_control.clone() {
            return Ok(sc);
        }
        let egress_policy = self.egress_policy();
        pr_ops::default_forge_registry(
            self.github_api_base_uri.as_deref(),
            &self.secret_source(),
            &egress_policy,
        )
        .await
        .map_err(pr_ops::map_sc_err)
    }

    /// Public identity reads must work independently of repository credentials.
    fn proof_source_control(&self) -> Result<Arc<dyn SourceControl>> {
        if let Some(sc) = self.source_control.clone() {
            return Ok(sc);
        }
        let api_base = resolve_api_base_uri(self.github_api_base_uri.as_deref());
        Ok(Arc::new(
            intent_sourcecontrol::GitHubSourceControl::anonymous_with_egress(
                api_base.as_deref(),
                self.egress_policy(),
            )
            .map_err(pr_ops::map_sc_err)?,
        ))
    }

    /// Current `workspace_member` row count of one workspace, for the
    /// `memberCount` carried by membership-changing `workspace:updated`
    /// events (multiplayer w4).
    pub(crate) async fn member_count(&self, workspace_id: &WorkspaceId) -> Result<u64> {
        Ok(self
            .store
            .workspace_membership_summaries(None, std::slice::from_ref(workspace_id))
            .await?
            .get(workspace_id)
            .map_or(0, |m| m.member_count))
    }

    /// The effective `sharing.maxGuestsPerWorkspace` — read live, so a
    /// settings change applies to the next mint / join without a restart.
    pub(crate) fn max_guests_per_workspace(&self) -> u32 {
        self.effective_settings().sharing.max_guests_per_workspace
    }

    /// [`Self::max_guests_per_workspace`] for the request-safe
    /// `workspace.members.add` on a daemon whose settings are its
    /// `config.toml` only, as an accepted owner-local read
    /// (`request_scope`, gate `settings_snapshot`): it reads the cap from
    /// this process's settings snapshot, then enforces it in its own write.
    /// A store that keeps the tenant's settings document reads the cap in
    /// the write instead. Every other reader keeps tripping
    /// `settings_registry`.
    pub(crate) fn members_add_guest_cap(&self) -> u32 {
        intent_core::request_scope::ProcessLocal::accepted_read(
            &self.settings_registry,
            "settings_snapshot",
        )
        .as_ref()
        .map_or_else(
            || {
                intent_core::settings_file::SettingsFile::default()
                    .sharing
                    .max_guests_per_workspace
            },
            |registry| {
                registry
                    .snapshot()
                    .effective
                    .sharing
                    .max_guests_per_workspace
            },
        )
    }

    /// The listener's link envelope for stamping listed invites with `url`,
    /// once per call: `None` (never an error) when no builder is attached or
    /// no link can be built right now — the invite rows are still answered.
    async fn invite_link_envelope(&self) -> Option<Box<dyn InviteLinkEnvelope>> {
        self.invite_links.get()?.invite_link_envelope().await
    }

    /// `workspace.invite.create`: see
    /// [`intent_core::WorkspaceApi::workspace_invite_create`]. The returned
    /// `invite` carries no `url`: the transport resolves the link envelope
    /// exactly once per create and stamps the same link as both the top-level
    /// `url` and `invite.url`, so this path never resolves it a second time.
    pub(crate) async fn workspace_invite_create_op(
        &self,
        workspace_id: &WorkspaceId,
        pin: Option<InvitePin>,
        expires_in_secs: Option<u64>,
    ) -> Result<Value> {
        self.require_workspace_manager(workspace_id, "workspace.invite.create")
            .await?;
        let ws = self.store.get_workspace(workspace_id).await?;
        // Early refusal before any forge lookup; the authoritative check is
        // the one inside the insert's write transaction below.
        if ws.archived {
            return Err(Error::Invite(InviteErrorKind::WorkspaceArchived));
        }
        self.require_owner_forge().await?;
        let ttl = expires_in_secs.unwrap_or(DEFAULT_INVITE_TTL_SECS);
        if ttl == 0 || ttl > MAX_INVITE_TTL_SECS {
            return Err(Error::InvalidParams(format!(
                "expiresInSecs must be between 1 and {MAX_INVITE_TTL_SECS}"
            )));
        }
        let creator = self.inviting_principal().await?;
        // Every open invite reserves a guest seat, so the cap is spent by
        // collaborators plus open invites — else N open links could all be
        // redeemed against one remaining seat. Re-checked under the
        // transition lock below, right before the insert.
        let max_guests = self.max_guests_per_workspace();
        if self
            .store
            .count_workspace_guests(workspace_id)
            .await?
            .committed()
            >= u64::from(max_guests)
        {
            return Err(Error::Invite(InviteErrorKind::GuestLimit));
        }
        let (pin_identity, pin_login) = match pin.filter(|p| !p.login.trim().is_empty()) {
            None => (None, None),
            Some(pin) => {
                let (identity, login) = self
                    .resolve_pin(
                        self.store.get_primary_principal().await?.identity_key(),
                        pin,
                    )
                    .await?;
                (Some(identity), Some(login))
            }
        };
        let pin_github_user_id = pin_identity
            .as_ref()
            .and_then(PrincipalIdentity::github_user_id);
        let secret = random_hex_secret();
        let invite = WorkspaceInvite {
            id: uuid::Uuid::new_v4().to_string(),
            workspace_id: workspace_id.clone(),
            secret_hash: hash_secret(&secret),
            secret: Some(secret.clone()),
            created_by_principal_id: creator.id.clone(),
            pin_identity,
            pin_github_user_id,
            pin_login,
            created_at: now_iso(),
            expires_at: iso_after(ttl),
            redeemed_at: None,
            redeemed_by_principal_id: None,
            revoked_at: None,
            redemption_count: 0,
        };
        #[cfg(test)]
        self.invite_create_commit_pause.pause().await;
        // The insert is what locks the primary identity, so it is
        // serialised with the identity transition and the creator's
        // identity is revalidated under the lock: a switch that landed
        // since `inviting_principal` qualified it means this link would
        // have been minted from an identity that no longer holds.
        {
            let _transition = self.identity_transition.lock().await;
            let current = self.store.get_principal(&creator.id).await?;
            let current_identity = current.identity_key();
            if current_identity != creator.identity_key() {
                return Err(Error::Internal(
                    "the inviting identity changed while minting; retry".to_string(),
                ));
            }
            // The first invite of a workspace pins its legacy author:
            // content authored before anyone else could have joined is the
            // owner's. Pinned *before* the insert — the secret travels only
            // in this response, so nothing fallible may follow the insert
            // or a failure would leave an open link the owner never saw.
            if let Some(fallback) = self.store.get_workspace_author_fallback(&ws.id).await? {
                if fallback.legacy_author_principal_id.is_none() {
                    let owner = fallback.owner_principal_id.unwrap_or(creator.id.clone());
                    self.store
                        .set_workspace_legacy_author_principal_id(&ws.id, Some(&owner))
                        .await?;
                }
            }
            // Direct grants and joins use this same database write boundary;
            // the identity lock alone does not serialize their seat checks.
            // The insert re-checks the creator's identity in its own write
            // transaction: the lock above orders this process only, and
            // another process may re-key the identity before the insert.
            #[cfg(any(test, feature = "test-hooks"))]
            if let Some(park) = self.delivery_guards.identity.mint.get() {
                park.pause().await;
            }
            match self
                .store
                .insert_workspace_invite_within_cap_as(
                    &invite,
                    max_guests,
                    creator.identity_key().as_ref(),
                )
                .await
                .map_err(inviting_identity_changed)?
            {
                InviteInsertOutcome::Inserted => {}
                InviteInsertOutcome::WorkspaceArchived => {
                    return Err(Error::Invite(InviteErrorKind::WorkspaceArchived))
                }
                InviteInsertOutcome::IssuerForbidden => {
                    return Err(Error::Forbidden(
                        "inviter no longer manages this workspace".into(),
                    ))
                }
                InviteInsertOutcome::WorkspaceFull => {
                    return Err(Error::Invite(InviteErrorKind::GuestLimit))
                }
            }
        }
        crate::publish_event(
            self.event_bus.as_ref(),
            crate::workspace_updated_event(workspace_id, &json!({ "invites": true })),
        )
        .await;
        Ok(json!({
            "invite": invite_to_wire(&invite, None),
            "secret": secret,
        }))
    }

    /// `workspace.invite.list`: see
    /// [`intent_core::WorkspaceApi::workspace_invite_list`]. The envelope is
    /// resolved once per call, so the cost stays O(rows) formatting.
    pub(crate) async fn workspace_invite_list_op(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Value> {
        self.require_workspace_manager(workspace_id, "workspace.invite.list")
            .await?;
        self.store.get_workspace(workspace_id).await?;
        let invites = self.store.list_open_workspace_invites(workspace_id).await?;
        let envelope = self.invite_link_envelope().await;
        Ok(json!({
            "invites": invites
                .iter()
                .map(|i| invite_to_wire(i, envelope.as_deref()))
                .collect::<Vec<_>>(),
        }))
    }

    /// `workspace.invite.revoke`: see
    /// [`intent_core::WorkspaceApi::workspace_invite_revoke`].
    pub(crate) async fn workspace_invite_revoke_op(
        &self,
        workspace_id: &WorkspaceId,
        invite_id: &str,
    ) -> Result<Value> {
        self.require_workspace_manager(workspace_id, "workspace.invite.revoke")
            .await?;
        self.store.get_workspace(workspace_id).await?;
        match self.store.get_workspace_invite(invite_id).await? {
            Some(invite) if invite.workspace_id == *workspace_id => {}
            _ => {
                return Err(Error::NotFound(format!(
                    "invite {invite_id} not found in workspace {workspace_id}"
                )));
            }
        }
        let revoked = self.store.revoke_workspace_invite(invite_id).await?;
        if revoked {
            crate::publish_event(
                self.event_bus.as_ref(),
                crate::workspace_updated_event(workspace_id, &json!({ "invites": true })),
            )
            .await;
        }
        Ok(json!({ "revoked": revoked }))
    }

    /// `workspace.members.leave`: see
    /// [`intent_core::WorkspaceApi::workspace_members_leave`].
    pub(crate) async fn workspace_members_leave_op(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Value> {
        let (principal_id, _) = self.self_principal().await?;
        self.require_member(workspace_id).await?;
        self.store.get_workspace(workspace_id).await?;
        if self.store.get_host_role(&principal_id).await? == HostRole::Member {
            return Err(Error::HostMembershipRequired);
        }
        match self
            .store
            .get_workspace_member_role(workspace_id, &principal_id)
            .await?
        {
            None => Err(Error::NotFound(format!(
                "workspace {workspace_id} not found"
            ))),
            Some(WorkspaceRole::Owner) => Err(Error::InvalidParams(format!(
                "the owner of workspace {workspace_id} cannot leave it"
            ))),
            Some(WorkspaceRole::Collaborator | WorkspaceRole::Manager) => {
                let left = self
                    .remove_collaborator_fenced(
                        workspace_id,
                        &principal_id,
                        "workspace.members.leave",
                    )
                    .await?;
                Ok(json!({ "left": left }))
            }
        }
    }

    /// `principal.revokeSelf`: see
    /// [`intent_core::WorkspaceApi::principal_revoke_self`].
    ///
    /// Revoke credentials, host membership, grants and queued instructions in
    /// one write transaction. Concurrent grant/invite admissions recheck their
    /// authority under the same database lock, then live egress is invalidated.
    pub(crate) async fn principal_revoke_self_op(&self) -> Result<Value> {
        let (principal_id, is_administrator) = self.self_principal().await?;
        if is_administrator {
            return Err(Error::InvalidParams(
                "the daemon administrator cannot revoke itself; use github.revoke or \
                 rotate the server token"
                    .to_string(),
            ));
        }
        let _authority = self.human_instruction_authority.write().await;
        let persist = self.agent_queue_persist_gate.lock().await;
        let removal = self.store.revoke_principal_access(&principal_id).await?;
        let changed = self.drop_principal_queues(&principal_id, true);
        drop(persist);
        if removal.removed {
            self.finish_host_member_removal(&principal_id, &removal, changed)
                .await;
        } else {
            if let Some(devices) = &self.reverse_dispatch {
                devices.client_principal_removed(&principal_id);
            }
            let _ = self.principal_revocations.send(principal_id.clone().into());
            for agent in changed {
                self.publish_queue_updated(&agent).await;
            }
            for workspace in &removal.workspaces {
                // `drop_principal_queues` above already swept and
                // republished every queue.
                self.finish_collaborator_removal(workspace, &principal_id, true, Vec::new())
                    .await?;
            }
        }
        Ok(json!({"revoked":true,"credentials":removal.credentials,
            "workspaces":removal.workspaces.len(),"hostMembershipRemoved":removal.removed}))
    }
}

/// Resolve the GitHub API base for the identity reads: the builder override,
/// else the env seam, else `None` (api.github.com). Non-loopback cleartext
/// overrides are ignored like the login host's.
pub(crate) fn resolve_api_base_uri(override_uri: Option<&str>) -> Option<String> {
    override_uri
        .map(str::to_string)
        .or_else(|| {
            std::env::var(API_BASE_URI_ENV)
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .filter(|uri| {
            if github_auth_ops::is_safe_login_base_uri(uri) {
                true
            } else {
                tracing::warn!(
                    uri,
                    "ignoring github api base-uri override: must be https:// \
                     or cleartext http:// on a loopback host"
                );
                false
            }
        })
}

impl Services {
    /// The open invite `(invite_id, secret)` names and its workspace — the
    /// validation every `/invite` method starts with. A wrong id and a
    /// wrong secret are the same [`InviteErrorKind::NotFound`]; a closed
    /// invite is its [`closed_kind`].
    async fn stored_invite(&self, invite_id: &str) -> Result<ScopedInvite> {
        if let Some(invite) = self.store.get_workspace_invite(invite_id).await? {
            return Ok(ScopedInvite::Workspace(invite));
        }
        self.store
            .get_host_invite(invite_id)
            .await?
            .map(ScopedInvite::Host)
            .ok_or(Error::Invite(InviteErrorKind::NotFound))
    }

    async fn open_invite(
        &self,
        invite_id: &str,
        secret: &str,
        scope: InviteScope,
    ) -> Result<ScopedInvite> {
        let invite = self.stored_invite(invite_id).await?;
        if !hashes_match(invite.secret_hash(), &hash_secret(secret)) {
            return Err(Error::Invite(InviteErrorKind::NotFound));
        }
        invite.check_open(scope)?;
        Ok(invite)
    }

    async fn invite_preview(&self, invite: &ScopedInvite) -> Result<Value> {
        let name = self.settings_service().get("sharing.machineName").await?["value"]
            .as_str()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned);
        match invite {
            ScopedInvite::Host(i) => Ok(
                json!({"scope":"host", "role":"member", "pinIdentity":i.pin_identity, "collaborationName":name}),
            ),
            ScopedInvite::Workspace(i) => {
                let ws = self.store.get_workspace(&i.workspace_id).await?;
                Ok(
                    json!({"scope":"workspace", "role":"collaborator", "workspaceId":ws.id,
                    "workspaceTitle":ws.title, "pinIdentity":i.pin_identity_key(), "collaborationName":name}),
                )
            }
        }
    }

    /// `invite.inspect`: see [`intent_core::WorkspaceApi::invite_inspect`].
    /// Reads only — no nonce slot, no permit, no upstream call.
    pub(crate) async fn invite_inspect_op(
        &self,
        invite_id: &str,
        secret: &str,
        scope: InviteScope,
    ) -> Result<Value> {
        let invite = self.open_invite(invite_id, secret, scope).await?;
        self.invite_preview(&invite).await
    }

    /// Recheck and reuse the presented bearer in the admission transaction.
    pub(crate) async fn invite_accept_op(
        &self,
        invite_id: &str,
        secret: &str,
        credential: &str,
        scope: InviteScope,
    ) -> Result<Value> {
        let (invite, principal) = self
            .invite_accept_resolve(invite_id, secret, credential, scope)
            .await?;
        self.commit_invite_join(&invite, &principal, Some(credential), 0)
            .await
    }

    /// The pre-transaction half of `invite.accept`: name the principal the
    /// credential identifies and the open invite, and enforce the pin. The
    /// active-credential check here is advisory — it gives the early, cheap
    /// refusal and identity triple the pin needs. The join transaction
    /// rechecks that the same bearer is still active before granting access.
    async fn invite_accept_resolve(
        &self,
        invite_id: &str,
        secret: &str,
        credential: &str,
        scope: InviteScope,
    ) -> Result<(ScopedInvite, Principal)> {
        // The credential is the proof of identity: the same active-only
        // resolve the `/ws` bearer gate runs, so a revoked one is refused
        // here exactly as it would be at upgrade.
        let principal_id = self
            .store
            .resolve_active_principal_credential(&hash_secret(credential))
            .await?
            .ok_or(Error::Invite(InviteErrorKind::CredentialInvalid))?;
        let principal = self.store.get_principal(&principal_id).await?;
        // The host owner's own account cannot join as a guest: a credential
        // that resolves to the primary row (minted before this guard
        // existed) identifies the owner, not a guest.
        if principal.is_primary {
            return Err(Error::Invite(InviteErrorKind::OwnerSelfJoin));
        }
        // Only a forge-verified guest can join by invite (the join is keyed
        // by the identity triple); a credential bound to any other principal
        // does not identify one.
        let Some(identity) = principal.identity_key() else {
            return Err(Error::Invite(InviteErrorKind::CredentialInvalid));
        };
        let invite = self.open_invite(invite_id, secret, scope).await?;
        self.require_owner_forge().await?;
        if invite
            .pin_identity_key()
            .is_some_and(|pinned| pinned != identity)
        {
            return Err(Error::Invite(InviteErrorKind::PinMismatch));
        }
        Ok((invite, principal))
    }

    /// `invite.challenge`: see
    /// [`intent_core::WorkspaceApi::invite_challenge`]. The nonce is a row,
    /// counted under the tenant's quota lock against the tenant's
    /// ([`MAX_OUTSTANDING_NONCES`]) and the invite's
    /// ([`MAX_NONCES_PER_INVITE`]) outstanding nonces; either bound spent is
    /// [`InviteErrorKind::FlowBusy`].
    pub(crate) async fn invite_challenge_op(
        &self,
        invite_id: &str,
        secret: &str,
        scope: InviteScope,
    ) -> Result<Value> {
        let invite = self.open_invite(invite_id, secret, scope).await?;
        self.require_owner_forge().await?;
        let mut preview = self.invite_preview(&invite).await?;
        let authorization_generation = self
            .store
            .host_membership_state()
            .await?
            .authorization_generation;
        let nonce = random_nonce();
        let issued_at_ms = unix_ms(SystemTime::now());
        let ttl_ms = u64::try_from(NONCE_TTL.as_millis()).unwrap_or(0);
        let nonce_expires_at = iso_ms_from_now(ttl_ms);
        let slot = InviteNonce {
            invite_id: invite.id().to_string(),
            scope,
            authorization_generation,
            issued_at_ms,
            expires_at_ms: issued_at_ms.saturating_add(ttl_ms.cast_signed()),
        };
        match self
            .store
            .issue_invite_nonce(&hash_secret(&nonce), &slot, issued_at_ms, NONCE_CAPS)
            .await?
        {
            QuotaWrite::Written => {}
            QuotaWrite::Full { .. } => return Err(Error::Invite(InviteErrorKind::FlowBusy)),
            QuotaWrite::Lost => {
                return Err(Error::Internal(
                    "invite.challenge: a fresh nonce collided with an outstanding one".into(),
                ))
            }
        }
        preview["nonce"] = json!(nonce);
        preview["nonceExpiresAt"] = json!(nonce_expires_at);
        Ok(preview)
    }

    /// The forge an `invite.prove` claim names: `claim.provider` (omitted ⇒
    /// `github`, protocol 10.8 — never inferred from the invite's pin) and
    /// `claim.host` (omitted ⇒ the pin's host when the pin is on that
    /// provider, else the provider's default instance). A `host` for
    /// `provider: "github"` other than github.com, or a GitLab host that
    /// does not parse, is `-32602`.
    fn proof_target(&self, invite: &ScopedInvite, claim: &InviteProofClaim) -> Result<Target> {
        let provider = match claim.provider.as_deref().map(str::trim) {
            Some(p) if !p.is_empty() => Provider::parse(p)?,
            _ => Provider::Github,
        };
        let host = claim.host.clone().or_else(|| {
            invite
                .pin_identity_key()
                .filter(|p| identity_provider(p) == Some(provider))
                .map(|p| p.host.clone())
        });
        self.resolve_forge_target(provider, host.as_deref())
    }

    /// `invite.prove`: see [`intent_core::WorkspaceApi::invite_prove`].
    pub(crate) async fn invite_prove_op(
        &self,
        invite_id: &str,
        secret: &str,
        nonce: &str,
        claim: InviteProofClaim,
        scope: InviteScope,
    ) -> Result<Value> {
        // A malformed claim is refused before anything is looked up (the
        // invite's state included): the forge-neutral shape first — every
        // provider's login and proof-id rule is a subset of it — and the
        // provider's own rule once the invite names the forge.
        let login = claim.login.trim();
        let proof_id = claim.proof_id.trim();
        if !valid_login(login, Provider::Gitlab) {
            return Err(Error::InvalidParams(
                "`login` must be a forge login (alphanumerics, `.`, `_` or `-`)".to_string(),
            ));
        }
        if proof_id.is_empty() || !proof_id.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(Error::InvalidParams(
                "`proofId` / `gistId` must be a non-empty alphanumeric proof id".to_string(),
            ));
        }
        let invite = self.open_invite(invite_id, secret, scope).await?;
        self.require_owner_forge().await?;
        let target = self.proof_target(&invite, &claim)?;
        let provider = match &target {
            Target::Github => Provider::Github,
            Target::Gitlab { .. } => Provider::Gitlab,
        };
        if !valid_login(login, provider) {
            return Err(Error::InvalidParams(match provider {
                Provider::Github => {
                    "`login` must be a GitHub login (1-39 alphanumerics or hyphens)".to_string()
                }
                Provider::Gitlab => "`login` must be a GitLab username (alphanumerics, `.`, `_` \
                                     or `-`)"
                    .to_string(),
            }));
        }
        if invite.pin_identity_key().is_some_and(|pin| {
            pin.provider != provider.as_wire()
                || pin.host
                    != match &target {
                        Target::Github => PrincipalIdentity::GITHUB_HOST,
                        Target::Gitlab { host } => host.host(),
                    }
        }) {
            return Err(Error::Invite(InviteErrorKind::PinMismatch));
        }
        let proof_provider = self.proof_provider(&target);
        if !proof_provider.valid_proof_id(proof_id) {
            return Err(Error::InvalidParams(match provider {
                Provider::Github => "`gistId` must be a non-empty alphanumeric gist id".to_string(),
                Provider::Gitlab => "`proofId` must be a numeric GitLab snippet id".to_string(),
            }));
        }

        // Claim the nonce's row: exactly one concurrent attempt, in any
        // process, gets it; every other one is `ProofInvalid` right here.
        // The claimed row keeps counting against the caps until the verdict
        // spends it, or a forge outage releases it for a retry.
        let nonce = nonce.trim();
        let key = hash_secret(nonce);
        let Some(slot) = self
            .store
            .claim_invite_nonce(&key, unix_ms(SystemTime::now()))
            .await?
        else {
            return Err(Error::Invite(InviteErrorKind::ProofInvalid));
        };
        // A prove dropped mid-verdict (the client went away) spends the
        // nonce, as dropping its slot did, rather than holding it claimed
        // until it expires.
        let mut claimed = ClaimedNonce {
            store: Some(self.store.clone()),
            key: key.clone(),
        };
        let mut retry = false;
        let verdict = self
            .verify_invite_proof(VerifyProof {
                invite: &invite,
                slot: &slot,
                scope,
                target,
                provider,
                proof_provider: &proof_provider,
                login,
                proof_id,
                nonce,
                retry: &mut retry,
            })
            .await;
        // Every verdict spends the nonce; a forge that could not be
        // consulted gives it back. A failed write leaves the row claimed,
        // so it is spent either way and lapses with its lifetime.
        let settled = if retry {
            self.store.release_invite_nonce(&key).await
        } else {
            self.store.delete_invite_nonce(&key).await
        };
        claimed.store = None;
        if let Err(e) = settled {
            tracing::warn!(error = %e, retry, "invite.prove: could not settle the nonce");
        }
        let user = verdict?;
        self.complete_invite_join(invite.id(), &user, scope, slot.authorization_generation)
            .await
    }

    /// The forge's verdict on a claimed nonce's proof. Sets `retry` when the
    /// forge could not be consulted (the nonce goes back).
    async fn verify_invite_proof(&self, v: VerifyProof<'_>) -> Result<ForgeUser> {
        let VerifyProof {
            invite,
            slot,
            scope,
            target,
            provider,
            proof_provider,
            login,
            proof_id,
            nonce,
            retry,
        } = v;
        if slot.invite_id != invite.id() || slot.scope != scope {
            return Err(Error::Invite(InviteErrorKind::ProofInvalid));
        }
        if slot.expires_at_ms <= unix_ms(SystemTime::now()) {
            return Err(Error::Invite(InviteErrorKind::ProofExpired));
        }
        let issued_at = SystemTime::UNIX_EPOCH
            + Duration::from_millis(u64::try_from(slot.issued_at_ms).unwrap_or(0));

        let user = match target {
            Target::Github => {
                let sc = self.proof_source_control()?;
                let gist = match sc.get_proof_gist(proof_id).await {
                    Ok(gist) => ProofView::from(gist),
                    // An unknown gist, or one GitHub served without an
                    // `owner.login` / `created_at` (anonymous or malformed —
                    // it can never establish the claimed identity), is an
                    // invalid proof: the nonce stays spent, no retry is owed.
                    Err(
                        intent_sourcecontrol::Error::NotFound(_)
                        | intent_sourcecontrol::Error::Decode(_),
                    ) => {
                        return Err(Error::Invite(InviteErrorKind::ProofInvalid));
                    }
                    Err(e) => {
                        tracing::debug!(error = %e, proof_id, "proof gist read failed");
                        *retry = true;
                        return Err(Error::Invite(InviteErrorKind::GithubUnreachable));
                    }
                };
                if !proof_matches(&gist, login, nonce, issued_at) {
                    return Err(Error::Invite(InviteErrorKind::ProofInvalid));
                }
                let user = match sc.get_user_by_login(login).await {
                    Ok(user) => user,
                    Err(intent_sourcecontrol::Error::NotFound(_)) => {
                        return Err(Error::Invite(InviteErrorKind::ProofInvalid));
                    }
                    Err(e) => {
                        tracing::debug!(error = %e, login, "proof account lookup failed");
                        *retry = true;
                        return Err(Error::Invite(InviteErrorKind::GithubUnreachable));
                    }
                };
                // `GET /users/{login}` is the authority on the account; the
                // gist's owner already matched the claim case-insensitively.
                // repo-slug-fold: allow — a GitHub user login (case-insensitive on GitHub), not a repo slug
                if !user.login.eq_ignore_ascii_case(&gist.owner.login) {
                    return Err(Error::Invite(InviteErrorKind::ProofInvalid));
                }
                ForgeUser::github(&user)
            }
            Target::Gitlab { host } => {
                // The snippet is read anonymously, or — when the host is
                // connected to that instance — with its own credential, so
                // an instance that restricts anonymous reads still answers
                // the host that has a connection to it; one that has none
                // gets the typed `identity-unverifiable` refusal.
                let own_token = self.own_gitlab_token(&host).await;
                let egress_policy = self.egress_policy();
                let snippet = match proof_provider
                    .verify_with_egress(proof_id, own_token.as_deref(), &egress_policy)
                    .await
                {
                    Ok(view) => view,
                    // An unknown snippet, or one served malformed, can never
                    // establish the claimed identity: the nonce stays spent.
                    Err(
                        IdentityProofError::NotFound { .. }
                        | IdentityProofError::Other(intent_sourcecontrol::Error::Decode(_)),
                    ) => {
                        return Err(Error::Invite(InviteErrorKind::ProofInvalid));
                    }
                    Err(e @ IdentityProofError::Unverifiable { .. }) => {
                        *retry = true;
                        return Err(github_auth_ops::map_identity_proof_err_for(provider, e));
                    }
                    // Transport failure or a server error: the documented
                    // `github-unreachable` (kept for both providers); the
                    // nonce goes back for a retry.
                    Err(e) => {
                        tracing::debug!(error = %e, proof_id, host = host.host(), "proof snippet read failed");
                        *retry = true;
                        return Err(Error::Invite(InviteErrorKind::GithubUnreachable));
                    }
                };
                if !proof_matches(&snippet, login, nonce, issued_at) {
                    return Err(Error::Invite(InviteErrorKind::ProofInvalid));
                }
                // The snippet's author carries the stable account id: the
                // instance is the authority on it, no second lookup needed.
                let Some(external_user_id) = snippet.owner.external_user_id.as_deref() else {
                    return Err(Error::Invite(InviteErrorKind::ProofInvalid));
                };
                ForgeUser::on(
                    Provider::Gitlab.as_wire(),
                    host.host(),
                    external_user_id,
                    &snippet.owner.login,
                    snippet.owner.avatar_url.clone(),
                )
            }
        };
        Ok(user)
    }

    /// The first-time join, once the invitee's forge identity is proven:
    /// refuse the host owner's own account
    /// ([`InviteErrorKind::OwnerSelfJoin`] — the earliest point the identity
    /// is known, so the owner never receives a guest credential; compared
    /// as identity triples, so a same-numbered account on another forge is
    /// a different person), re-check the invite (pin triple, still open),
    /// map the resolved account onto a fresh principal row and commit
    /// through [`Self::commit_invite_join`].
    async fn complete_invite_join(
        &self,
        invite_id: &str,
        user: &ForgeUser,
        scope: InviteScope,
        authorization_generation: u64,
    ) -> Result<Value> {
        let identity = user
            .identity
            .clone()
            .ok_or_else(|| Error::Internal("forge identity carries no account id".to_string()))?;
        if self.store.get_primary_principal().await?.identity_key() == Some(identity.clone()) {
            return Err(Error::Invite(InviteErrorKind::OwnerSelfJoin));
        }
        let invite = self.stored_invite(invite_id).await?;
        invite.check_open(scope)?;
        if invite
            .pin_identity_key()
            .is_some_and(|pinned| pinned != identity)
        {
            return Err(Error::Invite(InviteErrorKind::PinMismatch));
        }
        let mut row = Principal {
            id: PrincipalId::new(),
            identity: None,
            github_user_id: None,
            login: None,
            display_name: None,
            avatar_url: None,
            is_primary: false,
            created_at: now_iso(),
            updated_at: now_iso(),
        };
        apply_identity(&mut row, user, identity);
        self.commit_invite_join(&invite, &row, None, authorization_generation)
            .await
    }

    /// Grant only the invitation's scope. Stores own the atomic credential,
    /// pin, expiry, membership and revocation-generation checks.
    async fn commit_invite_join(
        &self,
        invite: &ScopedInvite,
        identity: &Principal,
        existing_token: Option<&str>,
        authorization_generation: u64,
    ) -> Result<Value> {
        #[cfg(test)]
        self.invite_join_commit_pause.pause().await;
        // A fresh proof after the durable removal is legitimate, but must not
        // return a new bearer until the old revocation/presence sweep finishes.
        // The write side is held through that service invalidation, including
        // member self-revocation. Old proofs/bearers still fail in the store.
        let _authority = self.human_instruction_authority.read().await;
        #[cfg(test)]
        self.invite_join_admission_pause.pause().await;
        let token = existing_token.map_or_else(random_hex_secret, str::to_owned);
        let token_hash = hash_secret(&token);
        let credential = match existing_token {
            Some(_) => HostJoinCredential::Existing {
                token_hash: &token_hash,
            },
            None => HostJoinCredential::Proof {
                token_hash: &token_hash,
                authorization_generation,
            },
        };
        if let ScopedInvite::Host(invite) = invite {
            return self
                .commit_host_invite_join(invite, identity, credential, &token)
                .await;
        }
        let ScopedInvite::Workspace(invite) = invite else {
            unreachable!()
        };
        let invite_id = invite.id.as_str();
        let (principal, member_added) = match self
            .store
            .join_workspace_by_invite(
                invite_id,
                &invite.workspace_id,
                identity,
                credential,
                self.max_guests_per_workspace(),
            )
            .await?
        {
            InviteJoinOutcome::Joined(principal) => (principal, true),
            InviteJoinOutcome::Rejoined(principal) => (principal, false),
            InviteJoinOutcome::Closed => {
                let kind = self
                    .store
                    .get_workspace_invite(invite_id)
                    .await?
                    .and_then(|i| closed_kind(&i, &now_iso()))
                    .unwrap_or(InviteErrorKind::NotFound);
                return Err(Error::Invite(kind));
            }
            InviteJoinOutcome::WorkspaceFull => {
                return Err(Error::Invite(InviteErrorKind::WorkspaceFull))
            }
            InviteJoinOutcome::CredentialInvalid => {
                return Err(Error::Invite(InviteErrorKind::CredentialInvalid))
            }
            InviteJoinOutcome::OwnerSelfJoin => {
                return Err(Error::Invite(InviteErrorKind::OwnerSelfJoin))
            }
            InviteJoinOutcome::WorkspaceArchived => {
                return Err(Error::Invite(InviteErrorKind::WorkspaceArchived))
            }
            InviteJoinOutcome::AccessRevoked => {
                return Err(Error::Invite(InviteErrorKind::AccessRevoked))
            }
            InviteJoinOutcome::PinMismatch => {
                return Err(Error::Invite(InviteErrorKind::PinMismatch))
            }
        };
        self.presence_profile_changed(&principal).await;
        let member_count = self.member_count(&invite.workspace_id).await?;
        let changes = if member_added {
            json!({
                "members": true,
                "invites": true,
                "addedPrincipalId": principal.id,
                "memberCount": member_count,
            })
        } else {
            json!({ "invites": true, "memberCount": member_count })
        };
        crate::publish_event(
            self.event_bus.as_ref(),
            crate::workspace_updated_event(&invite.workspace_id, &changes),
        )
        .await;
        Ok(json!({
            "status": "authorized",
            "token": token,
            "principalId": principal.id,
            "login": principal.login,
            "workspaceId": invite.workspace_id,
            "scope": "workspace",
            "identity": principal.identity_key(),
            "hostRole": self.store.get_host_role(&principal.id).await?,
        }))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod host_tests;

#[cfg(test)]
mod removal_tests;

#[cfg(test)]
mod forge_required_tests;

/// A minting insert that lost to an identity change committed by another
/// process (the store's [`Error::Conflict`]) is the same retryable refusal
/// as one this process saw under its identity lock.
pub(crate) fn inviting_identity_changed(error: Error) -> Error {
    match error {
        Error::Conflict { .. } => {
            Error::Internal("the inviting identity changed while minting; retry".to_string())
        }
        other => other,
    }
}
