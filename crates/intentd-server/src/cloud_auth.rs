//! Intent cloud sign-ins on this server (monorepo cloud accounts design
//! §6.2): [`ServerCloudAuthority`] verifies the account API's access tokens
//! with the shared JWKS cache, answers revocation checks from the process's
//! revocation set, and lists a tenant's members for the membership
//! reconcile. One authority serves every cloud tenant the process mounts
//! ([`install_cloud_authority`]); [`start_from_env`] builds it from the
//! account API's internal listener and keeps its revocation set current.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use intent_cloud_auth::RevocationEvent;
use intent_cloud_auth::{audience_for, AccessClaims, Jwks, JwksCache, TenantRole, VerifyError};
use intent_core::cloud_session::{
    CloudAuthority, CloudIdentity, CloudMemberList, CloudMembershipNotice, CloudRefusal,
    CloudSession,
};
use intent_core::{BoxFuture, HostMemberRole};

/// Fetches the account API's current key set (bounded by its own timeout).
pub type JwksFetch =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<Jwks, String>> + Send>> + Send + Sync>;

/// Whether a revocation the process has seen ends a session.
pub type RevocationCheck = Arc<dyn Fn(&CloudSession) -> bool + Send + Sync>;

/// Reads a tenant's members from the account API: `Ok(None)` for a tenant
/// it does not know.
pub type MembersFetch = Arc<
    dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<Option<CloudMemberList>, String>> + Send>>
        + Send
        + Sync,
>;

/// Whether the authority may admit sign-ins yet (its revocation set has
/// caught up with the account API).
pub type ReadyCheck = Arc<dyn Fn() -> bool + Send + Sync>;

/// How many membership changes a slow tenant may fall behind before it
/// reconciles everything at once.
const MEMBERSHIP_CHANGES_BUFFER: usize = 256;

/// [`CloudAuthority`] for `intentd-server`.
pub struct ServerCloudAuthority {
    jwks: Arc<JwksCache>,
    fetch: JwksFetch,
    revoked: RevocationCheck,
    members: Option<MembersFetch>,
    ready: ReadyCheck,
    changes: tokio::sync::broadcast::Sender<CloudMembershipNotice>,
    now: fn() -> i64,
}

impl ServerCloudAuthority {
    /// An authority verifying with `jwks` (refetched through `fetch` on an
    /// unknown `kid`) and refusing sessions `revoked` names. It is ready at
    /// once and lists no members until told otherwise.
    #[must_use]
    pub fn new(jwks: Arc<JwksCache>, fetch: JwksFetch, revoked: RevocationCheck) -> Self {
        Self {
            jwks,
            fetch,
            revoked,
            members: None,
            ready: Arc::new(|| true),
            changes: tokio::sync::broadcast::channel(MEMBERSHIP_CHANGES_BUFFER).0,
            now: unix_now,
        }
    }

    /// The same authority reading time from `now` (tests).
    #[must_use]
    pub fn with_clock(mut self, now: fn() -> i64) -> Self {
        self.now = now;
        self
    }

    /// The same authority listing tenant members through `members`.
    #[must_use]
    pub fn with_members(mut self, members: MembersFetch) -> Self {
        self.members = Some(members);
        self
    }

    /// The same authority refusing sign-ins (`503`) while `ready` is false.
    #[must_use]
    pub fn with_ready(mut self, ready: ReadyCheck) -> Self {
        self.ready = ready;
        self
    }

    /// Tell the tenants about a revocation the feed delivered: one that may
    /// change who can open a tenant ([`membership_notice`]) makes that
    /// tenant's owner reconcile at once.
    pub fn revocation_seen(&self, event: &RevocationEvent) {
        if let Some(notice) = membership_notice(event) {
            let _ = self.changes.send(notice);
        }
    }
}

/// The membership change a revocation stands for: a member removed, a role
/// changed (user and tenant) or an account disabled (user only). A single
/// session's sign-out and a suspended tenant change no one's membership.
#[must_use]
pub fn membership_notice(event: &RevocationEvent) -> Option<CloudMembershipNotice> {
    if event.sid.is_some() {
        return None;
    }
    Some(CloudMembershipNotice {
        user: event.user.clone()?,
        tenant: event.tenant.clone(),
    })
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// The refusal a verify error maps to. A token whose signature verified but
/// names another tenant is `403`; anything else is `401` with no detail.
fn refusal(error: &VerifyError) -> CloudRefusal {
    match error {
        VerifyError::WrongAudience => CloudRefusal::WrongTenant,
        _ => CloudRefusal::Unauthorized,
    }
}

fn identity(claims: AccessClaims) -> CloudIdentity {
    CloudIdentity {
        user: claims.sub,
        tenant: claims.tid,
        role: match claims.role {
            TenantRole::Admin => HostMemberRole::Admin,
            TenantRole::Member => HostMemberRole::Member,
        },
        sid: claims.sid,
        iat: claims.iat,
        generation: claims.generation,
        name: claims.name,
        avatar: claims.avatar,
    }
}

impl CloudAuthority for ServerCloudAuthority {
    fn verify(
        &self,
        token: &str,
        tenant: &str,
    ) -> BoxFuture<'_, Result<CloudIdentity, CloudRefusal>> {
        let token = token.to_owned();
        let audience = audience_for(tenant);
        Box::pin(async move {
            // Until the set has caught up it may lack a revocation from
            // before this process started: admit nothing yet.
            if !(self.ready)() {
                return Err(CloudRefusal::Unavailable);
            }
            let fetch = Arc::clone(&self.fetch);
            let claims = self
                .jwks
                .verify(&token, &audience, (self.now)(), move || fetch())
                .await
                .map_err(|error| {
                    tracing::debug!(%error, "cloud sign-in refused");
                    refusal(&error)
                })?;
            let identity = identity(claims);
            if (self.revoked)(&identity.session()) {
                tracing::debug!("cloud sign-in refused: session revoked");
                return Err(CloudRefusal::Unauthorized);
            }
            Ok(identity)
        })
    }

    fn is_revoked(&self, session: &CloudSession) -> bool {
        (self.revoked)(session)
    }

    fn tenant_members(
        &self,
        tenant: &str,
    ) -> BoxFuture<'_, Result<Option<CloudMemberList>, CloudRefusal>> {
        let tenant = tenant.to_owned();
        Box::pin(async move {
            let Some(members) = self.members.as_ref() else {
                return Err(CloudRefusal::Unavailable);
            };
            members(tenant).await.map_err(|error| {
                tracing::warn!(%error, "the account API's member list could not be read");
                CloudRefusal::Unavailable
            })
        })
    }

    fn membership_changes(
        &self,
    ) -> Option<tokio::sync::broadcast::Receiver<CloudMembershipNotice>> {
        Some(self.changes.subscribe())
    }
}

/// The process's cloud authority, set once at start
/// ([`install_cloud_authority`]).
static CLOUD_AUTHORITY: OnceLock<Arc<dyn CloudAuthority>> = OnceLock::new();

/// Admit Intent cloud sign-ins on every cloud tenant this process opens from
/// now on with `authority`. Without one, a cloud tenant refuses every
/// upgrade (`503`).
///
/// # Errors
/// When an authority is already installed.
pub fn install_cloud_authority(authority: Arc<dyn CloudAuthority>) -> Result<(), String> {
    CLOUD_AUTHORITY
        .set(authority)
        .map_err(|_| "a cloud authority is already installed".to_owned())
}

/// The installed cloud authority, if any.
#[cfg(feature = "postgres")]
pub(crate) fn cloud_authority() -> Option<Arc<dyn CloudAuthority>> {
    CLOUD_AUTHORITY.get().cloned()
}

/// The account API's internal listener (`https://…`), for keys,
/// revocations and tenant members. Unset: this server admits no cloud
/// sign-in (its cloud tenants answer `503`).
pub const ACCOUNTS_INTERNAL_URL_ENV: &str = "INTENTD_ACCOUNTS_INTERNAL_URL";

/// The account API's member list (`GET /internal/v1/tenants/{id}/members`).
/// Not paged: one transaction reads the tenant's whole list with the member
/// generation it matches.
#[cfg(feature = "postgres")]
#[derive(serde::Deserialize)]
struct MembersReply {
    tenant: MembersTenant,
    members: Vec<intent_core::cloud_session::CloudMember>,
}

#[cfg(feature = "postgres")]
#[derive(serde::Deserialize)]
struct MembersTenant {
    id: String,
    generation: i64,
}

/// The member list from the account API's answer for `tenant`: `Ok(None)`
/// for a tenant it does not know (`404`), an error for any other failure
/// or an answer about another tenant.
#[cfg(feature = "postgres")]
fn member_list(
    tenant: &str,
    reply: Result<MembersReply, intent_cloud_auth::ClientError>,
) -> Result<Option<CloudMemberList>, String> {
    match reply {
        Ok(reply) if reply.tenant.id == tenant => Ok(Some(CloudMemberList {
            generation: reply.tenant.generation,
            members: reply.members,
        })),
        Ok(reply) => Err(format!(
            "the account API answered for tenant {:?}, not {tenant:?}",
            reply.tenant.id
        )),
        Err(intent_cloud_auth::ClientError::Status { status: 404, .. }) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

/// Whether `tenant` can go into a URL path as is.
#[cfg(feature = "postgres")]
fn path_safe(tenant: &str) -> bool {
    !tenant.is_empty()
        && tenant
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && tenant != "."
        && tenant != ".."
}

/// Builds the cloud authority from [`ACCOUNTS_INTERNAL_URL_ENV`], the issuer
/// tokens must carry ([`intent_cloud_auth::ISSUER_ENV`], production by
/// default), and the
/// server's internal mTLS certificate (`INTENTD_SERVER_INTERNAL_CERT`,
/// `_KEY`, `_CA`: the account API admits the server role), installs it, and
/// keeps its revocation set current from `nats` (the process's connection;
/// without one, from timed catch-up reads alone) until the returned sender
/// fires or drops. `Ok(None)` when the URL is unset.
///
/// Sign-ins answer `503` until the first catch-up read succeeds. Each new
/// revocation that names a tenant member wakes that tenant's membership
/// reconcile.
///
/// # Errors
/// A bad URL or issuer, a missing or unreadable certificate, or an authority already
/// installed.
#[cfg(feature = "postgres")]
pub async fn start_from_env(
    var: impl Fn(&str) -> Option<String>,
    nats: Option<intent_services::events::NatsLink>,
) -> Result<Option<tokio::sync::oneshot::Sender<()>>, String> {
    use crate::listen::{INTERNAL_CA_ENV, INTERNAL_CERT_ENV, INTERNAL_KEY_ENV};
    use intent_cloud_auth::{
        run_revocation_feed, FeedConfig, InternalAccountsClient, KeySet, SharedRevocations,
    };

    let Some(url) = var(ACCOUNTS_INTERNAL_URL_ENV).filter(|v| !v.trim().is_empty()) else {
        return Ok(None);
    };
    let issuer = intent_cloud_auth::names::issuer_from_env(&var)?;
    let read = |name: &str| -> Result<String, String> {
        let path = var(name)
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| format!("{name} is required with {ACCOUNTS_INTERNAL_URL_ENV}"))?;
        std::fs::read_to_string(path.trim()).map_err(|e| format!("{name} ({path}): {e}"))
    };
    let tls = intent_transport::build_internal_client_tls_config(
        &read(INTERNAL_CERT_ENV)?,
        &read(INTERNAL_KEY_ENV)?,
        &read(INTERNAL_CA_ENV)?,
    )
    .map_err(|e| format!("account API client certificate: {e}"))?;
    let accounts = Arc::new(
        InternalAccountsClient::new(&url, (*tls).clone())
            .map_err(|e| format!("{ACCOUNTS_INTERNAL_URL_ENV}: {e}"))?,
    );

    let keys = Arc::clone(&accounts);
    let fetch: JwksFetch = Arc::new(move || {
        let keys = Arc::clone(&keys);
        Box::pin(async move { keys.jwks().await.map_err(|e| e.to_string()) })
    });
    let jwks = Arc::new(JwksCache::new(
        KeySet::default(),
        issuer,
        intent_cloud_auth::DEFAULT_REFETCH_INTERVAL,
    ));
    match fetch().await {
        Ok(set) => {
            if let Err(error) = jwks.replace(&set) {
                tracing::warn!(%error, "cloud JWKS unusable; the first sign-in fetches it again");
            }
        }
        Err(error) => {
            tracing::warn!(%error, "cloud JWKS fetch failed; the first sign-in fetches it again");
        }
    }
    let revocations = SharedRevocations::new();
    let check = revocations.clone();
    let caught_up = revocations.clone();
    let lister = Arc::clone(&accounts);
    let members: MembersFetch = Arc::new(move |tenant: String| {
        let lister = Arc::clone(&lister);
        Box::pin(async move {
            if !path_safe(&tenant) {
                return Err(format!("tenant id {tenant:?} is not path-safe"));
            }
            let reply = lister
                .get_json::<MembersReply>(&format!("/internal/v1/tenants/{tenant}/members"))
                .await;
            member_list(&tenant, reply)
        })
    });
    let authority = Arc::new(
        ServerCloudAuthority::new(
            jwks,
            fetch,
            Arc::new(move |s: &CloudSession| check.is_revoked(&s.user, &s.tenant, &s.sid, s.iat)),
        )
        .with_members(members)
        .with_ready(Arc::new(move || caught_up.is_caught_up())),
    );
    install_cloud_authority(Arc::clone(&authority) as Arc<dyn CloudAuthority>)?;

    let nats = nats.map(|link| link.client());
    if nats.is_none() {
        tracing::warn!(
            "no NATS for cloud revocations: revoked sessions close within the catch-up interval"
        );
    }
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let notify = Arc::clone(&authority);
    // The feed only reads the account API and fills the set: it reaches no
    // capability gate and writes no store.
    tokio::spawn(run_revocation_feed(
        nats,
        accounts,
        revocations,
        FeedConfig::default(),
        move |event| notify.revocation_seen(event),
        async move {
            let _ = stopped.await;
        },
    ));
    tracing::info!("cloud sign-ins enabled: tokens verify against the account API");
    Ok(Some(stop))
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_cloud_auth::{Es256Signer, KeySet, DEFAULT_ISSUER};

    const NOW: i64 = 1_800_000_000;

    fn claims(tenant: &str, role: TenantRole) -> AccessClaims {
        AccessClaims {
            iss: DEFAULT_ISSUER.into(),
            aud: audience_for(tenant),
            sub: "u-ann".into(),
            tid: tenant.into(),
            role,
            sid: "s-1".into(),
            generation: 1,
            iat: NOW - 10,
            nbf: NOW - 10,
            exp: NOW + 3600,
            jti: "j".into(),
            name: Some("Ann".into()),
            avatar: None,
        }
    }

    fn authority(signer: &Es256Signer, revoked: RevocationCheck) -> ServerCloudAuthority {
        let jwks = Jwks {
            keys: vec![signer.public_jwk()],
        };
        let cache = Arc::new(JwksCache::new(
            KeySet::from_jwks(&jwks).unwrap(),
            DEFAULT_ISSUER,
            std::time::Duration::from_secs(30),
        ));
        let fetch: JwksFetch = Arc::new(|| Box::pin(async { Err("offline".to_owned()) }));
        ServerCloudAuthority::new(cache, fetch, revoked).with_clock(|| NOW)
    }

    fn never() -> RevocationCheck {
        Arc::new(|_| false)
    }

    #[tokio::test]
    async fn a_token_for_the_tenant_admits_with_its_role_and_session() {
        let signer = Es256Signer::generate("k1").unwrap();
        let auth = authority(&signer, never());
        let token = signer.sign(&claims("t1", TenantRole::Admin)).unwrap();
        let identity = auth.verify(&token, "t1").await.unwrap();
        assert_eq!(identity.role, HostMemberRole::Admin);
        assert_eq!(identity.user, "u-ann");
        assert_eq!(
            identity.session(),
            CloudSession {
                user: "u-ann".into(),
                tenant: "t1".into(),
                sid: "s-1".into(),
                iat: NOW - 10,
            }
        );
    }

    #[tokio::test]
    async fn a_token_for_another_tenant_is_forbidden() {
        let signer = Es256Signer::generate("k1").unwrap();
        let auth = authority(&signer, never());
        let token = signer.sign(&claims("t2", TenantRole::Admin)).unwrap();
        assert_eq!(
            auth.verify(&token, "t1").await,
            Err(CloudRefusal::WrongTenant)
        );
    }

    #[tokio::test]
    async fn a_forged_expired_or_revoked_token_is_unauthorized() {
        let signer = Es256Signer::generate("k1").unwrap();
        let auth = authority(&signer, never());
        let impostor = Es256Signer::generate("k1").unwrap();
        let forged = impostor.sign(&claims("t1", TenantRole::Admin)).unwrap();
        assert_eq!(
            auth.verify(&forged, "t1").await,
            Err(CloudRefusal::Unauthorized)
        );
        let mut old = claims("t1", TenantRole::Member);
        old.exp = NOW - 3600;
        let expired = signer.sign(&old).unwrap();
        assert_eq!(
            auth.verify(&expired, "t1").await,
            Err(CloudRefusal::Unauthorized)
        );
        assert_eq!(
            auth.verify("not-a-jwt", "t1").await,
            Err(CloudRefusal::Unauthorized)
        );

        let revoked = authority(&signer, Arc::new(|s: &CloudSession| s.sid == "s-1"));
        let token = signer.sign(&claims("t1", TenantRole::Member)).unwrap();
        assert_eq!(
            revoked.verify(&token, "t1").await,
            Err(CloudRefusal::Unauthorized)
        );
        assert!(revoked.is_revoked(&identity(claims("t1", TenantRole::Member)).session()));
    }

    #[tokio::test]
    async fn sign_ins_wait_until_the_revocation_set_has_caught_up() {
        let signer = Es256Signer::generate("k1").unwrap();
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gate = Arc::clone(&ready);
        let auth = authority(&signer, never()).with_ready(Arc::new(move || {
            gate.load(std::sync::atomic::Ordering::SeqCst)
        }));
        let token = signer.sign(&claims("t1", TenantRole::Member)).unwrap();
        assert_eq!(
            auth.verify(&token, "t1").await,
            Err(CloudRefusal::Unavailable)
        );
        ready.store(true, std::sync::atomic::Ordering::SeqCst);
        let identity = auth.verify(&token, "t1").await.unwrap();
        assert_eq!(identity.generation, 1);
    }

    fn event(user: Option<&str>, tenant: Option<&str>, sid: Option<&str>) -> RevocationEvent {
        RevocationEvent {
            id: 1,
            user: user.map(str::to_owned),
            tenant: tenant.map(str::to_owned),
            sid: sid.map(str::to_owned),
            not_before: NOW,
            reason: "test".into(),
        }
    }

    #[test]
    fn membership_changes_are_the_revocations_that_name_a_user_for_all_sessions() {
        // A member removed or a role changed.
        assert_eq!(
            membership_notice(&event(Some("u"), Some("t1"), None)),
            Some(CloudMembershipNotice {
                user: "u".into(),
                tenant: Some("t1".into()),
            })
        );
        // An account disabled: every tenant the user is on.
        assert_eq!(
            membership_notice(&event(Some("u"), None, None)),
            Some(CloudMembershipNotice {
                user: "u".into(),
                tenant: None,
            })
        );
        // A sign-out, or a suspended tenant: no one's membership changes.
        assert_eq!(membership_notice(&event(Some("u"), None, Some("s"))), None);
        assert_eq!(membership_notice(&event(None, None, Some("s"))), None);
        assert_eq!(membership_notice(&event(None, Some("t1"), None)), None);
    }

    #[tokio::test]
    async fn a_revocation_reaches_the_tenants_only_when_it_changes_membership() {
        let signer = Es256Signer::generate("k1").unwrap();
        let auth = authority(&signer, never());
        let mut changes = auth.membership_changes().unwrap();
        auth.revocation_seen(&event(Some("u"), None, Some("s")));
        auth.revocation_seen(&event(Some("u"), Some("t1"), None));
        assert_eq!(
            changes.try_recv().unwrap(),
            CloudMembershipNotice {
                user: "u".into(),
                tenant: Some("t1".into()),
            }
        );
        assert!(changes.try_recv().is_err());
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn only_plain_tenant_ids_go_into_the_members_path() {
        for ok in ["t1", "cloud-abc", "a.b_c-9"] {
            assert!(path_safe(ok), "{ok}");
        }
        for bad in ["", ".", "..", "a/b", "a?b", "a%2fb", "a b", "é"] {
            assert!(!path_safe(bad), "{bad:?}");
        }
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn the_members_answer_maps_to_a_list_or_an_unknown_tenant() {
        let reply = |id: &str| MembersReply {
            tenant: MembersTenant {
                id: id.into(),
                generation: 7,
            },
            members: vec![intent_core::cloud_session::CloudMember {
                user: "u".into(),
                role: HostMemberRole::Admin,
            }],
        };
        assert_eq!(
            member_list("t1", Ok(reply("t1"))),
            Ok(Some(CloudMemberList {
                generation: 7,
                members: vec![intent_core::cloud_session::CloudMember {
                    user: "u".into(),
                    role: HostMemberRole::Admin,
                }],
            }))
        );
        assert!(member_list("t1", Ok(reply("t2"))).is_err());
        let status = |status| intent_cloud_auth::ClientError::Status {
            path: "/internal/v1/tenants/t1/members".into(),
            status,
        };
        assert_eq!(member_list("t1", Err(status(404))), Ok(None));
        assert!(member_list("t1", Err(status(500))).is_err());
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn a_bad_issuer_is_refused_before_anything_starts() {
        let err = start_from_env(
            |name| match name {
                ACCOUNTS_INTERNAL_URL_ENV => Some("https://accounts-internal:8443".into()),
                intent_cloud_auth::ISSUER_ENV => Some("https://accounts.staging.example/v1".into()),
                _ => None,
            },
            None,
        )
        .await
        .unwrap_err();
        assert!(err.contains(intent_cloud_auth::ISSUER_ENV), "{err}");
    }
}
