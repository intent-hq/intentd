//! Intent cloud sign-ins on this server (monorepo cloud accounts design
//! §6.2): [`ServerCloudAuthority`] verifies the account API's access tokens
//! with the shared JWKS cache, and answers revocation checks from the
//! process's revocation set. One authority serves every cloud tenant the
//! process mounts ([`install_cloud_authority`]).

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use intent_cloud_auth::{audience_for, AccessClaims, Jwks, JwksCache, TenantRole, VerifyError};
use intent_core::cloud_session::{CloudAuthority, CloudIdentity, CloudRefusal, CloudSession};
use intent_core::{BoxFuture, HostMemberRole};

/// Fetches the account API's current key set (bounded by its own timeout).
pub type JwksFetch =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<Jwks, String>> + Send>> + Send + Sync>;

/// Whether a revocation the process has seen ends a session.
pub type RevocationCheck = Arc<dyn Fn(&CloudSession) -> bool + Send + Sync>;

/// [`CloudAuthority`] for `intentd-server`.
pub struct ServerCloudAuthority {
    jwks: Arc<JwksCache>,
    fetch: JwksFetch,
    revoked: RevocationCheck,
    now: fn() -> i64,
}

impl ServerCloudAuthority {
    /// An authority verifying with `jwks` (refetched through `fetch` on an
    /// unknown `kid`) and refusing sessions `revoked` names.
    #[must_use]
    pub fn new(jwks: Arc<JwksCache>, fetch: JwksFetch, revoked: RevocationCheck) -> Self {
        Self {
            jwks,
            fetch,
            revoked,
            now: unix_now,
        }
    }

    /// The same authority reading time from `now` (tests).
    #[must_use]
    pub fn with_clock(mut self, now: fn() -> i64) -> Self {
        self.now = now;
        self
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use intent_cloud_auth::{Es256Signer, KeySet, ISSUER};

    const NOW: i64 = 1_800_000_000;

    fn claims(tenant: &str, role: TenantRole) -> AccessClaims {
        AccessClaims {
            iss: ISSUER.into(),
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
}
