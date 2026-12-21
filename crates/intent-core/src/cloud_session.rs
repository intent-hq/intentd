//! Intent cloud sign-ins on a cloud tenant (monorepo cloud accounts design
//! §6.2): the account API's access token, verified by `intentd-server` at
//! the WebSocket upgrade, binds the connection to a principal mirrored from
//! the account API's user.
//!
//! Core holds only the shapes: `intentd-server` verifies tokens (it links
//! `intent-cloud-auth`), the services mirror the member and re-check a
//! session against the revocation set, and the transport binds the result.
//! The desktop daemon never admits a cloud session.

use crate::HostMemberRole;

/// The `principal.identity_provider` of every Intent cloud user.
pub const CLOUD_IDENTITY_PROVIDER: &str = "intent";
/// The `principal.instance_host` of every Intent cloud user: a fixed
/// identity namespace stored in each principal row, not the DNS domain. It
/// does not follow `INTENTD_CLOUD_DOMAIN` (staging has its own database), so
/// renaming the domain never orphans principals.
pub const CLOUD_IDENTITY_HOST: &str = "cloud.intentapp.dev";

/// What an access token says, once its signature, issuer, audience and
/// lifetime are checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudIdentity {
    /// The account API user id (`sub`); the principal's external user id.
    pub user: String,
    /// The tenant the token is for (`tid`, equal to its audience).
    pub tenant: String,
    /// The user's role on the tenant when the token was minted.
    pub role: HostMemberRole,
    /// The session (refresh-token family) the token was minted under.
    pub sid: String,
    /// Issued at, Unix seconds: a revocation ends tokens issued before it.
    pub iat: i64,
    /// The tenant's member generation when the token was minted: the
    /// token's role is as new as a member list with this generation.
    pub generation: i64,
    /// Display name, for the principal's profile.
    pub name: Option<String>,
    /// Avatar URL, for the principal's profile.
    pub avatar: Option<String>,
}

impl CloudIdentity {
    /// The session this identity's connections are bound to.
    #[must_use]
    pub fn session(&self) -> CloudSession {
        CloudSession {
            user: self.user.clone(),
            tenant: self.tenant.clone(),
            sid: self.sid.clone(),
            iat: self.iat,
        }
    }
}

/// The part of an access token a connection keeps after admission, to
/// match revocations against: a revocation names a user, tenant or session
/// and ends tokens issued before its `not_before`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct CloudSession {
    pub user: String,
    pub tenant: String,
    pub sid: String,
    pub iat: i64,
}

/// Why a cloud upgrade was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloudRefusal {
    /// No usable token: missing, malformed, badly signed, expired or
    /// revoked (`401`).
    Unauthorized,
    /// A valid token for another tenant (`403`).
    WrongTenant,
    /// Nothing can verify tokens here, or the member could not be written
    /// (`503`): the client retries.
    Unavailable,
}

impl CloudRefusal {
    /// The HTTP status the upgrade is refused with.
    #[must_use]
    pub const fn http_status(self) -> (u16, &'static str) {
        match self {
            Self::Unauthorized => (401, "Unauthorized"),
            Self::WrongTenant => (403, "Forbidden"),
            Self::Unavailable => (503, "Service Unavailable"),
        }
    }
}

/// Verifies cloud access tokens and answers revocation checks, for every
/// cloud tenant a process serves. `intentd-server` implements it with
/// `intent-cloud-auth` (a JWKS cache and the revocation set).
pub trait CloudAuthority: Send + Sync {
    /// Verify `token` for `tenant`: signature, issuer, audience
    /// (`tenant:<tenant>`), lifetime, then the revocation set.
    ///
    /// # Errors
    /// [`CloudRefusal::WrongTenant`] for a token for another tenant,
    /// otherwise [`CloudRefusal::Unauthorized`].
    fn verify(
        &self,
        token: &str,
        tenant: &str,
    ) -> crate::BoxFuture<'_, Result<CloudIdentity, CloudRefusal>>;

    /// Whether a revocation the process has seen ends `session`.
    fn is_revoked(&self, session: &CloudSession) -> bool;

    /// Who may open `tenant` now, by the account API, with the member
    /// generation the list matches; `Ok(None)` for a tenant it does not
    /// know.
    ///
    /// # Errors
    /// [`CloudRefusal::Unavailable`] when the account API cannot answer.
    fn tenant_members(
        &self,
        tenant: &str,
    ) -> crate::BoxFuture<'_, Result<Option<CloudMemberList>, CloudRefusal>>;

    /// Revocations that may change who can open a tenant, as they arrive.
    /// `None` when this authority sees no revocations. A lagged receiver
    /// should treat every tenant as changed.
    fn membership_changes(
        &self,
    ) -> Option<tokio::sync::broadcast::Receiver<CloudMembershipNotice>> {
        None
    }
}

/// A revocation that may change who can open a tenant: a member removed,
/// a role changed, or an account disabled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudMembershipNotice {
    /// The account API's user id.
    pub user: String,
    /// The tenant it names; `None` for every tenant the user is on (a
    /// disabled account).
    pub tenant: Option<String>,
}

/// A tenant's members, as the account API lists them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudMemberList {
    /// The tenant's member generation this list matches. A mirrored
    /// member recorded at a newer generation (a later sign-in) is newer
    /// than the list and is left as it is.
    pub generation: i64,
    /// The members, by user id.
    pub members: Vec<CloudMember>,
}

/// One member of a cloud tenant, as the account API lists it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CloudMember {
    /// The account API's user id (the token's `sub`).
    pub user: String,
    /// The member's effective tenant role.
    pub role: HostMemberRole,
}

/// A cloud connection admitted by `WorkspaceApi::cloud_admit`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudAdmission {
    pub principal_id: crate::PrincipalId,
    pub host_role: crate::HostRole,
    pub session: CloudSession,
}
