//! Account API errors and their HTTP form.

use crate::Provider;

/// An account API error. [`Self::code`] is the stable string clients
/// match on; [`Self::status`] the HTTP status.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AccountError {
    /// A parameter is missing or malformed.
    #[error("{0}")]
    InvalidRequest(String),
    /// A one-time code or refresh token is unknown, used, expired or does
    /// not match its PKCE verifier. Deliberately one answer for all.
    #[error("the code or token is invalid or expired")]
    InvalidGrant,
    /// A refresh token that was already rotated was presented again; the
    /// whole session is now revoked.
    #[error("refresh token reused; the session is revoked")]
    RefreshReused,
    /// The user cancelled at the provider.
    #[error("sign-in was cancelled")]
    AccessDenied,
    /// The bearer credential is missing or not a live session.
    #[error("sign-in required")]
    InvalidToken,
    /// The account is disabled.
    #[error("the account is disabled")]
    AccountDisabled,
    /// The provider identity is new, but its verified email belongs to an
    /// existing user: sign in with `existing` and link from there.
    #[error("an account with this email exists; sign in with {existing} to link {attempted}")]
    LinkRequired {
        /// A provider the existing user signs in with.
        existing: Provider,
        /// The provider the user tried.
        attempted: Provider,
    },
    /// The provider identity is new, but its verified email belongs to a
    /// user who already has an identity from the same provider (the
    /// provider account changed, for example). A link can never succeed:
    /// one identity per provider. The user contacts support.
    #[error("an account with this email already signs in with {0}; contact support")]
    EmailInUse(Provider),
    /// The caller may not do this, or the org or tenant is not one they
    /// belong to (deliberately one answer, so ids cannot be probed).
    #[error("not allowed")]
    Forbidden,
    /// The named member does not exist.
    #[error("no such member")]
    NotFound,
    /// The change would leave the org without an owner.
    #[error("an org needs at least one owner")]
    LastOwner,
    /// The tenant is not open (still provisioning, or suspended).
    #[error("the tenant is not available")]
    TenantUnavailable,
    /// The tenant is deleted, so it cannot be resumed.
    #[error("the tenant was deleted")]
    TenantDeleted,
    /// The invite code is unknown, already used, expired or revoked, or
    /// its org is gone. Deliberately one answer for all.
    #[error("the invite is invalid or expired")]
    InviteInvalid,
    /// The caller is already a member of the invite's org; the invite is
    /// left unused.
    #[error("already a member of this org")]
    AlreadyMember,
    /// The provider identity already belongs to another user.
    #[error("this {0} account is linked to another user")]
    IdentityInUse(Provider),
    /// The user already has an identity from this provider.
    #[error("a {0} account is already linked")]
    ProviderAlreadyLinked(Provider),
    /// Unlinking would leave the user with no way to sign in.
    #[error("cannot unlink the last sign-in method")]
    LastIdentity,
    /// The user has no identity from this provider.
    #[error("no {0} account is linked")]
    NotLinked(Provider),
    /// The provider refused, or its answer was unusable.
    #[error("sign-in provider error: {0}")]
    Provider(String),
    /// A storage or other internal failure. The message is logged, not
    /// sent to clients.
    #[error("internal error: {0}")]
    Internal(String),
}

impl AccountError {
    /// The stable error code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "invalid_request",
            Self::InvalidGrant => "invalid_grant",
            Self::RefreshReused => "refresh_reused",
            Self::AccessDenied => "access_denied",
            Self::InvalidToken => "invalid_token",
            Self::AccountDisabled => "account_disabled",
            Self::LinkRequired { .. } => "link_required",
            Self::EmailInUse(_) => "email_in_use",
            Self::IdentityInUse(_) => "identity_in_use",
            Self::ProviderAlreadyLinked(_) => "provider_already_linked",
            Self::LastIdentity => "last_identity",
            Self::NotLinked(_) => "not_linked",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::LastOwner => "last_owner",
            Self::TenantUnavailable => "tenant_unavailable",
            Self::TenantDeleted => "tenant_deleted",
            Self::InviteInvalid => "invite_invalid",
            Self::AlreadyMember => "already_member",
            Self::Provider(_) => "provider_error",
            Self::Internal(_) => "server_error",
        }
    }

    /// The HTTP status.
    #[must_use]
    pub fn status(&self) -> u16 {
        match self {
            Self::InvalidRequest(_)
            | Self::InvalidGrant
            | Self::RefreshReused
            | Self::AccessDenied
            | Self::LastIdentity
            | Self::NotLinked(_)
            | Self::InviteInvalid => 400,
            Self::InvalidToken => 401,
            Self::AccountDisabled | Self::Forbidden => 403,
            Self::NotFound => 404,
            Self::LinkRequired { .. }
            | Self::EmailInUse(_)
            | Self::IdentityInUse(_)
            | Self::ProviderAlreadyLinked(_)
            | Self::LastOwner
            | Self::TenantUnavailable
            | Self::TenantDeleted
            | Self::AlreadyMember => 409,
            Self::Provider(_) => 502,
            Self::Internal(_) => 500,
        }
    }

    /// The message clients see: internal details stay in the log.
    #[must_use]
    pub fn public_message(&self) -> String {
        match self {
            Self::Internal(_) => "internal error".into(),
            Self::Provider(_) => "the sign-in provider could not complete the request".into(),
            other => other.to_string(),
        }
    }
}

#[cfg(feature = "postgres")]
impl From<sqlx::Error> for AccountError {
    fn from(error: sqlx::Error) -> Self {
        Self::Internal(format!("database: {error}"))
    }
}

/// Result alias.
pub type Result<T, E = AccountError> = std::result::Result<T, E>;
