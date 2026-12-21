//! `intent-accounts`: the cloud account API.
//!
//! This crate holds the sign-in building blocks the account service uses:
//!
//! - [`provider`]: GitHub and Google OAuth clients. The account API is the
//!   OAuth client of both providers (it holds their client secrets), uses
//!   PKCE towards them too, reads the profile once and drops the provider
//!   token.
//! - [`pkce`]: S256 PKCE (RFC 7636) for the desktop's leg of the sign-in.
//! - [`config`]: account API settings, including the client `redirect_uri`
//!   rule (loopback `http://127.0.0.1:<port>/callback`, RFC 8252), and an
//!   injectable clock.
//! - [`ids`]: ULIDs, random secrets and their SHA-256 hashes (codes and
//!   refresh tokens are only ever stored hashed).
//!
//! With the `postgres` feature, [`AccountService`] runs the sign-in itself:
//! the desktop opens the system browser at [`AccountService::start_sign_in`]'s
//! provider redirect with a PKCE challenge and a loopback `redirect_uri`,
//! the provider returns to [`AccountService::callback`], which redirects to
//! the loopback with a one-time code, and the desktop trades that code and
//! its PKCE verifier for a refresh token ([`AccountService::exchange_code`]).
//!
//! - **Identities** are keyed by (provider, subject), never by email. A new
//!   identity whose verified email matches an existing user is refused with
//!   [`AccountError::LinkRequired`]: the user signs in with the existing
//!   provider and links the new one explicitly
//!   ([`AccountService::start_link`]). When that user already has an
//!   identity from the same provider, no link can work, and the answer is
//!   [`AccountError::EmailInUse`] (contact support).
//! - **Sessions**: a refresh token is 32 random bytes, stored only as its
//!   SHA-256. Each refresh rotates it; presenting a rotated token again is
//!   reuse and revokes the whole session ([`AccountError::RefreshReused`]).
//!   30 days idle, 180 days absolute.
//! - **Disabled users** cannot sign in, refresh, or use a session; disabling
//!   revokes every session ([`AccountService::disable_user`]).
//!
//! - **Access**: each sign-in and refresh also returns a short-lived
//!   account access token (a JWT with audience `accounts`, 15 min). Account
//!   calls other than the token endpoints take it as their bearer; the
//!   refresh token only ever goes to the refresh endpoint, and is refused
//!   anywhere else.
//! - **Signing keys** ([`keys`]): ES256, private halves sealed under the
//!   account API's keyring, rotated every 30 days with the next key
//!   published 24 h before it signs; `GET /.well-known/jwks.json` serves
//!   them.
//!
//! - **Orgs and tenants** ([`orgs`]): org owners and admins administer
//!   every tenant of their org; other org members open only the tenants
//!   they are members of. `POST /v1/tenants/{id}/token` mints a 24-hour
//!   tenant access token carrying the caller's current role.
//! - **Invites** ([`invites`]): an org owner or admin makes a one-time
//!   code (stored hashed, 7 days by default) that adds whoever accepts it
//!   to the org with an `admin` or `member` role and, for a member, to
//!   listed tenants of the org.
//!
//! [`http`] serves the service as the account API, and the
//! `intentd-accounts` binary runs it ([`env`] reads its settings).
//!
//! Server-only: the desktop `intentd` never links this crate (the
//! `desktop_isolation` test guards that).

pub mod config;
pub mod env;
pub mod error;
pub mod ids;
pub mod pkce;
pub mod provider;

#[cfg(feature = "postgres")]
mod conn_watch;
#[cfg(feature = "postgres")]
pub mod http;
#[cfg(feature = "postgres")]
pub mod internal;
#[cfg(feature = "postgres")]
pub mod invites;
#[cfg(feature = "postgres")]
pub mod keys;
#[cfg(feature = "postgres")]
pub mod orgs;
#[cfg(feature = "postgres")]
pub mod provisioning;
#[cfg(feature = "postgres")]
pub mod revocations;
#[cfg(feature = "postgres")]
pub mod service;
#[cfg(feature = "postgres")]
mod store;

pub use config::{AccountsConfig, Clock, ConnLimits, KeyPolicy, ManualClock, SystemClock};
pub use error::{AccountError, Result};
#[cfg(feature = "postgres")]
pub use invites::{AcceptedInvite, CreatedInvite, InviteTenant, InviteView, NewInvite};
#[cfg(feature = "postgres")]
pub use orgs::{
    OrgMemberView, OrgRole, OrgView, TenantMemberView, TenantStatus, TenantToken, TenantView,
};
pub use provider::{
    AuthorizeRequest, BoxFuture, GithubClient, GithubEndpoints, GoogleClient, GoogleEndpoints,
    OAuthApp, Provider, ProviderClient, ProviderProfile,
};
#[cfg(feature = "postgres")]
pub use service::{
    AccountService, CallbackParams, Exchange, IdentityView, StartRequest, TokenGrant, UserProfile,
};

/// The account database migrations.
#[cfg(feature = "postgres")]
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// Checks that the account database has every migration this build
/// carries, so `serve` refuses a stale schema at startup instead of failing
/// each request.
///
/// # Errors
/// [`AccountError::Internal`] naming what to run.
#[cfg(feature = "postgres")]
pub async fn check_migrated(pool: &sqlx::PgPool) -> Result<()> {
    let needed = MIGRATOR.iter().map(|m| m.version).max().unwrap_or(0);
    let applied: Option<i64> =
        sqlx::query_scalar("SELECT max(version) FROM _sqlx_migrations WHERE success")
            .fetch_one(pool)
            .await
            .map_err(|e| {
                AccountError::Internal(format!(
                    "read the migration table ({e}); run `intentd-accounts migrate` first"
                ))
            })?;
    if applied.unwrap_or(0) < needed {
        return Err(AccountError::Internal(format!(
            "the account database is at migration {}, this build needs {needed}; \
             run `intentd-accounts migrate` first",
            applied.unwrap_or(0)
        )));
    }
    Ok(())
}

/// Runs the account database migrations.
///
/// # Errors
/// When a migration fails.
#[cfg(feature = "postgres")]
pub async fn migrate(pool: &sqlx::PgPool) -> Result<()> {
    MIGRATOR
        .run(pool)
        .await
        .map_err(|e| AccountError::Internal(format!("migrate: {e}")))
}
