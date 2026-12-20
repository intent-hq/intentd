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
//! Identities are keyed by (provider, subject), never by email: a provider
//! profile's [`ProviderProfile::subject`] is the provider's stable account
//! id.
//!
//! Server-only: the desktop `intentd` never links this crate (the
//! `desktop_isolation` test guards that).

pub mod config;
pub mod error;
pub mod ids;
pub mod pkce;
pub mod provider;

pub use config::{AccountsConfig, Clock, ManualClock, SystemClock};
pub use error::{AccountError, Result};
pub use provider::{
    AuthorizeRequest, BoxFuture, GithubClient, GithubEndpoints, GoogleClient, GoogleEndpoints,
    OAuthApp, Provider, ProviderClient, ProviderProfile,
};
