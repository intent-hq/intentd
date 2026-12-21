//! `intent-cloud-auth`: the cloud access token, shared by the account API
//! (which signs it), the router and `intentd-server` (which verify it).
//!
//! An access token is a compact JWT signed with ES256 (ECDSA P-256 over
//! SHA-256), with the signing key named by the header `kid`. Its audience is
//! exactly one tenant (`tenant:<id>`). See [`AccessClaims`] for the claims.
//!
//! An account access token ([`AccountClaims`], audience
//! [`ACCOUNTS_AUDIENCE`]) is a short-lived bearer for the account API itself;
//! [`verify_account`] checks it, and [`verify`] refuses it.
//!
//! - [`verify`] checks one token against a [`KeySet`]: header `alg`, `typ`
//!   ([`TYP`]) and `kid`, no `crit`, the signature, `iss`, `aud`, and `exp` / `nbf` with
//!   [`CLOCK_SKEW_SECS`] of skew.
//! - [`JwksCache`] holds the last good key set and refetches it on an
//!   unknown `kid`, at most once per [`JwksCache::refetch_interval`], keeping
//!   the old set when a fetch fails.
//! - [`Es256Signer`] signs tokens. The account API holds the private keys;
//!   tests anywhere use it to mint tokens against a throwaway key.
//!
//! - [`RevocationSet`] holds recent [`RevocationEvent`]s; with the `client`
//!   feature, [`run_revocation_feed`] keeps one current from NATS and the
//!   account API's internal catch-up read ([`InternalAccountsClient`]).
//!
//! The crate is server-only: the desktop `intentd` never links it.

mod b64;
mod cache;
mod claims;
#[cfg(feature = "client")]
pub mod client;
#[cfg(feature = "client")]
pub mod feed;
mod jwk;
pub mod names;
pub mod revocation;
mod sign;
mod verify;

pub use cache::{JwksCache, DEFAULT_REFETCH_INTERVAL};
pub use claims::{
    audience_for, tenant_from_audience, AccessClaims, AccountClaims, TenantRole, ACCOUNTS_AUDIENCE,
};
#[cfg(feature = "client")]
pub use client::{ClientError, InternalAccountsClient};
#[cfg(feature = "client")]
pub use feed::{run_revocation_feed, FeedConfig, RevocationSource, SharedRevocations};
pub use jwk::{Jwk, Jwks, KeySet, KeySetError};
pub use names::{
    CLOUD_DOMAIN_ENV, DEFAULT_ACCOUNTS_PUBLIC_URL, DEFAULT_CLOUD_DOMAIN, DEFAULT_ISSUER, ISSUER_ENV,
};
pub use revocation::{RevocationEvent, RevocationSet, REVOCATIONS_SUBJECT};
pub use sign::{Es256Signer, SignError};
pub use verify::{token_kid, verify, verify_account, VerifyError, CLOCK_SKEW_SECS};

/// The only JWS algorithm this crate accepts or produces.
pub const ALG: &str = "ES256";

/// The header `typ` of an access token (RFC 9068), required on verify, so
/// another JWT the same key might sign later cannot pass as one.
pub const TYP: &str = "at+jwt";
