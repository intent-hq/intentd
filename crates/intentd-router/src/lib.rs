//! `intentd-router`: holder-sticky TLS/WebSocket router for multi-tenant
//! `intentd-server` deployments (Phase 1).
//!
//! Clients connect to `<tenant>.<domain>:<port>` over WSS. The router:
//! - terminates TLS with a per-tenant self-signed EC P-256 certificate stored
//!   in Postgres (`tenant_tls_cert`, private key sealed with `SecretKeyring`)
//!   and selected via TLS SNI;
//! - validates SNI vs HTTP `Host` (`421 Misdirected Request` on mismatch) and
//!   rejects unknown tenants (`404 Not Found`) and non-client paths such as
//!   `/node/*` (`404 Not Found`);
//! - resolves the tenant's live lease holder in Postgres via the two-step
//!   Neki-safe lookup (`live_tenant_holder_process`), returning `503 Service
//!   Unavailable` with `Retry-After: 1` when no compatible live holder exists;
//! - proxies `/ws`, `/tunnel`, and `/invite` over the internal mTLS hop to the
//!   holder, setting `X-Intent-Tenant`, `X-Forwarded-For`, and
//!   `X-Intent-Router-Protocol: 1`;
//! - polls Postgres every second for tenants that have live proxied
//!   connections and closes proxied sockets with WebSocket `1001 Going Away`
//!   (`"tenant holder changed"`) when the holder changes or its lease expires,
//!   so clients reconnect to the new holder.
//!
//! Built only with `--features postgres`; never linked by the desktop `intentd`
//! binary.

#[cfg(feature = "postgres")]
pub mod certs;
#[cfg(feature = "postgres")]
pub mod cloud;
#[cfg(feature = "postgres")]
pub mod config;
#[cfg(feature = "postgres")]
pub mod holder;
#[cfg(feature = "postgres")]
pub mod proxy;
#[cfg(feature = "postgres")]
mod spread;

#[cfg(feature = "postgres")]
pub use certs::TenantCertManager;
#[cfg(feature = "postgres")]
pub use cloud::{
    CloudAuth, CloudCert, CloudHost, CloudIdentity, KeySource, CLOSE_REASON_ACCESS_REVOKED,
};
#[cfg(feature = "postgres")]
pub use config::{
    harden_process, keyring_from_env, CloudSettings, InternalHopTls, NatsSettings, RouterConfig,
    RouterMode, ACCOUNTS_INTERNAL_URL_ENV, ACTIVE_KEY_ENV, BIND_ENV, CLOUD_CERT_ENV,
    CLOUD_DOMAIN_ENV, CLOUD_KEY_ENV, DEFAULT_TENANT_ENV, INSECURE_ENV, INSECURE_INTERNAL_ENV,
    INTERNAL_CA_ENV, INTERNAL_CERT_ENV, INTERNAL_KEY_ENV, INTERNAL_SERVER_NAME_ENV, KEYS_FILE_ENV,
    KEY_ENV, KEY_ID_ENV, MODE_ENV, NATS_CREDS_ENV, NATS_URL_ENV, PORT_ENV, POSTGRES_URL_ENV,
    PUBLIC_DOMAIN_ENV, PUBLIC_HOSTS_ENV, TLS_DIR_ENV,
};
#[cfg(feature = "postgres")]
pub use holder::{check_startup_compatibility, HolderLookup, HolderResolver, HolderTarget};
#[cfg(feature = "postgres")]
pub use proxy::{NatsHealth, Router, RouterHandle};
