//! Account API settings and the clock.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use url::{Host, Url};

use crate::error::{AccountError, Result};
use crate::Provider;

/// The source of "now", so tests can move time.
pub trait Clock: Send + Sync {
    /// The current time.
    fn now(&self) -> DateTime<Utc>;
}

/// The system clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// A clock tests set and advance by hand.
#[derive(Debug, Clone)]
pub struct ManualClock(Arc<Mutex<DateTime<Utc>>>);

impl ManualClock {
    /// A clock reading `start`.
    #[must_use]
    pub fn new(start: DateTime<Utc>) -> Self {
        Self(Arc::new(Mutex::new(start)))
    }

    /// Moves the clock forward by `by`.
    pub fn advance(&self, by: TimeDelta) {
        let mut now = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        *now += by;
    }
}

impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// When access-token signing keys rotate.
#[derive(Debug, Clone, Copy)]
pub struct KeyPolicy {
    /// How long a key signs (30 days).
    pub rotation: TimeDelta,
    /// How long a `next` key is published before it signs (24 h).
    pub next_lead: TimeDelta,
    /// How long a retired key stays published (25 h: the longest token
    /// life plus a margin).
    pub retired_keep: TimeDelta,
}

impl Default for KeyPolicy {
    fn default() -> Self {
        Self {
            rotation: TimeDelta::days(30),
            next_lead: TimeDelta::hours(24),
            retired_keep: TimeDelta::hours(25),
        }
    }
}

/// Account API settings.
#[derive(Debug, Clone)]
pub struct AccountsConfig {
    /// The API's public base URL ([`intent_cloud_auth::DEFAULT_ACCOUNTS_PUBLIC_URL`]
    /// in production); the provider callbacks are under it.
    pub public_url: Url,
    /// The `iss` of every token the API signs, and the only one it accepts
    /// ([`intent_cloud_auth::DEFAULT_ISSUER`] by default). `intentd-accounts`
    /// refuses to start unless it is the origin of [`Self::public_url`].
    pub issuer: String,
    /// Client redirect URIs accepted verbatim besides the loopback form
    /// (for example the iOS universal link).
    pub extra_redirect_uris: Vec<String>,
    /// How long a started sign-in waits for the provider (10 min).
    pub pending_ttl: TimeDelta,
    /// How long the one-time code is valid (60 s).
    pub code_ttl: TimeDelta,
    /// Refresh-token idle lifetime, extended on each rotation (30 days).
    pub refresh_idle_ttl: TimeDelta,
    /// Absolute session lifetime from sign-in (180 days).
    pub session_ttl: TimeDelta,
    /// Lifetime of an account access token, the bearer of the account
    /// API's own endpoints (15 min).
    pub account_token_ttl: TimeDelta,
    /// Lifetime of a tenant access token (24 h; checked only when a
    /// connection opens).
    pub access_token_ttl: TimeDelta,
    /// The domain tenants are served under: a tenant's host is
    /// `<tenant id>.<cloud_domain>`.
    pub cloud_domain: String,
    /// Signing-key rotation.
    pub key_policy: KeyPolicy,
    /// The most a sign-in callback spends on provider calls (25 s; each
    /// call also has its own timeout). The browser's request reaches the
    /// API through a load balancer that gives up after 60 s, so the
    /// callback must answer well before that.
    pub provider_budget: Duration,
}

/// Connection timeouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnLimits {
    /// How long a connection may sit with no request in progress. Must be
    /// longer than the idle timeout of any load balancer in front (the AWS
    /// ALB's is 60 s), so the balancer always closes first. Default 75 s.
    pub keep_alive_idle: Duration,
    /// How long a request head may take from its first byte. Default 10 s.
    pub header_read_timeout: Duration,
}

impl Default for ConnLimits {
    fn default() -> Self {
        Self {
            keep_alive_idle: Duration::from_secs(75),
            header_read_timeout: Duration::from_secs(10),
        }
    }
}

impl AccountsConfig {
    /// Defaults for `public_url`, with the production issuer and cloud
    /// domain.
    #[must_use]
    pub fn new(public_url: Url) -> Self {
        Self {
            public_url,
            issuer: intent_cloud_auth::DEFAULT_ISSUER.into(),
            extra_redirect_uris: Vec::new(),
            pending_ttl: TimeDelta::minutes(10),
            code_ttl: TimeDelta::seconds(60),
            refresh_idle_ttl: TimeDelta::days(30),
            session_ttl: TimeDelta::days(180),
            account_token_ttl: TimeDelta::minutes(15),
            access_token_ttl: TimeDelta::hours(24),
            cloud_domain: intent_cloud_auth::DEFAULT_CLOUD_DOMAIN.into(),
            key_policy: KeyPolicy::default(),
            provider_budget: Duration::from_secs(25),
        }
    }

    /// The provider callback URL the account API registers with
    /// `provider`.
    #[must_use]
    pub fn callback_url(&self, provider: Provider) -> String {
        let mut url = self.public_url.clone();
        url.set_query(None);
        url.set_fragment(None);
        let base = url.as_str().trim_end_matches('/');
        format!("{base}/v1/auth/{}/callback", provider.as_str())
    }

    /// Checks a client `redirect_uri`: a loopback
    /// `http://127.0.0.1:<port>/callback` (or `[::1]`) per RFC 8252 §7.3, or
    /// one of [`Self::extra_redirect_uris`]. The URI must already be in its
    /// canonical form, and needs an explicit port (`:80` is the scheme
    /// default, so it is refused).
    ///
    /// # Errors
    /// [`AccountError::InvalidRequest`] otherwise.
    pub fn validate_redirect_uri(&self, uri: &str) -> Result<()> {
        if self
            .extra_redirect_uris
            .iter()
            .any(|allowed| allowed == uri)
        {
            return Ok(());
        }
        let bad = || {
            AccountError::InvalidRequest(
                "redirect_uri must be http://127.0.0.1:<port>/callback".into(),
            )
        };
        let url = Url::parse(uri).map_err(|_| bad())?;
        // Only the canonical form: the parser drops tabs and newlines, reads
        // `\\` as `/`, resolves dot segments and numeric hosts, so a raw
        // string that differs from its parse is refused rather than stored.
        if url.as_str() != uri {
            return Err(bad());
        }
        let loopback = match url.host() {
            Some(Host::Ipv4(ip)) => ip == Ipv4Addr::LOCALHOST,
            Some(Host::Ipv6(ip)) => ip == Ipv6Addr::LOCALHOST,
            _ => false,
        };
        let ok = url.scheme() == "http"
            && loopback
            && url.port().is_some_and(|p| p != 0)
            && url.path() == "/callback"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none();
        if ok {
            Ok(())
        } else {
            Err(bad())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> AccountsConfig {
        let mut config = AccountsConfig::new(Url::parse("https://accounts.example/").unwrap());
        config
            .extra_redirect_uris
            .push("https://app.example/ios/callback".into());
        config
    }

    #[test]
    fn callback_url_is_under_the_public_url() {
        assert_eq!(
            config().callback_url(Provider::Google),
            "https://accounts.example/v1/auth/google/callback"
        );
    }

    #[test]
    fn redirect_uri_must_be_loopback_callback_or_listed() {
        let config = config();
        for ok in [
            "http://127.0.0.1:53682/callback",
            "http://[::1]:1/callback",
            "https://app.example/ios/callback",
        ] {
            assert!(config.validate_redirect_uri(ok).is_ok(), "{ok}");
        }
        for bad in [
            "http://localhost:53682/callback",
            "https://127.0.0.1:53682/callback",
            "http://127.0.0.1/callback",
            "http://127.0.0.1:53682/other",
            "http://127.0.0.1:53682/callback?x=1",
            "http://127.0.0.1:53682/callback#f",
            "http://user@127.0.0.1:53682/callback",
            "http://10.0.0.1:53682/callback",
            "intent://callback",
            "not a url",
            "http://127.0.0.1:5/call\nback",
            "http://127.0.0.1:5/call\tback",
            "http:\\\\127.0.0.1:5\\callback",
            "http://2130706433:5/callback",
            "http://0x7f.1:5/callback",
            "http://127.0.0.1:5/x/../callback",
            "http://127.0.0.1:5/./callback",
            "HTTP://127.0.0.1:5/callback",
            "http://127.0.0.1:80/callback",
        ] {
            assert!(config.validate_redirect_uri(bad).is_err(), "{bad}");
        }
    }
}
