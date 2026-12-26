//! The account API's internal endpoints, as routers and servers call them
//! (feature `client`).
//!
//! The internal listener takes mTLS with the cluster CA and reads the
//! caller's role from its certificate's role SAN (`urn:intent:peer:router`
//! or `urn:intent:peer:server`). [`InternalAccountsClient`] takes a ready
//! rustls client config holding that certificate, so each binary keeps its
//! own certificate settings.

use std::time::Duration;

use serde::de::DeserializeOwned;

use crate::{Jwks, RevocationEvent};

/// Bound on one internal request, connect included.
pub const INTERNAL_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Most events one catch-up page asks for (the account API caps it there).
pub const REVOCATION_PAGE_LIMIT: u32 = 1000;

/// Why an internal request failed. The text never holds a token or key.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The base URL is not `https://` (or `http://` on loopback).
    #[error("account API internal URL {0:?}: {1}")]
    BadUrl(String, &'static str),
    /// Building the HTTP client failed.
    #[error("account API client: {0}")]
    Build(String),
    /// The request failed (connect, TLS, timeout, body).
    #[error("account API {path}: {message}")]
    Request {
        /// The request path.
        path: String,
        /// What went wrong.
        message: String,
    },
    /// Catch-up got a full page that did not move the cursor (an account
    /// API bug); reading on would ask for the same page forever.
    #[error("account API revocations after {after}: a full page did not move the cursor")]
    Stuck {
        /// The cursor the page was read after.
        after: i64,
    },
    /// The path does not start with `/`.
    #[error("account API path must start with /")]
    BadPath,
    /// The account API answered something other than `200`.
    #[error("account API {path}: status {status}")]
    Status {
        /// The request path.
        path: String,
        /// The HTTP status.
        status: u16,
    },
}

/// A client of the account API's internal listener.
#[derive(Debug, Clone)]
pub struct InternalAccountsClient {
    base: String,
    http: reqwest::Client,
}

impl InternalAccountsClient {
    /// A client of `base_url` (for example
    /// `https://accounts-internal.intent.svc:8443`) presenting the
    /// certificate in `tls`. Plain `http://` is accepted only on loopback,
    /// for tests and local runs.
    ///
    /// # Errors
    /// [`ClientError::BadUrl`] or [`ClientError::Build`].
    pub fn new(base_url: &str, tls: rustls::ClientConfig) -> Result<Self, ClientError> {
        let base = base_url.trim().trim_end_matches('/').to_owned();
        let parsed = reqwest::Url::parse(&base)
            .map_err(|_| ClientError::BadUrl(String::new(), "not a URL"))?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            // Never repeat credentials in the error.
            return Err(ClientError::BadUrl(String::new(), "has user info"));
        }
        let loopback = match parsed.host() {
            Some(url::Host::Domain(host)) => host == "localhost",
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            None => return Err(ClientError::BadUrl(base, "no host")),
        };
        match parsed.scheme() {
            "https" => {}
            "http" if loopback => {}
            "http" => return Err(ClientError::BadUrl(base, "plain http off loopback")),
            _ => return Err(ClientError::BadUrl(base, "scheme is not https")),
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(ClientError::BadUrl(base, "has a query or fragment"));
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "internal mTLS client targeting operator-configured intentd-accounts service URL"
        )]
        let http = reqwest::Client::builder()
            .use_preconfigured_tls(tls)
            .timeout(INTERNAL_REQUEST_TIMEOUT)
            .connect_timeout(INTERNAL_REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| ClientError::Build(e.to_string()))?;
        Ok(Self { base, http })
    }

    /// `GET /internal/v1/revocations?after=<after>&limit=<limit>`: events
    /// above `after`, oldest first.
    ///
    /// # Errors
    /// A [`ClientError`].
    pub async fn revocations_after(
        &self,
        after: i64,
        limit: u32,
    ) -> Result<Vec<RevocationEvent>, ClientError> {
        #[derive(serde::Deserialize)]
        struct Page {
            revocations: Vec<RevocationEvent>,
        }
        let page: Page = self
            .get_json(&format!(
                "/internal/v1/revocations?after={after}&limit={limit}"
            ))
            .await?;
        Ok(page.revocations)
    }

    /// `GET /internal/v1/jwks`: the published signing keys.
    ///
    /// # Errors
    /// A [`ClientError`].
    pub async fn jwks(&self) -> Result<Jwks, ClientError> {
        self.get_json("/internal/v1/jwks").await
    }

    /// `GET <path>` (an absolute path under the base URL, query included),
    /// decoded from JSON. Only `200` succeeds.
    ///
    /// # Errors
    /// A [`ClientError`].
    pub async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        if !path.starts_with('/') || path.starts_with("//") {
            return Err(ClientError::BadPath);
        }
        let shown = path.split('?').next().unwrap_or(path).to_owned();
        let request_error = |e: reqwest::Error| ClientError::Request {
            path: shown.clone(),
            message: e.without_url().to_string(),
        };
        let response = self
            .http
            .get(format!("{}{path}", self.base))
            .send()
            .await
            .map_err(request_error)?;
        let status = response.status();
        if status != reqwest::StatusCode::OK {
            return Err(ClientError::Status {
                path: shown,
                status: status.as_u16(),
            });
        }
        response.json().await.map_err(request_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[expect(
        deprecated,
        reason = "ring is the pinned provider, as intent-transport's"
    )]
    fn tls() -> rustls::ClientConfig {
        rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth()
    }

    #[tokio::test]
    async fn get_json_needs_an_absolute_path() {
        let client = InternalAccountsClient::new("https://accounts.internal", tls()).unwrap();
        for bad in ["@evil.example/x", "internal/v1/jwks", "//evil.example/x"] {
            assert!(
                matches!(
                    client.get_json::<serde_json::Value>(bad).await,
                    Err(ClientError::BadPath)
                ),
                "{bad}"
            );
        }
        let err = InternalAccountsClient::new("https://user:secret@a", tls()).unwrap_err();
        assert!(!err.to_string().contains("secret"), "{err}");
    }

    #[test]
    fn refuses_plain_http_off_loopback_and_odd_urls() {
        for ok in [
            "https://accounts.internal:8443",
            "https://accounts.internal:8443/",
            "http://127.0.0.1:9000",
            "http://[::1]:9000",
            "http://localhost:9000",
        ] {
            assert!(InternalAccountsClient::new(ok, tls()).is_ok(), "{ok}");
        }
        for bad in [
            "http://accounts.internal",
            "ftp://127.0.0.1",
            "https://a/?x=1",
            "https://user:secret@accounts.internal",
            "not a url",
            "",
        ] {
            assert!(
                matches!(
                    InternalAccountsClient::new(bad, tls()),
                    Err(ClientError::BadUrl(..))
                ),
                "{bad}"
            );
        }
    }
}
