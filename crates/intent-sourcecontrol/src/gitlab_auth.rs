//! GitLab connection engine: instance host normalization, the OAuth
//! **device authorization grant** (RFC 8628), and personal-access-token (PAT)
//! validation — the `gitlab` sibling of [`crate::device_flow`].
//!
//! Device grant: [`start_device_grant_with_store`] posts to
//! `https://<host>/oauth/authorize_device` for a `user_code` the user enters
//! at the returned `verification_uri`, then [`GitlabDeviceFlow::poll_once`]
//! polls `POST /oauth/token` (`grant_type=urn:ietf:params:oauth:grant-type:device_code`)
//! until the user authorizes (or the code expires / is denied). On success
//! the access token is persisted straight into the file-backed secret store
//! under `sourceControl.gitlab.token` — the slot [`crate::gitlab_token`]
//! reads first. GitLab added the grant in 17.1 (17.2 for self-managed
//! behind a feature flag); an older instance answers 404, and an instance
//! whose application is not enabled for the grant answers
//! `unauthorized_client` — both map to [`Error::DeviceGrantUnsupported`] so
//! the caller can offer the PAT path.
//!
//! PAT: [`validate_pat`] proves a pasted token against `GET /api/v4/user`.
//!
//! Refresh: a device-grant access token lives two hours; the grant also
//! returns a refresh token, persisted under `sourceControl.gitlab.refreshToken`
//! next to the access token's expiry (`sourceControl.gitlab.tokenExpiresAt`).
//! [`refresh_access_token`] exchanges it (`POST /oauth/token`,
//! `grant_type=refresh_token`) for a rotated pair and persists both. A PAT has
//! neither — [`stored_credential`] tells the two apart for callers.
//!
//! Only a *public* OAuth application `client_id` is needed (no secret). 🔒
//! Tokens and the `device_code` are secrets: never logged, never carried in
//! any `Debug`/`Serialize` shape, never returned to callers.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use intent_core::FileSecretStore;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::timeout;

use crate::error::{Error, Result};
use crate::github::{CONNECT_TIMEOUT, READ_WRITE_TIMEOUT};
use crate::gitlab_token::{EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT};

/// Canonical host of the hosted (gitlab.com) instance.
pub const GITLAB_COM_HOST: &str = "gitlab.com";

/// Default OAuth application client id for the device grant on gitlab.com
/// (public by design — device-grant apps have no secret). Used **only** when
/// the canonical host is [`GITLAB_COM_HOST`]; self-managed instances must
/// configure `sourceControl.gitlab.oauthClientId`. This is the Application
/// ID of the intent-hq public (non-confidential) OAuth application on
/// gitlab.com — an identifier, not a secret. Empty would mean "no client id":
/// the device grant is reported unsupported and the PAT path is the only
/// connection method.
pub const GITLAB_COM_OAUTH_CLIENT_ID: &str =
    "039fc60c98dfdb1b25c2b2b00c7f07ee4f3f2d6a3b6aa5e6ec763cd0fa95a47e";

/// Scopes requested by the device grant. `api` (rather than the narrower
/// `read_api` + `write_repository`) because snippet create/delete — planned
/// for the pasteboard work — is only reachable through the full `api` scope.
pub const DEVICE_GRANT_SCOPES: &[&str] = &["api"];

/// Extra seconds RFC 8628 §3.5 mandates after a `slow_down` response.
const SLOW_DOWN_BUMP_SECS: u64 = 5;

/// Bounded wait for a blocking secret-store write/delete (mirrors
/// `crate::device_flow`).
const SECRET_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Refresh a device-grant access token this long before its recorded expiry
/// rather than racing the deadline on the next API call.
pub const REFRESH_LEEWAY: Duration = Duration::from_secs(5 * 60);

/// A validated GitLab instance: canonical lowercase host plus the `https://`
/// base every `/oauth/*` and `/api/v4/*` request hangs off.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitlabHost {
    host: String,
    logical_base_url: String,
    base_url: String,
}

impl GitlabHost {
    /// Normalize a user-supplied instance reference: `gitlab.com`,
    /// `GitLab.Acme.internal/`, `https://gitlab.acme.internal/gitlab` (a
    /// relative-URL-root prefix is kept), trailing slashes tolerated. The
    /// scheme must be `https`; plain `http` is accepted only for loopback
    /// (`127.0.0.1`, `::1`, `localhost`) as the test seam.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] for an empty/unparseable value, a non-https
    /// non-loopback scheme, or embedded credentials / query / fragment.
    pub fn parse(input: &str) -> Result<Self> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Err(Error::Config("gitlab host is empty".to_string()));
        }
        let with_scheme = if trimmed.contains("://") {
            trimmed.to_string()
        } else {
            format!("https://{trimmed}")
        };
        let mut url = reqwest::Url::parse(&with_scheme)
            .map_err(|e| Error::Config(format!("invalid gitlab host {trimmed:?}: {e}")))?;
        let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
            return Err(Error::Config(format!(
                "invalid gitlab host {trimmed:?}: no host"
            )));
        };
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Error::Config(
                "gitlab host must not carry credentials, a query, or a fragment".to_string(),
            ));
        }
        let loopback = host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        match url.scheme() {
            "https" => {}
            "http" if loopback => {}
            other => {
                return Err(Error::Config(format!(
                    "gitlab host {trimmed:?} must use https (got {other}; http is allowed only for loopback)"
                )))
            }
        }
        let path = url.path().trim_end_matches('/').to_string();
        url.set_path(&path);
        let authority = url
            .port()
            .map_or_else(|| host.clone(), |port| format!("{host}:{port}"));
        let base_url = url.as_str().trim_end_matches('/').to_string();
        Ok(Self {
            host: authority,
            logical_base_url: base_url.clone(),
            base_url,
        })
    }

    /// Canonical lowercase host, with the explicit port when one was given
    /// (`gitlab.com`, `gitlab.acme.internal`, `127.0.0.1:4321`).
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Instance root without a trailing slash (`https://gitlab.com`,
    /// `https://gitlab.acme.internal/gitlab`).
    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Logical identity before any explicit fixture transport override.
    #[must_use]
    pub fn logical_base_url(&self) -> &str {
        &self.logical_base_url
    }

    /// REST v4 base (`<base_url>/api/v4`).
    #[must_use]
    pub fn api_base(&self) -> String {
        format!("{}/api/v4", self.base_url)
    }

    /// True for the hosted instance, where [`GITLAB_COM_OAUTH_CLIENT_ID`] applies.
    #[must_use]
    pub fn is_gitlab_com(&self) -> bool {
        self.logical_base_url == "https://gitlab.com"
    }

    /// The same canonical host, but with every `/oauth/*` and `/api/v4/*`
    /// request sent to `origin` instead — the spawned-daemon test seam that
    /// lets an e2e keep `gitlab.com` as the user-facing host while a loopback
    /// mock answers. `origin` is parsed with the same rules as [`Self::parse`]
    /// (https, or cleartext http on loopback only).
    ///
    /// # Errors
    ///
    /// As [`Self::parse`] for `origin`.
    pub fn with_api_origin(mut self, origin: &str) -> Result<Self> {
        let parsed = Self::parse(origin)?;
        self.base_url = parsed.base_url;
        Ok(self)
    }
}

/// What the secret store holds for GitLab: nothing, a PAT, or a device-grant
/// pair whose access token expires at a known instant. Never carries the
/// tokens themselves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredCredential {
    /// No `sourceControl.gitlab.token` entry.
    None,
    /// An access token without a refresh token — a pasted PAT (no expiry).
    Pat,
    /// A device-grant access token with a refresh token; `expires_at` is the
    /// recorded unix-seconds expiry when one was persisted.
    Device { expires_at: Option<u64> },
}

impl StoredCredential {
    /// True iff this is a device-grant credential whose recorded expiry is
    /// within [`REFRESH_LEEWAY`] of `now` (or already past). A PAT, an absent
    /// credential, or a device credential without a recorded expiry never
    /// needs a proactive refresh.
    #[must_use]
    pub fn needs_refresh_at(self, now_unix: u64) -> bool {
        match self {
            Self::Device {
                expires_at: Some(expires_at),
            } => now_unix.saturating_add(REFRESH_LEEWAY.as_secs()) >= expires_at,
            _ => false,
        }
    }

    /// [`Self::needs_refresh_at`] against the wall clock.
    #[must_use]
    pub fn needs_refresh(self) -> bool {
        self.needs_refresh_at(unix_now())
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Classify what `store` holds for GitLab (see [`StoredCredential`]). Runs the
/// blocking reads on the pool bounded by [`SECRET_WRITE_TIMEOUT`].
///
/// # Errors
///
/// Returns [`Error::Api`] when the store cannot be read or the read times out.
pub async fn stored_credential(store: FileSecretStore) -> Result<StoredCredential> {
    let handle = tokio::task::spawn_blocking(move || -> intent_core::Result<StoredCredential> {
        let mut values = store
            .load_many(&[
                SECRET_ACCOUNT,
                REFRESH_SECRET_ACCOUNT,
                EXPIRES_AT_SECRET_ACCOUNT,
            ])?
            .into_iter();
        let has_token = values
            .next()
            .flatten()
            .is_some_and(|t| !t.trim().is_empty());
        if !has_token {
            return Ok(StoredCredential::None);
        }
        let has_refresh = values
            .next()
            .flatten()
            .is_some_and(|t| !t.trim().is_empty());
        if !has_refresh {
            return Ok(StoredCredential::Pat);
        }
        let expires_at = values
            .next()
            .flatten()
            .and_then(|s| s.trim().parse::<u64>().ok());
        Ok(StoredCredential::Device { expires_at })
    });
    match timeout(
        intent_core::secret_store_timeout(SECRET_WRITE_TIMEOUT),
        handle,
    )
    .await
    {
        Ok(Ok(Ok(c))) => Ok(c),
        Ok(Ok(Err(e))) => Err(Error::Api(format!(
            "could not read gitlab credential state: {e}"
        ))),
        Ok(Err(join_err)) => Err(Error::Api(format!(
            "secret-store read task failed: {join_err}"
        ))),
        Err(_) => Err(Error::Api(format!(
            "secret-store read timed out for {SECRET_ACCOUNT}"
        ))),
    }
}

/// Exchange the stored refresh token for a rotated access + refresh token
/// pair (`POST /oauth/token`, `grant_type=refresh_token`) and persist both
/// (plus the new expiry). GitLab rotates the refresh token on every use, so
/// the persisted pair is always the latest one.
///
/// # Errors
///
/// Returns [`Error::Auth`] when no refresh token is stored (a PAT, or nothing
/// connected) or the instance rejects the grant (`invalid_grant`: revoked,
/// expired, or already-used refresh token) — the connection is unrecoverable
/// and the caller should disconnect; [`Error::Config`] for an empty
/// `client_id`; [`Error::Api`] / [`Error::Decode`] for transport and
/// mis-shaped responses (retryable, the stored pair is left untouched).
pub async fn refresh_access_token(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
) -> Result<()> {
    refresh_access_token_with_lease(host, client_id, store, None)
        .await
        .map(|_| ())
}

/// A caller-owned persistence lock retained by blocking writes even on timeout.
pub type PersistenceLease = std::sync::Arc<dyn std::any::Any + Send + Sync>;

/// The actual secret writer's completion, including all token siblings. A
/// failed or panicked write may have changed part of the pair; it is not a
/// rollback. Caller timeout is not a completion and never emits this outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GitlabWriteOutcome {
    Persisted,
    Uncertain,
}

/// An owner fence around the existing persistence operation. Comparison material
/// is borrowed within that operation; observers perform no persistence or compensation.
pub trait GitlabWriteObserver: Send + Sync {
    /// Validate original ownership and retire admissions before the first write.
    ///
    /// # Errors
    /// Rejects a retired original writer, before any secret effect.
    fn before_write(&self) -> Result<()>;
    /// Account evidence from the newly exchanged refresh token, when available.
    fn verified_user(&self, user: Option<GitlabUser>);
    /// Borrow the exact selected tuple after ALL original sibling writes succeed.
    /// This is candidate comparison material, not a settlement or authority grant.
    /// Implementations must not retain or expose the borrowed credentials.
    fn persisted_credential(
        &self,
        _access: &str,
        _refresh: Option<&str>,
        _expires_at: Option<u64>,
    ) {
    }
    /// Called by the actual blocking writer while its persistence lease is held.
    fn settled(&self, outcome: GitlabWriteOutcome);
}

/// Refresh while retaining a caller's persistence lock until all writes finish.
///
/// # Errors
/// As [`refresh_access_token`].
pub async fn refresh_access_token_with_lease(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    lease: Option<PersistenceLease>,
) -> Result<Option<Vec<String>>> {
    let grant = refresh_grant(host, client_id, store).await?;
    let scopes = grant.scopes.clone();
    grant.commit_with_lease(lease).await?;
    Ok(scopes)
}

/// Exchange the stored refresh token without starting credential persistence.
/// The caller must retain this opaque grant through owned completion.
///
/// # Errors
/// Returns the same exchange/read errors as [`refresh_access_token`].
pub async fn refresh_grant(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
) -> Result<GitlabGrant> {
    refresh_grant_with_egress(
        host,
        client_id,
        store,
        &intent_core::EgressPolicy::Unrestricted,
    )
    .await
}

/// [`refresh_grant`] enforcing `egress_policy` (DNS-pinned, `.no_proxy()`, no redirects).
///
/// # Errors
/// As [`refresh_grant`].
pub async fn refresh_grant_with_egress(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<GitlabGrant> {
    refresh_grant_inner(host, client_id, store, None, None, egress_policy).await
}

/// Exchange exactly `refresh_token` (the caller's read of the stored one),
/// never reloading the store: a caller that compares the stored token
/// before persisting knows which token it consumed.
///
/// # Errors
/// Returns the same exchange errors as [`refresh_access_token`].
pub async fn refresh_grant_with_operand(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    refresh_token: SecretString,
) -> Result<GitlabGrant> {
    refresh_grant_with_operand_and_egress(
        host,
        client_id,
        store,
        refresh_token,
        &intent_core::EgressPolicy::Unrestricted,
    )
    .await
}

/// [`refresh_grant_with_operand`] enforcing `egress_policy`.
///
/// # Errors
/// As [`refresh_grant_with_operand`].
pub async fn refresh_grant_with_operand_and_egress(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    refresh_token: SecretString,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<GitlabGrant> {
    refresh_grant_inner(
        host,
        client_id,
        store,
        None,
        Some(refresh_token),
        egress_policy,
    )
    .await
}

/// Exchange the exact operand attested by the original repository owner.
/// No credential reload or persistence occurs in this exchange.
///
/// # Errors
/// Returns the original owner fence or provider exchange error.
pub async fn refresh_grant_observed(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
    refresh_token: SecretString,
) -> Result<GitlabGrant> {
    refresh_grant_observed_with_egress(
        host,
        client_id,
        store,
        observer,
        refresh_token,
        &intent_core::EgressPolicy::Unrestricted,
    )
    .await
}

/// [`refresh_grant_observed`] enforcing `egress_policy`.
///
/// # Errors
/// As [`refresh_grant_observed`].
pub async fn refresh_grant_observed_with_egress(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
    refresh_token: SecretString,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<GitlabGrant> {
    refresh_grant_inner(
        host,
        client_id,
        store,
        Some(observer),
        Some(refresh_token),
        egress_policy,
    )
    .await
}

/// Refresh and persist through the original owner for standalone engine callers.
/// Service callers retain the opaque grant in their registered completion owner.
///
/// # Errors
/// Returns the original owner, exchange, or persistence error.
pub async fn refresh_access_token_observed(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    lease: PersistenceLease,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
    refresh_token: SecretString,
) -> Result<()> {
    refresh_grant_observed(host, client_id, store, observer.clone(), refresh_token)
        .await?
        .commit_observed(lease, observer)
        .await
}

async fn refresh_grant_inner(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    observer: Option<std::sync::Arc<dyn GitlabWriteObserver>>,
    refresh_operand: Option<SecretString>,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<GitlabGrant> {
    let client_id = client_id.trim();
    if client_id.is_empty() {
        return Err(Error::Config(
            "gitlab token refresh requires a non-empty oauth client id \
             (sourceControl.gitlab.oauthClientId)"
                .to_string(),
        ));
    }
    // Observed repository refresh receives the exact operand attested by its
    // original owner. Never reload another value after that admission. The
    // independent legacy/collaboration API retains its existing store read.
    let refresh_token = if let Some(token) = refresh_operand {
        token
    } else {
        let store = store.clone();
        let handle = tokio::task::spawn_blocking(move || store.load(REFRESH_SECRET_ACCOUNT));
        match timeout(
            intent_core::secret_store_timeout(SECRET_WRITE_TIMEOUT),
            handle,
        )
        .await
        {
            Ok(Ok(Ok(Some(t)))) if !t.trim().is_empty() => SecretString::from(t),
            Ok(Ok(Ok(_))) => {
                return Err(Error::Auth(format!(
                    "no gitlab refresh token stored for {}",
                    host.host()
                )))
            }
            Ok(Ok(Err(e))) => {
                return Err(Error::Api(format!(
                    "could not read gitlab refresh token: {e}"
                )))
            }
            Ok(Err(join_err)) => {
                return Err(Error::Api(format!(
                    "secret-store read task failed: {join_err}"
                )))
            }
            Err(_) => {
                return Err(Error::Api(format!(
                    "secret-store read timed out for {REFRESH_SECRET_ACCOUNT}"
                )))
            }
        }
    };
    if let Some(observer) = &observer {
        observer.before_write()?;
    }
    let token_url = format!("{}/oauth/token", host.base_url());
    let client = http_client_for_url(&token_url, egress_policy).await?;
    let response = client
        .post(token_url)
        .form(&[
            ("client_id", client_id),
            ("refresh_token", refresh_token.expose_secret()),
            ("grant_type", "refresh_token"),
        ])
        .send()
        .await
        .map_err(|e| transport(&e))?;
    let status = response.status();
    let body: Value = response.json().await.map_err(|e| {
        Error::Decode(format!(
            "gitlab token refresh response ({status}) is not json: {e}"
        ))
    })?;
    if !status.is_success() {
        let summary = oauth_error_summary(&body);
        return Err(match body.get("error").and_then(Value::as_str) {
            Some("invalid_grant" | "invalid_client" | "unauthorized_client") => {
                Error::Auth(format!(
                    "gitlab refused to refresh the token for {}: {summary}",
                    host.host()
                ))
            }
            _ => Error::Api(format!(
                "gitlab token refresh on {} failed ({status}): {summary}",
                host.host()
            )),
        });
    }
    match parse_poll_response(&body)? {
        PollResponse::Authorized {
            access_token,
            refresh_token: rotated,
            expires_in,
        } => {
            // Doorkeeper always rotates; keep the old one only if the body
            // somehow omitted a replacement so the next refresh can still try.
            if let Some(observer) = &observer {
                observer.verified_user(
                    validate_pat_with_egress(host, access_token.expose_secret(), egress_policy)
                        .await
                        .ok(),
                );
            }
            Ok(GitlabGrant {
                store,
                access_token,
                refresh_token: Some(rotated.unwrap_or(refresh_token)),
                expires_at: expires_in.map(|secs| unix_now().saturating_add(secs)),
                scopes: body
                    .get("scope")
                    .and_then(Value::as_str)
                    .map(crate::device_flow::parse_scopes),
            })
        }
        other => Err(Error::Decode(format!(
            "unexpected gitlab token refresh response: {other:?}"
        ))),
    }
}

/// The OAuth client id the device grant uses for `host`: the configured
/// `sourceControl.gitlab.oauthClientId` when non-empty, else the compiled
/// [`GITLAB_COM_OAUTH_CLIENT_ID`] — but only on gitlab.com, and only when it
/// is filled in. `None` means the device grant is unavailable for this
/// instance ([`start_device_grant_with_store`] reports [`Error::DeviceGrantUnsupported`]).
#[must_use]
pub fn resolve_client_id(configured: &str, host: &GitlabHost) -> Option<String> {
    let configured = configured.trim();
    if !configured.is_empty() {
        return Some(configured.to_string());
    }
    (host.is_gitlab_com() && !GITLAB_COM_OAUTH_CLIENT_ID.is_empty())
        .then(|| GITLAB_COM_OAUTH_CLIENT_ID.to_string())
}

/// Shared HTTP client for the auth endpoints (and the snippet identity
/// proof, [`crate::identity_proof::gitlab`]): bounded connect and total
/// request time so a dark connection fails instead of pending forever (same
/// budgets and rationale as [`crate::github`], intent-hq/monorepo#1988).
pub(crate) fn http_client() -> Result<reqwest::Client> {
    #[expect(
        clippy::disallowed_methods,
        reason = "used only under EgressPolicy::Unrestricted; restricted callers use http_client_for_url"
    )]
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(READ_WRITE_TIMEOUT)
        .user_agent(concat!("intentd/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| Error::Config(format!("gitlab http client: {e}")))
}

/// Build an outbound GitLab HTTP client targeting `url`, enforcing
/// `egress_policy` (DNS-pinned, `.no_proxy()`, no redirects) when restricted.
pub(crate) async fn http_client_for_url(
    url: &str,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<reqwest::Client> {
    if !egress_policy.is_restricted() {
        return http_client();
    }
    crate::egress_http::build_pinned_client(
        url,
        egress_policy,
        Some(CONNECT_TIMEOUT),
        READ_WRITE_TIMEOUT,
        Some(concat!("intentd/", env!("CARGO_PKG_VERSION"))),
    )
    .await
    .map_err(|e| Error::Config(format!("gitlab http client: {e}")))
}

/// Transport failures. reqwest's messages carry the URL (never headers or
/// form bodies), so no token material can reach the error text.
fn transport(e: &reqwest::Error) -> Error {
    Error::Api(format!("gitlab request failed: {e}"))
}

/// User-facing half of the device-grant start response. Deliberately
/// excludes the secret `device_code` (kept inside [`GitlabDeviceFlow`]) so
/// this shape is safe to serialize onto the wire.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GitlabDeviceAuthorization {
    /// Short code the user types at [`Self::verification_uri`].
    pub user_code: String,
    /// Where the user enters the code (`https://<host>/oauth/device`).
    pub verification_uri: String,
    /// The verification URI with the code pre-filled, when the instance
    /// provides one (RFC 8628 §3.2 `verification_uri_complete`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification_uri_complete: Option<String>,
    /// Seconds until the codes expire.
    pub expires_in: u64,
    /// Minimum seconds between polls.
    pub interval: u64,
}

/// Terminal-visible poll states surfaced to callers. `slow_down` is absorbed
/// internally (the next-poll interval grows) and reported as [`Self::Pending`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GitlabPollStatus {
    /// The user authorized; the token is now persisted in the secret store.
    Authorized,
    /// The user has not entered the code yet — poll again after
    /// [`GitlabDeviceFlow::interval_secs`].
    Pending,
    /// The device/user codes expired; restart the flow.
    Expired,
    /// The user denied the authorization request.
    Denied,
}

/// One token-endpoint exchange's outcome, with the authorized grant still
/// **uncommitted** — see [`GitlabDeviceFlow::exchange_once`].
#[derive(Debug)]
pub enum GitlabExchange {
    /// The user authorized; nothing has been written yet. Call
    /// [`GitlabGrant::commit`] to persist the pair, or drop it to discard the
    /// grant without touching whatever the store holds.
    Authorized(GitlabGrant),
    /// As [`GitlabPollStatus::Pending`].
    Pending,
    /// As [`GitlabPollStatus::Expired`].
    Expired,
    /// As [`GitlabPollStatus::Denied`].
    Denied,
}

/// An authorized device grant the instance has issued but that is not yet in
/// the secret store: the caller decides, after its own checks, whether to
/// [`commit`](Self::commit) it. The tokens never leave this value; `Debug` is
/// redacted and dropping it discards them.
pub struct GitlabGrant {
    store: FileSecretStore,
    access_token: SecretString,
    refresh_token: Option<SecretString>,
    expires_at: Option<u64>,
    scopes: Option<Vec<String>>,
}

impl std::fmt::Debug for GitlabGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitlabGrant")
            .field("has_refresh_token", &self.refresh_token.is_some())
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

impl GitlabGrant {
    /// Scopes reported by the actual grant, not the requested scope list.
    #[must_use]
    pub fn granted_scopes(&self) -> Option<&[String]> {
        self.scopes.as_deref()
    }

    /// Transfer this opaque grant and its lease to a caller-owned completion
    /// record. The caller must register ownership before executing the closure.
    pub fn into_persistence(
        self,
        lease: Option<PersistenceLease>,
    ) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
        token_persistence(
            self.store,
            self.access_token,
            self.refresh_token,
            self.expires_at,
            lease,
        )
    }

    /// Retain the same observer and lease inside a registered physical writer.
    pub fn into_persistence_observed(
        self,
        lease: PersistenceLease,
        observer: std::sync::Arc<dyn GitlabWriteObserver>,
    ) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
        token_persistence_observed(
            self.store,
            self.access_token,
            self.refresh_token,
            self.expires_at,
            lease,
            observer,
        )
    }

    /// Persist the pair into the flow's secret store (replacing whatever it
    /// held, clearing a stale refresh token / expiry when the grant has none).
    ///
    /// # Errors
    ///
    /// Returns an error when the store write fails or times out.
    pub async fn commit(self) -> Result<()> {
        self.commit_with_lease(None).await
    }

    /// Verify this grant's account before writing it.
    ///
    /// # Errors
    /// Returns the provider's auth, scope, transport or decode error.
    pub async fn verify(&self, host: &GitlabHost) -> Result<(GitlabUser, Option<Vec<String>>)> {
        self.verify_with_egress(host, &intent_core::EgressPolicy::Unrestricted)
            .await
    }

    /// [`Self::verify`] enforcing `egress_policy`.
    ///
    /// # Errors
    /// As [`Self::verify`].
    pub async fn verify_with_egress(
        &self,
        host: &GitlabHost,
        egress_policy: &intent_core::EgressPolicy,
    ) -> Result<(GitlabUser, Option<Vec<String>>)> {
        let (user, scopes) = validate_pat_with_scopes_and_egress(
            host,
            self.access_token.expose_secret(),
            egress_policy,
        )
        .await?;
        Ok((user, scopes.or_else(|| self.scopes.clone())))
    }

    /// Keep the caller's persistence lock alive through an abandoned blocking write.
    ///
    /// # Errors
    /// Returns the bounded secret-store write error.
    pub async fn commit_with_lease(self, lease: Option<PersistenceLease>) -> Result<()> {
        persist_tokens_with_lease(
            self.store,
            self.access_token,
            self.refresh_token,
            self.expires_at,
            lease,
        )
        .await
    }

    /// Commit through the existing blocking writer with original-owner fencing.
    ///
    /// # Errors
    /// Returns a stale-owner or bounded secret-write error.
    pub async fn commit_observed(
        self,
        lease: PersistenceLease,
        observer: std::sync::Arc<dyn GitlabWriteObserver>,
    ) -> Result<()> {
        persist_tokens_observed(
            self.store,
            self.access_token,
            self.refresh_token,
            self.expires_at,
            Some(lease),
            Some(observer),
        )
        .await
    }
}

/// Opaque in-flight device-grant handle returned by [`start_device_grant_with_store`].
/// Holds the secret `device_code` privately; `Debug` is redacted.
pub struct GitlabDeviceFlow {
    client: reqwest::Client,
    token_url: String,
    client_id: SecretString,
    device_code: SecretString,
    interval: u64,
    store: FileSecretStore,
    egress_policy: intent_core::EgressPolicy,
}

impl std::fmt::Debug for GitlabDeviceFlow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitlabDeviceFlow")
            .field("token_url", &self.token_url)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

/// Raw `/oauth/authorize_device` success body (RFC 8628 §3.2). Crate-private:
/// carries the secret `device_code`.
#[derive(Deserialize)]
struct DeviceAuthorizationResponse {
    device_code: String,
    user_code: String,
    verification_uri: String,
    #[serde(default)]
    verification_uri_complete: Option<String>,
    expires_in: u64,
    #[serde(default = "default_interval")]
    interval: u64,
}

fn default_interval() -> u64 {
    5
}

/// Start a device grant against `host` for the public `client_id`, requesting
/// [`DEVICE_GRANT_SCOPES`]. The token is persisted to `store` (the caller's
/// secrets file — the daemon's, or an orchestrator tenant's) on authorization;
/// there is deliberately no default-store variant.
///
/// # Errors
///
/// Returns [`Error::Config`] if `client_id` is empty;
/// [`Error::DeviceGrantUnsupported`] when the instance answers 404 on
/// `/oauth/authorize_device` (GitLab < 17.1) or rejects the request with the
/// OAuth `unauthorized_client` error (application not enabled for the device
/// grant); propagates other HTTP/decoding failures.
pub async fn start_device_grant_with_store(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
) -> Result<(GitlabDeviceAuthorization, GitlabDeviceFlow)> {
    start_device_grant_with_store_and_egress(
        host,
        client_id,
        store,
        intent_core::EgressPolicy::Unrestricted,
    )
    .await
}

/// [`start_device_grant_with_store`] enforcing `egress_policy` on both the
/// initial `/oauth/authorize_device` request and every subsequent
/// `/oauth/token` poll.
///
/// # Errors
/// As [`start_device_grant_with_store`].
pub async fn start_device_grant_with_store_and_egress(
    host: &GitlabHost,
    client_id: &str,
    store: FileSecretStore,
    egress_policy: intent_core::EgressPolicy,
) -> Result<(GitlabDeviceAuthorization, GitlabDeviceFlow)> {
    let client_id = client_id.trim();
    if client_id.is_empty() {
        return Err(Error::Config(
            "gitlab device grant requires a non-empty oauth client id \
             (sourceControl.gitlab.oauthClientId)"
                .to_string(),
        ));
    }
    let auth_url = format!("{}/oauth/authorize_device", host.base_url());
    let client = http_client_for_url(&auth_url, &egress_policy).await?;
    let scope = DEVICE_GRANT_SCOPES.join(" ");
    let response = client
        .post(auth_url)
        .form(&[("client_id", client_id), ("scope", scope.as_str())])
        .send()
        .await
        .map_err(|e| transport(&e))?;
    let status = response.status();
    if status == reqwest::StatusCode::NOT_FOUND {
        return Err(Error::DeviceGrantUnsupported(host.host().to_string()));
    }
    let body: Value = response.json().await.map_err(|e| {
        Error::Decode(format!(
            "gitlab device authorization response ({status}) is not json: {e}"
        ))
    })?;
    if !status.is_success() {
        if body.get("error").and_then(Value::as_str) == Some("unauthorized_client") {
            return Err(Error::DeviceGrantUnsupported(host.host().to_string()));
        }
        return Err(Error::Api(format!(
            "gitlab device authorization failed ({status}): {}",
            oauth_error_summary(&body)
        )));
    }
    let codes: DeviceAuthorizationResponse = serde_json::from_value(body).map_err(|e| {
        Error::Decode(format!(
            "unrecognized gitlab device authorization response: {e}"
        ))
    })?;
    let auth = GitlabDeviceAuthorization {
        user_code: codes.user_code,
        verification_uri: codes.verification_uri,
        verification_uri_complete: codes.verification_uri_complete,
        expires_in: codes.expires_in,
        interval: codes.interval,
    };
    let flow = GitlabDeviceFlow {
        client,
        token_url: format!("{}/oauth/token", host.base_url()),
        client_id: SecretString::from(client_id.to_string()),
        device_code: SecretString::from(codes.device_code),
        interval: codes.interval,
        store,
        egress_policy,
    };
    Ok((auth, flow))
}

/// The `error` / `error_description` fields of an OAuth error body — never
/// the raw body, which is not guaranteed to be free of credential material.
fn oauth_error_summary(body: &Value) -> String {
    let code = body
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("unknown error");
    match body.get("error_description").and_then(Value::as_str) {
        Some(desc) if !desc.is_empty() => format!("{code}: {desc}"),
        _ => code.to_string(),
    }
}

impl GitlabDeviceFlow {
    /// Minimum seconds callers must wait before the next [`Self::poll_once`]
    /// (grows when the instance answers `slow_down`).
    #[must_use]
    pub fn interval_secs(&self) -> u64 {
        self.interval
    }

    /// Poll the token endpoint once. On [`GitlabPollStatus::Authorized`] the
    /// access token (and the refresh token, when granted) has already been
    /// persisted to the secret store — it is never returned to the caller.
    /// [`Self::exchange_once`] + [`GitlabGrant::commit`] in one step.
    ///
    /// # Errors
    ///
    /// Returns an error when the token request fails, the response cannot be
    /// classified, or persisting the token fails. Grant expiration and denial
    /// are not errors — they are reported as [`GitlabPollStatus::Expired`]
    /// and [`GitlabPollStatus::Denied`].
    pub async fn poll_once(&mut self) -> Result<GitlabPollStatus> {
        match self.exchange_once().await? {
            GitlabExchange::Authorized(grant) => {
                grant.commit().await?;
                Ok(GitlabPollStatus::Authorized)
            }
            GitlabExchange::Pending => Ok(GitlabPollStatus::Pending),
            GitlabExchange::Expired => Ok(GitlabPollStatus::Expired),
            GitlabExchange::Denied => Ok(GitlabPollStatus::Denied),
        }
    }

    /// Poll the token endpoint once **without** persisting: an authorized
    /// grant comes back as an opaque [`GitlabGrant`] the caller commits (or
    /// drops) after its own checks — the seam for a caller that must decide
    /// under a lock whether this completion still owns the store (the
    /// instance issues the grant once; a dropped grant is simply lost, and
    /// the store is left exactly as it was).
    ///
    /// # Errors
    ///
    /// Returns an error when the token request fails or the response cannot
    /// be classified.
    pub async fn exchange_once(&mut self) -> Result<GitlabExchange> {
        // Doorkeeper reports pending/slow_down/expired/denied as an `error`
        // code on an HTTP 400 body, so classify the body regardless of status.
        let pinned_client = if self.egress_policy.is_restricted() {
            Some(http_client_for_url(&self.token_url, &self.egress_policy).await?)
        } else {
            None
        };
        let active_client = pinned_client.as_ref().unwrap_or(&self.client);
        let response = active_client
            .post(&self.token_url)
            .form(&[
                ("client_id", self.client_id.expose_secret()),
                ("device_code", self.device_code.expose_secret()),
                ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
            ])
            .send()
            .await
            .map_err(|e| transport(&e))?;
        let status = response.status();
        let body: Value = response.json().await.map_err(|e| {
            Error::Decode(format!(
                "gitlab device token response ({status}) is not json: {e}"
            ))
        })?;
        match parse_poll_response(&body)? {
            PollResponse::Authorized {
                access_token,
                refresh_token,
                expires_in,
            } => Ok(GitlabExchange::Authorized(GitlabGrant {
                store: self.store.clone(),
                access_token,
                refresh_token,
                expires_at: expires_in.map(|secs| unix_now().saturating_add(secs)),
                scopes: body
                    .get("scope")
                    .and_then(Value::as_str)
                    .map(crate::device_flow::parse_scopes),
            })),
            PollResponse::Pending => Ok(GitlabExchange::Pending),
            PollResponse::SlowDown { interval } => {
                self.interval = next_interval(self.interval, interval);
                Ok(GitlabExchange::Pending)
            }
            PollResponse::Expired => Ok(GitlabExchange::Expired),
            PollResponse::Denied => Ok(GitlabExchange::Denied),
        }
    }
}

/// Classified device-token poll response (crate-private: the authorized arm
/// carries raw tokens, which must not escape this module).
enum PollResponse {
    Authorized {
        access_token: SecretString,
        refresh_token: Option<SecretString>,
        /// Access-token lifetime in seconds (`expires_in`), when reported.
        expires_in: Option<u64>,
    },
    Pending,
    SlowDown {
        interval: Option<u64>,
    },
    Expired,
    Denied,
}

/// Manual `Debug` so the authorized arm's tokens can never leak through
/// formatting (tests and error paths format this type).
impl std::fmt::Debug for PollResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authorized { .. } => f.write_str("Authorized { <redacted> }"),
            Self::Pending => f.write_str("Pending"),
            Self::SlowDown { interval } => f
                .debug_struct("SlowDown")
                .field("interval", interval)
                .finish(),
            Self::Expired => f.write_str("Expired"),
            Self::Denied => f.write_str("Denied"),
        }
    }
}

/// Classify a device-token poll body per RFC 8628 §3.5. Unknown error codes
/// (`invalid_client`, `invalid_grant`, `unsupported_grant_type`, …) are
/// non-retryable and surface as [`Error::Api`] carrying only the error code
/// and description — never the raw body.
fn parse_poll_response(body: &Value) -> Result<PollResponse> {
    if let Some(token) = body.get("access_token").and_then(Value::as_str) {
        if !token.is_empty() {
            return Ok(PollResponse::Authorized {
                access_token: SecretString::from(token.to_string()),
                refresh_token: body
                    .get("refresh_token")
                    .and_then(Value::as_str)
                    .filter(|t| !t.is_empty())
                    .map(|t| SecretString::from(t.to_string())),
                expires_in: body.get("expires_in").and_then(Value::as_u64),
            });
        }
    }
    match body.get("error").and_then(Value::as_str) {
        Some("authorization_pending") => Ok(PollResponse::Pending),
        Some("slow_down") => Ok(PollResponse::SlowDown {
            interval: body.get("interval").and_then(Value::as_u64),
        }),
        Some("expired_token") => Ok(PollResponse::Expired),
        Some("access_denied") => Ok(PollResponse::Denied),
        Some(_) => Err(Error::Api(format!(
            "gitlab device grant error: {}",
            oauth_error_summary(body)
        ))),
        None => Err(Error::Decode(
            "unrecognized gitlab device-grant poll response".to_string(),
        )),
    }
}

/// Next poll interval after a `slow_down`: at least the mandated current + 5s
/// (RFC 8628 §3.5), growing further to a hinted `interval` when larger —
/// never shrinking below the mandated bump.
fn next_interval(current: u64, hinted: Option<u64>) -> u64 {
    let bumped = current.saturating_add(SLOW_DOWN_BUMP_SECS);
    hinted.unwrap_or(bumped).max(bumped)
}

/// The identity a validated PAT resolves to (`GET /api/v4/user`). Serializes
/// camelCase for the wire; deserializes GitLab's `snake_case` body as well.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitlabUser {
    pub id: u64,
    pub username: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, alias = "avatar_url", skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
}

/// Validate a pasted personal access token against `host`: `GET /api/v4/user`
/// as the bearer must succeed. When the instance reports the token's scopes
/// (`GET /api/v4/personal_access_tokens/self` answers 200 with a `scopes`
/// array) they must include `api`; an instance that does not report them
/// (any non-200, OAuth tokens, older versions) is **not** failed closed.
/// The token is never persisted here — see [`persist_gitlab_token`].
///
/// # Errors
///
/// Returns [`Error::Auth`] for a 401/403 (rejected token) or a confirmed
/// missing `api` scope; [`Error::Api`] / [`Error::Decode`] for other failures.
pub async fn validate_pat(host: &GitlabHost, token: &str) -> Result<GitlabUser> {
    validate_pat_with_egress(host, token, &intent_core::EgressPolicy::Unrestricted).await
}

/// [`validate_pat`] enforcing `egress_policy`.
///
/// # Errors
/// As [`validate_pat`].
pub async fn validate_pat_with_egress(
    host: &GitlabHost,
    token: &str,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<GitlabUser> {
    validate_pat_with_scopes_and_egress(host, token, egress_policy)
        .await
        .map(|(user, _)| user)
}

/// Validate a token and report only permissions observed from the provider.
///
/// # Errors
/// As [`validate_pat`].
pub async fn validate_pat_with_scopes(
    host: &GitlabHost,
    token: &str,
) -> Result<(GitlabUser, Option<Vec<String>>)> {
    validate_pat_with_scopes_and_egress(host, token, &intent_core::EgressPolicy::Unrestricted).await
}

/// [`validate_pat_with_scopes`] enforcing `egress_policy` (DNS-pinned, `.no_proxy()`, no redirects).
///
/// # Errors
/// As [`validate_pat_with_scopes`].
pub async fn validate_pat_with_scopes_and_egress(
    host: &GitlabHost,
    token: &str,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<(GitlabUser, Option<Vec<String>>)> {
    let token = token.trim();
    if token.is_empty() {
        return Err(Error::Auth("gitlab token is empty".to_string()));
    }
    let api = host.api_base();
    let user_url = format!("{api}/user");
    let client = http_client_for_url(&user_url, egress_policy).await?;
    let response = client
        .get(user_url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| transport(&e))?;
    let status = response.status();
    match status.as_u16() {
        401 | 403 => {
            return Err(Error::Auth(format!(
                "gitlab rejected the token for {} ({status})",
                host.host()
            )))
        }
        429 => {
            return Err(Error::RateLimited(format!(
                "gitlab rate limited the token check for {}",
                host.host()
            )))
        }
        _ if !status.is_success() => {
            return Err(Error::Api(format!(
                "gitlab user lookup on {} failed ({status})",
                host.host()
            )))
        }
        _ => {}
    }
    let user: GitlabUser = response
        .json()
        .await
        .map_err(|e| Error::Decode(format!("unrecognized gitlab user response: {e}")))?;

    let scopes = client
        .get(format!("{api}/personal_access_tokens/self"))
        .bearer_auth(token)
        .send()
        .await
        .ok()
        .filter(|r| r.status().is_success());
    let scopes = match scopes {
        Some(response) => reported_scopes(&response.json().await.unwrap_or(Value::Null)),
        None => None,
    };
    check_api_scope(scopes.as_deref(), host.host())?;
    Ok((user, scopes))
}

/// Resolve the account named `username` on `host` (`GET
/// /api/v4/users?username=…`, exact match) — the GitLab twin of GitHub's
/// `GET /users/{login}`, used to pin an invite to a GitLab login. Public on
/// gitlab.com; `token` (the daemon's own credential for the instance, if
/// any) is sent when given so instances that restrict anonymous user lookups
/// still answer.
///
/// # Errors
///
/// Returns [`Error::NotFound`] when no such account exists, [`Error::Auth`]
/// for a 401/403 (the instance will not serve the lookup to this caller),
/// [`Error::RateLimited`] on 429, [`Error::Api`] / [`Error::Decode`] for
/// other failures.
pub async fn lookup_user_by_username(
    host: &GitlabHost,
    token: Option<&str>,
    username: &str,
) -> Result<GitlabUser> {
    lookup_user_by_username_with_egress(
        host,
        token,
        username,
        &intent_core::EgressPolicy::Unrestricted,
    )
    .await
}

/// [`lookup_user_by_username`] enforcing `egress_policy` (DNS-pinned, `.no_proxy()`, no redirects).
///
/// # Errors
/// As [`lookup_user_by_username`].
pub async fn lookup_user_by_username_with_egress(
    host: &GitlabHost,
    token: Option<&str>,
    username: &str,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<GitlabUser> {
    let api = host.api_base();
    let users_url = format!("{api}/users");
    let client = http_client_for_url(&users_url, egress_policy).await?;
    let mut request = client.get(users_url).query(&[("username", username)]);
    if let Some(token) = token.map(str::trim).filter(|t| !t.is_empty()) {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|e| transport(&e))?;
    let status = response.status();
    match status.as_u16() {
        401 | 403 => {
            return Err(Error::Auth(format!(
                "gitlab refused the user lookup on {} ({status})",
                host.host()
            )))
        }
        404 => {
            return Err(Error::NotFound(format!(
                "gitlab user {username} not found on {}",
                host.host()
            )))
        }
        429 => {
            return Err(Error::RateLimited(format!(
                "gitlab rate limited the user lookup on {}",
                host.host()
            )))
        }
        _ if !status.is_success() => {
            return Err(Error::Api(format!(
                "gitlab user lookup on {} failed ({status})",
                host.host()
            )))
        }
        _ => {}
    }
    let users: Vec<GitlabUser> = response
        .json()
        .await
        .map_err(|e| Error::Decode(format!("unrecognized gitlab users response: {e}")))?;
    users
        .into_iter()
        // repo-slug-fold: allow — a GitLab username (case-insensitive on GitLab), not a repo slug
        .find(|u| u.username.eq_ignore_ascii_case(username))
        .ok_or_else(|| {
            Error::NotFound(format!(
                "gitlab user {username} not found on {}",
                host.host()
            ))
        })
}

/// The `scopes` array of a `personal_access_tokens/self` body, or `None`
/// when the body does not report one.
fn reported_scopes(body: &Value) -> Option<Vec<String>> {
    body.get("scopes")?.as_array().map(|a| {
        a.iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect()
    })
}

/// Reject only when the instance *reported* scopes that lack `api`; an
/// absent report is accepted.
fn check_api_scope(scopes: Option<&[String]>, host: &str) -> Result<()> {
    match scopes {
        Some(scopes) if !scopes.iter().any(|s| s == "api") => Err(Error::Auth(format!(
            "gitlab token for {host} lacks the `api` scope (has: {})",
            if scopes.is_empty() {
                "none".to_string()
            } else {
                scopes.join(", ")
            }
        ))),
        _ => Ok(()),
    }
}

/// Persist a validated access token into `store` under
/// `sourceControl.gitlab.token` (the first slot of the GitLab resolution
/// chain) — the PAT path calls this after [`validate_pat`]. Any previously
/// stored device-grant refresh token is removed so a stale one cannot outlive
/// the credential it belonged to. Blocking writes run on the pool bounded by
/// [`SECRET_WRITE_TIMEOUT`].
///
/// # Errors
///
/// Returns [`Error::Api`] when the write fails or times out.
pub async fn persist_gitlab_token(store: FileSecretStore, token: SecretString) -> Result<()> {
    persist_tokens(store, token, None, None).await
}

/// Persist the access token and, when granted, the refresh token and expiry;
/// a `None` refresh token / expiry clears any stored one.
async fn persist_tokens(
    store: FileSecretStore,
    token: SecretString,
    refresh_token: Option<SecretString>,
    expires_at: Option<u64>,
) -> Result<()> {
    persist_tokens_with_lease(store, token, refresh_token, expires_at, None).await
}

/// Persist a PAT while holding the caller's persistence lease.
///
/// # Errors
/// As [`persist_gitlab_token`].
pub async fn persist_gitlab_token_with_lease(
    store: FileSecretStore,
    token: SecretString,
    lease: PersistenceLease,
) -> Result<()> {
    persist_tokens_with_lease(store, token, None, None, Some(lease)).await
}

/// Build a PAT write whose caller owns admission, physical completion and
/// publication. The returned closure retains the credential lease until all
/// sequential token/refresh/expiry changes finish.
pub fn pat_persistence(
    store: FileSecretStore,
    token: SecretString,
    lease: PersistenceLease,
) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
    token_persistence(store, token, None, None, Some(lease))
}

/// Build an owned revocation with the same sequential deletion semantics as
/// [`revoke_gitlab_token`]. No effect occurs until the closure executes.
pub fn token_revocation(
    store: FileSecretStore,
    lease: Option<PersistenceLease>,
) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
    move || {
        let _lease = lease;
        store.update_many(&[
            (SECRET_ACCOUNT, None),
            (REFRESH_SECRET_ACCOUNT, None),
            (EXPIRES_AT_SECRET_ACCOUNT, None),
        ])
    }
}

/// A validated PAT write registered by the caller before any physical effect.
pub fn pat_persistence_observed(
    store: FileSecretStore,
    token: SecretString,
    lease: PersistenceLease,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
    token_persistence_observed(store, token, None, None, lease, observer)
}

/// An original owner's revocation inside the caller's completion record.
pub fn token_revocation_observed(
    store: FileSecretStore,
    lease: PersistenceLease,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
    observed_persistence(token_revocation(store, None), lease, observer)
}

fn token_persistence_observed(
    store: FileSecretStore,
    token: SecretString,
    refresh_token: Option<SecretString>,
    expires_at: Option<u64>,
    lease: PersistenceLease,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
    let credential_observer = observer.clone();
    observed_persistence(
        move || {
            write_token_material(
                &store,
                &token,
                refresh_token.as_ref(),
                expires_at,
                Some(credential_observer.as_ref()),
            )
        },
        lease,
        observer,
    )
}

fn observed_persistence(
    write: impl FnOnce() -> intent_core::Result<()> + Send + 'static,
    lease: PersistenceLease,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
    move || {
        let _lease = lease;
        observer
            .before_write()
            .map_err(|error| intent_core::Error::Internal(error.to_string()))?;
        let mut completion = ObservedWrite {
            observer: Some(observer),
        };
        let result = write();
        if let Some(observer) = completion.observer.take() {
            observer.settled(if result.is_ok() {
                GitlabWriteOutcome::Persisted
            } else {
                GitlabWriteOutcome::Uncertain
            });
        }
        result
    }
}

async fn persist_tokens_with_lease(
    store: FileSecretStore,
    token: SecretString,
    refresh_token: Option<SecretString>,
    expires_at: Option<u64>,
    lease: Option<PersistenceLease>,
) -> Result<()> {
    persist_tokens_observed(store, token, refresh_token, expires_at, lease, None).await
}

/// Persist a validated PAT through the existing writer and its settled callback.
///
/// # Errors
/// As [`persist_gitlab_token`], or the original writer's fence error.
pub async fn persist_gitlab_token_observed(
    store: FileSecretStore,
    token: SecretString,
    lease: PersistenceLease,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
) -> Result<()> {
    persist_tokens_observed(store, token, None, None, Some(lease), Some(observer)).await
}

async fn persist_tokens_observed(
    store: FileSecretStore,
    token: SecretString,
    refresh_token: Option<SecretString>,
    expires_at: Option<u64>,
    lease: Option<PersistenceLease>,
    observer: Option<std::sync::Arc<dyn GitlabWriteObserver>>,
) -> Result<()> {
    let credential_observer = observer.clone();
    run_blocking_observed(
        move || {
            write_token_material(
                &store,
                &token,
                refresh_token.as_ref(),
                expires_at,
                credential_observer.as_deref(),
            )
        },
        "persist",
        intent_core::secret_store_timeout(SECRET_WRITE_TIMEOUT),
        lease,
        observer,
    )
    .await
}

fn token_persistence(
    store: FileSecretStore,
    token: SecretString,
    refresh_token: Option<SecretString>,
    expires_at: Option<u64>,
    lease: Option<PersistenceLease>,
) -> impl FnOnce() -> intent_core::Result<()> + Send + 'static {
    move || {
        let _lease = lease;
        write_token_material(&store, &token, refresh_token.as_ref(), expires_at, None)
    }
}

/// One physical sibling sequence for standalone and retained service writers.
fn write_token_material(
    store: &FileSecretStore,
    token: &SecretString,
    refresh_token: Option<&SecretString>,
    expires_at: Option<u64>,
    observer: Option<&dyn GitlabWriteObserver>,
) -> intent_core::Result<()> {
    let expiry_str = expires_at.map(|at| at.to_string());
    store.update_many(&[
        (SECRET_ACCOUNT, Some(token.expose_secret())),
        (
            REFRESH_SECRET_ACCOUNT,
            refresh_token.map(ExposeSecret::expose_secret),
        ),
        (EXPIRES_AT_SECRET_ACCOUNT, expiry_str.as_deref()),
    ])?;
    if let Some(observer) = observer {
        observer.persisted_credential(
            token.expose_secret(),
            refresh_token.map(ExposeSecret::expose_secret),
            expires_at,
        );
    }
    Ok(())
}

/// Delete the stored `sourceControl.gitlab.token` (and refresh token +
/// expiry) from `store` — revoke / disconnect. Absence is an idempotent
/// success, mirroring [`FileSecretStore::delete`]. The `GITLAB_TOKEN` env
/// fallback is untouched.
///
/// # Errors
///
/// Returns [`Error::Api`] when the delete fails or times out.
pub async fn revoke_gitlab_token(store: FileSecretStore) -> Result<()> {
    revoke_gitlab_token_inner(store, None, None).await
}

/// Delete the stored pair while retaining the existing persistence lock.
///
/// # Errors
/// As [`revoke_gitlab_token`].
pub async fn revoke_gitlab_token_with_lease(
    store: FileSecretStore,
    lease: PersistenceLease,
) -> Result<()> {
    revoke_gitlab_token_inner(store, Some(lease), None).await
}

/// Delete the pair through the existing writer with original-owner fencing.
///
/// # Errors
/// As [`revoke_gitlab_token`], or the original writer's fence error.
pub async fn revoke_gitlab_token_observed(
    store: FileSecretStore,
    lease: PersistenceLease,
    observer: std::sync::Arc<dyn GitlabWriteObserver>,
) -> Result<()> {
    revoke_gitlab_token_inner(store, Some(lease), Some(observer)).await
}

async fn revoke_gitlab_token_inner(
    store: FileSecretStore,
    lease: Option<PersistenceLease>,
    observer: Option<std::sync::Arc<dyn GitlabWriteObserver>>,
) -> Result<()> {
    run_blocking_observed(
        move || {
            store.update_many(&[
                (SECRET_ACCOUNT, None),
                (REFRESH_SECRET_ACCOUNT, None),
                (EXPIRES_AT_SECRET_ACCOUNT, None),
            ])
        },
        "delete",
        intent_core::secret_store_timeout(SECRET_WRITE_TIMEOUT),
        lease,
        observer,
    )
    .await
}

struct ObservedWrite {
    observer: Option<std::sync::Arc<dyn GitlabWriteObserver>>,
}
impl Drop for ObservedWrite {
    fn drop(&mut self) {
        if let Some(observer) = self.observer.take() {
            observer.settled(GitlabWriteOutcome::Uncertain);
        }
    }
}

async fn run_blocking_observed<F>(
    write: F,
    what: &'static str,
    budget: std::time::Duration,
    lease: Option<PersistenceLease>,
    observer: Option<std::sync::Arc<dyn GitlabWriteObserver>>,
) -> Result<()>
where
    F: FnOnce() -> intent_core::Result<()> + Send + 'static,
{
    let task = tokio::task::spawn_blocking(move || {
        let _lease = lease;
        if let Some(observer) = &observer {
            observer.before_write()?;
        }
        let mut completion = ObservedWrite { observer };
        let result = write();
        if let Some(observer) = completion.observer.take() {
            observer.settled(if result.is_ok() {
                GitlabWriteOutcome::Persisted
            } else {
                GitlabWriteOutcome::Uncertain
            });
        }
        result.map_err(|e| Error::Api(format!("could not {what} gitlab token: {e}")))
    });
    match timeout(budget, task).await {
        Ok(Ok(Ok(()))) => Ok(()),
        Ok(Ok(Err(e))) => Err(e),
        Ok(Err(join_err)) => Err(Error::Api(format!(
            "secret-store {what} task failed: {join_err}"
        ))),
        Err(_) => Err(Error::Api(format!(
            "secret-store {what} timed out for {SECRET_ACCOUNT}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    mod write_observer_tests {
        include!("gitlab_auth/write_observer_tests.rs");
    }

    // ---- host normalization -------------------------------------------------

    #[test]
    fn bare_host_and_trailing_slash_normalize_to_https() {
        for input in ["gitlab.com", "GitLab.com/", " https://gitlab.com/ "] {
            let h = GitlabHost::parse(input).expect(input);
            assert_eq!(h.host(), "gitlab.com", "{input}");
            assert_eq!(h.base_url(), "https://gitlab.com", "{input}");
            assert_eq!(h.api_base(), "https://gitlab.com/api/v4", "{input}");
            assert!(h.is_gitlab_com(), "{input}");
        }
    }

    #[test]
    fn self_managed_host_keeps_port_and_relative_root() {
        let h = GitlabHost::parse("https://GitLab.Acme.internal:8443/gitlab/").unwrap();
        assert_eq!(h.host(), "gitlab.acme.internal:8443");
        assert_eq!(h.base_url(), "https://gitlab.acme.internal:8443/gitlab");
        assert_eq!(
            h.api_base(),
            "https://gitlab.acme.internal:8443/gitlab/api/v4"
        );
        assert!(!h.is_gitlab_com());
    }

    #[test]
    fn http_is_accepted_only_for_loopback() {
        for ok in [
            "http://127.0.0.1:4321",
            "http://localhost",
            "http://[::1]:80/",
        ] {
            assert!(GitlabHost::parse(ok).is_ok(), "{ok}");
        }
        for bad in [
            "http://gitlab.com",
            "http://gitlab.acme.internal",
            "ftp://gitlab.com",
            "",
            "   ",
            "https://user:pw@gitlab.com",
            "https://gitlab.com/?x=1",
            "https://gitlab.com/#frag",
            "https://",
        ] {
            assert!(
                matches!(GitlabHost::parse(bad), Err(Error::Config(_))),
                "{bad:?} must be rejected"
            );
        }
    }

    // ---- client id resolution -----------------------------------------------

    #[test]
    fn configured_client_id_wins_and_default_applies_only_to_gitlab_com() {
        let com = GitlabHost::parse("gitlab.com").unwrap();
        let acme = GitlabHost::parse("gitlab.acme.internal").unwrap();
        assert_eq!(
            resolve_client_id(" configured-id ", &acme).as_deref(),
            Some("configured-id")
        );
        assert_eq!(
            resolve_client_id("configured-id", &com).as_deref(),
            Some("configured-id")
        );
        assert_eq!(resolve_client_id("", &acme), None);
        assert!(!GITLAB_COM_OAUTH_CLIENT_ID.is_empty());
        assert_eq!(
            resolve_client_id("", &com).as_deref(),
            Some(GITLAB_COM_OAUTH_CLIENT_ID)
        );
        assert_eq!(
            resolve_client_id("  ", &com).as_deref(),
            Some(GITLAB_COM_OAUTH_CLIENT_ID)
        );
    }

    #[test]
    fn device_grant_requests_the_api_scope() {
        assert_eq!(DEVICE_GRANT_SCOPES, &["api"]);
    }

    // ---- poll classification ------------------------------------------------

    fn classify(body: &Value) -> PollResponse {
        parse_poll_response(body).expect("classifiable response")
    }

    #[test]
    fn authorized_carries_access_and_optional_refresh_token() {
        match classify(&json!({
            "access_token": "glat-x", "token_type": "bearer", "expires_in": 7200,
            "refresh_token": "glrt-y", "scope": "api"
        })) {
            PollResponse::Authorized {
                access_token,
                refresh_token,
                expires_in,
            } => {
                assert_eq!(access_token.expose_secret(), "glat-x");
                assert_eq!(refresh_token.unwrap().expose_secret(), "glrt-y");
                assert_eq!(expires_in, Some(7200));
            }
            other => panic!("expected Authorized, got {other:?}"),
        }
        assert!(matches!(
            classify(&json!({ "access_token": "glat-x" })),
            PollResponse::Authorized {
                refresh_token: None,
                expires_in: None,
                ..
            }
        ));
        assert!(matches!(
            parse_poll_response(&json!({ "access_token": "" })).unwrap_err(),
            Error::Decode(_)
        ));
    }

    #[test]
    fn rfc8628_error_codes_classify() {
        assert!(matches!(
            classify(&json!({ "error": "authorization_pending" })),
            PollResponse::Pending
        ));
        assert!(matches!(
            classify(&json!({ "error": "slow_down", "interval": 10 })),
            PollResponse::SlowDown { interval: Some(10) }
        ));
        assert!(matches!(
            classify(&json!({ "error": "slow_down" })),
            PollResponse::SlowDown { interval: None }
        ));
        assert!(matches!(
            classify(&json!({ "error": "expired_token" })),
            PollResponse::Expired
        ));
        assert!(matches!(
            classify(&json!({ "error": "access_denied" })),
            PollResponse::Denied
        ));
        match parse_poll_response(&json!({
            "error": "invalid_client", "error_description": "Client authentication failed",
            "leak": "must-not-appear"
        }))
        .unwrap_err()
        {
            Error::Api(msg) => {
                assert!(msg.contains("invalid_client: Client authentication failed"));
                assert!(!msg.contains("must-not-appear"));
            }
            other => panic!("expected Api error, got {other:?}"),
        }
        match parse_poll_response(&json!({ "unexpected": "shape" })).unwrap_err() {
            Error::Decode(msg) => assert!(!msg.contains("unexpected")),
            other => panic!("expected Decode error, got {other:?}"),
        }
    }

    #[test]
    fn slow_down_interval_never_shrinks() {
        assert_eq!(next_interval(5, None), 10);
        assert_eq!(next_interval(5, Some(15)), 15);
        assert_eq!(next_interval(10, Some(5)), 15);
    }

    #[test]
    fn api_scope_check_only_rejects_reported_scopes_without_api() {
        assert!(check_api_scope(None, "h").is_ok());
        assert!(check_api_scope(Some(&["api".to_string()]), "h").is_ok());
        assert!(check_api_scope(Some(&["read_user".to_string(), "api".to_string()]), "h").is_ok());
        let err = check_api_scope(Some(&["read_user".to_string()]), "h").unwrap_err();
        assert!(
            matches!(&err, Error::Auth(m) if m.contains("lacks the `api` scope") && m.contains("read_user"))
        );
        assert!(matches!(
            check_api_scope(Some(&[]), "h"),
            Err(Error::Auth(_))
        ));
        assert_eq!(reported_scopes(&json!({})), None);
        assert_eq!(reported_scopes(&json!({ "scopes": "api" })), None);
        assert_eq!(
            reported_scopes(&json!({ "scopes": ["api", 3] })),
            Some(vec!["api".to_string()])
        );
    }

    #[test]
    fn device_authorization_serializes_camel_case_without_device_code() {
        let auth = GitlabDeviceAuthorization {
            user_code: "ABCD-1234".to_string(),
            verification_uri: "https://gitlab.com/oauth/device".to_string(),
            verification_uri_complete: None,
            expires_in: 300,
            interval: 5,
        };
        let v = serde_json::to_value(&auth).expect("serialize");
        assert_eq!(v["userCode"], "ABCD-1234");
        assert_eq!(v["verificationUri"], "https://gitlab.com/oauth/device");
        assert_eq!(v["expiresIn"], 300);
        assert_eq!(v["interval"], 5);
        assert!(v.get("deviceCode").is_none());
        assert!(v.get("verificationUriComplete").is_none());
    }

    // ---- loopback mock GitLab -----------------------------------------------

    /// One recorded request: method + path, then the form/JSON body text.
    type Recorded = (String, String);
    /// Per-request responder: `(method, path, body)` → `(status, json body)`.
    type Responder = Arc<dyn Fn(&str, &str, &str) -> (u16, Value) + Send + Sync>;

    struct MockGitlab {
        host: GitlabHost,
        requests: Arc<Mutex<Vec<Recorded>>>,
    }

    impl MockGitlab {
        fn requests(&self) -> Vec<Recorded> {
            self.requests.lock().unwrap().clone()
        }
    }

    async fn spawn_mock(respond: Responder) -> MockGitlab {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind mock gitlab");
        let port = listener.local_addr().unwrap().port();
        let requests: Arc<Mutex<Vec<Recorded>>> = Arc::default();
        let log = requests.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let respond = respond.clone();
                let log = log.clone();
                tokio::spawn(async move {
                    let _ = serve_conn(stream, respond.as_ref(), &log).await;
                });
            }
        });
        MockGitlab {
            host: GitlabHost::parse(&format!("http://127.0.0.1:{port}")).unwrap(),
            requests,
        }
    }

    /// Minimal HTTP/1.1 handler: read one request (head + content-length
    /// body), record it, answer with the responder's status + JSON, close.
    async fn serve_conn(
        mut stream: TcpStream,
        respond: &(dyn Fn(&str, &str, &str) -> (u16, Value) + Send + Sync),
        log: &Mutex<Vec<Recorded>>,
    ) -> std::io::Result<()> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        let (head_end, body_start) = loop {
            let n = stream.read(&mut tmp).await?;
            if n == 0 {
                return Ok(());
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break (pos, pos + 4);
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
        let content_length = head
            .lines()
            .find_map(|l| {
                let (name, value) = l.split_once(':')?;
                name.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())?
            })
            .unwrap_or(0);
        while buf.len() < body_start + content_length {
            let n = stream.read(&mut tmp).await?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let mut first = head.lines().next().unwrap_or_default().split_whitespace();
        let method = first.next().unwrap_or_default().to_string();
        let path = first.next().unwrap_or_default().to_string();
        let body = String::from_utf8_lossy(&buf[body_start..]).to_string();
        let auth = head
            .lines()
            .find_map(|l| {
                let (name, value) = l.split_once(':')?;
                name.trim()
                    .eq_ignore_ascii_case("authorization")
                    .then(|| value.trim().to_string())
            })
            .unwrap_or_default();
        log.lock()
            .unwrap()
            .push((format!("{method} {path}"), format!("{auth}|{body}")));
        let (status, body) = respond(&method, &path, &body);
        let body = body.to_string();
        let resp = format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len(),
        );
        stream.write_all(resp.as_bytes()).await?;
        stream.flush().await
    }

    fn temp_store() -> (tempfile::TempDir, FileSecretStore) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = FileSecretStore::with_path(dir.path().join("secrets.json"));
        (dir, store)
    }

    fn codes_body() -> Value {
        json!({
            "device_code": "dev-secret", "user_code": "WXYZ-9876",
            "verification_uri": "http://mock/oauth/device",
            "verification_uri_complete": "http://mock/oauth/device?user_code=WXYZ-9876",
            "expires_in": 300, "interval": 5
        })
    }

    #[tokio::test]
    async fn device_grant_pending_slow_down_then_authorized_persists_tokens() {
        let polls = Arc::new(AtomicUsize::new(0));
        let mock = spawn_mock(Arc::new({
            let polls = polls.clone();
            move |method, path, _body| match (method, path) {
                ("POST", "/oauth/authorize_device") => (200, codes_body()),
                ("POST", "/oauth/token") => match polls.fetch_add(1, Ordering::SeqCst) {
                    0 => (400, json!({ "error": "authorization_pending" })),
                    1 => (400, json!({ "error": "slow_down" })),
                    _ => (
                        200,
                        json!({ "access_token": "glat-granted", "refresh_token": "glrt-granted",
                                "token_type": "Bearer", "expires_in": 7200, "scope": "api" }),
                    ),
                },
                _ => (404, json!({ "error": "unexpected" })),
            }
        }))
        .await;
        let (_dir, store) = temp_store();

        let (auth, mut flow) = start_device_grant_with_store(&mock.host, "client-1", store.clone())
            .await
            .expect("start");
        assert_eq!(auth.user_code, "WXYZ-9876");
        assert_eq!(auth.verification_uri, "http://mock/oauth/device");
        assert_eq!(
            auth.verification_uri_complete.as_deref(),
            Some("http://mock/oauth/device?user_code=WXYZ-9876")
        );
        assert_eq!((auth.expires_in, auth.interval), (300, 5));
        assert_eq!(flow.interval_secs(), 5);

        assert_eq!(flow.poll_once().await.unwrap(), GitlabPollStatus::Pending);
        assert_eq!(flow.interval_secs(), 5);
        assert_eq!(flow.poll_once().await.unwrap(), GitlabPollStatus::Pending);
        assert_eq!(flow.interval_secs(), 10, "slow_down bumps the interval");
        assert_eq!(
            store.load(SECRET_ACCOUNT).unwrap(),
            None,
            "nothing persisted yet"
        );

        assert_eq!(
            flow.poll_once().await.unwrap(),
            GitlabPollStatus::Authorized
        );
        assert_eq!(
            store.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glat-granted")
        );
        assert_eq!(
            store.load(REFRESH_SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glrt-granted")
        );
        let expires_at: u64 = store
            .load(EXPIRES_AT_SECRET_ACCOUNT)
            .unwrap()
            .expect("expiry persisted")
            .parse()
            .unwrap();
        assert!(
            (expires_at - unix_now()) <= 7200 && (expires_at - unix_now()) > 7000,
            "expiry is now + expires_in (got {expires_at})"
        );
        assert_eq!(
            stored_credential(store.clone()).await.unwrap(),
            StoredCredential::Device {
                expires_at: Some(expires_at)
            }
        );

        let requests = mock.requests();
        assert_eq!(requests[0].0, "POST /oauth/authorize_device");
        assert!(requests[0].1.contains("client_id=client-1"));
        assert!(requests[0].1.contains("scope=api"));
        assert_eq!(requests[1].0, "POST /oauth/token");
        assert!(requests[1].1.contains("device_code=dev-secret"));
        assert!(requests[1]
            .1
            .contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Adevice_code"));

        revoke_gitlab_token(store.clone()).await.expect("revoke");
        assert_eq!(store.load(SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(store.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(store.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(
            stored_credential(store.clone()).await.unwrap(),
            StoredCredential::None
        );
        revoke_gitlab_token(store)
            .await
            .expect("revoke twice is idempotent");
    }

    #[test]
    fn stored_credential_refresh_policy() {
        assert!(!StoredCredential::None.needs_refresh_at(1_000));
        assert!(!StoredCredential::Pat.needs_refresh_at(1_000));
        assert!(!StoredCredential::Device { expires_at: None }.needs_refresh_at(1_000));
        let leeway = REFRESH_LEEWAY.as_secs();
        let device = StoredCredential::Device {
            expires_at: Some(10_000),
        };
        assert!(!device.needs_refresh_at(10_000 - leeway - 1));
        assert!(device.needs_refresh_at(10_000 - leeway));
        assert!(device.needs_refresh_at(10_000));
        assert!(device.needs_refresh_at(20_000));
    }

    #[test]
    fn with_api_origin_keeps_the_host_and_moves_the_base_url() {
        let host = GitlabHost::parse("gitlab.com")
            .unwrap()
            .with_api_origin("http://127.0.0.1:4321")
            .unwrap();
        assert_eq!(host.host(), "gitlab.com");
        assert!(host.is_gitlab_com());
        assert_eq!(host.base_url(), "http://127.0.0.1:4321");
        assert_eq!(host.api_base(), "http://127.0.0.1:4321/api/v4");
        assert!(GitlabHost::parse("gitlab.com")
            .unwrap()
            .with_api_origin("http://mock.example")
            .is_err());
    }

    #[tokio::test]
    async fn refresh_access_token_rotates_and_persists_the_pair() {
        let mock = spawn_mock(Arc::new(|method, path, body| match (method, path) {
            ("POST", "/oauth/token") if body.contains("grant_type=refresh_token") => (
                200,
                json!({ "access_token": "glat-rotated", "refresh_token": "glrt-rotated",
                        "token_type": "Bearer", "expires_in": 7200, "scope": "api" }),
            ),
            _ => (404, json!({ "error": "unexpected" })),
        }))
        .await;
        let (_dir, store) = temp_store();
        store.store(SECRET_ACCOUNT, "glat-old").unwrap();
        store.store(REFRESH_SECRET_ACCOUNT, "glrt-old").unwrap();
        store.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
        assert!(stored_credential(store.clone())
            .await
            .unwrap()
            .needs_refresh());

        refresh_access_token(&mock.host, "client-1", store.clone())
            .await
            .expect("refresh");
        assert_eq!(
            store.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glat-rotated")
        );
        assert_eq!(
            store.load(REFRESH_SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glrt-rotated")
        );
        assert!(!stored_credential(store.clone())
            .await
            .unwrap()
            .needs_refresh());

        let requests = mock.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, "POST /oauth/token");
        assert!(requests[0].1.contains("client_id=client-1"));
        assert!(requests[0].1.contains("refresh_token=glrt-old"));
        assert!(requests[0].1.contains("grant_type=refresh_token"));
    }

    #[tokio::test]
    async fn refresh_access_token_invalid_grant_is_auth_and_leaves_the_store_untouched() {
        let mock = spawn_mock(Arc::new(|_, _, _| {
            (
                400,
                json!({ "error": "invalid_grant", "error_description": "revoked" }),
            )
        }))
        .await;
        let (_dir, store) = temp_store();
        store.store(SECRET_ACCOUNT, "glat-old").unwrap();
        store.store(REFRESH_SECRET_ACCOUNT, "glrt-old").unwrap();
        let err = refresh_access_token(&mock.host, "client-1", store.clone())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Auth(_)), "{err:?}");
        assert!(!err.to_string().contains("glrt-old"));
        assert_eq!(
            store.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glat-old")
        );

        let mock_5xx = spawn_mock(Arc::new(|_, _, _| (503, json!({ "error": "down" })))).await;
        let err = refresh_access_token(&mock_5xx.host, "client-1", store.clone())
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Api(_)), "{err:?}");
    }

    #[tokio::test]
    async fn refresh_access_token_without_a_stored_refresh_token_is_auth() {
        let mock = spawn_mock(Arc::new(|_, _, _| (500, json!({})))).await;
        let (_dir, store) = temp_store();
        store.store(SECRET_ACCOUNT, "glpat-pasted").unwrap();
        assert_eq!(
            stored_credential(store.clone()).await.unwrap(),
            StoredCredential::Pat
        );
        let err = refresh_access_token(&mock.host, "client-1", store)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Auth(_)), "{err:?}");
        assert!(
            mock.requests().is_empty(),
            "no request without a refresh token"
        );
    }

    #[tokio::test]
    async fn device_grant_expired_and_denied_are_terminal_statuses() {
        for (code, expected) in [
            ("expired_token", GitlabPollStatus::Expired),
            ("access_denied", GitlabPollStatus::Denied),
        ] {
            let mock = spawn_mock(Arc::new(move |_m, path, _b| {
                if path == "/oauth/authorize_device" {
                    (200, codes_body())
                } else {
                    (400, json!({ "error": code }))
                }
            }))
            .await;
            let (_dir, store) = temp_store();
            let (_auth, mut flow) =
                start_device_grant_with_store(&mock.host, "client-1", store.clone())
                    .await
                    .unwrap();
            assert_eq!(flow.poll_once().await.unwrap(), expected, "{code}");
            assert_eq!(store.load(SECRET_ACCOUNT).unwrap(), None, "{code}");
        }
    }

    #[tokio::test]
    async fn device_grant_404_maps_to_unsupported_on_this_instance() {
        let mock = spawn_mock(Arc::new(|_m, _p, _b| {
            (404, json!({ "error": "Not Found" }))
        }))
        .await;
        let (_dir, store) = temp_store();
        let err = start_device_grant_with_store(&mock.host, "client-1", store)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::DeviceGrantUnsupported(host) if host == mock.host.host()),
            "{err:?}"
        );
        assert!(err.to_string().contains("personal access token"));
    }

    #[tokio::test]
    async fn device_grant_unauthorized_client_maps_to_unsupported_on_this_instance() {
        let mock = spawn_mock(Arc::new(|_m, _p, _b| {
            (
                400,
                json!({ "error": "unauthorized_client",
                        "error_description": "The client is not authorized to request a token using this method." }),
            )
        }))
        .await;
        let (_dir, store) = temp_store();
        let err = start_device_grant_with_store(&mock.host, "client-1", store)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::DeviceGrantUnsupported(host) if host == mock.host.host()),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn device_grant_other_oauth_errors_surface_the_code_only() {
        let mock = spawn_mock(Arc::new(|_m, _p, _b| {
            (401, json!({ "error": "invalid_client", "error_description": "unknown client", "extra": "hidden" }))
        }))
        .await;
        let (_dir, store) = temp_store();
        let err = start_device_grant_with_store(&mock.host, "client-1", store)
            .await
            .unwrap_err();
        match err {
            Error::Api(msg) => {
                assert!(msg.contains("invalid_client: unknown client"), "{msg}");
                assert!(!msg.contains("hidden"));
            }
            other => panic!("expected Api, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn device_grant_requires_a_client_id_without_any_request() {
        let mock = spawn_mock(Arc::new(|_m, _p, _b| (200, codes_body()))).await;
        let (_dir, store) = temp_store();
        let err = start_device_grant_with_store(&mock.host, "  ", store)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Config(_)));
        assert!(mock.requests().is_empty());
    }

    // ---- PAT validation -----------------------------------------------------

    fn user_body() -> Value {
        json!({
            "id": 42, "username": "octo", "name": "Octo Cat",
            "avatar_url": "http://mock/avatar.png", "email": "hidden@example.com"
        })
    }

    #[tokio::test]
    async fn validate_pat_returns_identity_and_accepts_an_absent_scope_report() {
        let mock = spawn_mock(Arc::new(|_m, path, _b| match path {
            "/api/v4/user" => (200, user_body()),
            _ => (404, json!({ "message": "404 Not Found" })),
        }))
        .await;
        let user = validate_pat(&mock.host, " glpat-secret ")
            .await
            .expect("valid");
        assert_eq!(
            user,
            GitlabUser {
                id: 42,
                username: "octo".to_string(),
                name: Some("Octo Cat".to_string()),
                avatar_url: Some("http://mock/avatar.png".to_string()),
            }
        );
        let requests = mock.requests();
        assert_eq!(requests[0].0, "GET /api/v4/user");
        assert!(requests[0].1.starts_with("Bearer glpat-secret|"));
        assert_eq!(requests[1].0, "GET /api/v4/personal_access_tokens/self");
        let v = serde_json::to_value(&user).unwrap();
        assert_eq!(v["avatarUrl"], "http://mock/avatar.png");
    }

    #[tokio::test]
    async fn validate_pat_maps_401_to_auth_and_rejects_reported_scopes_without_api() {
        let mock = spawn_mock(Arc::new(|_m, _p, _b| {
            (401, json!({ "message": "401 Unauthorized" }))
        }))
        .await;
        let err = validate_pat(&mock.host, "glpat-bad").await.unwrap_err();
        assert!(
            matches!(&err, Error::Auth(m) if m.contains("401")),
            "{err:?}"
        );
        assert!(!err.to_string().contains("glpat-bad"));

        let mock = spawn_mock(Arc::new(|_m, path, _b| match path {
            "/api/v4/user" => (200, user_body()),
            "/api/v4/personal_access_tokens/self" => {
                (200, json!({ "id": 7, "scopes": ["read_user", "read_api"] }))
            }
            _ => (404, Value::Null),
        }))
        .await;
        let err = validate_pat(&mock.host, "glpat-narrow").await.unwrap_err();
        assert!(
            matches!(&err, Error::Auth(m) if m.contains("lacks the `api` scope")),
            "{err:?}"
        );

        let mock = spawn_mock(Arc::new(|_m, path, _b| match path {
            "/api/v4/user" => (200, user_body()),
            "/api/v4/personal_access_tokens/self" => (200, json!({ "id": 7, "scopes": ["api"] })),
            _ => (404, Value::Null),
        }))
        .await;
        assert_eq!(validate_pat(&mock.host, "glpat-api").await.unwrap().id, 42);

        assert!(matches!(
            validate_pat(&mock.host, "   ").await.unwrap_err(),
            Error::Auth(_)
        ));
    }

    #[tokio::test]
    async fn validate_pat_maps_429_and_5xx() {
        let mock = spawn_mock(Arc::new(|_m, _p, _b| (429, json!({ "message": "slow" })))).await;
        assert!(matches!(
            validate_pat(&mock.host, "glpat-x").await.unwrap_err(),
            Error::RateLimited(_)
        ));
        let mock = spawn_mock(Arc::new(|_m, _p, _b| (503, json!({ "message": "down" })))).await;
        assert!(matches!(
            validate_pat(&mock.host, "glpat-x").await.unwrap_err(),
            Error::Api(_)
        ));
    }

    #[tokio::test]
    async fn persist_gitlab_token_replaces_the_credential_and_drops_a_stale_refresh_token() {
        let (_dir, store) = temp_store();
        store.store(REFRESH_SECRET_ACCOUNT, "glrt-old").unwrap();
        persist_gitlab_token(store.clone(), SecretString::from("glpat-pasted"))
            .await
            .expect("persist");
        assert_eq!(
            store.load(SECRET_ACCOUNT).unwrap().as_deref(),
            Some("glpat-pasted")
        );
        assert_eq!(store.load(REFRESH_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(store.load(EXPIRES_AT_SECRET_ACCOUNT).unwrap(), None);
        assert_eq!(store.load(crate::token::SECRET_ACCOUNT).unwrap(), None);
    }
}

#[cfg(test)]
mod persisted_credential_tests {
    use super::*;
    use std::sync::{Arc, Mutex, Weak};

    struct Observer {
        store: FileSecretStore,
        lease: Weak<()>,
        events: Mutex<Vec<&'static str>>,
    }
    impl GitlabWriteObserver for Observer {
        fn before_write(&self) -> Result<()> {
            self.events.lock().unwrap().push("before");
            Ok(())
        }
        fn verified_user(&self, _: Option<GitlabUser>) {}
        fn persisted_credential(&self, access: &str, refresh: Option<&str>, expiry: Option<u64>) {
            assert!(
                self.lease.upgrade().is_some(),
                "original persistence lease is held"
            );
            let tuple = self
                .store
                .load_many(&[
                    SECRET_ACCOUNT,
                    REFRESH_SECRET_ACCOUNT,
                    EXPIRES_AT_SECRET_ACCOUNT,
                ])
                .unwrap();
            assert_eq!(
                tuple,
                [
                    Some(access.into()),
                    refresh.map(str::to_string),
                    expiry.map(|value| value.to_string())
                ]
            );
            self.events.lock().unwrap().push("candidate");
        }
        fn settled(&self, outcome: GitlabWriteOutcome) {
            assert!(self.lease.upgrade().is_some());
            self.events.lock().unwrap().push(match outcome {
                GitlabWriteOutcome::Persisted => "persisted",
                GitlabWriteOutcome::Uncertain => "uncertain",
            });
        }
    }

    #[tokio::test]
    async fn persisted_tuple_callback_follows_all_effects_and_precedes_settlement() {
        for oauth in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = FileSecretStore::with_path(dir.path().join("secrets.json"));
            store
                .store(REFRESH_SECRET_ACCOUNT, "stale-sibling")
                .unwrap();
            store.store(EXPIRES_AT_SECRET_ACCOUNT, "1").unwrap();
            let lease = Arc::new(());
            let observer = Arc::new(Observer {
                store: store.clone(),
                lease: Arc::downgrade(&lease),
                events: Mutex::new(Vec::new()),
            });
            persist_tokens_observed(
                store.clone(),
                SecretString::from("exact-access"),
                oauth.then(|| SecretString::from("exact-refresh")),
                oauth.then_some(42),
                Some(lease.clone()),
                Some(observer.clone()),
            )
            .await
            .unwrap();
            assert_eq!(
                *observer.events.lock().unwrap(),
                ["before", "candidate", "persisted"]
            );
            revoke_gitlab_token_observed(store, lease, observer.clone())
                .await
                .unwrap();
            assert_eq!(
                *observer.events.lock().unwrap(),
                ["before", "candidate", "persisted", "before", "persisted"],
                "deletion has no credential candidate"
            );
        }
    }

    #[tokio::test]
    async fn persisted_tuple_callback_is_absent_when_original_store_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("not-a-file");
        std::fs::create_dir(&path).unwrap();
        let store = FileSecretStore::with_path(path);
        let lease = Arc::new(());
        let observer = Arc::new(Observer {
            store: store.clone(),
            lease: Arc::downgrade(&lease),
            events: Mutex::new(Vec::new()),
        });
        assert!(persist_gitlab_token_observed(
            store,
            SecretString::from("unwritten"),
            lease,
            observer.clone()
        )
        .await
        .is_err());
        assert_eq!(*observer.events.lock().unwrap(), ["before", "uncertain"]);
    }
}

#[cfg(test)]
mod checkout_instance_tests {
    use super::*;
    #[test]
    fn checkout_logical_root_survives_transport_override() {
        let host = GitlabHost::parse("https://GitLab.Example:8443/Forge").unwrap();
        let mapped = host
            .clone()
            .with_api_origin("http://127.0.0.1:43210")
            .unwrap();
        assert_eq!(
            mapped.logical_base_url(),
            "https://gitlab.example:8443/Forge"
        );
        assert_eq!(mapped.host(), "gitlab.example:8443");
        assert_eq!(mapped.base_url(), "http://127.0.0.1:43210");
        assert!(!GitlabHost::parse("https://gitlab.com/prefix")
            .unwrap()
            .is_gitlab_com());
        assert!(!GitlabHost::parse("https://gitlab.com:8443")
            .unwrap()
            .is_gitlab_com());
        assert!(GitlabHost::parse("gitlab.com").unwrap().is_gitlab_com());
    }
}
