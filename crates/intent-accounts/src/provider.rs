//! Sign-in providers: GitHub and Google OAuth.
//!
//! The account API is the OAuth client of both providers and holds their
//! client secrets. The desktop never talks to them about tokens: it opens
//! the system browser at the account API, which redirects to the provider
//! and, on the way back, exchanges the provider's code itself
//! ([`ProviderClient::exchange`]). The provider access token is used once,
//! to read the profile, and dropped: it never becomes a repository
//! credential.
//!
//! The account API also uses PKCE towards the provider, so a provider
//! code intercepted between the browser and the callback is useless.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use url::Url;

use crate::error::{AccountError, Result};

/// A boxed, sendable future.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Timeout of each provider HTTP request.
const PROVIDER_TIMEOUT: Duration = Duration::from_secs(10);

/// A sign-in provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    /// GitHub.
    Github,
    /// Google, through `OpenID` Connect.
    Google,
}

impl Provider {
    /// Every provider.
    pub const ALL: [Self; 2] = [Self::Github, Self::Google];

    /// The lowercase name used in paths and the database.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Github => "github",
            Self::Google => "google",
        }
    }

    /// The provider named `name`.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|p| p.as_str() == name)
    }
}

impl fmt::Display for Provider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Github => "GitHub",
            Self::Google => "Google",
        })
    }
}

/// What a provider says about the person who signed in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderProfile {
    /// The provider's stable id for the account (GitHub numeric id, Google
    /// `sub`). Identities are keyed by this, never by email or login.
    pub subject: String,
    /// The account's primary email, if the provider shared one.
    pub email: Option<String>,
    /// Whether the provider verified `email`.
    pub email_verified: bool,
    /// The GitHub login; `None` for Google.
    pub login: Option<String>,
    /// Display name.
    pub display_name: Option<String>,
    /// Avatar URL.
    pub avatar_url: Option<String>,
}

/// The parameters of the provider authorize redirect.
#[derive(Debug, Clone, Copy)]
pub struct AuthorizeRequest<'a> {
    /// The account API's own `state`: 32 random bytes (never a ULID or
    /// other time-ordered id), which also names the pending sign-in.
    pub state: &'a str,
    /// The account API's callback URL for this provider.
    pub redirect_uri: &'a str,
    /// S256 challenge of the account API's provider verifier.
    pub code_challenge: &'a str,
}

/// One sign-in provider.
pub trait ProviderClient: Send + Sync {
    /// The provider URL the browser is sent to.
    fn authorize_url(&self, request: &AuthorizeRequest<'_>) -> String;

    /// Exchanges the provider's `code` and reads the profile.
    fn exchange<'a>(
        &'a self,
        code: &'a str,
        redirect_uri: &'a str,
        code_verifier: &'a str,
    ) -> BoxFuture<'a, Result<ProviderProfile>>;
}

/// An OAuth client registration. `Debug` never prints the secret.
#[derive(Clone)]
pub struct OAuthApp {
    /// Client id.
    pub client_id: String,
    /// Client secret.
    pub client_secret: String,
}

impl fmt::Debug for OAuthApp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthApp")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

fn http_client() -> Result<reqwest::Client> {
    #[expect(
        clippy::disallowed_methods,
        reason = "fixed OAuth provider hosts (GitHub, Google) in standalone account service; overrides are test-only"
    )]
    reqwest::Client::builder()
        .timeout(PROVIDER_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("intentd-accounts")
        .build()
        .map_err(|e| AccountError::Internal(format!("http client: {e}")))
}

fn provider_error(provider: Provider, what: &str, error: impl fmt::Display) -> AccountError {
    AccountError::Provider(format!("{}: {what}: {error}", provider.as_str()))
}

fn join(base: &Url, path: &str) -> Result<Url> {
    base.join(path)
        .map_err(|e| AccountError::Internal(format!("endpoint {base}{path}: {e}")))
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: Option<String>,
    error: Option<String>,
}

impl TokenResponse {
    fn into_access_token(self, provider: Provider) -> Result<String> {
        match (self.access_token, self.error) {
            (Some(token), None) if !token.is_empty() => Ok(token),
            (_, Some(error)) => Err(provider_error(provider, "token exchange", error)),
            _ => Err(provider_error(
                provider,
                "token exchange",
                "no access token",
            )),
        }
    }
}

/// Posts the authorization-code grant and returns the access token.
async fn exchange_code(
    http: &reqwest::Client,
    provider: Provider,
    token_url: &Url,
    app: &OAuthApp,
    code: &str,
    redirect_uri: &str,
    code_verifier: &str,
) -> Result<String> {
    let response = http
        .post(token_url.clone())
        .header(reqwest::header::ACCEPT, "application/json")
        .form(&[
            ("grant_type", "authorization_code"),
            ("client_id", app.client_id.as_str()),
            ("client_secret", app.client_secret.as_str()),
            ("code", code),
            ("redirect_uri", redirect_uri),
            ("code_verifier", code_verifier),
        ])
        .send()
        .await
        .map_err(|e| provider_error(provider, "token exchange", e))?;
    // Both providers report grant errors as a JSON `error` (GitHub with
    // 200, Google with 400); read the body either way.
    let status = response.status();
    let body: TokenResponse = response
        .json()
        .await
        .map_err(|e| provider_error(provider, "token exchange", format!("{status}: {e}")))?;
    body.into_access_token(provider)
}

async fn get_json<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    provider: Provider,
    url: Url,
    access_token: &str,
) -> Result<T> {
    let response = http
        .get(url)
        .bearer_auth(access_token)
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|e| provider_error(provider, "profile", e))?;
    let status = response.status();
    if !status.is_success() {
        return Err(provider_error(provider, "profile", status));
    }
    response
        .json()
        .await
        .map_err(|e| provider_error(provider, "profile", e))
}

fn authorize_url(
    base: &Url,
    app: &OAuthApp,
    scope: &str,
    request: &AuthorizeRequest<'_>,
) -> String {
    let mut url = base.clone();
    url.query_pairs_mut()
        .append_pair("client_id", &app.client_id)
        .append_pair("redirect_uri", request.redirect_uri)
        .append_pair("response_type", "code")
        .append_pair("scope", scope)
        .append_pair("state", request.state)
        .append_pair("code_challenge", request.code_challenge)
        .append_pair("code_challenge_method", "S256");
    url.into()
}

/// GitHub endpoints; [`Default`] is github.com. Tests point them at a fake.
#[derive(Debug, Clone)]
pub struct GithubEndpoints {
    /// `https://github.com/login/oauth/authorize`.
    pub authorize: Url,
    /// `https://github.com/login/oauth/access_token`.
    pub token: Url,
    /// `https://api.github.com/` (with the trailing slash).
    pub api: Url,
}

impl Default for GithubEndpoints {
    fn default() -> Self {
        Self {
            authorize: Url::parse("https://github.com/login/oauth/authorize").expect("url"),
            token: Url::parse("https://github.com/login/oauth/access_token").expect("url"),
            api: Url::parse("https://api.github.com/").expect("url"),
        }
    }
}

/// GitHub sign-in. Scopes `read:user user:email`.
#[derive(Debug, Clone)]
pub struct GithubClient {
    app: OAuthApp,
    endpoints: GithubEndpoints,
    http: reqwest::Client,
}

#[derive(Deserialize)]
struct GithubUser {
    id: u64,
    login: String,
    name: Option<String>,
    avatar_url: Option<String>,
}

#[derive(Deserialize)]
struct GithubEmail {
    email: String,
    primary: bool,
    verified: bool,
}

impl GithubClient {
    /// GitHub scopes.
    pub const SCOPE: &'static str = "read:user user:email";

    /// A client for `app` at `endpoints`.
    ///
    /// # Errors
    /// When the HTTP client cannot be built.
    pub fn new(app: OAuthApp, endpoints: GithubEndpoints) -> Result<Self> {
        Ok(Self {
            app,
            endpoints,
            http: http_client()?,
        })
    }

    async fn profile(
        &self,
        code: &str,
        redirect_uri: &str,
        verifier: &str,
    ) -> Result<ProviderProfile> {
        let p = Provider::Github;
        let token = exchange_code(
            &self.http,
            p,
            &self.endpoints.token,
            &self.app,
            code,
            redirect_uri,
            verifier,
        )
        .await?;
        let user: GithubUser =
            get_json(&self.http, p, join(&self.endpoints.api, "user")?, &token).await?;
        let emails: Vec<GithubEmail> = get_json(
            &self.http,
            p,
            join(&self.endpoints.api, "user/emails")?,
            &token,
        )
        .await?;
        let primary = emails.into_iter().find(|e| e.primary);
        Ok(ProviderProfile {
            subject: user.id.to_string(),
            email: primary.as_ref().map(|e| e.email.clone()),
            email_verified: primary.is_some_and(|e| e.verified),
            login: Some(user.login),
            display_name: user.name.filter(|n| !n.is_empty()),
            avatar_url: user.avatar_url,
        })
    }
}

impl ProviderClient for GithubClient {
    fn authorize_url(&self, request: &AuthorizeRequest<'_>) -> String {
        authorize_url(&self.endpoints.authorize, &self.app, Self::SCOPE, request)
    }

    fn exchange<'a>(
        &'a self,
        code: &'a str,
        redirect_uri: &'a str,
        code_verifier: &'a str,
    ) -> BoxFuture<'a, Result<ProviderProfile>> {
        Box::pin(self.profile(code, redirect_uri, code_verifier))
    }
}

/// Google endpoints; [`Default`] is Google's. Tests point them at a fake.
#[derive(Debug, Clone)]
pub struct GoogleEndpoints {
    /// `https://accounts.google.com/o/oauth2/v2/auth`.
    pub authorize: Url,
    /// `https://oauth2.googleapis.com/token`.
    pub token: Url,
    /// `https://openidconnect.googleapis.com/v1/userinfo`.
    pub userinfo: Url,
}

impl Default for GoogleEndpoints {
    fn default() -> Self {
        Self {
            authorize: Url::parse("https://accounts.google.com/o/oauth2/v2/auth").expect("url"),
            token: Url::parse("https://oauth2.googleapis.com/token").expect("url"),
            userinfo: Url::parse("https://openidconnect.googleapis.com/v1/userinfo").expect("url"),
        }
    }
}

/// Google sign-in. Scopes `openid email profile`.
#[derive(Debug, Clone)]
pub struct GoogleClient {
    app: OAuthApp,
    endpoints: GoogleEndpoints,
    http: reqwest::Client,
}

#[derive(Deserialize)]
struct GoogleUserinfo {
    sub: String,
    email: Option<String>,
    #[serde(default)]
    email_verified: bool,
    name: Option<String>,
    picture: Option<String>,
}

impl GoogleClient {
    /// Google scopes.
    pub const SCOPE: &'static str = "openid email profile";

    /// A client for `app` at `endpoints`.
    ///
    /// # Errors
    /// When the HTTP client cannot be built.
    pub fn new(app: OAuthApp, endpoints: GoogleEndpoints) -> Result<Self> {
        Ok(Self {
            app,
            endpoints,
            http: http_client()?,
        })
    }

    async fn profile(
        &self,
        code: &str,
        redirect_uri: &str,
        verifier: &str,
    ) -> Result<ProviderProfile> {
        let p = Provider::Google;
        let token = exchange_code(
            &self.http,
            p,
            &self.endpoints.token,
            &self.app,
            code,
            redirect_uri,
            verifier,
        )
        .await?;
        let info: GoogleUserinfo =
            get_json(&self.http, p, self.endpoints.userinfo.clone(), &token).await?;
        if info.sub.is_empty() {
            return Err(provider_error(p, "profile", "empty sub"));
        }
        Ok(ProviderProfile {
            subject: info.sub,
            email: info.email,
            email_verified: info.email_verified,
            login: None,
            display_name: info.name.filter(|n| !n.is_empty()),
            avatar_url: info.picture,
        })
    }
}

impl ProviderClient for GoogleClient {
    fn authorize_url(&self, request: &AuthorizeRequest<'_>) -> String {
        authorize_url(&self.endpoints.authorize, &self.app, Self::SCOPE, request)
    }

    fn exchange<'a>(
        &'a self,
        code: &'a str,
        redirect_uri: &'a str,
        code_verifier: &'a str,
    ) -> BoxFuture<'a, Result<ProviderProfile>> {
        Box::pin(self.profile(code, redirect_uri, code_verifier))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_names_round_trip() {
        for p in Provider::ALL {
            assert_eq!(Provider::parse(p.as_str()), Some(p));
        }
        assert_eq!(Provider::parse("gitlab"), None);
    }

    #[test]
    fn authorize_urls_carry_scope_state_and_s256_challenge() {
        let app = OAuthApp {
            client_id: "cid".into(),
            client_secret: "secret".into(),
        };
        let gh = GithubClient::new(app.clone(), GithubEndpoints::default()).unwrap();
        let request = AuthorizeRequest {
            state: "st",
            redirect_uri: "https://accounts.example/v1/auth/github/callback",
            code_challenge: "ch",
        };
        let url = Url::parse(&gh.authorize_url(&request)).unwrap();
        assert_eq!(url.host_str(), Some("github.com"));
        let pairs: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(pairs["scope"], "read:user user:email");
        assert_eq!(pairs["state"], "st");
        assert_eq!(pairs["code_challenge_method"], "S256");
        assert!(!url.as_str().contains("secret"));
        let google = GoogleClient::new(app.clone(), GoogleEndpoints::default()).unwrap();
        let url = Url::parse(&google.authorize_url(&request)).unwrap();
        assert_eq!(url.host_str(), Some("accounts.google.com"));
        assert!(url.as_str().contains("scope=openid+email+profile"));
        assert!(!format!("{app:?}").contains("secret"));
    }
}
