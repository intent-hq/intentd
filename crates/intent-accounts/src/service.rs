//! The account service: sign-in, linking and sessions.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use url::Url;

use intent_cloud_auth::{AccountClaims, Jwks, ACCOUNTS_AUDIENCE};

use crate::error::{AccountError, Result};
use crate::keys::{self, Keyring, Rotation, SigningKeys};
use crate::revocations;
use crate::store::UserLock;
use crate::{
    ids, pkce, store, AccountsConfig, AuthorizeRequest, Clock, Provider, ProviderClient,
    ProviderProfile,
};

/// The client's parameters to start a sign-in or link.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct StartRequest {
    /// S256 PKCE challenge of the client's verifier.
    pub code_challenge: String,
    /// Must be `S256` when present.
    #[serde(default)]
    pub code_challenge_method: Option<String>,
    /// Echoed back to the client's redirect.
    pub state: String,
    /// The client's loopback callback.
    pub redirect_uri: String,
    /// Shown in the session list.
    #[serde(default)]
    pub device_name: Option<String>,
}

/// The provider's redirect back to the account API.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct CallbackParams {
    /// The account API's pending id.
    pub state: Option<String>,
    /// The provider's code.
    pub code: Option<String>,
    /// The provider's error (for example `access_denied`).
    pub error: Option<String>,
}

/// One linked sign-in identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IdentityView {
    /// The provider.
    pub provider: Provider,
    /// GitHub login.
    pub login: Option<String>,
    /// The identity's email.
    pub email: Option<String>,
    /// Whether the provider verified it.
    pub email_verified: bool,
    /// When it was linked.
    pub linked_at: DateTime<Utc>,
}

/// A user as the API shows them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UserProfile {
    /// The user id (ULID).
    pub id: String,
    /// Display name.
    pub display_name: String,
    /// Avatar URL.
    pub avatar_url: Option<String>,
    /// Primary email.
    pub primary_email: Option<String>,
    /// Linked identities.
    pub identities: Vec<IdentityView>,
}

/// A new refresh token for a session, and an account access token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TokenGrant {
    /// The refresh token; shown once, stored only as a hash. It goes only
    /// to the refresh endpoint.
    pub refresh_token: String,
    /// The account access token: the bearer of the other account calls.
    pub access_token: String,
    /// When the access token expires.
    pub access_token_expires_at: DateTime<Utc>,
    /// Always `Bearer`.
    pub token_type: &'static str,
    /// The session id (`sid` in access tokens).
    pub session_id: String,
    /// When this refresh token stops working if unused.
    pub refresh_expires_at: DateTime<Utc>,
    /// The signed-in user.
    pub user: UserProfile,
}

/// What a one-time code turned into.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Exchange {
    /// A sign-in: a new session.
    SignedIn(TokenGrant),
    /// A link: the user now has the new identity.
    Linked(UserProfile),
}

/// The account service.
pub struct AccountService {
    pool: PgPool,
    config: AccountsConfig,
    providers: BTreeMap<Provider, Arc<dyn ProviderClient>>,
    clock: Arc<dyn Clock>,
    keys: SigningKeys,
    /// Woken after a transaction writes to the outbox.
    outbox: Arc<tokio::sync::Notify>,
    /// Woken after a tenant is created, suspended or resumed (for the
    /// provisioner).
    tenant_created: Arc<tokio::sync::Notify>,
}

/// The session an account access token names.
#[derive(Debug, Clone)]
pub(crate) struct Session {
    pub user_id: String,
    pub family_id: String,
}

impl std::fmt::Debug for AccountService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AccountService")
            .field("config", &self.config)
            .field("providers", &self.providers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// Longest client `state` accepted.
const MAX_STATE_LEN: usize = 512;
/// Longest device name kept.
const MAX_DEVICE_NAME_CHARS: usize = 100;

/// Why a callback cannot hand the client a code. Reported on the client
/// redirect as `error=<code>`.
struct Refusal {
    code: &'static str,
    existing_provider: Option<Provider>,
}

impl From<&AccountError> for Refusal {
    fn from(error: &AccountError) -> Self {
        Self {
            code: error.code(),
            existing_provider: match error {
                AccountError::LinkRequired { existing, .. } => Some(*existing),
                _ => None,
            },
        }
    }
}

impl AccountService {
    /// A service over a migrated account database. Signing keys are
    /// sealed under `keyring`; [`Self::rotate_keys`] creates the first one.
    #[must_use]
    pub fn new(
        pool: PgPool,
        config: AccountsConfig,
        providers: BTreeMap<Provider, Arc<dyn ProviderClient>>,
        clock: Arc<dyn Clock>,
        keyring: Keyring,
    ) -> Self {
        Self {
            pool,
            config,
            providers,
            clock,
            keys: SigningKeys::new(keyring),
            outbox: Arc::new(tokio::sync::Notify::new()),
            tenant_created: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Wakes the provisioner; call after committing a new tenant, a
    /// suspension or a resume.
    pub(crate) fn tenant_created_now(&self) {
        self.tenant_created.notify_one();
    }

    /// Resolves at the next [`Self::tenant_created_now`] (or at once when
    /// one came since the last wait). Only the provisioner should wait on
    /// it: a waiter takes the wake from it.
    pub async fn tenant_created(&self) {
        self.tenant_created.notified().await;
    }

    /// Wakes the outbox publisher; call after committing a revocation.
    pub(crate) fn outbox_written_now(&self) {
        self.outbox.notify_one();
    }

    /// Resolves at the next [`Self::outbox_written_now`] (or at once when
    /// one came since the last wait).
    pub(crate) async fn outbox_written(&self) {
        self.outbox.notified().await;
    }

    /// Runs one signing-key rotation step (see [`keys`]); the binary calls
    /// it at start and then every few minutes.
    ///
    /// # Errors
    /// Database or sealing failures.
    pub async fn rotate_keys(&self) -> Result<Rotation> {
        let mut tx = self.pool.begin().await?;
        let done = keys::rotate(
            &mut tx,
            self.keys.keyring(),
            &self.config.key_policy,
            self.now(),
        )
        .await?;
        tx.commit().await?;
        if done.changed() {
            tracing::info!(?done, "signing keys rotated");
        }
        Ok(done)
    }

    /// The published signing keys.
    ///
    /// # Errors
    /// Database failures.
    pub async fn jwks(&self) -> Result<Jwks> {
        let mut conn = self.pool.acquire().await?;
        self.keys.jwks(&mut conn).await
    }

    /// The settings.
    #[must_use]
    pub fn config(&self) -> &AccountsConfig {
        &self.config
    }

    pub(crate) fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    /// The service clock, for code that must read the time itself (after
    /// taking its locks).
    pub(crate) fn clock(&self) -> &dyn Clock {
        self.clock.as_ref()
    }

    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub(crate) fn signing_keys(&self) -> &SigningKeys {
        &self.keys
    }

    fn provider(&self, provider: Provider) -> Result<&Arc<dyn ProviderClient>> {
        self.providers.get(&provider).ok_or_else(|| {
            AccountError::InvalidRequest(format!("sign-in with {provider} is not available"))
        })
    }

    /// Starts a sign-in; returns the provider URL to send the browser to.
    ///
    /// # Errors
    /// [`AccountError::InvalidRequest`] for bad parameters or an
    /// unconfigured provider.
    pub async fn start_sign_in(&self, provider: Provider, request: StartRequest) -> Result<String> {
        self.start(provider, request, None).await
    }

    /// Starts linking `provider` to the session's user.
    ///
    /// # Errors
    /// As [`Self::start_sign_in`], and [`AccountError::InvalidToken`].
    pub async fn start_link(
        &self,
        access_token: &str,
        provider: Provider,
        request: StartRequest,
    ) -> Result<String> {
        let session = self.authenticate(access_token).await?;
        self.start(
            provider,
            request,
            Some((&session.user_id, &session.family_id)),
        )
        .await
    }

    async fn start(
        &self,
        provider: Provider,
        request: StartRequest,
        link: Option<(&str, &str)>,
    ) -> Result<String> {
        let client = self.provider(provider)?;
        if request
            .code_challenge_method
            .as_deref()
            .is_some_and(|m| m != "S256")
        {
            return Err(AccountError::InvalidRequest(
                "code_challenge_method must be S256".into(),
            ));
        }
        if !pkce::is_valid(&request.code_challenge) {
            return Err(AccountError::InvalidRequest(
                "code_challenge must be an S256 PKCE challenge".into(),
            ));
        }
        if request.state.is_empty() || request.state.len() > MAX_STATE_LEN {
            return Err(AccountError::InvalidRequest(format!(
                "state must be 1-{MAX_STATE_LEN} characters"
            )));
        }
        self.config.validate_redirect_uri(&request.redirect_uri)?;
        let device_name = request
            .device_name
            .as_deref()
            .map(|n| {
                n.trim()
                    .chars()
                    .take(MAX_DEVICE_NAME_CHARS)
                    .collect::<String>()
            })
            .filter(|n| !n.is_empty());

        let id = ids::random_token(32);
        let provider_verifier = ids::random_token(32);
        let now = self.now();
        let mut conn = self.pool.acquire().await?;
        store::purge_pending(&mut conn, now).await?;
        store::insert_pending(
            &mut conn,
            &store::NewPending {
                id: &id,
                provider,
                client_state: &request.state,
                code_challenge: &request.code_challenge,
                redirect_uri: &request.redirect_uri,
                provider_verifier: &provider_verifier,
                link_user_id: link.map(|(user, _)| user),
                link_family_id: link.map(|(_, family)| family),
                device_name: device_name.as_deref(),
                now,
                expires_at: now + self.config.pending_ttl,
            },
        )
        .await?;
        let callback = self.config.callback_url(provider);
        Ok(client.authorize_url(&AuthorizeRequest {
            state: &id,
            redirect_uri: &callback,
            code_challenge: &pkce::challenge(&provider_verifier),
        }))
    }

    /// Handles the provider's redirect; returns the client redirect URL.
    ///
    /// # Errors
    /// Only when there is no client to redirect to (unknown, expired or
    /// already used `state`, or another provider's); every other failure is
    /// reported on the client redirect as `error=<code>`.
    pub async fn callback(&self, provider: Provider, params: CallbackParams) -> Result<String> {
        let state = params
            .state
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AccountError::InvalidRequest("missing state".into()))?;
        let now = self.now();
        let pending = {
            let mut conn = self.pool.acquire().await?;
            store::claim_callback(&mut conn, &state, provider, now).await?
        }
        .ok_or_else(|| {
            AccountError::InvalidRequest("unknown or expired sign-in; start again".into())
        })?;
        match self
            .finish_callback(provider, &pending, params.code, params.error)
            .await
        {
            Ok(code) => Ok(client_redirect(&pending, Ok(&code))),
            Err(error) => {
                if matches!(error, AccountError::Internal(_) | AccountError::Provider(_)) {
                    tracing::warn!(%error, provider = provider.as_str(), "sign-in callback failed");
                }
                Ok(client_redirect(&pending, Err(Refusal::from(&error))))
            }
        }
    }

    /// The provider leg of a callback; returns the one-time code.
    async fn finish_callback(
        &self,
        provider: Provider,
        pending: &store::Pending,
        code: Option<String>,
        error: Option<String>,
    ) -> Result<String> {
        if let Some(error) = error {
            // Pass on only the standard denial; anything else is opaque.
            return Err(if error == "access_denied" {
                AccountError::AccessDenied
            } else {
                AccountError::Provider(error)
            });
        }
        let code = code
            .filter(|c| !c.is_empty())
            .ok_or_else(|| AccountError::Provider("no code".into()))?;
        let callback_url = self.config.callback_url(provider);
        let exchange =
            self.provider(provider)?
                .exchange(&code, &callback_url, &pending.provider_verifier);
        let profile = tokio::time::timeout(self.config.provider_budget, exchange)
            .await
            .map_err(|_| AccountError::Provider("the provider took too long".into()))??;
        if profile.subject.is_empty() {
            return Err(AccountError::Provider("empty subject".into()));
        }
        // Refuse early, so the user sees why in the browser. The checks run
        // again in the exchange transaction.
        let mut conn = self.pool.acquire().await?;
        match pending.link_user_id.as_deref() {
            Some(user_id) => {
                if !store::family_live(&mut conn, link_family(pending)?, user_id, self.now())
                    .await?
                {
                    return Err(AccountError::InvalidGrant);
                }
                check_link(&mut conn, user_id, provider, &profile).await?;
            }
            None => {
                resolve_sign_in(&mut conn, provider, &profile, UserLock::Share).await?;
            }
        }
        let one_time = ids::random_token(32);
        store::set_code(
            &mut conn,
            &pending.id,
            &profile,
            &ids::hash_secret(&one_time),
            self.now() + self.config.code_ttl,
        )
        .await?;
        Ok(one_time)
    }

    /// Trades a one-time code and its PKCE verifier.
    ///
    /// # Errors
    /// [`AccountError::InvalidGrant`] for an unknown, used or expired code
    /// or a verifier mismatch (the code is burnt either way), and the
    /// sign-in refusals.
    pub async fn exchange_code(&self, code: &str, code_verifier: &str) -> Result<Exchange> {
        let now = self.now();
        // Consume first, in its own statement: a wrong verifier burns it.
        let pending = {
            let mut conn = self.pool.acquire().await?;
            store::consume_code(&mut conn, &ids::hash_secret(code), now).await?
        }
        .ok_or(AccountError::InvalidGrant)?;
        if pending.code_expires_at.is_none_or(|at| at <= now)
            || !pkce::verify(code_verifier, &pending.code_challenge)
        {
            return Err(AccountError::InvalidGrant);
        }
        let profile: ProviderProfile = pending
            .profile
            .clone()
            .and_then(|p| serde_json::from_value(p).ok())
            .ok_or_else(|| AccountError::Internal("pending sign-in has no profile".into()))?;
        let provider = provider_of(&pending)?;

        let mut tx = self.pool.begin().await?;
        store::lock_identity(&mut tx, provider, &profile.subject).await?;
        if let Some(email) = profile.email.as_deref().filter(|_| profile.email_verified) {
            store::lock_email(&mut tx, email).await?;
        }
        if let Some(user_id) = pending.link_user_id.as_deref() {
            // The link dies with the session that started it.
            let family = link_family(&pending)?;
            store::lock_family_shared(&mut tx, family).await?;
            if !store::family_live(&mut tx, family, user_id, now).await? {
                return Err(AccountError::InvalidGrant);
            }
            check_link(&mut tx, user_id, provider, &profile).await?;
            if store::identity_owner(&mut tx, provider, &profile.subject)
                .await?
                .is_none()
            {
                store::insert_identity(&mut tx, user_id, provider, &profile, now).await?;
            }
            let user = store::load_user(&mut tx, user_id).await?;
            tx.commit().await?;
            return Ok(Exchange::Linked(user));
        }
        let user_id = if let Some(user_id) =
            resolve_sign_in(&mut tx, provider, &profile, UserLock::Update).await?
        {
            store::update_identity(&mut tx, provider, &profile).await?;
            store::update_user_from_profile(&mut tx, &user_id, &profile).await?;
            user_id
        } else {
            let user_id = ids::new_ulid();
            store::insert_user(&mut tx, &user_id, &profile, now).await?;
            store::insert_identity(&mut tx, &user_id, provider, &profile, now).await?;
            user_id
        };
        let family_id = ids::new_ulid();
        let grant = self
            .issue(
                &mut tx,
                &user_id,
                &family_id,
                now,
                now + self.config.session_ttl,
                pending.device_name.as_deref(),
            )
            .await?;
        tx.commit().await?;
        Ok(Exchange::SignedIn(grant))
    }

    /// Inserts a new refresh-token row for `family_id`.
    async fn issue(
        &self,
        conn: &mut sqlx::PgConnection,
        user_id: &str,
        family_id: &str,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
        device_name: Option<&str>,
    ) -> Result<TokenGrant> {
        let refresh_token = ids::new_refresh_token();
        let idle_expires_at = (now + self.config.refresh_idle_ttl).min(expires_at);
        let access_token_expires_at = now + self.config.account_token_ttl;
        let access_token = self
            .keys
            .signer(conn)
            .await?
            .sign_account(&AccountClaims {
                iss: self.config.issuer.clone(),
                aud: ACCOUNTS_AUDIENCE.into(),
                sub: user_id.to_owned(),
                sid: family_id.to_owned(),
                iat: now.timestamp(),
                nbf: now.timestamp(),
                exp: access_token_expires_at.timestamp(),
                jti: ids::new_ulid(),
            })
            .map_err(|e| AccountError::Internal(format!("sign an account token: {e}")))?;
        store::insert_session(
            conn,
            &store::NewSession {
                id: &ids::new_ulid(),
                family_id,
                user_id,
                refresh_hash: &ids::hash_secret(&refresh_token),
                now,
                expires_at,
                idle_expires_at,
                device_name,
            },
        )
        .await?;
        Ok(TokenGrant {
            refresh_token,
            access_token,
            access_token_expires_at,
            token_type: "Bearer",
            session_id: family_id.to_owned(),
            refresh_expires_at: idle_expires_at,
            user: store::load_user(conn, user_id).await?,
        })
    }

    /// Rotates a refresh token.
    ///
    /// # Errors
    /// [`AccountError::RefreshReused`] for a rotated token (the session is
    /// revoked), [`AccountError::InvalidGrant`], [`AccountError::AccountDisabled`].
    pub async fn refresh(&self, refresh_token: &str) -> Result<TokenGrant> {
        let now = self.now();
        let mut tx = self.pool.begin().await?;
        let session = match self.live_session(&mut tx, refresh_token, now).await {
            Ok(session) => session,
            Err(SessionProblem::Reused) => {
                tx.commit().await?;
                self.outbox_written_now();
                return Err(AccountError::RefreshReused);
            }
            Err(SessionProblem::Disabled) => return Err(AccountError::AccountDisabled),
            Err(SessionProblem::Invalid) => return Err(AccountError::InvalidGrant),
            Err(SessionProblem::Error(error)) => return Err(error),
        };
        store::mark_rotated(&mut tx, &session.id, now).await?;
        let grant = self
            .issue(
                &mut tx,
                &session.user_id,
                &session.family_id,
                now,
                session.expires_at,
                session.device_name.as_deref(),
            )
            .await?;
        tx.commit().await?;
        Ok(grant)
    }

    /// The live session row of `refresh_token`, locked: the session's
    /// family lock, then the user row (shared, so a disable waits for this
    /// transaction and then revokes what it added), then the token row. A
    /// rotated token revokes its whole session (the caller commits).
    async fn live_session(
        &self,
        conn: &mut sqlx::PgConnection,
        refresh_token: &str,
        now: DateTime<Utc>,
    ) -> Result<store::SessionRow, SessionProblem> {
        let hash = ids::hash_secret(refresh_token);
        let (family_id, user_id) = store::session_owner(conn, &hash)
            .await?
            .ok_or(SessionProblem::Invalid)?;
        store::lock_family(conn, &family_id).await?;
        if store::user_disabled(conn, &user_id, UserLock::Share).await? != Some(false) {
            return Err(SessionProblem::Disabled);
        }
        let row = store::session_for_update(conn, &hash)
            .await?
            .ok_or(SessionProblem::Invalid)?;
        if row.revoked {
            return Err(SessionProblem::Invalid);
        }
        if row.rotated {
            tracing::warn!(session = %row.family_id, "refresh token reused; revoking the session");
            store::revoke_family(conn, &row.family_id, "refresh-reused", now).await?;
            let scope = revocations::Scope {
                sid: Some(&row.family_id),
                ..revocations::Scope::default()
            };
            revocations::record(conn, self.clock(), scope, "refresh-reused").await?;
            return Err(SessionProblem::Reused);
        }
        if now >= row.expires_at || now >= row.idle_expires_at {
            return Err(SessionProblem::Invalid);
        }
        Ok(row)
    }

    /// The live session an account access token names. A refresh token,
    /// a tenant token, or a token whose session ended is
    /// [`AccountError::InvalidToken`].
    pub(crate) async fn authenticate(&self, access_token: &str) -> Result<Session> {
        let now = self.now();
        let kid =
            intent_cloud_auth::token_kid(access_token).map_err(|_| AccountError::InvalidToken)?;
        let mut conn = self.pool.acquire().await?;
        let keys = self.keys.verify_keys(&mut conn, &kid, now).await?;
        let claims = intent_cloud_auth::verify_account(
            access_token,
            &keys,
            &self.config.issuer,
            now.timestamp(),
        )
        .map_err(|_| AccountError::InvalidToken)?;
        // The token outlives nothing: a logout, a reuse revocation or a
        // disable ends it at once.
        if store::user_disabled(&mut conn, &claims.sub, UserLock::Share).await? != Some(false) {
            return Err(AccountError::AccountDisabled);
        }
        if !store::family_live(&mut conn, &claims.sid, &claims.sub, now).await? {
            return Err(AccountError::InvalidToken);
        }
        Ok(Session {
            user_id: claims.sub,
            family_id: claims.sid,
        })
    }

    /// Ends the session.
    ///
    /// # Errors
    /// [`AccountError::InvalidToken`].
    pub async fn logout(&self, access_token: &str) -> Result<()> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool.begin().await?;
        // Waits out a refresh in flight, then revokes its new token too.
        store::lock_family(&mut tx, &session.family_id).await?;
        let now = self.now();
        store::revoke_family(&mut tx, &session.family_id, "logout", now).await?;
        let scope = revocations::Scope {
            sid: Some(&session.family_id),
            ..revocations::Scope::default()
        };
        revocations::record(&mut tx, self.clock(), scope, "logout").await?;
        tx.commit().await?;
        self.outbox_written_now();
        Ok(())
    }

    /// The session's user.
    ///
    /// # Errors
    /// [`AccountError::InvalidToken`], [`AccountError::AccountDisabled`].
    pub async fn me(&self, access_token: &str) -> Result<UserProfile> {
        let session = self.authenticate(access_token).await?;
        let mut conn = self.pool.acquire().await?;
        store::load_user(&mut conn, &session.user_id).await
    }

    /// Unlinks `provider` from the session's user.
    ///
    /// # Errors
    /// [`AccountError::LastIdentity`], [`AccountError::NotLinked`], and as
    /// [`Self::me`].
    pub async fn unlink(&self, access_token: &str, provider: Provider) -> Result<UserProfile> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool.begin().await?;
        let providers = store::lock_user_providers(&mut tx, &session.user_id).await?;
        if !providers.contains(&provider) {
            return Err(AccountError::NotLinked(provider));
        }
        if providers.len() <= 1 {
            return Err(AccountError::LastIdentity);
        }
        store::delete_identity(&mut tx, &session.user_id, provider).await?;
        let user = store::load_user(&mut tx, &session.user_id).await?;
        tx.commit().await?;
        Ok(user)
    }

    /// Whether the account database answers within two seconds, for a
    /// readiness probe.
    ///
    /// # Errors
    /// [`AccountError::Internal`] otherwise.
    pub async fn ready(&self) -> Result<()> {
        match tokio::time::timeout(
            std::time::Duration::from_secs(2),
            sqlx::query("SELECT 1").execute(&self.pool),
        )
        .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(AccountError::Internal(
                "the account database did not answer in time".into(),
            )),
        }
    }

    /// Disables a user and revokes every session.
    ///
    /// # Errors
    /// [`AccountError::InvalidRequest`] for an unknown user.
    pub async fn disable_user(&self, user_id: &str) -> Result<()> {
        let now = self.now();
        let mut tx = self.pool.begin().await?;
        // The user row first, as a mint and an invite accept take it, and
        // only then the tenants of the orgs the user is in: a membership
        // that commits before this lock is in the bump, and one after it
        // sees the user disabled. The bump tells servers their member lists
        // changed.
        if store::user_disabled(&mut tx, user_id, UserLock::Update)
            .await?
            .is_none()
        {
            return Err(AccountError::InvalidRequest(format!("no user {user_id}")));
        }
        crate::orgs::bump_user_tenants(&mut tx, user_id).await?;
        store::disable_user(&mut tx, user_id, now).await?;
        store::revoke_user_sessions(&mut tx, user_id, "account-disabled", now).await?;
        let scope = revocations::Scope {
            user: Some(user_id),
            ..revocations::Scope::default()
        };
        revocations::record(&mut tx, self.clock(), scope, "account-disabled").await?;
        tx.commit().await?;
        self.outbox_written_now();
        tracing::info!(user = user_id, "account disabled");
        Ok(())
    }
}

enum SessionProblem {
    Invalid,
    Reused,
    Disabled,
    Error(AccountError),
}

impl From<AccountError> for SessionProblem {
    fn from(error: AccountError) -> Self {
        Self::Error(error)
    }
}

fn link_family(pending: &store::Pending) -> Result<&str> {
    pending
        .link_family_id
        .as_deref()
        .ok_or_else(|| AccountError::Internal("pending link has no session".into()))
}

fn provider_of(pending: &store::Pending) -> Result<Provider> {
    Provider::parse(&pending.provider)
        .ok_or_else(|| AccountError::Internal("pending sign-in has an unknown provider".into()))
}

/// For a sign-in: the existing user of the identity, or `None` for a new
/// user.
///
/// # Errors
/// [`AccountError::AccountDisabled`]; [`AccountError::LinkRequired`] when
/// the identity is new and its verified email belongs to a user, or
/// [`AccountError::EmailInUse`] when that user already has an identity from
/// the same provider.
async fn resolve_sign_in(
    conn: &mut sqlx::PgConnection,
    provider: Provider,
    profile: &ProviderProfile,
    lock: UserLock,
) -> Result<Option<String>> {
    if let Some(user_id) = store::identity_owner(conn, provider, &profile.subject).await? {
        if store::user_disabled(conn, &user_id, lock).await? != Some(false) {
            return Err(AccountError::AccountDisabled);
        }
        return Ok(Some(user_id));
    }
    if let Some(email) = profile.email.as_deref().filter(|_| profile.email_verified) {
        if let Some((owner, existing)) = store::verified_email_owner(conn, email).await? {
            // The owner already has this provider under another subject:
            // linking can never succeed, so do not offer it.
            if store::has_provider(conn, &owner, provider).await? {
                return Err(AccountError::EmailInUse(provider));
            }
            return Err(AccountError::LinkRequired {
                existing,
                attempted: provider,
            });
        }
    }
    Ok(None)
}

/// For a link: whether the identity may join `user_id`.
async fn check_link(
    conn: &mut sqlx::PgConnection,
    user_id: &str,
    provider: Provider,
    profile: &ProviderProfile,
) -> Result<()> {
    if store::user_disabled(conn, user_id, UserLock::Share).await? != Some(false) {
        return Err(AccountError::AccountDisabled);
    }
    let owner = store::identity_owner(conn, provider, &profile.subject).await?;
    if owner.as_deref() == Some(user_id) {
        return Ok(());
    }
    if store::has_provider(conn, user_id, provider).await? {
        return Err(AccountError::ProviderAlreadyLinked(provider));
    }
    if owner.is_some() {
        return Err(AccountError::IdentityInUse(provider));
    }
    Ok(())
}

/// The client redirect: `code` and `state`, or `error` and `state`.
fn client_redirect(
    pending: &store::Pending,
    outcome: std::result::Result<&str, Refusal>,
) -> String {
    // The URI was validated when the sign-in started.
    let mut url = Url::parse(&pending.redirect_uri).expect("validated redirect_uri");
    {
        let mut query = url.query_pairs_mut();
        match outcome {
            Ok(code) => {
                query.append_pair("code", code);
            }
            Err(refusal) => {
                query.append_pair("error", refusal.code);
                if let Some(existing) = refusal.existing_provider {
                    query.append_pair("existing_provider", existing.as_str());
                }
            }
        }
        query.append_pair("state", &pending.client_state);
    }
    url.into()
}
