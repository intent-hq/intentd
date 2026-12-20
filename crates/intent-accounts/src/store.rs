//! Account database queries. Every function runs on a connection the
//! caller owns, usually inside a transaction.

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, Row as _};

use crate::error::{AccountError, Result};
use crate::service::{IdentityView, UserProfile};
use crate::{Provider, ProviderProfile};

/// Constraint names the unique violations map from.
const IDENTITY_PKEY: &str = "user_identity_pkey";
const IDENTITY_USER_PROVIDER: &str = "user_identity_user_id_provider_key";

/// A new pending sign-in.
pub(crate) struct NewPending<'a> {
    pub id: &'a str,
    pub provider: Provider,
    pub client_state: &'a str,
    pub code_challenge: &'a str,
    pub redirect_uri: &'a str,
    pub provider_verifier: &'a str,
    pub link_user_id: Option<&'a str>,
    pub link_family_id: Option<&'a str>,
    pub device_name: Option<&'a str>,
    pub now: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// A pending sign-in.
#[derive(Debug)]
pub(crate) struct Pending {
    pub id: String,
    pub provider: String,
    pub client_state: String,
    pub code_challenge: String,
    pub redirect_uri: String,
    pub provider_verifier: String,
    pub link_user_id: Option<String>,
    pub link_family_id: Option<String>,
    pub device_name: Option<String>,
    pub profile: Option<serde_json::Value>,
    pub code_expires_at: Option<DateTime<Utc>>,
}

const PENDING_COLUMNS: &str =
    "id, provider, client_state, code_challenge, redirect_uri, provider_verifier, \
     link_user_id, link_family_id, device_name, profile, code_expires_at";

fn pending_from_row(row: &sqlx::postgres::PgRow) -> Pending {
    Pending {
        id: row.get("id"),
        provider: row.get("provider"),
        client_state: row.get("client_state"),
        code_challenge: row.get("code_challenge"),
        redirect_uri: row.get("redirect_uri"),
        provider_verifier: row.get("provider_verifier"),
        link_user_id: row.get("link_user_id"),
        link_family_id: row.get("link_family_id"),
        device_name: row.get("device_name"),
        profile: row.get("profile"),
        code_expires_at: row.get("code_expires_at"),
    }
}

pub(crate) async fn insert_pending(conn: &mut PgConnection, p: &NewPending<'_>) -> Result<()> {
    sqlx::query(
        "INSERT INTO oauth_pending (id, provider, client_state, code_challenge, redirect_uri, \
         provider_verifier, link_user_id, link_family_id, device_name, created_at, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
    )
    .bind(p.id)
    .bind(p.provider.as_str())
    .bind(p.client_state)
    .bind(p.code_challenge)
    .bind(p.redirect_uri)
    .bind(p.provider_verifier)
    .bind(p.link_user_id)
    .bind(p.link_family_id)
    .bind(p.device_name)
    .bind(p.now)
    .bind(p.expires_at)
    .execute(conn)
    .await?;
    Ok(())
}

/// Deletes pending sign-ins that ended over a day ago.
pub(crate) async fn purge_pending(conn: &mut PgConnection, now: DateTime<Utc>) -> Result<()> {
    sqlx::query("DELETE FROM oauth_pending WHERE expires_at < $1")
        .bind(now - chrono::TimeDelta::days(1))
        .execute(conn)
        .await?;
    Ok(())
}

/// Claims the one provider callback of a live pending sign-in.
pub(crate) async fn claim_callback(
    conn: &mut PgConnection,
    id: &str,
    provider: Provider,
    now: DateTime<Utc>,
) -> Result<Option<Pending>> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE oauth_pending SET callback_at = $3 \
         WHERE id = $1 AND provider = $2 AND callback_at IS NULL AND expires_at > $3 \
         RETURNING {PENDING_COLUMNS}"
    )))
    .bind(id)
    .bind(provider.as_str())
    .bind(now)
    .fetch_optional(conn)
    .await?;
    Ok(row.as_ref().map(pending_from_row))
}

/// Stores the provider profile and the one-time code's hash.
pub(crate) async fn set_code(
    conn: &mut PgConnection,
    id: &str,
    profile: &ProviderProfile,
    code_hash: &[u8],
    code_expires_at: DateTime<Utc>,
) -> Result<()> {
    let profile =
        serde_json::to_value(profile).map_err(|e| AccountError::Internal(e.to_string()))?;
    sqlx::query(
        "UPDATE oauth_pending SET profile = $2, auth_code_hash = $3, code_expires_at = $4 \
         WHERE id = $1",
    )
    .bind(id)
    .bind(profile)
    .bind(code_hash)
    .bind(code_expires_at)
    .execute(conn)
    .await?;
    Ok(())
}

/// Consumes the one-time code with hash `code_hash`, if it was never
/// consumed. Consumption is committed by the caller's connection whatever
/// happens next, so a failed verifier burns the code.
pub(crate) async fn consume_code(
    conn: &mut PgConnection,
    code_hash: &[u8],
    now: DateTime<Utc>,
) -> Result<Option<Pending>> {
    // Returns the row as it was, and keeps neither the profile nor the
    // provider verifier once the code is used.
    let old_columns = PENDING_COLUMNS
        .split(',')
        .map(|c| format!("old.{}", c.trim()))
        .collect::<Vec<_>>()
        .join(", ");
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "WITH old AS (SELECT {PENDING_COLUMNS} FROM oauth_pending \
         WHERE auth_code_hash = $1 AND consumed_at IS NULL FOR UPDATE) \
         UPDATE oauth_pending p SET consumed_at = $2, profile = NULL, provider_verifier = '' \
         FROM old WHERE p.id = old.id \
         RETURNING {old_columns}"
    )))
    .bind(code_hash)
    .bind(now)
    .fetch_optional(conn)
    .await?;
    Ok(row.as_ref().map(pending_from_row))
}

// Transaction-scoped advisory locks, one class each (the first key of
// `pg_advisory_xact_lock(int, int)`). A transaction takes them in this
// order: identity, email, family; then the `account_user` row, then
// `session` rows.
const LOCK_IDENTITY: i32 = 1;
const LOCK_EMAIL: i32 = 2;
const LOCK_FAMILY: i32 = 3;

async fn advisory_lock(conn: &mut PgConnection, class: i32, key: &str, shared: bool) -> Result<()> {
    let sql = if shared {
        "SELECT pg_advisory_xact_lock_shared($1, hashtext($2))"
    } else {
        "SELECT pg_advisory_xact_lock($1, hashtext($2))"
    };
    sqlx::query(sql).bind(class).bind(key).execute(conn).await?;
    Ok(())
}

/// Serialises sign-ins and links of one provider identity, so two first
/// sign-ins of it cannot both try to create it.
pub(crate) async fn lock_identity(
    conn: &mut PgConnection,
    provider: Provider,
    subject: &str,
) -> Result<()> {
    advisory_lock(conn, LOCK_IDENTITY, &format!("{provider}:{subject}"), false).await
}

/// Serialises sign-ins and links whose profile carries `email` as a
/// verified email, so two new identities with it cannot both pass the
/// existing-email check, and an identity update cannot slip one in.
pub(crate) async fn lock_email(conn: &mut PgConnection, email: &str) -> Result<()> {
    advisory_lock(conn, LOCK_EMAIL, &email.to_lowercase(), false).await
}

/// Serialises everything that adds to or revokes a session: a refresh
/// (which inserts the successor token) against a logout or a reuse
/// revocation, so a revocation always sees the newest token.
pub(crate) async fn lock_family(conn: &mut PgConnection, family_id: &str) -> Result<()> {
    advisory_lock(conn, LOCK_FAMILY, family_id, false).await
}

/// For a reader that needs the session to stay live until it commits (a
/// link exchange).
pub(crate) async fn lock_family_shared(conn: &mut PgConnection, family_id: &str) -> Result<()> {
    advisory_lock(conn, LOCK_FAMILY, family_id, true).await
}

/// The user owning (`provider`, `subject`).
pub(crate) async fn identity_owner(
    conn: &mut PgConnection,
    provider: Provider,
    subject: &str,
) -> Result<Option<String>> {
    Ok(
        sqlx::query_scalar(
            "SELECT user_id FROM user_identity WHERE provider = $1 AND subject = $2",
        )
        .bind(provider.as_str())
        .bind(subject)
        .fetch_optional(conn)
        .await?,
    )
}

/// Whether `user_id` has an identity from `provider`.
pub(crate) async fn has_provider(
    conn: &mut PgConnection,
    user_id: &str,
    provider: Provider,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM user_identity WHERE user_id = $1 AND provider = $2)",
    )
    .bind(user_id)
    .bind(provider.as_str())
    .fetch_one(conn)
    .await?)
}

/// The user an existing identity with verified `email` belongs to, and a
/// provider it signs in with (the oldest such identity).
pub(crate) async fn verified_email_owner(
    conn: &mut PgConnection,
    email: &str,
) -> Result<Option<(String, Provider)>> {
    let row = sqlx::query(
        "SELECT user_id, provider FROM user_identity \
         WHERE email_verified AND lower(email) = lower($1) ORDER BY linked_at LIMIT 1",
    )
    .bind(email)
    .fetch_optional(conn)
    .await?;
    Ok(row.and_then(|r| {
        let provider: String = r.get("provider");
        Some((r.get("user_id"), Provider::parse(&provider)?))
    }))
}

/// How [`user_disabled`] locks the user row until the transaction ends.
/// Either way a disable waits for the transaction, then revokes what it
/// added.
#[derive(Debug, Clone, Copy)]
pub(crate) enum UserLock {
    /// For a reader.
    Share,
    /// For a transaction that then writes the user row (a sign-in updating
    /// it from the profile): taken up front, so two such transactions
    /// queue instead of deadlocking on a share-to-update upgrade.
    Update,
}

/// Whether the user is disabled; `None` for an unknown user.
pub(crate) async fn user_disabled(
    conn: &mut PgConnection,
    user_id: &str,
    lock: UserLock,
) -> Result<Option<bool>> {
    let sql = match lock {
        UserLock::Share => "SELECT status FROM account_user WHERE id = $1 FOR SHARE",
        UserLock::Update => "SELECT status FROM account_user WHERE id = $1 FOR NO KEY UPDATE",
    };
    let status: Option<String> = sqlx::query_scalar(sql)
        .bind(user_id)
        .fetch_optional(conn)
        .await?;
    Ok(status.map(|s| s == "disabled"))
}

/// A new user from a provider profile.
pub(crate) async fn insert_user(
    conn: &mut PgConnection,
    id: &str,
    profile: &ProviderProfile,
    now: DateTime<Utc>,
) -> Result<()> {
    let name = profile
        .display_name
        .clone()
        .or_else(|| profile.login.clone())
        .unwrap_or_default();
    let email = profile.email.as_ref().filter(|_| profile.email_verified);
    sqlx::query(
        "INSERT INTO account_user (id, display_name, avatar_url, primary_email, created_at) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(id)
    .bind(name)
    .bind(&profile.avatar_url)
    .bind(email)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}

/// Refreshes the user's display fields from the identity they signed in
/// with.
pub(crate) async fn update_user_from_profile(
    conn: &mut PgConnection,
    user_id: &str,
    profile: &ProviderProfile,
) -> Result<()> {
    let name = profile
        .display_name
        .clone()
        .or_else(|| profile.login.clone());
    let email = profile.email.as_ref().filter(|_| profile.email_verified);
    sqlx::query(
        "UPDATE account_user SET display_name = COALESCE($2, display_name), \
         avatar_url = COALESCE($3, avatar_url), primary_email = COALESCE($4, primary_email) \
         WHERE id = $1",
    )
    .bind(user_id)
    .bind(name)
    .bind(&profile.avatar_url)
    .bind(email)
    .execute(conn)
    .await?;
    Ok(())
}

/// Links (`provider`, `profile.subject`) to `user_id`.
pub(crate) async fn insert_identity(
    conn: &mut PgConnection,
    user_id: &str,
    provider: Provider,
    profile: &ProviderProfile,
    now: DateTime<Utc>,
) -> Result<()> {
    let inserted = sqlx::query(
        "INSERT INTO user_identity (provider, subject, user_id, email, email_verified, login, \
         linked_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(provider.as_str())
    .bind(&profile.subject)
    .bind(user_id)
    .bind(&profile.email)
    .bind(profile.email_verified)
    .bind(&profile.login)
    .bind(now)
    .execute(conn)
    .await;
    match inserted {
        Ok(_) => Ok(()),
        Err(sqlx::Error::Database(db)) if db.constraint() == Some(IDENTITY_PKEY) => {
            Err(AccountError::IdentityInUse(provider))
        }
        Err(sqlx::Error::Database(db)) if db.constraint() == Some(IDENTITY_USER_PROVIDER) => {
            Err(AccountError::ProviderAlreadyLinked(provider))
        }
        Err(error) => Err(error.into()),
    }
}

/// Updates an identity's email and login from a fresh profile.
pub(crate) async fn update_identity(
    conn: &mut PgConnection,
    provider: Provider,
    profile: &ProviderProfile,
) -> Result<()> {
    sqlx::query(
        "UPDATE user_identity SET email = $3, email_verified = $4, login = $5 \
         WHERE provider = $1 AND subject = $2",
    )
    .bind(provider.as_str())
    .bind(&profile.subject)
    .bind(&profile.email)
    .bind(profile.email_verified)
    .bind(&profile.login)
    .execute(conn)
    .await?;
    Ok(())
}

/// Locks the user row and returns the providers linked to it.
pub(crate) async fn lock_user_providers(
    conn: &mut PgConnection,
    user_id: &str,
) -> Result<Vec<Provider>> {
    sqlx::query("SELECT 1 FROM account_user WHERE id = $1 FOR UPDATE")
        .bind(user_id)
        .execute(&mut *conn)
        .await?;
    let names: Vec<String> =
        sqlx::query_scalar("SELECT provider FROM user_identity WHERE user_id = $1")
            .bind(user_id)
            .fetch_all(conn)
            .await?;
    Ok(names.iter().filter_map(|n| Provider::parse(n)).collect())
}

pub(crate) async fn delete_identity(
    conn: &mut PgConnection,
    user_id: &str,
    provider: Provider,
) -> Result<()> {
    sqlx::query("DELETE FROM user_identity WHERE user_id = $1 AND provider = $2")
        .bind(user_id)
        .bind(provider.as_str())
        .execute(conn)
        .await?;
    Ok(())
}

/// The user and their identities.
pub(crate) async fn load_user(conn: &mut PgConnection, user_id: &str) -> Result<UserProfile> {
    let row = sqlx::query(
        "SELECT id, display_name, avatar_url, primary_email FROM account_user WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| AccountError::Internal(format!("user {user_id} vanished")))?;
    let identities = sqlx::query(
        "SELECT provider, login, email, email_verified, linked_at FROM user_identity \
         WHERE user_id = $1 ORDER BY linked_at, provider",
    )
    .bind(user_id)
    .fetch_all(conn)
    .await?
    .iter()
    .filter_map(|r| {
        let provider: String = r.get("provider");
        Some(IdentityView {
            provider: Provider::parse(&provider)?,
            login: r.get("login"),
            email: r.get("email"),
            email_verified: r.get("email_verified"),
            linked_at: r.get("linked_at"),
        })
    })
    .collect();
    Ok(UserProfile {
        id: row.get("id"),
        display_name: row.get("display_name"),
        avatar_url: row.get("avatar_url"),
        primary_email: row.get("primary_email"),
        identities,
    })
}

/// Disables the user; `false` when there is no such user.
pub(crate) async fn disable_user(
    conn: &mut PgConnection,
    user_id: &str,
    now: DateTime<Utc>,
) -> Result<bool> {
    let done = sqlx::query(
        "UPDATE account_user SET status = 'disabled', disabled_at = COALESCE(disabled_at, $2) \
         WHERE id = $1",
    )
    .bind(user_id)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// A new refresh-token row.
pub(crate) struct NewSession<'a> {
    pub id: &'a str,
    pub family_id: &'a str,
    pub user_id: &'a str,
    pub refresh_hash: &'a [u8],
    pub now: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub idle_expires_at: DateTime<Utc>,
    pub device_name: Option<&'a str>,
}

pub(crate) async fn insert_session(conn: &mut PgConnection, s: &NewSession<'_>) -> Result<()> {
    sqlx::query(
        "INSERT INTO session (id, family_id, user_id, refresh_hash, created_at, expires_at, \
         idle_expires_at, device_name) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(s.id)
    .bind(s.family_id)
    .bind(s.user_id)
    .bind(s.refresh_hash)
    .bind(s.now)
    .bind(s.expires_at)
    .bind(s.idle_expires_at)
    .bind(s.device_name)
    .execute(conn)
    .await?;
    Ok(())
}

/// One refresh-token row.
#[derive(Debug)]
pub(crate) struct SessionRow {
    pub id: String,
    pub family_id: String,
    pub user_id: String,
    pub expires_at: DateTime<Utc>,
    pub idle_expires_at: DateTime<Utc>,
    pub rotated: bool,
    pub revoked: bool,
    pub device_name: Option<String>,
}

/// The row for `refresh_hash`, locked for update.
/// The session (family) and user of a refresh token, unlocked: both are
/// fixed for the row's life.
pub(crate) async fn session_owner(
    conn: &mut PgConnection,
    refresh_hash: &[u8],
) -> Result<Option<(String, String)>> {
    let row = sqlx::query("SELECT family_id, user_id FROM session WHERE refresh_hash = $1")
        .bind(refresh_hash)
        .fetch_optional(conn)
        .await?;
    Ok(row.map(|r| (r.get("family_id"), r.get("user_id"))))
}

/// Whether `family_id` is a live session of `user_id`.
pub(crate) async fn family_live(
    conn: &mut PgConnection,
    family_id: &str,
    user_id: &str,
    now: DateTime<Utc>,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM session WHERE family_id = $1 AND user_id = $2 \
         AND revoked_at IS NULL AND rotated_at IS NULL \
         AND expires_at > $3 AND idle_expires_at > $3)",
    )
    .bind(family_id)
    .bind(user_id)
    .bind(now)
    .fetch_one(conn)
    .await?)
}

pub(crate) async fn session_for_update(
    conn: &mut PgConnection,
    refresh_hash: &[u8],
) -> Result<Option<SessionRow>> {
    let row = sqlx::query(
        "SELECT id, family_id, user_id, expires_at, idle_expires_at, \
         rotated_at IS NOT NULL AS rotated, revoked_at IS NOT NULL AS revoked, device_name \
         FROM session WHERE refresh_hash = $1 FOR UPDATE",
    )
    .bind(refresh_hash)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|r| SessionRow {
        id: r.get("id"),
        family_id: r.get("family_id"),
        user_id: r.get("user_id"),
        expires_at: r.get("expires_at"),
        idle_expires_at: r.get("idle_expires_at"),
        rotated: r.get("rotated"),
        revoked: r.get("revoked"),
        device_name: r.get("device_name"),
    }))
}

pub(crate) async fn mark_rotated(
    conn: &mut PgConnection,
    id: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    sqlx::query("UPDATE session SET rotated_at = $2 WHERE id = $1")
        .bind(id)
        .bind(now)
        .execute(conn)
        .await?;
    Ok(())
}

/// Revokes every live row of a session.
pub(crate) async fn revoke_family(
    conn: &mut PgConnection,
    family_id: &str,
    reason: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE session SET revoked_at = $3, revoke_reason = $2 \
         WHERE family_id = $1 AND revoked_at IS NULL",
    )
    .bind(family_id)
    .bind(reason)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}

/// Revokes every live session of a user.
pub(crate) async fn revoke_user_sessions(
    conn: &mut PgConnection,
    user_id: &str,
    reason: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE session SET revoked_at = $3, revoke_reason = $2 \
         WHERE user_id = $1 AND revoked_at IS NULL",
    )
    .bind(user_id)
    .bind(reason)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}
