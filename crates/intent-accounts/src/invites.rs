//! Org invites: one-time codes that add whoever presents one to an org.
//!
//! An org owner or admin makes an invite with an org role (`admin` or
//! `member`) and, for a `member`, tenants of the org with a tenant role
//! each. The code ([`ids::new_invite_code`]) is shown once; only its
//! SHA-256 is stored. A code works once, until it expires (7 days by
//! default, at most 30) or an owner or admin revokes it. Ownership is
//! never granted by a code: an owner promotes a member after they join.
//!
//! Accepting is an org membership change: it locks the org row and the
//! org's tenant rows (the order in [`crate::orgs`]), then the invite row,
//! then writes the memberships and bumps every org tenant's generation so
//! servers re-read their member lists. Access only grows, so nothing is
//! revoked. Every write to an invite row runs under its org row's lock,
//! so two accepts of one code queue and the second finds it used.
//!
//! An invite lasts only while its maker runs the org: leaving or being
//! removed from it, or dropping to `member`, revokes the maker's pending
//! invites ([`revoke_made_by`]), so a removed admin cannot let themselves
//! back in with a code they kept.

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, TimeDelta, Utc};
use intent_cloud_auth::TenantRole;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Row as _};

use crate::error::{AccountError, Result};
use crate::orgs::{self, OrgRole, OrgView, TenantView};
use crate::service::AccountService;
use crate::{ids, store};

/// Days an invite lasts when the request names none.
pub const DEFAULT_INVITE_DAYS: u32 = 7;
/// Longest an invite may last, in days.
pub const MAX_INVITE_DAYS: u32 = 30;
/// Most tenants one invite may open.
pub const MAX_INVITE_TENANTS: usize = 100;
/// Most pending invites an org may hold.
pub const MAX_PENDING_INVITES: i64 = 200;

/// A tenant an invite opens, with the role it grants there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteTenant {
    /// Tenant id (a tenant of the invite's org).
    pub tenant_id: String,
    /// The tenant role granted.
    pub role: TenantRole,
}

/// An invite request from an org owner or admin.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewInvite {
    /// The org role granted: `admin` or `member`.
    pub role: OrgRole,
    /// Tenants to open, only with `member` (an org admin already
    /// administers every tenant).
    #[serde(default)]
    pub tenants: Vec<InviteTenant>,
    /// Days until it expires: 1 to [`MAX_INVITE_DAYS`], default
    /// [`DEFAULT_INVITE_DAYS`].
    #[serde(default)]
    pub expires_in_days: Option<u32>,
}

/// A pending invite as org owners and admins see it. Never the code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InviteView {
    /// Invite id.
    pub id: String,
    /// The org.
    pub org_id: String,
    /// The org role it grants.
    pub role: OrgRole,
    /// The tenants it opens.
    pub tenants: Vec<InviteTenant>,
    /// The user who made it.
    pub created_by: String,
    /// When it was made.
    pub created_at: DateTime<Utc>,
    /// When it stops working.
    pub expires_at: DateTime<Utc>,
}

/// A new invite and its code, which is shown only here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CreatedInvite {
    /// The one-time code.
    pub code: String,
    /// The invite.
    pub invite: InviteView,
}

/// What accepting an invite gave the caller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AcceptedInvite {
    /// The org joined, with the caller's role.
    pub org: OrgView,
    /// The org's tenants the caller can now open.
    pub tenants: Vec<TenantView>,
}

/// Checks a request; the days it lasts.
fn check_request(request: &NewInvite) -> Result<u32> {
    let invalid = |why: &str| Err(AccountError::InvalidRequest(why.into()));
    match request.role {
        OrgRole::Owner => {
            return invalid("an invite grants admin or member; promote an owner after they join")
        }
        OrgRole::Admin if !request.tenants.is_empty() => {
            return invalid(
                "an org admin administers every tenant; an admin invite takes no tenants",
            )
        }
        _ => {}
    }
    if request.tenants.len() > MAX_INVITE_TENANTS {
        return invalid("too many tenants in one invite");
    }
    let mut seen = HashSet::new();
    if !request.tenants.iter().all(|t| seen.insert(&t.tenant_id)) {
        return invalid("a tenant is listed twice");
    }
    let days = request.expires_in_days.unwrap_or(DEFAULT_INVITE_DAYS);
    if !(1..=MAX_INVITE_DAYS).contains(&days) {
        return Err(AccountError::InvalidRequest(format!(
            "expires_in_days must be 1-{MAX_INVITE_DAYS}"
        )));
    }
    Ok(days)
}

/// Revokes the pending invites `user_id` made in `org_id`, when they
/// leave the org or stop managing it. The caller holds the org row
/// exclusively.
pub(crate) async fn revoke_made_by(
    conn: &mut PgConnection,
    org_id: &str,
    user_id: &str,
    now: DateTime<Utc>,
) -> Result<u64> {
    Ok(sqlx::query(
        "UPDATE org_invite SET revoked_at = $3 WHERE org_id = $1 AND created_by = $2 \
         AND accepted_by IS NULL AND revoked_at IS NULL AND expires_at > $3",
    )
    .bind(org_id)
    .bind(user_id)
    .bind(now)
    .execute(conn)
    .await?
    .rows_affected())
}

/// The caller's org role, which must be owner or admin.
async fn require_manager(conn: &mut PgConnection, org_id: &str, user_id: &str) -> Result<()> {
    orgs::org_role(conn, org_id, user_id)
        .await?
        .filter(|r| r.manages())
        .map(|_| ())
        .ok_or(AccountError::Forbidden)
}

impl AccountService {
    /// Makes an invite to the org (org owner or admin) and returns its
    /// code, which is never shown again.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`]; [`AccountError::InvalidRequest`] for an
    /// owner role, tenants on an admin invite, a tenant not of the org, a
    /// repeated tenant, a lifetime out of range, or too many pending
    /// invites; the bearer errors.
    pub async fn create_invite(
        &self,
        access_token: &str,
        org_id: &str,
        request: NewInvite,
    ) -> Result<CreatedInvite> {
        let session = self.authenticate(access_token).await?;
        let days = check_request(&request)?;
        let now = self.now();
        let mut tx = self.pool().begin().await?;
        // Exclusive, so concurrent creates count pending invites one at a
        // time and the cap holds.
        orgs::lock_org(&mut tx, org_id, true).await?;
        require_manager(&mut tx, org_id, &session.user_id).await?;
        let wanted: Vec<String> = request
            .tenants
            .iter()
            .map(|t| t.tenant_id.clone())
            .collect();
        let found: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM tenant WHERE org_id = $1 AND id = ANY($2) AND status <> 'deleted'",
        )
        .bind(org_id)
        .bind(&wanted)
        .fetch_one(&mut *tx)
        .await?;
        if usize::try_from(found).ok() != Some(wanted.len()) {
            return Err(AccountError::InvalidRequest(
                "every tenant must be a tenant of the org".into(),
            ));
        }
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM org_invite WHERE org_id = $1 \
             AND accepted_by IS NULL AND revoked_at IS NULL AND expires_at > $2",
        )
        .bind(org_id)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        if pending >= MAX_PENDING_INVITES {
            return Err(AccountError::InvalidRequest(
                "too many pending invites; revoke some first".into(),
            ));
        }
        let id = ids::new_ulid();
        let code = ids::new_invite_code();
        let expires_at = now + TimeDelta::days(i64::from(days));
        sqlx::query(
            "INSERT INTO org_invite (id, org_id, code_hash, role, created_by, created_at, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(&id)
        .bind(org_id)
        .bind(ids::hash_secret(&code))
        .bind(request.role.as_str())
        .bind(&session.user_id)
        .bind(now)
        .bind(expires_at)
        .execute(&mut *tx)
        .await?;
        let roles: Vec<&str> = request
            .tenants
            .iter()
            .map(|t| orgs::tenant_role_str(t.role))
            .collect();
        sqlx::query(
            "INSERT INTO org_invite_tenant (invite_id, tenant_id, role) \
             SELECT $1, * FROM UNNEST($2::text[], $3::text[])",
        )
        .bind(&id)
        .bind(&wanted)
        .bind(&roles)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        tracing::info!(org = org_id, invite = %id, by = %session.user_id, "org invite made");
        Ok(CreatedInvite {
            code,
            invite: InviteView {
                id,
                org_id: org_id.to_owned(),
                role: request.role,
                tenants: request.tenants,
                created_by: session.user_id,
                created_at: now,
                expires_at,
            },
        })
    }

    /// The org's pending invites (org owner or admin), oldest first.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`]; the bearer errors.
    pub async fn list_invites(&self, access_token: &str, org_id: &str) -> Result<Vec<InviteView>> {
        let session = self.authenticate(access_token).await?;
        let now = self.now();
        let mut tx = self.pool().begin().await?;
        require_manager(&mut tx, org_id, &session.user_id).await?;
        let rows = sqlx::query(
            "SELECT id, role, created_by, created_at, expires_at FROM org_invite \
             WHERE org_id = $1 AND accepted_by IS NULL AND revoked_at IS NULL AND expires_at > $2 \
             ORDER BY created_at, id",
        )
        .bind(org_id)
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;
        let ids: Vec<String> = rows.iter().map(|r| r.get("id")).collect();
        let mut tenants: BTreeMap<String, Vec<InviteTenant>> = BTreeMap::new();
        for row in sqlx::query(
            "SELECT invite_id, tenant_id, role FROM org_invite_tenant \
             WHERE invite_id = ANY($1) ORDER BY invite_id, tenant_id",
        )
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await?
        {
            let role: String = row.get("role");
            tenants
                .entry(row.get("invite_id"))
                .or_default()
                .push(InviteTenant {
                    tenant_id: row.get("tenant_id"),
                    role: orgs::parse_tenant_role(&role)?,
                });
        }
        tx.commit().await?;
        rows.iter()
            .map(|r| {
                let id: String = r.get("id");
                let role: String = r.get("role");
                Ok(InviteView {
                    tenants: tenants.remove(&id).unwrap_or_default(),
                    id,
                    org_id: org_id.to_owned(),
                    role: OrgRole::parse(&role)?,
                    created_by: r.get("created_by"),
                    created_at: r.get("created_at"),
                    expires_at: r.get("expires_at"),
                })
            })
            .collect()
    }

    /// Revokes a pending invite (org owner or admin).
    ///
    /// # Errors
    /// [`AccountError::Forbidden`]; [`AccountError::NotFound`] when the
    /// org has no such pending invite; the bearer errors.
    pub async fn revoke_invite(
        &self,
        access_token: &str,
        org_id: &str,
        invite_id: &str,
    ) -> Result<()> {
        let session = self.authenticate(access_token).await?;
        let now = self.now();
        let mut tx = self.pool().begin().await?;
        orgs::lock_org(&mut tx, org_id, false).await?;
        require_manager(&mut tx, org_id, &session.user_id).await?;
        let revoked = sqlx::query(
            "UPDATE org_invite SET revoked_at = $3 WHERE id = $1 AND org_id = $2 \
             AND accepted_by IS NULL AND revoked_at IS NULL AND expires_at > $3",
        )
        .bind(invite_id)
        .bind(org_id)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if revoked == 0 {
            return Err(AccountError::NotFound);
        }
        tx.commit().await?;
        tracing::info!(org = org_id, invite = invite_id, by = %session.user_id, "org invite revoked");
        Ok(())
    }

    /// Accepts an invite: the caller joins its org with its role, and the
    /// tenants it lists that still exist with theirs.
    ///
    /// # Errors
    /// [`AccountError::InviteInvalid`] for a code that is unknown, used,
    /// expired or revoked, or whose org is gone (one answer for all);
    /// [`AccountError::AlreadyMember`] when the caller is in the org (the
    /// invite stays unused); the bearer errors.
    pub async fn accept_invite(&self, access_token: &str, code: &str) -> Result<AcceptedInvite> {
        let session = self.authenticate(access_token).await?;
        if !code.starts_with(ids::INVITE_CODE_PREFIX) {
            return Err(AccountError::InviteInvalid);
        }
        let code_hash = ids::hash_secret(code);
        let now = self.now();
        let mut tx = self.pool().begin().await?;
        // The user row before any org or tenant row, as a mint and a
        // disable take it: a disable either waits for this accept and then
        // bumps the new org's tenants too, or commits first and is seen
        // here.
        if store::user_disabled(&mut tx, &session.user_id, store::UserLock::Share).await?
            != Some(false)
        {
            return Err(AccountError::AccountDisabled);
        }
        let org_id: Option<String> =
            sqlx::query_scalar("SELECT org_id FROM org_invite WHERE code_hash = $1")
                .bind(&code_hash)
                .fetch_optional(&mut *tx)
                .await?;
        let org_id = org_id.ok_or(AccountError::InviteInvalid)?;
        // The org row, then its tenant rows, as every org membership
        // change takes them; then the invite row.
        orgs::lock_org(&mut tx, &org_id, true)
            .await
            .map_err(|e| match e {
                AccountError::Forbidden => AccountError::InviteInvalid,
                other => other,
            })?;
        orgs::lock_org_tenants(&mut tx, &org_id).await?;
        let invite = sqlx::query(
            "SELECT id, role, expires_at, accepted_by IS NULL AND revoked_at IS NULL AS open \
             FROM org_invite WHERE code_hash = $1 FOR UPDATE",
        )
        .bind(&code_hash)
        .fetch_one(&mut *tx)
        .await?;
        let expires_at: DateTime<Utc> = invite.get("expires_at");
        if !invite.get::<bool, _>("open") || expires_at <= now {
            return Err(AccountError::InviteInvalid);
        }
        if orgs::org_role(&mut tx, &org_id, &session.user_id)
            .await?
            .is_some()
        {
            return Err(AccountError::AlreadyMember);
        }
        let invite_id: String = invite.get("id");
        let role: String = invite.get("role");
        let role = OrgRole::parse(&role)?;
        sqlx::query(
            "INSERT INTO org_member (org_id, user_id, role, added_at) VALUES ($1, $2, $3, $4)",
        )
        .bind(&org_id)
        .bind(&session.user_id)
        .bind(role.as_str())
        .bind(now)
        .execute(&mut *tx)
        .await?;
        orgs::bump_org_tenants(&mut tx, &org_id).await?;
        // Rows carry the bumped generation, as `set_tenant_member` writes
        // them. An admin invite lists no tenants.
        sqlx::query(
            "INSERT INTO tenant_member (tenant_id, user_id, role, generation, added_at) \
             SELECT it.tenant_id, $2, it.role, t.member_generation, $3 \
             FROM org_invite_tenant it JOIN tenant t ON t.id = it.tenant_id \
             WHERE it.invite_id = $1 AND t.org_id = $4 AND t.status <> 'deleted'",
        )
        .bind(&invite_id)
        .bind(&session.user_id)
        .bind(now)
        .bind(&org_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE org_invite SET accepted_by = $2, accepted_at = $3 WHERE id = $1")
            .bind(&invite_id)
            .bind(&session.user_id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        let org = sqlx::query("SELECT name, created_at FROM org WHERE id = $1")
            .bind(&org_id)
            .fetch_one(&mut *tx)
            .await?;
        let tenants = self
            .user_tenants(&mut tx, &session.user_id, Some(&org_id))
            .await?;
        tx.commit().await?;
        tracing::info!(org = %org_id, invite = %invite_id, user = %session.user_id, "org invite accepted");
        Ok(AcceptedInvite {
            org: OrgView {
                id: org_id,
                name: org.get("name"),
                role,
                created_at: org.get("created_at"),
            },
            tenants,
        })
    }
}
