//! Orgs, tenants, tenant membership, and tenant access tokens.
//!
//! A user's role on a tenant ([`TenantRole`]) is `admin` when they are an
//! org `owner` or `admin` of the tenant's org, otherwise their
//! `tenant_member` role, otherwise none. Only org members can be tenant
//! members; leaving the org drops every tenant row of that org.
//!
//! Every change to who may open a tenant, or with which role, bumps the
//! tenant's `member_generation` (an org-level change bumps every tenant of
//! the org) and runs with the tenant row locked; a token mint reads the
//! role with the row share-locked, so it sees each change either wholly
//! before or wholly after it.

use chrono::{DateTime, Utc};
use intent_cloud_auth::{audience_for, AccessClaims, TenantRole};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Row as _};

use crate::error::{AccountError, Result};
use crate::revocations::{self, Scope};
use crate::service::{AccountService, Session};
use crate::{ids, store};

/// A user's role in an org.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OrgRole {
    /// Manages the org, its owners, and every tenant.
    Owner,
    /// Manages members and every tenant.
    Admin,
    /// Opens the tenants they are a member of.
    Member,
}

impl OrgRole {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Admin => "admin",
            Self::Member => "member",
        }
    }

    pub(crate) fn parse(text: &str) -> Result<Self> {
        match text {
            "owner" => Ok(Self::Owner),
            "admin" => Ok(Self::Admin),
            "member" => Ok(Self::Member),
            other => Err(AccountError::Internal(format!(
                "unknown org role {other:?}"
            ))),
        }
    }

    /// Owners and admins administer every tenant of the org.
    pub(crate) fn manages(self) -> bool {
        matches!(self, Self::Owner | Self::Admin)
    }
}

pub(crate) fn tenant_role_str(role: TenantRole) -> &'static str {
    match role {
        TenantRole::Admin => "admin",
        TenantRole::Member => "member",
    }
}

pub(crate) fn parse_tenant_role(text: &str) -> Result<TenantRole> {
    match text {
        "admin" => Ok(TenantRole::Admin),
        "member" => Ok(TenantRole::Member),
        other => Err(AccountError::Internal(format!(
            "unknown tenant role {other:?}"
        ))),
    }
}

/// An org as its member sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OrgView {
    /// Org id.
    pub id: String,
    /// Name.
    pub name: String,
    /// The caller's role.
    pub role: OrgRole,
    /// Created at.
    pub created_at: DateTime<Utc>,
}

/// An org member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OrgMemberView {
    /// User id.
    pub user_id: String,
    /// Display name.
    pub display_name: String,
    /// Avatar URL.
    pub avatar_url: Option<String>,
    /// Org role.
    pub role: OrgRole,
}

/// A tenant's lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TenantStatus {
    /// Created; its tenant store is not seeded yet. No tokens.
    Provisioning,
    /// Open.
    Active,
    /// Closed by an org owner or admin. No tokens.
    Suspended,
    /// Gone.
    Deleted,
}

impl TenantStatus {
    fn parse(text: &str) -> Result<Self> {
        match text {
            "provisioning" => Ok(Self::Provisioning),
            "active" => Ok(Self::Active),
            "suspended" => Ok(Self::Suspended),
            "deleted" => Ok(Self::Deleted),
            other => Err(AccountError::Internal(format!(
                "unknown tenant status {other:?}"
            ))),
        }
    }
}

/// A tenant as a user who can open it sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TenantView {
    /// Tenant id (its DNS label).
    pub id: String,
    /// Owning org.
    pub org_id: String,
    /// Name.
    pub name: String,
    /// Lifecycle state.
    pub status: TenantStatus,
    /// Where to connect: `<id>.<cloud domain>`.
    pub host: String,
    /// The caller's role.
    pub role: TenantRole,
}

/// A tenant member: a `tenant_member` row, or an org owner or admin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TenantMemberView {
    /// User id.
    pub user_id: String,
    /// Display name.
    pub display_name: String,
    /// Avatar URL.
    pub avatar_url: Option<String>,
    /// Effective role.
    pub role: TenantRole,
    /// Whether the role comes from the org (owner or admin) rather than a
    /// tenant membership.
    pub via_org: bool,
}

/// A minted tenant access token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TenantToken {
    /// The access token (audience `tenant:<id>`).
    pub access_token: String,
    /// When it expires.
    pub expires_at: DateTime<Utc>,
    /// The tenant, with the role the token carries.
    pub tenant: TenantView,
}

/// Longest org or tenant name, in characters.
const MAX_NAME_CHARS: usize = 100;

fn clean_name(name: &str) -> Result<String> {
    let name = name.trim();
    if name.is_empty()
        || name.chars().count() > MAX_NAME_CHARS
        || name.chars().any(char::is_control)
    {
        return Err(AccountError::InvalidRequest(format!(
            "name must be 1-{MAX_NAME_CHARS} characters, without control characters"
        )));
    }
    Ok(name.to_owned())
}

/// The caller's org role, share-locking their membership row so it cannot
/// change until the transaction ends.
pub(crate) async fn org_role(
    conn: &mut PgConnection,
    org_id: &str,
    user_id: &str,
) -> Result<Option<OrgRole>> {
    let role: Option<String> = sqlx::query_scalar(
        "SELECT m.role FROM org_member m JOIN org o ON o.id = m.org_id \
         WHERE m.org_id = $1 AND m.user_id = $2 AND o.status = 'active' FOR SHARE OF m",
    )
    .bind(org_id)
    .bind(user_id)
    .fetch_optional(conn)
    .await?;
    role.as_deref().map(OrgRole::parse).transpose()
}

// Lock order, in every transaction that takes more than one of these:
// the user's `account_user` row (a mint, an invite accept, a disable),
// then the org row, then tenant rows (by id), then `org_member` rows, then
// `tenant_member` rows. A path may skip a level but never go back up one;
// in any other order a membership change and a mint or tenant change can
// deadlock. `org_invite` rows are written only while the org row is held
// exclusively (revoking one holds it shared, which still excludes the
// others), so they never wait on another membership change.

/// Locks the org row (`FOR UPDATE` for a membership change, `FOR SHARE`
/// to add a tenant); `Forbidden` for an unknown or deleted org (callers
/// cannot tell them from orgs they are not in).
pub(crate) async fn lock_org(
    conn: &mut PgConnection,
    org_id: &str,
    for_update: bool,
) -> Result<()> {
    let lock = if for_update {
        "FOR UPDATE"
    } else {
        "FOR SHARE"
    };
    let found: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM org WHERE id = $1 AND status = 'active' {lock}"
    )))
    .bind(org_id)
    .fetch_optional(conn)
    .await?;
    found.map(|_| ()).ok_or(AccountError::Forbidden)
}

/// Locks every tenant row of `org_id`, before an org membership change
/// reads or writes any membership row.
pub(crate) async fn lock_org_tenants(conn: &mut PgConnection, org_id: &str) -> Result<()> {
    sqlx::query("SELECT id FROM tenant WHERE org_id = $1 ORDER BY id FOR UPDATE")
        .bind(org_id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Bumps the generation of every tenant of `org_id`.
pub(crate) async fn bump_org_tenants(conn: &mut PgConnection, org_id: &str) -> Result<()> {
    sqlx::query("UPDATE tenant SET member_generation = member_generation + 1 WHERE org_id = $1")
        .bind(org_id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Bumps the generation of every tenant of every org `user_id` belongs to
/// (a superset of the tenants they can open), locking the rows in id order.
/// The caller holds the user row already: a mint and an invite accept
/// share-lock it before any tenant row, so the user row comes first.
pub(crate) async fn bump_user_tenants(conn: &mut PgConnection, user_id: &str) -> Result<()> {
    sqlx::query(
        "WITH locked AS (SELECT t.id FROM tenant t \
         JOIN org_member m ON m.org_id = t.org_id AND m.user_id = $1 \
         ORDER BY t.id FOR UPDATE OF t) \
         UPDATE tenant SET member_generation = member_generation + 1 \
         WHERE id IN (SELECT id FROM locked)",
    )
    .bind(user_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// A tenant row and the caller's effective role on it.
struct TenantAccess {
    org_id: String,
    name: String,
    status: TenantStatus,
    generation: i64,
    org_role: Option<OrgRole>,
    role: Option<TenantRole>,
}

/// Reads `tenant_id` and `user_id`'s role on it, locking the tenant row
/// (`FOR UPDATE` for a change, `FOR SHARE` for a mint or read).
async fn tenant_access(
    conn: &mut PgConnection,
    tenant_id: &str,
    user_id: &str,
    for_update: bool,
) -> Result<Option<TenantAccess>> {
    let lock = if for_update {
        "FOR UPDATE"
    } else {
        "FOR SHARE"
    };
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT org_id, name, status, member_generation FROM tenant \
         WHERE id = $1 AND status <> 'deleted' {lock}"
    )))
    .bind(tenant_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let org_id: String = row.get("org_id");
    let org_role = org_role(conn, &org_id, user_id).await?;
    let member: Option<String> = if org_role.is_some() {
        sqlx::query_scalar("SELECT role FROM tenant_member WHERE tenant_id = $1 AND user_id = $2")
            .bind(tenant_id)
            .bind(user_id)
            .fetch_optional(&mut *conn)
            .await?
    } else {
        None
    };
    let role = match org_role {
        Some(r) if r.manages() => Some(TenantRole::Admin),
        Some(_) => member.as_deref().map(parse_tenant_role).transpose()?,
        None => None,
    };
    let status: String = row.get("status");
    Ok(Some(TenantAccess {
        org_id,
        name: row.get("name"),
        status: TenantStatus::parse(&status)?,
        generation: row.get("member_generation"),
        org_role,
        role,
    }))
}

impl AccountService {
    fn tenant_view(&self, id: &str, access: &TenantAccess, role: TenantRole) -> TenantView {
        TenantView {
            id: id.to_owned(),
            org_id: access.org_id.clone(),
            name: access.name.clone(),
            status: access.status,
            host: format!("{id}.{}", self.config().cloud_domain),
            role,
        }
    }

    /// Creates an org with the caller as its owner.
    ///
    /// # Errors
    /// [`AccountError::InvalidRequest`] for a bad name; the bearer errors.
    pub async fn create_org(&self, access_token: &str, name: &str) -> Result<OrgView> {
        let session = self.authenticate(access_token).await?;
        let name = clean_name(name)?;
        let now = self.now();
        let id = ids::new_ulid();
        let mut tx = self.pool().begin().await?;
        sqlx::query("INSERT INTO org (id, name, created_by, created_at) VALUES ($1, $2, $3, $4)")
            .bind(&id)
            .bind(&name)
            .bind(&session.user_id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO org_member (org_id, user_id, role, added_at) VALUES ($1, $2, 'owner', $3)",
        )
        .bind(&id)
        .bind(&session.user_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(OrgView {
            id,
            name,
            role: OrgRole::Owner,
            created_at: now,
        })
    }

    /// The caller's orgs.
    ///
    /// # Errors
    /// The bearer errors.
    pub async fn list_orgs(&self, access_token: &str) -> Result<Vec<OrgView>> {
        let session = self.authenticate(access_token).await?;
        let mut conn = self.pool().acquire().await?;
        sqlx::query(
            "SELECT o.id, o.name, o.created_at, m.role FROM org o \
             JOIN org_member m ON m.org_id = o.id \
             WHERE m.user_id = $1 AND o.status = 'active' ORDER BY o.created_at, o.id",
        )
        .bind(&session.user_id)
        .fetch_all(&mut *conn)
        .await?
        .iter()
        .map(|r| {
            let role: String = r.get("role");
            Ok(OrgView {
                id: r.get("id"),
                name: r.get("name"),
                role: OrgRole::parse(&role)?,
                created_at: r.get("created_at"),
            })
        })
        .collect()
    }

    /// The org's members, for any member.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`] for a non-member; the bearer errors.
    pub async fn org_members(
        &self,
        access_token: &str,
        org_id: &str,
    ) -> Result<Vec<OrgMemberView>> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool().begin().await?;
        org_role(&mut tx, org_id, &session.user_id)
            .await?
            .ok_or(AccountError::Forbidden)?;
        let members = sqlx::query(
            "SELECT m.user_id, m.role, u.display_name, u.avatar_url FROM org_member m \
             JOIN account_user u ON u.id = m.user_id WHERE m.org_id = $1 \
             ORDER BY m.added_at, m.user_id",
        )
        .bind(org_id)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(|r| {
            let role: String = r.get("role");
            Ok(OrgMemberView {
                user_id: r.get("user_id"),
                display_name: r.get("display_name"),
                avatar_url: r.get("avatar_url"),
                role: OrgRole::parse(&role)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
        tx.commit().await?;
        Ok(members)
    }

    /// Changes an existing member's org role. Owners and admins change
    /// roles; only an owner grants or takes the owner role; the last owner
    /// cannot step down. New members join through invites.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`], [`AccountError::NotFound`] (not a
    /// member), [`AccountError::LastOwner`]; the bearer errors.
    pub async fn set_org_role(
        &self,
        access_token: &str,
        org_id: &str,
        user_id: &str,
        role: OrgRole,
    ) -> Result<()> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool().begin().await?;
        lock_org(&mut tx, org_id, true).await?;
        lock_org_tenants(&mut tx, org_id).await?;
        let caller = org_role(&mut tx, org_id, &session.user_id)
            .await?
            .filter(|r| r.manages())
            .ok_or(AccountError::Forbidden)?;
        let current = org_role(&mut tx, org_id, user_id)
            .await?
            .ok_or(AccountError::NotFound)?;
        if current == role {
            return Ok(());
        }
        if (current == OrgRole::Owner || role == OrgRole::Owner) && caller != OrgRole::Owner {
            return Err(AccountError::Forbidden);
        }
        if current == OrgRole::Owner && owner_count(&mut tx, org_id).await? <= 1 {
            return Err(AccountError::LastOwner);
        }
        sqlx::query("UPDATE org_member SET role = $3 WHERE org_id = $1 AND user_id = $2")
            .bind(org_id)
            .bind(user_id)
            .bind(role.as_str())
            .execute(&mut *tx)
            .await?;
        bump_org_tenants(&mut tx, org_id).await?;
        if !role.manages() {
            crate::invites::revoke_made_by(&mut tx, org_id, user_id, self.now()).await?;
        }
        revocations::record_org_tenants(&mut tx, self.clock(), org_id, user_id, "org-role-changed")
            .await?;
        tx.commit().await?;
        self.outbox_written_now();
        Ok(())
    }

    /// Removes a member from the org (or the caller leaves), with their
    /// tenant memberships in it.
    ///
    /// # Errors
    /// As [`Self::set_org_role`].
    pub async fn remove_org_member(
        &self,
        access_token: &str,
        org_id: &str,
        user_id: &str,
    ) -> Result<()> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool().begin().await?;
        lock_org(&mut tx, org_id, true).await?;
        lock_org_tenants(&mut tx, org_id).await?;
        let caller = org_role(&mut tx, org_id, &session.user_id)
            .await?
            .ok_or(AccountError::Forbidden)?;
        let target = org_role(&mut tx, org_id, user_id)
            .await?
            .ok_or(AccountError::NotFound)?;
        let leaving = session.user_id == user_id;
        if !leaving && (!caller.manages() || (target == OrgRole::Owner && caller != OrgRole::Owner))
        {
            return Err(AccountError::Forbidden);
        }
        if target == OrgRole::Owner && owner_count(&mut tx, org_id).await? <= 1 {
            return Err(AccountError::LastOwner);
        }
        bump_org_tenants(&mut tx, org_id).await?;
        sqlx::query(
            "DELETE FROM tenant_member WHERE user_id = $2 \
             AND tenant_id IN (SELECT id FROM tenant WHERE org_id = $1)",
        )
        .bind(org_id)
        .bind(user_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM org_member WHERE org_id = $1 AND user_id = $2")
            .bind(org_id)
            .bind(user_id)
            .execute(&mut *tx)
            .await?;
        crate::invites::revoke_made_by(&mut tx, org_id, user_id, self.now()).await?;
        revocations::record_org_tenants(
            &mut tx,
            self.clock(),
            org_id,
            user_id,
            "org-member-removed",
        )
        .await?;
        tx.commit().await?;
        self.outbox_written_now();
        Ok(())
    }

    /// Creates a tenant in an org (org owner or admin). It starts in
    /// `provisioning`: no tokens until its tenant store is seeded and
    /// [`Self::mark_tenant_provisioned`] opens it.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`], [`AccountError::InvalidRequest`]; the
    /// bearer errors.
    pub async fn create_tenant(
        &self,
        access_token: &str,
        org_id: &str,
        name: &str,
    ) -> Result<TenantView> {
        let session = self.authenticate(access_token).await?;
        let name = clean_name(name)?;
        let now = self.now();
        let mut tx = self.pool().begin().await?;
        // The new row's org reference share-locks the org row: take it
        // first, before the caller's membership row (see the lock order).
        lock_org(&mut tx, org_id, false).await?;
        org_role(&mut tx, org_id, &session.user_id)
            .await?
            .filter(|r| r.manages())
            .ok_or(AccountError::Forbidden)?;
        let id = ids::new_tenant_id();
        sqlx::query(
            "INSERT INTO tenant (id, org_id, name, status, created_at) \
             VALUES ($1, $2, $3, 'provisioning', $4)",
        )
        .bind(&id)
        .bind(org_id)
        .bind(&name)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.tenant_created_now();
        Ok(TenantView {
            host: format!("{id}.{}", self.config().cloud_domain),
            id,
            org_id: org_id.to_owned(),
            name,
            status: TenantStatus::Provisioning,
            role: TenantRole::Admin,
        })
    }

    /// The tenants the caller can open, with their role.
    ///
    /// # Errors
    /// The bearer errors.
    pub async fn list_tenants(&self, access_token: &str) -> Result<Vec<TenantView>> {
        let session = self.authenticate(access_token).await?;
        let mut conn = self.pool().acquire().await?;
        self.user_tenants(&mut conn, &session.user_id, None).await
    }

    /// The tenants `user_id` can open, of `org_id` only when given.
    pub(crate) async fn user_tenants(
        &self,
        conn: &mut PgConnection,
        user_id: &str,
        org_id: Option<&str>,
    ) -> Result<Vec<TenantView>> {
        sqlx::query(
            "SELECT t.id, t.org_id, t.name, t.status, \
             CASE WHEN m.role IN ('owner', 'admin') THEN 'admin' ELSE tm.role END AS role \
             FROM tenant t JOIN org o ON o.id = t.org_id AND o.status = 'active' \
             JOIN org_member m ON m.org_id = t.org_id AND m.user_id = $1 \
             LEFT JOIN tenant_member tm ON tm.tenant_id = t.id AND tm.user_id = $1 \
             WHERE t.status <> 'deleted' AND (m.role IN ('owner', 'admin') OR tm.role IS NOT NULL) \
             AND ($2::text IS NULL OR t.org_id = $2) \
             ORDER BY t.created_at, t.id",
        )
        .bind(user_id)
        .bind(org_id)
        .fetch_all(conn)
        .await?
        .iter()
        .map(|r| {
            let id: String = r.get("id");
            let status: String = r.get("status");
            let role: String = r.get("role");
            Ok(TenantView {
                host: format!("{id}.{}", self.config().cloud_domain),
                id,
                org_id: r.get("org_id"),
                name: r.get("name"),
                status: TenantStatus::parse(&status)?,
                role: parse_tenant_role(&role)?,
            })
        })
        .collect()
    }

    /// Renames a tenant (tenant admin).
    ///
    /// # Errors
    /// [`AccountError::Forbidden`], [`AccountError::InvalidRequest`]; the
    /// bearer errors.
    pub async fn rename_tenant(
        &self,
        access_token: &str,
        tenant_id: &str,
        name: &str,
    ) -> Result<TenantView> {
        let session = self.authenticate(access_token).await?;
        let name = clean_name(name)?;
        let mut tx = self.pool().begin().await?;
        let mut access = tenant_access(&mut tx, tenant_id, &session.user_id, true)
            .await?
            .filter(|a| a.role == Some(TenantRole::Admin))
            .ok_or(AccountError::Forbidden)?;
        sqlx::query("UPDATE tenant SET name = $2 WHERE id = $1")
            .bind(tenant_id)
            .bind(&name)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        access.name = name;
        Ok(self.tenant_view(tenant_id, &access, TenantRole::Admin))
    }

    /// Suspends a tenant (org owner or admin): no new tokens, every open
    /// connection revoked, and its placement marked for the provisioner,
    /// which moves it to `suspended` so servers stop serving it.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`]; the bearer errors.
    pub async fn suspend_tenant(&self, access_token: &str, tenant_id: &str) -> Result<()> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool().begin().await?;
        tenant_access(&mut tx, tenant_id, &session.user_id, true)
            .await?
            .filter(|a| a.org_role.is_some_and(OrgRole::manages))
            .ok_or(AccountError::Forbidden)?;
        sqlx::query(
            "UPDATE tenant SET status = 'suspended', member_generation = member_generation + 1, \
             placement_pending = true WHERE id = $1",
        )
        .bind(tenant_id)
        .execute(&mut *tx)
        .await?;
        let scope = Scope {
            tenant: Some(tenant_id),
            ..Scope::default()
        };
        revocations::record(&mut tx, self.clock(), scope, "tenant-suspended").await?;
        tx.commit().await?;
        self.outbox_written_now();
        // The provisioner moves its placement row to `suspended`, so its
        // holder closes and unmounts it.
        self.tenant_created_now();
        Ok(())
    }

    /// Resumes a suspended tenant (org owner or admin, as suspending): its
    /// members can mint tokens again, and its placement is marked for the
    /// provisioner, which moves it back to `active` and nudges the servers.
    /// A tenant suspended before it was ever seeded goes back to
    /// `provisioning` instead, so the provisioner seeds it before anyone
    /// gets a token. An `active` or `provisioning` tenant is left as it is.
    /// Tokens the suspension revoked stay revoked.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`]; [`AccountError::TenantDeleted`] for a
    /// deleted tenant, to its org's owners and admins only; the bearer
    /// errors.
    pub async fn resume_tenant(&self, access_token: &str, tenant_id: &str) -> Result<()> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool().begin().await?;
        // As `tenant_access` (the tenant row, then the caller's org role),
        // but a deleted tenant too, so its managers learn why it is refused.
        let row: Option<(String, String, bool)> = sqlx::query_as(
            "SELECT org_id, status, provisioned_at IS NOT NULL FROM tenant \
             WHERE id = $1 FOR UPDATE",
        )
        .bind(tenant_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((org_id, status, seeded)) = row else {
            return Err(AccountError::Forbidden);
        };
        if !org_role(&mut tx, &org_id, &session.user_id)
            .await?
            .is_some_and(OrgRole::manages)
        {
            return Err(AccountError::Forbidden);
        }
        match TenantStatus::parse(&status)? {
            TenantStatus::Deleted => return Err(AccountError::TenantDeleted),
            TenantStatus::Active | TenantStatus::Provisioning => return Ok(()),
            TenantStatus::Suspended => {}
        }
        let next = if seeded { "active" } else { "provisioning" };
        sqlx::query(
            "UPDATE tenant SET status = $2, member_generation = member_generation + 1, \
             placement_pending = true WHERE id = $1",
        )
        .bind(tenant_id)
        .bind(next)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        // The provisioner moves its placement row back to `active` (and
        // seeds it first when it never was), so a server claims it.
        self.tenant_created_now();
        Ok(())
    }

    /// Who can open the tenant, for any of them.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`]; the bearer errors.
    pub async fn tenant_members(
        &self,
        access_token: &str,
        tenant_id: &str,
    ) -> Result<Vec<TenantMemberView>> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool().begin().await?;
        tenant_access(&mut tx, tenant_id, &session.user_id, false)
            .await?
            .filter(|a| a.role.is_some())
            .ok_or(AccountError::Forbidden)?;
        let members = list_tenant_members(&mut tx, tenant_id).await?;
        tx.commit().await?;
        Ok(members)
    }

    /// Adds an org member to the tenant or changes their role (tenant
    /// admin).
    ///
    /// # Errors
    /// [`AccountError::Forbidden`]; [`AccountError::NotFound`] when the user
    /// is not in the tenant's org; the bearer errors.
    pub async fn set_tenant_member(
        &self,
        access_token: &str,
        tenant_id: &str,
        user_id: &str,
        role: TenantRole,
    ) -> Result<()> {
        let session = self.authenticate(access_token).await?;
        let now = self.now();
        let mut tx = self.pool().begin().await?;
        let access = tenant_access(&mut tx, tenant_id, &session.user_id, true)
            .await?
            .filter(|a| a.role == Some(TenantRole::Admin))
            .ok_or(AccountError::Forbidden)?;
        org_role(&mut tx, &access.org_id, user_id)
            .await?
            .ok_or(AccountError::NotFound)?;
        let generation = access.generation + 1;
        // `inserted` is false for a role change of an existing member
        // (`xmax` is set on an updated row); no row comes back when the role
        // was already this one.
        let written: Option<bool> = sqlx::query_scalar(
            "INSERT INTO tenant_member (tenant_id, user_id, role, generation, added_at) \
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (tenant_id, user_id) DO UPDATE \
             SET role = EXCLUDED.role, generation = EXCLUDED.generation \
             WHERE tenant_member.role <> EXCLUDED.role \
             RETURNING (xmax = 0) AS inserted",
        )
        .bind(tenant_id)
        .bind(user_id)
        .bind(tenant_role_str(role))
        .bind(generation)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(inserted) = written else {
            return Ok(());
        };
        sqlx::query("UPDATE tenant SET member_generation = $2 WHERE id = $1")
            .bind(tenant_id)
            .bind(generation)
            .execute(&mut *tx)
            .await?;
        if !inserted {
            let scope = Scope {
                user: Some(user_id),
                tenant: Some(tenant_id),
                sid: None,
            };
            revocations::record(&mut tx, self.clock(), scope, "tenant-role-changed").await?;
        }
        tx.commit().await?;
        self.outbox_written_now();
        Ok(())
    }

    /// Removes a tenant membership (tenant admin, or the member leaving).
    /// An org owner's or admin's access comes from the org, not this row.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`], [`AccountError::NotFound`]; the bearer
    /// errors.
    pub async fn remove_tenant_member(
        &self,
        access_token: &str,
        tenant_id: &str,
        user_id: &str,
    ) -> Result<()> {
        let session = self.authenticate(access_token).await?;
        let mut tx = self.pool().begin().await?;
        let access = tenant_access(&mut tx, tenant_id, &session.user_id, true)
            .await?
            .filter(|a| a.role.is_some())
            .ok_or(AccountError::Forbidden)?;
        if session.user_id != user_id && access.role != Some(TenantRole::Admin) {
            return Err(AccountError::Forbidden);
        }
        let removed =
            sqlx::query("DELETE FROM tenant_member WHERE tenant_id = $1 AND user_id = $2")
                .bind(tenant_id)
                .bind(user_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
        if removed == 0 {
            return Err(AccountError::NotFound);
        }
        sqlx::query("UPDATE tenant SET member_generation = member_generation + 1 WHERE id = $1")
            .bind(tenant_id)
            .execute(&mut *tx)
            .await?;
        let scope = Scope {
            user: Some(user_id),
            tenant: Some(tenant_id),
            sid: None,
        };
        revocations::record(&mut tx, self.clock(), scope, "tenant-member-removed").await?;
        tx.commit().await?;
        self.outbox_written_now();
        Ok(())
    }

    /// Mints an access token for the tenant, carrying the caller's current
    /// role. Only for an `active` tenant the caller can open.
    ///
    /// # Errors
    /// [`AccountError::Forbidden`] for a non-member (or unknown tenant),
    /// [`AccountError::TenantUnavailable`] for a tenant not open; the bearer
    /// errors.
    pub async fn mint_tenant_token(
        &self,
        access_token: &str,
        tenant_id: &str,
    ) -> Result<TenantToken> {
        let session = self.authenticate(access_token).await?;
        self.mint_for(&session, tenant_id).await
    }

    async fn mint_for(&self, session: &Session, tenant_id: &str) -> Result<TenantToken> {
        let now = self.now();
        let mut tx = self.pool().begin().await?;
        // A disable waits for this transaction, then revokes what it minted.
        if store::user_disabled(&mut tx, &session.user_id, store::UserLock::Share).await?
            != Some(false)
        {
            return Err(AccountError::AccountDisabled);
        }
        let access = tenant_access(&mut tx, tenant_id, &session.user_id, false)
            .await?
            .ok_or(AccountError::Forbidden)?;
        let role = access.role.ok_or(AccountError::Forbidden)?;
        if access.status != TenantStatus::Active {
            return Err(AccountError::TenantUnavailable);
        }
        let user = store::load_user(&mut tx, &session.user_id).await?;
        let expires_at = now + self.config().access_token_ttl;
        let token = self
            .signing_keys()
            .signer(&mut tx)
            .await?
            .sign(&AccessClaims {
                iss: self.config().issuer.clone(),
                aud: audience_for(tenant_id),
                sub: session.user_id.clone(),
                tid: tenant_id.to_owned(),
                role,
                sid: session.family_id.clone(),
                generation: access.generation,
                iat: now.timestamp(),
                nbf: now.timestamp(),
                exp: expires_at.timestamp(),
                jti: ids::new_ulid(),
                name: Some(user.display_name).filter(|n| !n.is_empty()),
                avatar: user.avatar_url,
            })
            .map_err(|e| AccountError::Internal(format!("sign an access token: {e}")))?;
        tx.commit().await?;
        tracing::info!(tenant = tenant_id, user = %session.user_id, "tenant token minted");
        Ok(TenantToken {
            access_token: token,
            expires_at,
            tenant: self.tenant_view(tenant_id, &access, role),
        })
    }
}

async fn owner_count(conn: &mut PgConnection, org_id: &str) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM org_member WHERE org_id = $1 AND role = 'owner'")
            .bind(org_id)
            .fetch_one(conn)
            .await?,
    )
}

async fn list_tenant_members(
    conn: &mut PgConnection,
    tenant_id: &str,
) -> Result<Vec<TenantMemberView>> {
    sqlx::query(
        "SELECT m.user_id, u.display_name, u.avatar_url, \
         m.role IN ('owner', 'admin') AS via_org, \
         CASE WHEN m.role IN ('owner', 'admin') THEN 'admin' ELSE tm.role END AS role \
         FROM tenant t JOIN org_member m ON m.org_id = t.org_id \
         JOIN account_user u ON u.id = m.user_id \
         LEFT JOIN tenant_member tm ON tm.tenant_id = t.id AND tm.user_id = m.user_id \
         WHERE t.id = $1 AND (m.role IN ('owner', 'admin') OR tm.role IS NOT NULL) \
         ORDER BY m.added_at, m.user_id",
    )
    .bind(tenant_id)
    .fetch_all(conn)
    .await?
    .iter()
    .map(|r| {
        let role: String = r.get("role");
        Ok(TenantMemberView {
            user_id: r.get("user_id"),
            display_name: r.get("display_name"),
            avatar_url: r.get("avatar_url"),
            role: parse_tenant_role(&role)?,
            via_org: r.get("via_org"),
        })
    })
    .collect()
}

/// A tenant as the internal members endpoint shows it to a server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InternalTenant {
    /// Tenant id.
    pub id: String,
    /// Lifecycle state; a server serves only an `active` tenant.
    pub status: TenantStatus,
    /// The tenant's `member_generation`: a server applies a member list
    /// only when it is newer than the one it holds.
    pub generation: i64,
}

/// One user who can open a tenant now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InternalMember {
    /// User id.
    pub user: String,
    /// Effective role (`admin` for org owners and admins).
    pub role: TenantRole,
}

/// The internal members answer: the tenant and who can open it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InternalTenantMembers {
    /// The tenant.
    pub tenant: InternalTenant,
    /// Its members, by user id; disabled accounts are left out.
    pub members: Vec<InternalMember>,
}

impl AccountService {
    /// The tenant's members for a server's reconcile (the internal
    /// listener); `None` for an unknown tenant. The tenant row is
    /// share-locked first, and every change to who can open it (disabling
    /// an account included) locks that row to bump the generation, so the
    /// list matches the generation it is returned with. No caller check: the internal listener authenticates
    /// the peer.
    ///
    /// # Errors
    /// Database errors.
    pub async fn internal_tenant_members(
        &self,
        tenant_id: &str,
    ) -> Result<Option<InternalTenantMembers>> {
        let mut tx = self.pool().begin().await?;
        // Share-locked, as a mint reads it: a membership change commits
        // wholly before or after this read, with its generation.
        let Some(row) =
            sqlx::query("SELECT status, member_generation FROM tenant WHERE id = $1 FOR SHARE")
                .bind(tenant_id)
                .fetch_optional(&mut *tx)
                .await?
        else {
            return Ok(None);
        };
        let status: String = row.get("status");
        let members = sqlx::query(
            "SELECT m.user_id, \
             CASE WHEN m.role IN ('owner', 'admin') THEN 'admin' ELSE tm.role END AS role \
             FROM tenant t JOIN org_member m ON m.org_id = t.org_id \
             JOIN account_user u ON u.id = m.user_id \
             LEFT JOIN tenant_member tm ON tm.tenant_id = t.id AND tm.user_id = m.user_id \
             WHERE t.id = $1 AND u.status <> 'disabled' \
             AND (m.role IN ('owner', 'admin') OR tm.role IS NOT NULL) \
             ORDER BY m.user_id",
        )
        .bind(tenant_id)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(|r| {
            let role: String = r.get("role");
            Ok(InternalMember {
                user: r.get("user_id"),
                role: parse_tenant_role(&role)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
        tx.commit().await?;
        Ok(Some(InternalTenantMembers {
            tenant: InternalTenant {
                id: tenant_id.to_owned(),
                status: TenantStatus::parse(&status)?,
                generation: row.get("member_generation"),
            },
            members,
        }))
    }
}
