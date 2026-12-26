//! Cluster-scoped `tenant_placement` table (Postgres only): the tenants
//! `intentd-server` processes place at runtime
//! (`INTENTD_SERVER_PLACEMENT=dynamic`), with each server's capacity and
//! load in its `server_process` row
//! ([`set_server_process_placement`](super::set_server_process_placement)).
//!
//! Like `server_process`, the table has no `tenant_id` column (its key is
//! `tenant`), so on `PlanetScale` Neki it lives on the default shard group and
//! a server lists every tenant in one single-shard read. Every statement
//! here touches this table alone, never a tenant table.
//!
//! The tenant lease stays the only authority on who serves a tenant:
//! `holder_hint` is a hint the holder writes after its claim and refreshes
//! while it serves, so other servers can tell an orphaned tenant from a
//! served one without reading every tenant's shard.

use std::time::Duration;

use intent_core::{Error, Result};

use super::{db, PgPool, TenantId};

/// What kind of tenant a row places, read at mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementKind {
    /// A cloud tenant: accounts, sign-in and cloud hardening apply.
    Cloud,
    /// A self-hosted tenant placed dynamically.
    Static,
}

impl PlacementKind {
    /// The `kind` column's value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cloud => "cloud",
            Self::Static => "static",
        }
    }

    /// The kind the tenant is served as. Exhaustive, so a new placement
    /// kind must decide whether cloud hardening applies (monorepo cloud
    /// accounts design §6.8).
    #[must_use]
    pub fn tenant_kind(self) -> intent_core::TenantKind {
        match self {
            Self::Cloud => intent_core::TenantKind::Cloud,
            Self::Static => intent_core::TenantKind::SelfHosted,
        }
    }

    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "cloud" => Ok(Self::Cloud),
            "static" => Ok(Self::Static),
            other => Err(Error::Internal(format!(
                "postgres: unknown tenant_placement kind {other:?}"
            ))),
        }
    }
}

/// Whether a placed tenant should be served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementStatus {
    /// Served: some server claims it.
    Active,
    /// Not served: its holder closes and unmounts it.
    Suspended,
    /// Not served, for good.
    Deleted,
}

impl PlacementStatus {
    /// The `status` column's value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Suspended => "suspended",
            Self::Deleted => "deleted",
        }
    }

    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "active" => Ok(Self::Active),
            "suspended" => Ok(Self::Suspended),
            "deleted" => Ok(Self::Deleted),
            other => Err(Error::Internal(format!(
                "postgres: unknown tenant_placement status {other:?}"
            ))),
        }
    }
}

/// One `tenant_placement` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantPlacement {
    pub tenant: String,
    pub kind: PlacementKind,
    pub status: PlacementStatus,
    /// The server that last said it holds the tenant.
    pub holder_hint: Option<String>,
    /// How long ago, on the database clock, the hint was written.
    pub hint_age: Option<Duration>,
}

const ADD_SQL: &str = "INSERT INTO tenant_placement (tenant, kind) VALUES ($1, $2) \
    ON CONFLICT (tenant) DO NOTHING";

// A deleted row is final (the schema's status guard refuses reopening it),
// so the update leaves it out instead of failing.
const SET_STATUS_SQL: &str = "UPDATE tenant_placement SET status = $2 \
    WHERE tenant = $1 AND status <> 'deleted'";

const LIST_SQL: &str = "SELECT tenant, kind, status, holder_hint, \
        (extract(epoch FROM clock_timestamp() - hint_at) * 1000)::bigint \
    FROM tenant_placement ORDER BY tenant";

const ONE_SQL: &str = "SELECT tenant, kind, status, holder_hint, \
        (extract(epoch FROM clock_timestamp() - hint_at) * 1000)::bigint \
    FROM tenant_placement WHERE tenant = $1";

const RECORD_HINTS_SQL: &str = "UPDATE tenant_placement \
    SET holder_hint = $1, hint_at = clock_timestamp() WHERE tenant = ANY($2)";

const CLEAR_HINT_SQL: &str = "UPDATE tenant_placement \
    SET holder_hint = NULL, hint_at = NULL WHERE tenant = $2 AND holder_hint = $1";

type Row = (String, String, String, Option<String>, Option<i64>);

fn from_row((tenant, kind, status, holder_hint, hint_ms): Row) -> Result<TenantPlacement> {
    Ok(TenantPlacement {
        tenant,
        kind: PlacementKind::parse(&kind)?,
        status: PlacementStatus::parse(&status)?,
        hint_age: holder_hint
            .as_ref()
            .and(hint_ms)
            .map(|ms| Duration::from_millis(u64::try_from(ms).unwrap_or(0))),
        holder_hint,
    })
}

/// Add `tenant` as an active, unplaced row of `kind`. Returns `false` when
/// the row exists (a retried provision keeps it as it is).
///
/// # Errors
/// `Error::Internal` on database error.
pub async fn add_tenant_placement(
    pool: &PgPool,
    tenant: &TenantId,
    kind: PlacementKind,
) -> Result<bool> {
    let added = sqlx::query(ADD_SQL)
        .bind(tenant.as_str())
        .bind(kind.as_str())
        .execute(pool)
        .await
        .map_err(db)?
        .rows_affected();
    Ok(added > 0)
}

/// Move `tenant`'s row to `status`: between active and suspended, or to
/// deleted. Returns `false` when it has no row or the row is deleted
/// (deleted is final). The account API's provisioner role may call it
/// ([`PROVISIONER_GRANTS`](super::PROVISIONER_GRANTS)).
///
/// # Errors
/// `Error::Internal` on database error.
pub async fn set_tenant_placement_status(
    pool: &PgPool,
    tenant: &TenantId,
    status: PlacementStatus,
) -> Result<bool> {
    let moved = sqlx::query(SET_STATUS_SQL)
        .bind(tenant.as_str())
        .bind(status.as_str())
        .execute(pool)
        .await
        .map_err(db)?
        .rows_affected();
    Ok(moved > 0)
}

// Adds the row suspended, or suspends it (a deleted row stays deleted).
const SUSPEND_SQL: &str = "INSERT INTO tenant_placement (tenant, kind, status) \
    VALUES ($1, 'cloud', 'suspended') ON CONFLICT (tenant) DO UPDATE \
    SET status = 'suspended' WHERE tenant_placement.status <> 'deleted'";

/// Suspends cloud tenant `tenant`'s placement in one statement, adding it as
/// a suspended row when it has none, so a provision that lands later (a seed
/// that timed out in the account API but still committed) keeps it
/// suspended instead of adding an active row a server would claim. A
/// deleted row stays deleted. Idempotent.
///
/// # Errors
/// `Error::Internal` on database error.
pub async fn suspend_tenant_placement(pool: &PgPool, tenant: &TenantId) -> Result<()> {
    sqlx::query(SUSPEND_SQL)
        .bind(tenant.as_str())
        .execute(pool)
        .await
        .map_err(db)?;
    Ok(())
}

/// Every row, ordered by tenant.
///
/// # Errors
/// `Error::Internal` on database error or an unknown kind or status.
pub async fn tenant_placements(pool: &PgPool) -> Result<Vec<TenantPlacement>> {
    let rows: Vec<Row> = sqlx::query_as(LIST_SQL).fetch_all(pool).await.map_err(db)?;
    rows.into_iter().map(from_row).collect()
}

/// `tenant`'s row, if it has one (its kind decides how it mounts).
///
/// # Errors
/// As [`tenant_placements`].
pub async fn tenant_placement(pool: &PgPool, tenant: &TenantId) -> Result<Option<TenantPlacement>> {
    let row: Option<Row> = sqlx::query_as(ONE_SQL)
        .bind(tenant.as_str())
        .fetch_optional(pool)
        .await
        .map_err(db)?;
    row.map(from_row).transpose()
}

/// `tenant`'s placement kind only, using the narrow `(tenant, kind)` column
/// projection granted to `REPOSITORY_SERVICE_GRANTS`.
///
/// # Errors
/// `Error::Internal` on database or parse error.
pub async fn tenant_placement_kind(
    pool: &PgPool,
    tenant: &TenantId,
) -> Result<Option<PlacementKind>> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT kind FROM tenant_placement WHERE tenant = $1")
            .bind(tenant.as_str())
            .fetch_optional(pool)
            .await
            .map_err(db)?;
    row.map(|(kind,)| PlacementKind::parse(&kind)).transpose()
}

/// Name `instance` the holder of each of `tenants`, as of now on the
/// database clock. Returns how many rows it updated.
///
/// # Errors
/// `Error::Internal` on database error.
pub async fn record_holder_hints(pool: &PgPool, instance: &str, tenants: &[String]) -> Result<u64> {
    if tenants.is_empty() {
        return Ok(0);
    }
    Ok(sqlx::query(RECORD_HINTS_SQL)
        .bind(instance)
        .bind(tenants)
        .execute(pool)
        .await
        .map_err(db)?
        .rows_affected())
}

/// Clear `tenant`'s hint while it still names `instance` (after a hand-off
/// released the lease). Returns `false` when it named someone else.
///
/// # Errors
/// `Error::Internal` on database error.
pub async fn clear_holder_hint(pool: &PgPool, instance: &str, tenant: &TenantId) -> Result<bool> {
    let cleared = sqlx::query(CLEAR_HINT_SQL)
        .bind(instance)
        .bind(tenant.as_str())
        .execute(pool)
        .await
        .map_err(db)?
        .rows_affected();
    Ok(cleared > 0)
}

#[cfg(test)]
mod kind_tests {
    use super::PlacementKind;
    use intent_core::TenantKind;

    /// Only a `cloud` row is served as a cloud tenant.
    #[test]
    fn a_placement_kind_maps_to_its_tenant_kind() {
        assert_eq!(PlacementKind::Cloud.tenant_kind(), TenantKind::Cloud);
        assert_eq!(PlacementKind::Static.tenant_kind(), TenantKind::SelfHosted);
    }
}
