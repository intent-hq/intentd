//! Provisioning a cloud tenant: the account API's one write to the tenant
//! database (`intentd-accounts`, A0 §2 "Tenant creation").
//!
//! [`provision_tenant`] adds the tenant's `tenant_placement` row
//! (`kind='cloud'`), then its `tenant_writer` row. Servers claim it from the
//! placement row; the router reaches it once the writer row exists
//! (`tenant_exists`), so it is reachable only when both are there. The rest
//! of a tenant's seed rows (the primary principal, `host_membership_state`,
//! the `__chief__` workspace) come from `intent_provision_tenant` when its
//! holder first opens the store, and a tenant with no `tenant_config` row
//! reads the default settings.
//!
//! Each step is an `INSERT … ON CONFLICT DO NOTHING` of its own: the
//! placement row is cluster-scoped and the writer row lives on the
//! tenant's shard, so on Neki they cannot share a transaction. A provisioner
//! that died part-way runs it again, and a retry never changes a row that
//! exists (a suspended placement stays suspended).

use intent_core::Result;

use super::{add_tenant_placement, db, PgPool, PlacementKind, TenantId, WRITER_SEED_SQL};

/// The grants a provisioning database role needs, and all it needs (with
/// `USAGE` on the schema): `GRANT … TO <role>` each. `ON CONFLICT (key)`
/// needs `SELECT` on the key column, and only that column.
pub const PROVISIONER_GRANTS: &[&str] = &[
    "GRANT INSERT, SELECT (tenant) ON TABLE tenant_placement",
    "GRANT INSERT, SELECT (tenant_id) ON TABLE tenant_writer",
];

/// Provisions `tenant`: its cloud placement row, then its writer row.
/// Idempotent.
///
/// # Errors
/// `Error::Internal` on database error.
pub async fn provision_tenant(pool: &PgPool, tenant: &TenantId) -> Result<()> {
    add_tenant_placement(pool, tenant, PlacementKind::Cloud).await?;
    sqlx::query(WRITER_SEED_SQL)
        .bind(tenant.as_str())
        .execute(pool)
        .await
        .map_err(db)?;
    Ok(())
}
