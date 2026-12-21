//! Provisioning a cloud tenant: the account API's one write to the tenant
//! database (`intentd-accounts`, A0 §2 "Tenant creation").
//!
//! [`provision_tenant`] adds the tenant's `tenant_placement` row
//! (`kind='cloud'`), then its `tenant_writer` row.
//!
//! **Why in that order.** A provision that stops after the placement row
//! heals itself: a dynamic server claims any active placement row with no
//! holder, and its claim (`lock_tenant_writer`) seeds the writer row with
//! the same statement. The other order could leave only a writer row, which
//! makes the router accept a tenant (`tenant_exists`) that no server ever
//! claims. Step 2 still matters: it makes the tenant reachable without
//! waiting for a claim, and it is the seed a deployment without dynamic
//! placement relies on. Since a server may claim the tenant between the two
//! steps, step 2 can run while the tenant is held; it then changes nothing.
//!
//! The rest of a tenant's seed rows (the primary principal,
//! `host_membership_state`, the `__chief__` workspace) come from
//! `intent_provision_tenant` when its holder first opens the store, and a
//! tenant with no `tenant_config` row reads the default settings.
//!
//! Each step is an `INSERT … ON CONFLICT DO NOTHING` of its own: the
//! placement row is cluster-scoped and the writer row lives on the
//! tenant's shard, so on Neki they cannot share a transaction. A provisioner
//! that died part-way runs it again, and a retry never changes a row that
//! exists (a suspended placement stays suspended). Step 2 can wait on a
//! claim's uncommitted seed of the same row; that wait ends with the
//! claim's transaction, which the claimer's writer limits bound.

use intent_core::Result;

use super::{add_tenant_placement, db, PgPool, PlacementKind, TenantId, WRITER_SEED_SQL};

/// The grants a provisioning database role needs, and all it needs (with
/// `USAGE` on the schema): `GRANT … TO <role>` each. Column grants, so
/// the role can set only the key (and the placement kind) on a new row;
/// every other column takes its default, which needs no privilege.
/// `ON CONFLICT (key)` needs `SELECT` on the key column.
///
/// The role also moves a placement's `status` when the account API
/// suspends a tenant ([`suspend_tenant_placement`](super::suspend_tenant_placement), and
/// [`set_tenant_placement_status`](super::set_tenant_placement_status) to
/// resume):
/// `UPDATE` of that column alone, `INSERT` of it (a tenant suspended before
/// it was seeded gets a suspended row), and `SELECT` of the columns the
/// statements read. The schema's status guard keeps a deleted placement deleted, so
/// the role can move a row only between active and suspended, or to
/// deleted. It cannot read or write the holder hint, the kind or anything
/// in a tenant's own tables. Accepted risk: the role can also mark any
/// placement deleted, which is final; no account API path writes that
/// today.
pub const PROVISIONER_GRANTS: &[&str] = &[
    "GRANT INSERT (tenant, kind, status), SELECT (tenant, status), UPDATE (status) \
     ON TABLE tenant_placement",
    "GRANT INSERT (tenant_id), SELECT (tenant_id) ON TABLE tenant_writer",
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
