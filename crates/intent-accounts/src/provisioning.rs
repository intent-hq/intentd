//! Tenant provisioning (A0 §2 "Tenant creation").
//!
//! A new tenant starts in `provisioning`: it has no tenant-database rows
//! and gets no tokens. The provisioner ([`run_provisioner`]) picks it up,
//! seeds it through a [`TenantProvisioner`] (in production
//! [`StoreProvisioner`], which runs `intent_store::postgres::provision_tenant`:
//! the tenant's placement row, then its writer row), then in one
//! account-database transaction marks it `active` and queues one
//! [`TENANT_PROVISIONED_SUBJECT`] nudge on the outbox, which wakes the
//! servers' placement loops.
//!
//! Provisioning is idempotent end to end. A seed that fails leaves the
//! tenant `provisioning` for the next pass; a seed that succeeded before a
//! crash runs again harmlessly; and of two provisioners that finish the same
//! tenant, only the one that moves it out of `provisioning` queues the nudge.

use std::sync::Arc;
use std::time::Duration;

use sqlx::Row as _;

use crate::error::Result;
use crate::provider::BoxFuture;
use crate::AccountService;

/// The NATS subject a provisioned tenant is announced on (`{"tenant": id}`);
/// the servers' placement loops wake on it (`intentd-server`'s
/// `TENANT_PROVISIONED_SUBJECT`).
pub const TENANT_PROVISIONED_SUBJECT: &str = "intent.tenant.provisioned";

/// Tenants one pass seeds at most.
const BATCH: i64 = 50;
/// How often the provisioner looks without being woken (a tenant created
/// through another replica, or one that failed).
const IDLE_POLL: Duration = Duration::from_secs(60);
/// The longest wait after a failed pass.
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// Seeds a tenant in the tenant database. Must be idempotent.
pub trait TenantProvisioner: Send + Sync {
    /// Seeds `tenant_id`; an error leaves it for the next pass.
    fn provision<'a>(
        &'a self,
        tenant_id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<(), String>>;
}

/// Provisions through `intent_store::postgres::provision_tenant` on the
/// tenant database. Its role needs only `PROVISIONER_GRANTS`.
#[derive(Debug, Clone)]
pub struct StoreProvisioner {
    pool: sqlx::PgPool,
}

impl StoreProvisioner {
    /// A provisioner over the tenant database `pool`.
    #[must_use]
    pub fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }
}

impl TenantProvisioner for StoreProvisioner {
    fn provision<'a>(
        &'a self,
        tenant_id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<(), String>> {
        Box::pin(async move {
            let tenant =
                intent_store::postgres::TenantId::new(tenant_id).map_err(|e| e.to_string())?;
            intent_store::postgres::provision_tenant(&self.pool, &tenant)
                .await
                .map_err(|e| e.to_string())
        })
    }
}

/// What one [`AccountService::provision_pending`] pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProvisionPass {
    /// Tenants this pass moved to `active`.
    pub provisioned: usize,
    /// Tenants whose seed failed (still `provisioning`).
    pub failed: usize,
}

impl AccountService {
    /// Seeds up to 50 `provisioning` tenants, oldest first, and activates
    /// each that seeded.
    ///
    /// # Errors
    /// Account-database errors. A failed seed is counted, not returned.
    pub async fn provision_pending(
        &self,
        provisioner: &dyn TenantProvisioner,
    ) -> Result<ProvisionPass> {
        let pending: Vec<String> = sqlx::query(
            "SELECT id FROM tenant WHERE status = 'provisioning' ORDER BY created_at, id LIMIT $1",
        )
        .bind(BATCH)
        .fetch_all(self.pool())
        .await?
        .iter()
        .map(|r| r.get("id"))
        .collect();
        let mut pass = ProvisionPass::default();
        for tenant in pending {
            if let Err(error) = provisioner.provision(&tenant).await {
                tracing::warn!(tenant, %error, "tenant provisioning failed; retrying later");
                pass.failed += 1;
                continue;
            }
            if self.mark_tenant_provisioned(&tenant).await? {
                tracing::info!(tenant, "tenant provisioned");
                pass.provisioned += 1;
            }
        }
        Ok(pass)
    }

    /// Moves a seeded tenant from `provisioning` to `active` and queues its
    /// [`TENANT_PROVISIONED_SUBJECT`] nudge, in one transaction; `false`
    /// when it was not `provisioning` (another provisioner finished it, or
    /// it was suspended meanwhile).
    ///
    /// # Errors
    /// Database errors.
    pub async fn mark_tenant_provisioned(&self, tenant_id: &str) -> Result<bool> {
        let now = self.now();
        let mut tx = self.pool().begin().await?;
        let moved = sqlx::query(
            "UPDATE tenant SET status = 'active', provisioned_at = $2 \
             WHERE id = $1 AND status = 'provisioning'",
        )
        .bind(tenant_id)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        if moved {
            sqlx::query("INSERT INTO outbox (subject, payload, created_at) VALUES ($1, $2, $3)")
                .bind(TENANT_PROVISIONED_SUBJECT)
                .bind(serde_json::json!({ "tenant": tenant_id }))
                .bind(now)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        if moved {
            self.outbox_written_now();
        }
        Ok(moved)
    }
}

/// Provisions new tenants until the task is dropped: a pass whenever a
/// tenant is created on this replica, and at least every minute.
pub async fn run_provisioner(
    service: Arc<AccountService>,
    provisioner: Arc<dyn TenantProvisioner>,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let wait = match service.provision_pending(provisioner.as_ref()).await {
            Ok(pass) if pass.failed == 0 => {
                backoff = Duration::from_secs(1);
                IDLE_POLL
            }
            Ok(_) => next_backoff(&mut backoff),
            Err(error) => {
                tracing::error!(%error, "tenant provisioning pass failed");
                next_backoff(&mut backoff)
            }
        };
        tokio::select! {
            () = service.tenant_created() => {}
            // timing-guard: the provisioner's idle poll and retry backoff.
            () = tokio::time::sleep(wait) => {}
        }
    }
}

fn next_backoff(backoff: &mut Duration) -> Duration {
    let wait = *backoff;
    *backoff = (*backoff * 2).min(MAX_BACKOFF);
    wait
}
