//! Leases (Postgres). Mirrors `lease_repo.rs`, which states the rules.
//!
//! The `lease` row of (tenant, scope, key) names the holding process
//! (`holder`, its [`ProcessToken`](super::completion_watches)), the holding
//! lease (`lease_id`) and the key's fencing `token`, with an expiry set and
//! compared by the database clock (`clock_timestamp()`) alone, so the
//! processes' clocks never meet. Release clears the holder and keeps the
//! row, so the token only grows.
//!
//! No statement reads the tenant epoch: a tenant lease takeover leaves every
//! lease as it was. While the tenant lease exists, acquire, renew and
//! release take the tenant writer lock without its owner check
//! (`Fence::LeaseOnly`), so they order with the tenant's other writes and pass
//! the writer-lock lint; a process that lost the tenant keeps its leases.
//! An acquire or renewal needs the tenant open (`tenant_state`), like every
//! write; a release (`Fence::LeaseRelease`) does not, so work that stops
//! while its tenant closes gives its keys back at once.
//!
//! The unleased first open (`clear_foreign_claims_once`) leaves leases
//! alone: they lapse by their TTL, and clearing them would let two unleased
//! processes both run the work.

use std::time::Duration;

use intent_core::{Error, Result};

use super::{db, Fence, PgStore, WriteTx};
use crate::lease_repo::{ttl_millis, Lease, TENANT_SCOPE};

/// Acquires ($1 tenant, $2 scope, $3 key) for lease $4 of process $5 for
/// $6 ms when no row exists or the row is released or expired by the
/// database clock; the new holder's token is one higher than the row's.
/// Returns the token only when acquired.
const ACQUIRE_SQL: &str = "INSERT INTO lease \
     (tenant_id, scope, lease_key, holder, lease_id, token, expires_at, acquired_at) \
     VALUES ($1, $2, $3, $5, $4, 1, \
     clock_timestamp() + $6::bigint * interval '1 millisecond', clock_timestamp()) \
     ON CONFLICT (tenant_id, scope, lease_key) DO UPDATE SET \
     holder = excluded.holder, lease_id = excluded.lease_id, \
     token = lease.token + 1, expires_at = excluded.expires_at, \
     acquired_at = excluded.acquired_at \
     WHERE lease.lease_id IS NULL OR lease.expires_at <= clock_timestamp() \
     RETURNING token";

/// How many live job leases (scope `job.…`) tenant $1 holds, by the
/// database clock. Read under the tenant writer lock by a job lease
/// acquire, which every job lease acquire takes, so no other acquire runs
/// between the count and the acquire.
const LIVE_JOB_LEASES_SQL: &str = "SELECT count(*) FROM lease \
     WHERE tenant_id = $1 AND left(scope, 4) = 'job.' \
     AND lease_id IS NOT NULL AND expires_at > clock_timestamp()";

/// Live job leases of tenant $1 whose scope is one of $2 (a job class's
/// `job.<kind>` scopes).
const LIVE_CLASS_JOB_LEASES_SQL: &str = "SELECT count(*) FROM lease \
     WHERE tenant_id = $1 AND scope = ANY($2) \
     AND lease_id IS NOT NULL AND expires_at > clock_timestamp()";

/// Restarts the TTL ($6 ms) of lease $4 with token $5 on ($1 tenant,
/// $2 scope, $3 key) while the row still names it.
const RENEW_SQL: &str = "UPDATE lease \
     SET expires_at = clock_timestamp() + $6::bigint * interval '1 millisecond' \
     WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3 \
     AND lease_id = $4 AND token = $5";

/// [`RENEW_SQL`] for a job lease: only while unexpired by the database
/// clock. A lapsed job lease left the tenant job cap's count
/// ([`LIVE_JOB_LEASES_SQL`]), and another job may hold its slot now.
const RENEW_LIVE_SQL: &str = "UPDATE lease \
     SET expires_at = clock_timestamp() + $6::bigint * interval '1 millisecond' \
     WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3 \
     AND lease_id = $4 AND token = $5 AND expires_at > clock_timestamp()";

/// Frees ($1 tenant, $2 scope, $3 key) while it names lease $4 with token
/// $5, keeping the row and its token.
const RELEASE_SQL: &str = "UPDATE lease \
     SET holder = NULL, lease_id = NULL, expires_at = clock_timestamp() \
     WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3 \
     AND lease_id = $4 AND token = $5";

/// [`RELEASE_SQL`] by lease id alone: the id is unique per acquire, so it
/// names one holder's acquire whatever token that acquire got.
const RELEASE_BY_ID_SQL: &str = "UPDATE lease \
     SET holder = NULL, lease_id = NULL, expires_at = clock_timestamp() \
     WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3 AND lease_id = $4";

/// Whether ($1 tenant, $2 scope, $3 key) names lease $4 with token $5 and
/// has not expired by the database clock.
const HELD_SQL: &str = "SELECT EXISTS (SELECT 1 FROM lease \
     WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3 \
     AND lease_id = $4 AND token = $5 AND expires_at > clock_timestamp())";

/// Deletes ($1 tenant, $2 scope, $3 key) while it names lease $4 with
/// token $5: the work under the key is done for good.
const RETIRE_SQL: &str = "DELETE FROM lease \
     WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3 \
     AND lease_id = $4 AND token = $5";

/// [`HELD_SQL`] as a row lock: `FOR SHARE` makes an acquire, renewal or
/// release of the key wait until the guarding transaction ends.
const GUARD_SQL: &str = "SELECT 1 FROM lease \
     WHERE tenant_id = $1 AND scope = $2 AND lease_key = $3 \
     AND lease_id = $4 AND token = $5 AND expires_at > clock_timestamp() \
     FOR SHARE";

impl PgStore {
    pub async fn lease_acquire(&self, lease: &Lease) -> Result<Option<u64>> {
        let ttl = ttl_millis(lease.ttl())?;
        // For `machine-link` leases, record this server process's `instance_id`
        // (matching `server_process.instance_id`) when known so replicas can
        // resolve the live link holder directly to its peer address.
        let claimed_instance = if lease.scope() == "machine-link" {
            self.claim.instance()
        } else {
            None
        };
        let holder = claimed_instance
            .as_deref()
            .unwrap_or_else(|| self.process_token());
        let mut tx: WriteTx = self.begin_write_as(Fence::LeaseOnly).await?;
        let token = sqlx::query_scalar::<_, i64>(ACQUIRE_SQL)
            .bind(self.tenant())
            .bind(lease.scope())
            .bind(lease.key())
            .bind(lease.lease_id())
            .bind(holder)
            .bind(ttl)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("acquire lease failed: {e}")))?;
        tx.commit().await.map_err(db)?;
        Ok(token.map(|t| u64::try_from(t).unwrap_or_default()))
    }

    /// [`Self::lease_acquire`] of a job lease, refused (`None`) while the
    /// tenant holds `tenant_cap` live job leases (`job_repo`). The count
    /// and the acquire share one writer transaction.
    pub async fn job_lease_acquire(&self, lease: &Lease, tenant_cap: u32) -> Result<Option<u64>> {
        self.job_lease_acquire_counting(lease, None, tenant_cap)
            .await
    }

    /// [`Self::job_lease_acquire`] under a job class's cap: refused while
    /// the tenant holds `cap` live leases of `scopes` (the class's
    /// `job.<kind>` scopes), in the same writer transaction.
    pub async fn class_job_lease_acquire(
        &self,
        lease: &Lease,
        scopes: &[String],
        cap: u32,
    ) -> Result<Option<u64>> {
        self.job_lease_acquire_counting(lease, Some(scopes), cap)
            .await
    }

    /// The job lease acquire, counting every job lease (`scopes` `None`) or
    /// those of `scopes`.
    async fn job_lease_acquire_counting(
        &self,
        lease: &Lease,
        scopes: Option<&[String]>,
        cap: u32,
    ) -> Result<Option<u64>> {
        debug_assert_eq!(
            crate::JOB_LEASE_SCOPE_PREFIX,
            "job.",
            "LIVE_JOB_LEASES_SQL spells the prefix"
        );
        let ttl = ttl_millis(lease.ttl())?;
        let mut tx: WriteTx = self.begin_write_as(Fence::LeaseOnly).await?;
        let count = match scopes {
            None => sqlx::query_scalar::<_, i64>(LIVE_JOB_LEASES_SQL).bind(self.tenant()),
            Some(scopes) => sqlx::query_scalar::<_, i64>(LIVE_CLASS_JOB_LEASES_SQL)
                .bind(self.tenant())
                .bind(scopes),
        };
        let live = count
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("count job leases failed: {e}")))?;
        if live >= i64::from(cap) {
            let _ = tx.rollback().await;
            return Ok(None);
        }
        let token = sqlx::query_scalar::<_, i64>(ACQUIRE_SQL)
            .bind(self.tenant())
            .bind(lease.scope())
            .bind(lease.key())
            .bind(lease.lease_id())
            .bind(self.process_token())
            .bind(ttl)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("acquire job lease failed: {e}")))?;
        tx.commit().await.map_err(db)?;
        Ok(token.map(|t| u64::try_from(t).unwrap_or_default()))
    }

    pub async fn lease_renew(&self, lease: &Lease, ttl: Duration) -> Result<bool> {
        let ttl = ttl_millis(ttl)?;
        let sql = if crate::lease_repo::is_job_scope(lease.scope()) {
            RENEW_LIVE_SQL
        } else {
            RENEW_SQL
        };
        let mut tx: WriteTx = self.begin_write_as(Fence::LeaseOnly).await?;
        let kept = sqlx::query(sql)
            .bind(self.tenant())
            .bind(lease.scope())
            .bind(lease.key())
            .bind(lease.lease_id())
            .bind(lease.db_token())
            .bind(ttl)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("renew lease failed: {e}")))?
            .rows_affected()
            > 0;
        tx.commit().await.map_err(db)?;
        Ok(kept)
    }

    pub async fn lease_release(&self, lease: &Lease) -> Result<()> {
        let mut tx: WriteTx = self.begin_write_as(Fence::LeaseRelease).await?;
        sqlx::query(RELEASE_SQL)
            .bind(self.tenant())
            .bind(lease.scope())
            .bind(lease.key())
            .bind(lease.lease_id())
            .bind(lease.db_token())
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("release lease failed: {e}")))?;
        tx.commit().await.map_err(db)
    }

    pub async fn lease_release_by_id(&self, scope: &str, key: &str, id: &str) -> Result<()> {
        let mut tx: WriteTx = self.begin_write_as(Fence::LeaseRelease).await?;
        sqlx::query(RELEASE_BY_ID_SQL)
            .bind(self.tenant())
            .bind(scope)
            .bind(key)
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("release lease failed: {e}")))?;
        tx.commit().await.map_err(db)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn live_leases_for_tests(&self) -> Result<Vec<(String, String)>> {
        sqlx::query_as::<_, (String, String)>(
            "SELECT scope, lease_key FROM lease \
             WHERE tenant_id = $1 AND scope <> $2 \
             AND lease_id IS NOT NULL AND expires_at > clock_timestamp() \
             ORDER BY scope, lease_key",
        )
        .bind(self.tenant())
        .bind(TENANT_SCOPE)
        .fetch_all(&self.pool)
        .await
        .map_err(db)
    }

    /// Releases `old` and acquires `new`'s key in one writer transaction:
    /// the tenant writer lock (which every acquire takes) and the release's
    /// row lock hold off every other acquire of the key until the commit,
    /// when the key is held again (`Store::take_lease_for_tests`).
    #[cfg(any(test, feature = "test-support"))]
    pub async fn lease_take_for_tests(&self, old: &Lease, new: &Lease) -> Result<Option<u64>> {
        let ttl = ttl_millis(new.ttl())?;
        let mut tx: WriteTx = self.begin_write_as(Fence::LeaseOnly).await?;
        sqlx::query(RELEASE_SQL)
            .bind(self.tenant())
            .bind(old.scope())
            .bind(old.key())
            .bind(old.lease_id())
            .bind(old.db_token())
            .execute(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("release lease failed: {e}")))?;
        let token = sqlx::query_scalar::<_, i64>(ACQUIRE_SQL)
            .bind(self.tenant())
            .bind(new.scope())
            .bind(new.key())
            .bind(new.lease_id())
            .bind(self.process_token())
            .bind(ttl)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("acquire lease failed: {e}")))?;
        tx.commit().await.map_err(db)?;
        Ok(token.map(|t| u64::try_from(t).unwrap_or_default()))
    }

    pub async fn lease_held(&self, lease: &Lease) -> Result<bool> {
        let mut tx = self.begin().await?;
        let held = sqlx::query_scalar::<_, bool>(HELD_SQL)
            .bind(self.tenant())
            .bind(lease.scope())
            .bind(lease.key())
            .bind(lease.lease_id())
            .bind(lease.db_token())
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| Error::Internal(format!("read lease failed: {e}")))?;
        tx.commit().await.map_err(db)?;
        Ok(held)
    }

    /// Inside a write transaction: fails with `Error::LeaseLost` unless
    /// `lease` is still held (its row names it and has not expired by the
    /// database clock), and locks the row so nobody acquires the key before
    /// `tx` ends. The caller then rolls `tx` back by dropping it.
    pub(crate) async fn guard_lease(&self, tx: &mut WriteTx, lease: &Lease) -> Result<()> {
        let held = sqlx::query_scalar::<_, i32>(GUARD_SQL)
            .bind(self.tenant())
            .bind(lease.scope())
            .bind(lease.key())
            .bind(lease.lease_id())
            .bind(lease.db_token())
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| Error::Internal(format!("guard lease failed: {e}")))?;
        if held.is_some() {
            Ok(())
        } else {
            Err(lease.lost())
        }
    }

    /// Inside a write transaction: guards every lease of this tenant that
    /// the running work guards (`LeaseKeeper::guard_writes`), as
    /// [`Self::guard_lease`]. Called by `begin_write` under the writer lock.
    pub(crate) async fn guard_scoped_leases(&self, tx: &mut WriteTx) -> Result<()> {
        let guards = crate::LeaseWriteGuards::current();
        for lease in guards.for_tenant(self.tenant()) {
            self.guard_lease(tx, lease).await?;
        }
        Ok(())
    }

    /// Inside a write transaction that guarded `lease`: deletes its row,
    /// for work whose key is never used again (a delivered completion watch
    /// or delegation group, keyed by its UUID). The key's token then starts
    /// over, which no holder can tell: every holder is matched on its own
    /// lease id too. Commits with `tx`. Never the tenant lease: only the
    /// tenant claim and its release write that row (`lease.rs`).
    /// Lease rows are owner-only: a request handle is refused, writing
    /// nothing (its caller's transaction rolls back).
    pub(crate) async fn retire_lease(&self, tx: &mut WriteTx, lease: &Lease) -> Result<()> {
        self.refuse_request_role("a store lease retirement")?;
        if lease.scope() == TENANT_SCOPE {
            return Err(Error::InvalidParams(
                "the tenant lease is never retired".to_owned(),
            ));
        }
        sqlx::query(RETIRE_SQL)
            .bind(self.tenant())
            .bind(lease.scope())
            .bind(lease.key())
            .bind(lease.lease_id())
            .bind(lease.db_token())
            .execute(&mut **tx)
            .await
            .map_err(|e| Error::Internal(format!("retire lease failed: {e}")))?;
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn write_guarded_by_lease_for_tests(&self, lease: &Lease) -> Result<()> {
        let mut tx = self.begin_write().await?;
        if let Err(e) = self.guard_lease(&mut tx, lease).await {
            let _ = tx.rollback().await;
            return Err(e);
        }
        tx.commit().await.map_err(db)
    }
}

/// A held server-level maintenance lease (`storage.*` scope) on the unified
/// `lease` table, used by `intentd-server` to coordinate cluster-wide object
/// cleanup for deleted tenants that have no open `TenantRuntime`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerMaintenanceLease {
    pub tenant_id: String,
    pub scope: String,
    pub key: String,
    pub holder: String,
    pub lease_id: String,
    pub token: i64,
}

fn validate_storage_lease_scope(scope: &str) -> Result<()> {
    if !scope.starts_with("storage.") || scope.len() <= "storage.".len() {
        return Err(Error::InvalidParams(format!(
            "server maintenance lease scope must start with 'storage.', got {scope:?}"
        )));
    }
    Ok(())
}

/// Acquires a `storage.*`-scoped lease on the unified `lease` table without
/// requiring `tenant_state` to be open (for deleted-tenant cleanup across
/// `intentd-server` processes).
///
/// # Errors
/// `Error::InvalidParams` when `scope` does not start with `"storage."` or
/// `ttl` is invalid; `Error::Internal` on database error.
pub async fn acquire_server_maintenance_lease(
    pool: &super::PgPool,
    tenant: &super::TenantId,
    scope: &str,
    key: &str,
    holder: &str,
    ttl: Duration,
) -> Result<Option<ServerMaintenanceLease>> {
    validate_storage_lease_scope(scope)?;
    let ttl_ms = ttl_millis(ttl)?;
    let lease_id = uuid::Uuid::new_v4().to_string();
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SELECT set_config('intent.tenant_id', $1, true)")
        .bind(tenant.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    let token = sqlx::query_scalar::<_, i64>(ACQUIRE_SQL)
        .bind(tenant.as_str())
        .bind(scope)
        .bind(key)
        .bind(&lease_id)
        .bind(holder)
        .bind(ttl_ms)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("acquire server maintenance lease failed: {e}")))?;
    tx.commit().await.map_err(db)?;
    Ok(token.map(|token| ServerMaintenanceLease {
        tenant_id: tenant.as_str().to_owned(),
        scope: scope.to_owned(),
        key: key.to_owned(),
        holder: holder.to_owned(),
        lease_id,
        token,
    }))
}

/// Renews a held `storage.*` maintenance lease while it is still unexpired on
/// the database clock.
///
/// # Errors
/// `Error::InvalidParams` on invalid scope/ttl; `Error::Internal` on DB error.
pub async fn renew_server_maintenance_lease(
    pool: &super::PgPool,
    lease: &ServerMaintenanceLease,
    ttl: Duration,
) -> Result<bool> {
    validate_storage_lease_scope(&lease.scope)?;
    let ttl_ms = ttl_millis(ttl)?;
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SELECT set_config('intent.tenant_id', $1, true)")
        .bind(&lease.tenant_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    let rows = sqlx::query(RENEW_LIVE_SQL)
        .bind(&lease.tenant_id)
        .bind(&lease.scope)
        .bind(&lease.key)
        .bind(&lease.lease_id)
        .bind(lease.token)
        .bind(ttl_ms)
        .execute(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("renew server maintenance lease failed: {e}")))?
        .rows_affected();
    tx.commit().await.map_err(db)?;
    Ok(rows > 0)
}

/// Releases a held `storage.*` maintenance lease if it still names `lease`.
///
/// # Errors
/// `Error::InvalidParams` on invalid scope; `Error::Internal` on DB error.
pub async fn release_server_maintenance_lease(
    pool: &super::PgPool,
    lease: &ServerMaintenanceLease,
) -> Result<()> {
    validate_storage_lease_scope(&lease.scope)?;
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SELECT set_config('intent.tenant_id', $1, true)")
        .bind(&lease.tenant_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    sqlx::query(RELEASE_SQL)
        .bind(&lease.tenant_id)
        .bind(&lease.scope)
        .bind(&lease.key)
        .bind(&lease.lease_id)
        .bind(lease.token)
        .execute(&mut *tx)
        .await
        .map_err(|e| Error::Internal(format!("release server maintenance lease failed: {e}")))?;
    tx.commit().await.map_err(db)?;
    Ok(())
}
