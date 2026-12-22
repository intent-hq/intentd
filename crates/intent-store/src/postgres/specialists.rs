//! A tenant's user-tier specialist definitions (`specialist_definition`) in
//! Postgres.
//!
//! The desktop daemon keeps user specialists as `<id>.md` files under
//! `~/.intent/specialists/`. An orchestrator serves many tenants on ephemeral
//! pod storage and hands a tenant to another process on takeover, so
//! [`TenantSpecialistsStore`] keeps each tenant's user-tier definitions in its
//! Postgres rows instead. Only the orchestrator's Postgres composition builds
//! it.
//!
//! **Writes** take the tenant's fenced writer path
//! ([`PgStore::begin_write`]): a process that lost the tenant, or whose
//! self-fence fired, cannot write (`Error::NotOwner`).

use std::collections::BTreeMap;
use std::fmt;

use intent_core::{now_iso, Error, Result};

use super::{db, PgStore};

impl PgStore {
    async fn list_tenant_specialists(&self) -> Result<BTreeMap<String, String>> {
        let mut tx = self.begin().await?;
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT id, content FROM specialist_definition WHERE tenant_id = $1 ORDER BY id",
        )
        .bind(self.tenant())
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(rows.into_iter().collect())
    }

    async fn get_tenant_specialist(&self, id: &str) -> Result<Option<String>> {
        let mut tx = self.begin().await?;
        let row: Option<String> = sqlx::query_scalar(
            "SELECT content FROM specialist_definition WHERE tenant_id = $1 AND id = $2",
        )
        .bind(self.tenant())
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row)
    }

    async fn create_tenant_specialist(&self, id: &str, content: &str) -> Result<bool> {
        let mut tx = self.begin_write().await?;
        let result = sqlx::query(
            "INSERT INTO specialist_definition (tenant_id, id, content, updated_at) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (tenant_id, id) DO NOTHING",
        )
        .bind(self.tenant())
        .bind(id)
        .bind(content)
        .bind(now_iso())
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(result.rows_affected() > 0)
    }

    async fn edit_tenant_specialist(&self, id: &str, content: &str) -> Result<bool> {
        let mut tx = self.begin_write().await?;
        let result = sqlx::query(
            "UPDATE specialist_definition SET content = $3, updated_at = $4 \
             WHERE tenant_id = $1 AND id = $2",
        )
        .bind(self.tenant())
        .bind(id)
        .bind(content)
        .bind(now_iso())
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(result.rows_affected() > 0)
    }

    async fn delete_tenant_specialist(&self, id: &str) -> Result<bool> {
        let mut tx = self.begin_write().await?;
        let result =
            sqlx::query("DELETE FROM specialist_definition WHERE tenant_id = $1 AND id = $2")
                .bind(self.tenant())
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(result.rows_affected() > 0)
    }
}

/// One tenant's user-tier specialist definitions in its Postgres rows (see the
/// module docs). Cheap to clone. The `*_blocking` methods serve the synchronous
/// backend trait in `intent-services`.
#[derive(Clone)]
pub struct TenantSpecialistsStore {
    store: PgStore,
    runtime: tokio::runtime::Handle,
}

impl fmt::Debug for TenantSpecialistsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantSpecialistsStore")
            .field("tenant", &self.store.tenant())
            .finish_non_exhaustive()
    }
}

impl TenantSpecialistsStore {
    /// The user specialists store of `store`'s tenant. Call it inside the
    /// multi-thread Tokio runtime the blocking methods will use; that
    /// runtime must outlive the store.
    ///
    /// # Errors
    /// `Error::Internal` when `store` is not a Postgres store, or no
    /// multi-thread Tokio runtime is running.
    pub fn new(store: &crate::Store) -> Result<Self> {
        let crate::Backend::Postgres(pg) = &store.backend else {
            return Err(Error::Internal(
                "tenant user specialists need a Postgres store; the SQLite daemon uses ~/.intent/specialists"
                    .into(),
            ));
        };
        let runtime = tokio::runtime::Handle::try_current().map_err(|e| {
            Error::Internal(format!("tenant user specialists need a Tokio runtime: {e}"))
        })?;
        if runtime.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
            return Err(Error::Internal(
                "tenant user specialists need the multi-thread Tokio runtime".into(),
            ));
        }
        Ok(Self {
            store: (**pg).clone(),
            runtime,
        })
    }

    /// The tenant these specialist definitions belong to.
    #[must_use]
    pub fn tenant(&self) -> &str {
        self.store.tenant()
    }

    /// Every user-tier specialist `(id -> markdown content)` for this tenant.
    ///
    /// # Errors
    /// `Error::Internal` when the database fails.
    pub async fn list(&self) -> Result<BTreeMap<String, String>> {
        self.store.list_tenant_specialists().await
    }

    /// One user-tier specialist's raw markdown content, if present.
    ///
    /// # Errors
    /// `Error::Internal` when the database fails.
    pub async fn get(&self, id: &str) -> Result<Option<String>> {
        self.store.get_tenant_specialist(id).await
    }

    /// Insert a new user-tier specialist on the fenced write path. Returns
    /// `Ok(false)` when `id` already exists for this tenant.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` when the database fails.
    pub async fn create(&self, id: &str, content: &str) -> Result<bool> {
        self.store.create_tenant_specialist(id, content).await
    }

    /// Update an existing user-tier specialist on the fenced write path.
    /// Returns `Ok(false)` when `id` does not exist for this tenant.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` when the database fails.
    pub async fn edit(&self, id: &str, content: &str) -> Result<bool> {
        self.store.edit_tenant_specialist(id, content).await
    }

    /// Delete an existing user-tier specialist on the fenced write path.
    /// Returns `Ok(false)` when `id` does not exist for this tenant.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` when the database fails.
    pub async fn delete(&self, id: &str) -> Result<bool> {
        self.store.delete_tenant_specialist(id).await
    }

    /// [`Self::list`] for synchronous callers.
    ///
    /// # Errors
    /// As [`Self::list`], and see [`Self::block`].
    pub fn list_blocking(&self) -> Result<BTreeMap<String, String>> {
        self.block(self.list())
    }

    /// [`Self::create`] for synchronous callers.
    ///
    /// # Errors
    /// As [`Self::create`], and see [`Self::block`].
    pub fn create_blocking(&self, id: &str, content: &str) -> Result<bool> {
        self.block(self.create(id, content))
    }

    /// [`Self::edit`] for synchronous callers.
    ///
    /// # Errors
    /// As [`Self::edit`], and see [`Self::block`].
    pub fn edit_blocking(&self, id: &str, content: &str) -> Result<bool> {
        self.block(self.edit(id, content))
    }

    /// [`Self::delete`] for synchronous callers.
    ///
    /// # Errors
    /// As [`Self::delete`], and see [`Self::block`].
    pub fn delete_blocking(&self, id: &str) -> Result<bool> {
        self.block(self.delete(id))
    }

    /// Runs `op` to completion from synchronous code, as `TenantConfigStore`
    /// and `TenantProviderProfilesStore` do: in place on a multi-thread
    /// runtime worker, on the store's runtime outside any runtime, and an
    /// error (not a deadlock) on a current-thread runtime.
    fn block<T>(&self, op: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        use tokio::runtime::{Handle, RuntimeFlavor};
        match Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| handle.block_on(op))
            }
            Ok(_) => Err(Error::Internal(
                "tenant user specialists cannot block on a current-thread Tokio runtime; \
                 run the orchestrator on the multi-thread runtime"
                    .into(),
            )),
            Err(_) => self.runtime.block_on(op),
        }
    }
}
