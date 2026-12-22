//! A tenant's provider profile metadata (`tenant_provider_profiles`) and
//! remote-compatibility choices (`tenant_provider_remote_choices`) in
//! Postgres.
//!
//! The desktop daemon keeps these documents in `provider-profiles.json` and
//! `provider-remote-compatible.json` under its data dir. An orchestrator
//! serves many tenants on ephemeral pod storage and hands a tenant to another
//! process on takeover, so [`TenantProviderProfilesStore`] keeps both
//! documents in the tenant's Postgres rows instead. Only the orchestrator's
//! Postgres composition builds it.
//!
//! **Writes** take the tenant's fenced writer path
//! ([`PgStore::begin_write`]): a process that lost the tenant, or whose
//! self-fence fired, cannot write (`Error::NotOwner`).

use std::fmt;

use intent_core::{now_iso, Error, Result};

use super::{db, PgStore};

impl PgStore {
    async fn get_tenant_provider_profiles(&self) -> Result<Option<String>> {
        let mut tx = self.begin().await?;
        let row: Option<String> =
            sqlx::query_scalar("SELECT body FROM tenant_provider_profiles WHERE tenant_id = $1")
                .bind(self.tenant())
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row)
    }

    async fn put_tenant_provider_profiles(&self, body: &str) -> Result<()> {
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "INSERT INTO tenant_provider_profiles (tenant_id, body, updated_at) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (tenant_id) DO UPDATE SET \
             body = excluded.body, updated_at = excluded.updated_at",
        )
        .bind(self.tenant())
        .bind(body)
        .bind(now_iso())
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }

    async fn get_tenant_provider_remote_choices(&self) -> Result<Option<String>> {
        let mut tx = self.begin().await?;
        let row: Option<String> = sqlx::query_scalar(
            "SELECT body FROM tenant_provider_remote_choices WHERE tenant_id = $1",
        )
        .bind(self.tenant())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(row)
    }

    async fn put_tenant_provider_remote_choices(&self, body: &str) -> Result<()> {
        let mut tx = self.begin_write().await?;
        sqlx::query(
            "INSERT INTO tenant_provider_remote_choices (tenant_id, body, updated_at) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (tenant_id) DO UPDATE SET \
             body = excluded.body, updated_at = excluded.updated_at",
        )
        .bind(self.tenant())
        .bind(body)
        .bind(now_iso())
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)
    }
}

/// One tenant's provider profile metadata and remote-compatibility choices in
/// its Postgres rows (see the module docs). Cheap to clone. The `*_blocking`
/// methods serve the synchronous document store trait in `intent-services`.
#[derive(Clone)]
pub struct TenantProviderProfilesStore {
    store: PgStore,
    runtime: tokio::runtime::Handle,
}

impl fmt::Debug for TenantProviderProfilesStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantProviderProfilesStore")
            .field("tenant", &self.store.tenant())
            .finish_non_exhaustive()
    }
}

impl TenantProviderProfilesStore {
    /// The provider profiles store of `store`'s tenant. Call it inside the
    /// multi-thread Tokio runtime the blocking methods will use; that
    /// runtime must outlive the store.
    ///
    /// # Errors
    /// `Error::Internal` when `store` is not a Postgres store, or no
    /// multi-thread Tokio runtime is running.
    pub fn new(store: &crate::Store) -> Result<Self> {
        let crate::Backend::Postgres(pg) = &store.backend else {
            return Err(Error::Internal(
                "tenant provider profiles need a Postgres store; the SQLite daemon uses provider-profiles.json"
                    .into(),
            ));
        };
        let runtime = tokio::runtime::Handle::try_current().map_err(|e| {
            Error::Internal(format!(
                "tenant provider profiles need a Tokio runtime: {e}"
            ))
        })?;
        if runtime.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
            return Err(Error::Internal(
                "tenant provider profiles need the multi-thread Tokio runtime".into(),
            ));
        }
        Ok(Self {
            store: (**pg).clone(),
            runtime,
        })
    }

    /// The tenant these documents belong to.
    #[must_use]
    pub fn tenant(&self) -> &str {
        self.store.tenant()
    }

    /// The stored profiles JSON document; `None` before the tenant's first write.
    ///
    /// # Errors
    /// `Error::Internal` when the database fails.
    pub async fn load_profiles(&self) -> Result<Option<String>> {
        self.store.get_tenant_provider_profiles().await
    }

    /// Replace the tenant's profiles JSON document on the fenced write path.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` when the database fails.
    pub async fn save_profiles(&self, body: &str) -> Result<()> {
        self.store.put_tenant_provider_profiles(body).await
    }

    /// The stored remote-choices JSON document; `None` before the tenant's first write.
    ///
    /// # Errors
    /// `Error::Internal` when the database fails.
    pub async fn load_remote_choices(&self) -> Result<Option<String>> {
        self.store.get_tenant_provider_remote_choices().await
    }

    /// Replace the tenant's remote-choices JSON document on the fenced write path.
    ///
    /// # Errors
    /// `Error::NotOwner` when this process lost the tenant; `Error::StoreBusy`
    /// past the writer wait budget; `Error::Internal` when the database fails.
    pub async fn save_remote_choices(&self, body: &str) -> Result<()> {
        self.store.put_tenant_provider_remote_choices(body).await
    }

    /// [`Self::load_profiles`] for synchronous callers.
    ///
    /// # Errors
    /// As [`Self::load_profiles`], and see [`Self::block`].
    pub fn load_profiles_blocking(&self) -> Result<Option<String>> {
        self.block(self.load_profiles())
    }

    /// [`Self::save_profiles`] for synchronous callers.
    ///
    /// # Errors
    /// As [`Self::save_profiles`], and see [`Self::block`].
    pub fn save_profiles_blocking(&self, body: &str) -> Result<()> {
        self.block(self.save_profiles(body))
    }

    /// [`Self::load_remote_choices`] for synchronous callers.
    ///
    /// # Errors
    /// As [`Self::load_remote_choices`], and see [`Self::block`].
    pub fn load_remote_choices_blocking(&self) -> Result<Option<String>> {
        self.block(self.load_remote_choices())
    }

    /// [`Self::save_remote_choices`] for synchronous callers.
    ///
    /// # Errors
    /// As [`Self::save_remote_choices`], and see [`Self::block`].
    pub fn save_remote_choices_blocking(&self, body: &str) -> Result<()> {
        self.block(self.save_remote_choices(body))
    }

    /// Runs `op` to completion from synchronous code, as `TenantConfigStore`
    /// and `TenantSecretStore` do: in place on a multi-thread runtime worker,
    /// on the store's runtime outside any runtime, and an error (not a
    /// deadlock) on a current-thread runtime.
    fn block<T>(&self, op: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        use tokio::runtime::{Handle, RuntimeFlavor};
        match Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| handle.block_on(op))
            }
            Ok(_) => Err(Error::Internal(
                "tenant provider profiles cannot block on a current-thread Tokio runtime; \
                 run the orchestrator on the multi-thread runtime"
                    .into(),
            )),
            Err(_) => self.runtime.block_on(op),
        }
    }
}
