//! Tenant provider profiles and remote-compatibility choices for the
//! orchestrator: both documents live in the tenant's Postgres rows
//! ([`TenantProviderProfilesStore`]), not under the tenant directory, so they
//! survive pod restarts and tenant takeovers and every write is fenced by the
//! tenant lease. The desktop daemon keeps its local files and none of this.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use intent_core::{Error, Result};
use intent_services::ProviderProfilesDocumentStore;
use intent_store::postgres::TenantProviderProfilesStore;

/// A tenant's [`TenantProviderProfilesStore`] as the synchronous document
/// store `intent-services` takes.
#[derive(Debug, Clone)]
pub struct TenantProviderProfiles {
    store: TenantProviderProfilesStore,
    choices_persisted: Arc<AtomicBool>,
}

impl TenantProviderProfiles {
    /// The provider profiles store of `store`'s tenant.
    ///
    /// # Errors
    /// As [`TenantProviderProfilesStore::new`]: not a Postgres store, or not
    /// on the multi-thread runtime.
    pub fn new(store: &intent_store::Store) -> Result<Self> {
        TenantProviderProfilesStore::new(store).map(|store| Self {
            store,
            choices_persisted: Arc::new(AtomicBool::new(false)),
        })
    }
}

impl ProviderProfilesDocumentStore for TenantProviderProfiles {
    fn load_profiles(&self) -> Result<Option<Vec<u8>>> {
        Ok(self.store.load_profiles_blocking()?.map(String::into_bytes))
    }

    fn save_profiles(&self, bytes: &[u8]) -> Result<()> {
        let body = std::str::from_utf8(bytes)
            .map_err(|e| Error::Internal(format!("provider profiles JSON is not UTF-8: {e}")))?;
        self.store.save_profiles_blocking(body)
    }

    fn load_remote_choices(&self) -> Result<Option<Vec<u8>>> {
        let loaded = self.store.load_remote_choices_blocking()?;
        self.choices_persisted
            .store(loaded.is_some(), Ordering::Relaxed);
        Ok(loaded.map(String::into_bytes))
    }

    fn save_remote_choices(&self, bytes: &[u8]) -> Result<()> {
        let body = std::str::from_utf8(bytes).map_err(|e| {
            Error::Internal(format!("provider remote choices JSON is not UTF-8: {e}"))
        })?;
        self.store.save_remote_choices_blocking(body)?;
        self.choices_persisted.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn has_remote_choices(&self) -> bool {
        self.choices_persisted.load(Ordering::Relaxed)
    }

    fn label(&self) -> String {
        format!("tenant_provider_profiles/{}", self.store.tenant())
    }
}
