//! Tenant user-tier specialists for the orchestrator: definitions live in the
//! tenant's Postgres rows (`specialist_definition` via
//! [`TenantSpecialistsStore`]), not under the ephemeral tenant directory, so
//! they survive pod restarts and tenant takeovers and every write is fenced by
//! the tenant lease. The desktop daemon keeps `~/.intent/specialists/` and none
//! of this.

use std::collections::BTreeMap;

use intent_core::Result;
use intent_services::UserSpecialistsBackend;
use intent_store::postgres::TenantSpecialistsStore;

/// A tenant's [`TenantSpecialistsStore`] as the synchronous backend port
/// `intent-services` takes.
#[derive(Debug, Clone)]
pub struct TenantSpecialists {
    store: TenantSpecialistsStore,
}

impl TenantSpecialists {
    /// The user specialists store of `store`'s tenant.
    ///
    /// # Errors
    /// As [`TenantSpecialistsStore::new`]: not a Postgres store, or not on the
    /// multi-thread runtime.
    pub fn new(store: &intent_store::Store) -> Result<Self> {
        TenantSpecialistsStore::new(store).map(|store| Self { store })
    }
}

impl UserSpecialistsBackend for TenantSpecialists {
    fn load_all(&self) -> Result<BTreeMap<String, String>> {
        self.store.list_blocking()
    }

    fn create(&self, id: &str, content: &str) -> Result<bool> {
        self.store.create_blocking(id, content)
    }

    fn edit(&self, id: &str, content: &str) -> Result<bool> {
        self.store.edit_blocking(id, content)
    }

    fn delete(&self, id: &str) -> Result<bool> {
        self.store.delete_blocking(id)
    }
}
