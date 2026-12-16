//! Server-only resource holder resolver for replica forwarding (router phase 2, P2).
//!
//! Maps `(tenant_id, ResourceKey)` to the live [`PeerTarget`] that holds that
//! resource:
//! - [`ResourceKey::Tenant`], [`ResourceKey::ConnectionAffine`],
//!   [`ResourceKey::MachineUnscoped`]: live tenant lease holder.
//! - [`ResourceKey::MachineId`]: prefers the live `machine-link` lease holder
//!   for that machine id, falling back to the tenant lease holder when no live
//!   link lease exists or its `server_process` row is expired/dead.
//! - [`ResourceKey::WorkspaceMachine`]: looks up `workspace_home.node_id` on
//!   the tenant shard (briefly cached); if present, resolves its `machine-link`
//!   lease holder with fallback to the tenant lease holder; if `None`
//!   (tenant-local / unplaced workspace), resolves to the tenant lease holder.
//! - [`ResourceKey::AgentRuntime`], [`ResourceKey::Script`],
//!   [`ResourceKey::Terminal`]: resolved through [`ResourceSlot`] via
//!   `resolve_slot`, which returns the tenant lease holder in Phase 2 and
//!   reserves the exact extension point for future per-resource leases.

use intent_core::BoxFuture;
use intent_transport::replica_resource::ResourceKey;

use super::client::PeerTarget;

/// Lease scope used by `LeaseLinkOwnership` for machine links.
pub const MACHINE_LINK_LEASE_SCOPE: &str = "machine-link";

/// Reserved per-resource lease slots (P0 §3.2).
///
/// In Phase 2, `AgentRuntime`, `Script`, and `Terminal` all resolve to the
/// tenant lease holder through `resolve_slot`. Plugging in a per-resource lease
/// later is a single-function change inside `resolve_slot`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceSlot {
    AgentRuntime,
    Script,
    Terminal,
}

impl ResourceSlot {
    /// Future Postgres `lease.scope` name for this resource slot.
    #[must_use]
    pub const fn lease_scope(self) -> &'static str {
        match self {
            Self::AgentRuntime => "agent-runtime",
            Self::Script => "script",
            Self::Terminal => "terminal",
        }
    }
}

/// Async resolver from `(tenant_id, ResourceKey)` to the live holder [`PeerTarget`].
pub trait ResourceHolderResolver: Send + Sync + 'static {
    /// Resolve `(tenant_id, key)` to a live peer holder (excluding the calling
    /// replica's own `source_instance_id`). When `bypass_cache` is `true`,
    /// skip any short-TTL cache and query authoritative state. When
    /// `exclude_instance` is `Some(inst)` (after a pre-dispatch `NotHolder`
    /// rejection on a prior attempt), skip `inst` for per-resource lease
    /// preference so a fenced ex-owner holding a stale `machine-link` lease
    /// falls back cleanly to the live tenant holder.
    fn resolve(
        &self,
        tenant_id: &str,
        key: &ResourceKey,
        bypass_cache: bool,
        exclude_instance: Option<&str>,
    ) -> BoxFuture<'_, Result<Option<PeerTarget>, String>>;

    /// Invalidate cached entries for `(tenant_id, key)` (for example on
    /// pre-dispatch `NotHolder`, connect failure, or `HolderChanged`).
    fn invalidate(&self, tenant_id: &str, key: &ResourceKey);
}

#[cfg(feature = "postgres")]
mod pg {
    use std::collections::HashMap;
    use std::sync::RwLock;
    use std::time::{Duration, Instant};

    use intent_core::BoxFuture;
    use intent_store::postgres::{
        live_lease_holder_process, live_tenant_holder_process, workspace_home_node_id, PgPool,
        TenantId,
    };
    use intent_transport::replica_resource::ResourceKey;

    use super::{ResourceHolderResolver, ResourceSlot, MACHINE_LINK_LEASE_SCOPE};
    use crate::forward::client::PeerTarget;

    const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(2);
    pub(super) const MAX_CACHE_ENTRIES: usize = 4096;

    type HolderCache = HashMap<(String, ResourceKey), (PeerTarget, Instant)>;
    type WorkspaceHomeCache = HashMap<(String, String), (Option<String>, Instant)>;

    /// Normalize keys that share the tenant-holder lookup in Phase 2 so random
    /// client-supplied IDs in Phase 2 slots cannot fan out `holder_cache`.
    pub(super) fn holder_cache_key(tenant_id: &str, key: &ResourceKey) -> (String, ResourceKey) {
        let normalized = match key {
            ResourceKey::MachineId(_) | ResourceKey::WorkspaceMachine(_) => key.clone(),
            ResourceKey::Tenant
            | ResourceKey::MachineUnscoped
            | ResourceKey::AgentRuntime(_)
            | ResourceKey::Script(_)
            | ResourceKey::Terminal(_)
            | ResourceKey::ConnectionAffine => ResourceKey::Tenant,
        };
        (tenant_id.to_owned(), normalized)
    }

    pub(super) fn insert_bounded<K: Eq + std::hash::Hash, V>(
        map: &mut HashMap<K, (V, Instant)>,
        key: K,
        value: V,
        ttl: Duration,
    ) {
        if map.len() >= MAX_CACHE_ENTRIES {
            map.retain(|_, (_, fetched_at)| fetched_at.elapsed() < ttl);
            if map.len() >= MAX_CACHE_ENTRIES {
                map.clear();
            }
        }
        map.insert(key, (value, Instant::now()));
    }

    /// Postgres-backed [`ResourceHolderResolver`] (server-only, `--features postgres`).
    pub struct PostgresResourceResolver {
        pool: PgPool,
        source_instance_id: String,
        cache_ttl: Duration,
        holder_cache: RwLock<HolderCache>,
        workspace_home_cache: RwLock<WorkspaceHomeCache>,
    }

    impl PostgresResourceResolver {
        /// Create a new [`PostgresResourceResolver`] with the default 2 s cache TTL.
        #[must_use]
        pub fn new(pool: PgPool, source_instance_id: String) -> Self {
            Self::with_cache_ttl(pool, source_instance_id, DEFAULT_CACHE_TTL)
        }

        /// Create a new [`PostgresResourceResolver`] with an explicit cache TTL.
        #[must_use]
        pub fn with_cache_ttl(
            pool: PgPool,
            source_instance_id: String,
            cache_ttl: Duration,
        ) -> Self {
            Self {
                pool,
                source_instance_id,
                cache_ttl,
                holder_cache: RwLock::new(HashMap::new()),
                workspace_home_cache: RwLock::new(HashMap::new()),
            }
        }

        async fn resolve_tenant_holder(
            &self,
            tenant_id: &str,
        ) -> Result<Option<PeerTarget>, String> {
            let tid = TenantId::new(tenant_id).map_err(|e| e.to_string())?;
            let info = live_tenant_holder_process(&self.pool, tid)
                .await
                .map_err(|e| e.to_string())?;
            Ok(info
                .filter(|p| p.instance_id != self.source_instance_id)
                .map(|p| PeerTarget {
                    instance_id: p.instance_id,
                    internal_addr: p.internal_addr,
                }))
        }

        /// Explicit slot for `AgentRuntime`, `Script`, and `Terminal` leases.
        ///
        /// Phase 2 always resolves these slots to the tenant holder; plugging in a
        /// per-resource lease later only changes this function.
        async fn resolve_slot(
            &self,
            tenant_id: &str,
            _slot: ResourceSlot,
            _key: Option<&str>,
        ) -> Result<Option<PeerTarget>, String> {
            self.resolve_tenant_holder(tenant_id).await
        }

        async fn resolve_machine_link_holder(
            &self,
            tenant_id: &str,
            machine_id: &str,
            exclude_instance: Option<&str>,
        ) -> Result<Option<PeerTarget>, String> {
            let tid = TenantId::new(tenant_id).map_err(|e| e.to_string())?;
            if let Some(info) =
                live_lease_holder_process(&self.pool, tid, MACHINE_LINK_LEASE_SCOPE, machine_id)
                    .await
                    .map_err(|e| e.to_string())?
            {
                if info.instance_id != self.source_instance_id
                    && exclude_instance != Some(info.instance_id.as_str())
                {
                    return Ok(Some(PeerTarget {
                        instance_id: info.instance_id,
                        internal_addr: info.internal_addr,
                    }));
                }
            }
            self.resolve_tenant_holder(tenant_id).await
        }

        async fn lookup_workspace_home_node_id(
            &self,
            tenant_id: &str,
            workspace_id: &str,
            bypass_cache: bool,
        ) -> Result<Option<String>, String> {
            let cache_key = (tenant_id.to_owned(), workspace_id.to_owned());
            if !bypass_cache {
                let cached = self
                    .workspace_home_cache
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(&cache_key)
                    .cloned();
                if let Some((node_id, fetched_at)) = cached {
                    if fetched_at.elapsed() < self.cache_ttl {
                        return Ok(node_id);
                    }
                }
            }
            let tid = TenantId::new(tenant_id).map_err(|e| e.to_string())?;
            let node_id = workspace_home_node_id(&self.pool, tid, workspace_id)
                .await
                .map_err(|e| e.to_string())?;
            let mut guard = self
                .workspace_home_cache
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            insert_bounded(&mut guard, cache_key, node_id.clone(), self.cache_ttl);
            Ok(node_id)
        }

        async fn resolve_uncached(
            &self,
            tenant_id: &str,
            key: &ResourceKey,
            bypass_cache: bool,
            exclude_instance: Option<&str>,
        ) -> Result<Option<PeerTarget>, String> {
            match key {
                ResourceKey::Tenant
                | ResourceKey::ConnectionAffine
                | ResourceKey::MachineUnscoped => self.resolve_tenant_holder(tenant_id).await,
                ResourceKey::MachineId(machine_id) => {
                    self.resolve_machine_link_holder(tenant_id, machine_id, exclude_instance)
                        .await
                }
                ResourceKey::WorkspaceMachine(workspace_id) => {
                    if let Some(machine_id) = self
                        .lookup_workspace_home_node_id(tenant_id, workspace_id, bypass_cache)
                        .await?
                    {
                        self.resolve_machine_link_holder(tenant_id, &machine_id, exclude_instance)
                            .await
                    } else {
                        self.resolve_tenant_holder(tenant_id).await
                    }
                }
                ResourceKey::AgentRuntime(id) => {
                    self.resolve_slot(tenant_id, ResourceSlot::AgentRuntime, id.as_deref())
                        .await
                }
                ResourceKey::Script(id) => {
                    self.resolve_slot(tenant_id, ResourceSlot::Script, id.as_deref())
                        .await
                }
                ResourceKey::Terminal(id) => {
                    self.resolve_slot(tenant_id, ResourceSlot::Terminal, id.as_deref())
                        .await
                }
            }
        }
    }

    impl ResourceHolderResolver for PostgresResourceResolver {
        fn resolve(
            &self,
            tenant_id: &str,
            key: &ResourceKey,
            bypass_cache: bool,
            exclude_instance: Option<&str>,
        ) -> BoxFuture<'_, Result<Option<PeerTarget>, String>> {
            let tenant_owned = tenant_id.to_owned();
            let key_owned = key.clone();
            let excluded_owned = exclude_instance.map(str::to_owned);
            Box::pin(async move {
                let cache_key = holder_cache_key(&tenant_owned, &key_owned);
                if !bypass_cache && excluded_owned.is_none() {
                    let cached = self
                        .holder_cache
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get(&cache_key)
                        .cloned();
                    if let Some((target, fetched_at)) = cached {
                        if fetched_at.elapsed() < self.cache_ttl
                            && target.instance_id != self.source_instance_id
                        {
                            return Ok(Some(target));
                        }
                    }
                }
                let resolved = self
                    .resolve_uncached(
                        &tenant_owned,
                        &key_owned,
                        bypass_cache,
                        excluded_owned.as_deref(),
                    )
                    .await?;
                let mut guard = self
                    .holder_cache
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(target) = &resolved {
                    insert_bounded(&mut guard, cache_key, target.clone(), self.cache_ttl);
                } else {
                    guard.remove(&cache_key);
                }
                Ok(resolved)
            })
        }

        fn invalidate(&self, tenant_id: &str, key: &ResourceKey) {
            self.holder_cache
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&holder_cache_key(tenant_id, key));
            if let ResourceKey::WorkspaceMachine(ws_id) = key {
                self.workspace_home_cache
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&(tenant_id.to_owned(), ws_id.clone()));
            }
        }
    }
}

#[cfg(feature = "postgres")]
pub use pg::PostgresResourceResolver;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_slot_scopes_match_p0_design() {
        assert_eq!(ResourceSlot::AgentRuntime.lease_scope(), "agent-runtime");
        assert_eq!(ResourceSlot::Script.lease_scope(), "script");
        assert_eq!(ResourceSlot::Terminal.lease_scope(), "terminal");
        assert_eq!(MACHINE_LINK_LEASE_SCOPE, "machine-link");
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn bounded_cache_evicts_expired_and_caps_many_distinct_keys() {
        use std::collections::HashMap;
        use std::time::{Duration, Instant};

        let mut map: HashMap<String, (Option<String>, Instant)> = HashMap::new();
        // 1. Inserting more than MAX_CACHE_ENTRIES fresh distinct keys never exceeds the cap.
        let ttl = Duration::from_secs(60);
        for i in 0..(pg::MAX_CACHE_ENTRIES + 500) {
            pg::insert_bounded(&mut map, format!("k-{i}"), Some(format!("v-{i}")), ttl);
            assert!(
                map.len() <= pg::MAX_CACHE_ENTRIES,
                "cache exceeded cap: {} > {}",
                map.len(),
                pg::MAX_CACHE_ENTRIES
            );
        }

        // 2. When entries are expired (ttl = ZERO), inserting at capacity sweeps expired
        //    entries instead of growing unbounded.
        map.clear();
        for i in 0..(pg::MAX_CACHE_ENTRIES + 10) {
            pg::insert_bounded(&mut map, format!("exp-{i}"), None, Duration::ZERO);
        }
        assert!(
            map.len() <= 16,
            "expired entries should have been swept on cap: len={}",
            map.len()
        );

        // 3. Phase 2 slot keys normalize to ResourceKey::Tenant so distinct IDs share one slot.
        let k1 = pg::holder_cache_key("t1", &ResourceKey::AgentRuntime(Some("a-1".to_owned())));
        let k2 = pg::holder_cache_key("t1", &ResourceKey::AgentRuntime(Some("a-2".to_owned())));
        let k3 = pg::holder_cache_key("t1", &ResourceKey::Script(Some("s-1".to_owned())));
        let k4 = pg::holder_cache_key("t1", &ResourceKey::Terminal(Some("tm-1".to_owned())));
        assert_eq!(k1, k2);
        assert_eq!(k2, k3);
        assert_eq!(k3, k4);
    }
}
