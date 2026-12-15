//! Two-step holder lookup (`tenant_id -> instance_id -> server_process`),
//! startup compatibility checks (`check_schema` + `router_protocol_version`),
//! and short-lived route caching.

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::{Duration, Instant};

use intent_core::{Error, Result};
use intent_store::postgres::{
    check_schema, incompatible_server_processes, live_tenant_holder_process, PgPool,
    ServerProcessInfo, TenantId,
};
use intent_transport::ROUTER_PROTOCOL_VERSION;

/// Compile-time guarantee that `intent-store` and `intent-transport` agree on
/// the internal router protocol version.
const _: () = assert!(
    ROUTER_PROTOCOL_VERSION == intent_store::postgres::ROUTER_PROTOCOL_VERSION,
    "intent-transport and intent-store ROUTER_PROTOCOL_VERSION must match"
);

/// Resolved upstream `intentd-server` target for a tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HolderTarget {
    pub instance_id: String,
    pub internal_addr: String,
    pub build_commit: String,
}

/// Outcome of resolving a tenant's live lease holder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HolderLookup {
    /// A live, protocol-compatible holder was found.
    Live(HolderTarget),
    /// The tenant has no live lease holder or no live `server_process` row.
    NoHolder,
    /// The tenant's holder speaks an incompatible `router_protocol_version`.
    IncompatibleProtocol {
        instance_id: String,
        expected: u32,
        found: u32,
    },
    /// Postgres was slow or unreachable and no cached route is available.
    StoreUnavailable(String),
}

#[derive(Clone)]
struct CachedRoute {
    target: HolderTarget,
    fetched_at: Instant,
}

/// Verify Postgres schema compatibility (`check_schema`) and confirm no live
/// `server_process` rows speak an incompatible `router_protocol_version`.
///
/// Called at router startup before binding listeners so version/schema
/// mismatches fail loudly.
///
/// # Errors
/// Returns `Error::SchemaMismatch` (or `Error::Internal`) if the Postgres
/// schema checksum does not match, or `Error::Internal` if any live
/// `server_process` row has a different `router_protocol_version`.
pub async fn check_startup_compatibility(pool: &PgPool, expected_protocol: u32) -> Result<()> {
    check_schema(pool).await?;
    let incompatible = incompatible_server_processes(pool, expected_protocol).await?;
    if !incompatible.is_empty() {
        let summary = incompatible
            .iter()
            .map(|p| format!("{} (v{})", p.instance_id, p.router_protocol_version))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(Error::Internal(format!(
            "incompatible router_protocol_version: router expects v{expected_protocol}, \
             but live server_process rows report: {summary}"
        )));
    }
    Ok(())
}

/// Two-step holder resolver with a short-lived in-memory cache.
pub struct HolderResolver {
    pool: PgPool,
    cache_ttl: Duration,
    expected_protocol: u32,
    build_commit: Option<String>,
    cache: RwLock<HashMap<String, CachedRoute>>,
}

impl HolderResolver {
    /// Create a new [`HolderResolver`] using [`ROUTER_PROTOCOL_VERSION`].
    #[must_use]
    pub fn new(pool: PgPool, cache_ttl: Duration, build_commit: Option<String>) -> Self {
        Self::with_protocol_version(pool, cache_ttl, ROUTER_PROTOCOL_VERSION, build_commit)
    }

    /// Create a [`HolderResolver`] with an explicit expected protocol version
    /// (used in tests for mismatch scenarios).
    #[must_use]
    pub fn with_protocol_version(
        pool: PgPool,
        cache_ttl: Duration,
        expected_protocol: u32,
        build_commit: Option<String>,
    ) -> Self {
        Self {
            pool,
            cache_ttl,
            expected_protocol,
            build_commit,
            cache: RwLock::new(HashMap::new()),
        }
    }

    /// Expected `X-Intent-Router-Protocol` version.
    #[must_use]
    pub const fn expected_protocol(&self) -> u32 {
        self.expected_protocol
    }

    /// Resolve `tenant`'s live holder, using the in-memory cache when fresh.
    ///
    /// If Postgres is slow/unreachable and a cached route exists, returns the
    /// stale cached route so new upgrades can keep landing while Postgres
    /// recovers (R0 §3).
    pub async fn lookup(&self, tenant: &str) -> HolderLookup {
        if let Some(cached) = self.cached_entry(tenant) {
            if cached.fetched_at.elapsed() < self.cache_ttl {
                return HolderLookup::Live(cached.target);
            }
        }
        let fresh = self.lookup_fresh(tenant).await;
        match fresh {
            HolderLookup::StoreUnavailable(err) => {
                if let Some(stale) = self.cached_entry(tenant) {
                    tracing::warn!(
                        tenant,
                        instance = %stale.target.instance_id,
                        %err,
                        "postgres lookup failed; serving stale cached route"
                    );
                    HolderLookup::Live(stale.target)
                } else {
                    HolderLookup::StoreUnavailable(err)
                }
            }
            other => other,
        }
    }

    /// Bypass the cache and query Postgres directly for `tenant`'s live holder.
    pub async fn lookup_fresh(&self, tenant: &str) -> HolderLookup {
        let Ok(tid) = TenantId::new(tenant) else {
            return HolderLookup::NoHolder;
        };
        match live_tenant_holder_process(&self.pool, tid).await {
            Ok(Some(info)) => self.evaluate_process(tenant, info),
            Ok(None) => {
                self.invalidate(tenant);
                HolderLookup::NoHolder
            }
            Err(err) => HolderLookup::StoreUnavailable(err.to_string()),
        }
    }

    /// Drop any cached route for `tenant`.
    pub fn invalidate(&self, tenant: &str) {
        self.cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(tenant);
    }

    fn cached_entry(&self, tenant: &str) -> Option<CachedRoute> {
        self.cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(tenant)
            .cloned()
    }

    fn evaluate_process(&self, tenant: &str, info: ServerProcessInfo) -> HolderLookup {
        if info.router_protocol_version != self.expected_protocol {
            tracing::error!(
                tenant,
                instance = %info.instance_id,
                server_protocol = info.router_protocol_version,
                router_protocol = self.expected_protocol,
                "refusing to route to server with incompatible router_protocol_version"
            );
            self.invalidate(tenant);
            return HolderLookup::IncompatibleProtocol {
                instance_id: info.instance_id,
                expected: self.expected_protocol,
                found: info.router_protocol_version,
            };
        }
        if let Some(router_commit) = &self.build_commit {
            if !router_commit.is_empty()
                && !info.build_commit.is_empty()
                && router_commit != &info.build_commit
            {
                tracing::warn!(
                    tenant,
                    instance = %info.instance_id,
                    router_commit,
                    server_commit = %info.build_commit,
                    "router and server build_commit differ (rolling deploy); continuing to route"
                );
            }
        }
        let target = HolderTarget {
            instance_id: info.instance_id,
            internal_addr: info.internal_addr,
            build_commit: info.build_commit,
        };
        self.cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                tenant.to_owned(),
                CachedRoute {
                    target: target.clone(),
                    fetched_at: Instant::now(),
                },
            );
        HolderLookup::Live(target)
    }
}
