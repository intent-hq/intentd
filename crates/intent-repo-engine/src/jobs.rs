//! Lease-guarded background maintenance jobs for [`RepoEngine`] (A3d-R8).
//!
//! Coordinates per-repository compaction / weekly full repack and per-tenant
//! retention, orphan sweep, unused-repository deletion, tenant deletion, and
//! quota upkeep across multiple replicas (both standalone `intentd-repos` and
//! in-process `intentd-server`) using the unified `lease` table through the
//! narrow `repos.*`-scoped lease functions.

use std::collections::HashSet;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use intent_object_store::{ObjectStore, TenantId, TenantStore};
use tokio::sync::watch;

use crate::engine::RepoEngine;
use crate::maintenance::{
    needs_full_repack_now, needs_geometric_compaction, CompactionConfig, CompactionReport,
    FullRepackReport, RetentionConfig,
};
use crate::ref_store::{RefStore, RepoLease, RepositoryState};

static HOLDER_SEQ: AtomicU64 = AtomicU64::new(1);

/// Lease scope for per-repository compaction and weekly full repack (key = `repo_id`).
pub const SCOPE_COMPACT: &str = "repos.compact";
/// Lease scope for per-tenant retired-pack retention deletion (key = `""`).
pub const SCOPE_RETENTION: &str = "repos.retention";
/// Lease scope for per-tenant daily orphan pack sweep (key = `""`).
pub const SCOPE_ORPHAN_SWEEP: &str = "repos.orphan-sweep";
/// Lease scope for per-tenant unused repository deletion (key = `""`).
pub const SCOPE_DELETE_UNUSED: &str = "repos.delete-unused";
/// Lease scope for per-tenant deleted-tenant repository cleanup (key = `""`).
pub const SCOPE_TENANT_DELETE: &str = "repos.tenant-delete";
/// Lease scope for per-tenant quota counter upkeep (key = `""`).
pub const SCOPE_QUOTA_UPKEEP: &str = "repos.quota-upkeep";

/// Default lease TTL for maintenance jobs (60 s, renewed at half-TTL).
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(60);
/// Default cadence for scanning repositories for compaction / weekly full repack.
pub const DEFAULT_COMPACTION_SCAN_INTERVAL: Duration = Duration::from_secs(60);
/// Default cadence for retired-pack deletion sweeps.
pub const DEFAULT_RETENTION_INTERVAL: Duration = Duration::from_secs(3_600);
/// Default cadence for daily orphan pack sweeps.
pub const DEFAULT_ORPHAN_SWEEP_INTERVAL: Duration = Duration::from_secs(24 * 3_600);
/// Default cadence for daily unused-repository deletion sweeps.
pub const DEFAULT_UNUSED_REPO_INTERVAL: Duration = Duration::from_secs(24 * 3_600);
/// Default cadence for quota counter reconciliation sweeps.
pub const DEFAULT_QUOTA_UPKEEP_INTERVAL: Duration = Duration::from_secs(3_600);

/// Metrics hooks for [`MaintenanceRunner`].
pub trait MaintenanceMetrics: Send + Sync {
    fn record_compaction(&self) {}
    fn record_full_repack(&self) {}
    fn record_retired_packs_deleted(&self, _count: u64) {}
    fn record_orphan_objects_deleted(&self, _count: u64) {}
    fn record_repos_deleted(&self, _count: u64) {}
    fn record_quota_repairs(&self, _count: u64) {}
    fn record_maintenance_error(&self) {}
}

/// No-op [`MaintenanceMetrics`] implementation for callers without a dedicated
/// Prometheus registry (e.g. in-process `intentd-server` before PR 4).
#[derive(Debug, Default)]
pub struct NoopMaintenanceMetrics;

impl MaintenanceMetrics for NoopMaintenanceMetrics {}

/// Strategy for discovering `(active_tenants, deleted_tenants)` on each
/// maintenance tick.
///
/// Defaults to [`RefStore::list_placed_tenants`] unioned with
/// [`MaintenanceConfig::static_tenants`] (compatible with `intentd-repos`'s
/// narrow `SELECT (tenant, status)` grant on `tenant_placement`). Callers with
/// a broader database role (such as in-process `intentd-server`) can plug in a
/// custom discoverer to filter by `tenant_placement.kind` without widening
/// `REPOSITORY_SERVICE_GRANTS`.
#[async_trait]
pub trait TenantDiscoverer: Send + Sync {
    async fn discover(&self) -> crate::Result<(Vec<TenantId>, Vec<TenantId>)>;
}

/// Configuration for [`MaintenanceRunner`].
#[derive(Debug, Clone)]
pub struct MaintenanceConfig {
    pub holder_id: String,
    pub lease_ttl: Duration,
    pub compaction: CompactionConfig,
    pub retention: RetentionConfig,
    pub compaction_scan_interval: Duration,
    pub retention_interval: Duration,
    pub orphan_sweep_interval: Duration,
    pub unused_repo_interval: Duration,
    pub quota_upkeep_interval: Duration,
    /// Additional statically configured tenants (e.g. `INTENTD_POSTGRES_TENANTS`
    /// or `DEFAULT_TENANT`) to union with `tenant_placement` during discovery.
    pub static_tenants: Vec<TenantId>,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let seq = HOLDER_SEQ.fetch_add(1, Ordering::Relaxed);
        Self {
            holder_id: format!("intentd-repos-{}-{nanos}-{seq}", std::process::id()),
            lease_ttl: DEFAULT_LEASE_TTL,
            compaction: CompactionConfig::default(),
            retention: RetentionConfig::default(),
            compaction_scan_interval: DEFAULT_COMPACTION_SCAN_INTERVAL,
            retention_interval: DEFAULT_RETENTION_INTERVAL,
            orphan_sweep_interval: DEFAULT_ORPHAN_SWEEP_INTERVAL,
            unused_repo_interval: DEFAULT_UNUSED_REPO_INTERVAL,
            quota_upkeep_interval: DEFAULT_QUOTA_UPKEEP_INTERVAL,
            static_tenants: Vec::new(),
        }
    }
}

/// Summary of a compaction + weekly repack pass across tenants.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CompactionPassSummary {
    pub compacted_repos: u64,
    pub full_repacked_repos: u64,
    pub skipped_leased: u64,
    pub errors: u64,
}

/// Summary of a per-tenant sweep pass.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SweepSummary {
    pub items_processed: u64,
    pub leases_acquired: u64,
    pub skipped_leased: u64,
    pub errors: u64,
}

/// Lease-guarded background maintenance runner shared between `intentd-repos`
/// and in-process `intentd-server`.
pub struct MaintenanceRunner<R: RefStore> {
    engine: Arc<RepoEngine<R>>,
    object_store: Arc<dyn ObjectStore>,
    metrics: Arc<dyn MaintenanceMetrics>,
    config: MaintenanceConfig,
    discoverer: Option<Arc<dyn TenantDiscoverer>>,
}

impl<R: RefStore + 'static> MaintenanceRunner<R> {
    #[must_use]
    pub fn new<M: MaintenanceMetrics + 'static>(
        engine: Arc<RepoEngine<R>>,
        object_store: Arc<dyn ObjectStore>,
        metrics: Arc<M>,
        config: MaintenanceConfig,
    ) -> Self {
        Self {
            engine,
            object_store,
            metrics,
            config,
            discoverer: None,
        }
    }

    /// Override tenant discovery with a caller-supplied [`TenantDiscoverer`].
    #[must_use]
    pub fn with_discoverer(mut self, discoverer: Arc<dyn TenantDiscoverer>) -> Self {
        self.discoverer = Some(discoverer);
        self
    }

    #[must_use]
    pub fn holder_id(&self) -> &str {
        &self.config.holder_id
    }

    fn tenant_store(&self, tenant: &TenantId) -> TenantStore {
        TenantStore::new(Arc::clone(&self.object_store), tenant.clone())
    }

    /// Runs `work` under a `repos.*` lease on `(tenant, scope, key)` with
    /// background renewal at half-TTL, releasing the lease on completion.
    /// Returns `Ok(None)` when another replica currently holds the lease.
    async fn run_under_lease<T, F, Fut>(
        &self,
        tenant: &TenantId,
        scope: &str,
        key: &str,
        work: F,
    ) -> crate::Result<Option<T>>
    where
        F: FnOnce(RepoLease) -> Fut,
        Fut: Future<Output = crate::Result<T>>,
    {
        let ttl = self.config.lease_ttl;
        let Some(lease) = self
            .engine
            .ref_store()
            .acquire_repo_lease(tenant, scope, key, &self.config.holder_id, ttl)
            .await?
        else {
            return Ok(None);
        };

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let renew_store = Arc::clone(self.engine.ref_store());
        let renew_lease = lease.clone();
        let renew_every = (ttl / 2).max(Duration::from_millis(50));
        let renew_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = tokio::time::sleep(renew_every) => {
                        match renew_store.renew_repo_lease(&renew_lease, ttl).await {
                            Ok(true) => {}
                            Ok(false) => {
                                tracing::warn!(
                                    tenant = %renew_lease.tenant_id,
                                    scope = %renew_lease.scope,
                                    key = %renew_lease.key,
                                    "repository maintenance lease lost during renewal"
                                );
                                break;
                            }
                            Err(err) => {
                                tracing::warn!(
                                    tenant = %renew_lease.tenant_id,
                                    scope = %renew_lease.scope,
                                    key = %renew_lease.key,
                                    %err,
                                    "repository maintenance lease renewal failed"
                                );
                            }
                        }
                    }
                    _ = stop_rx.changed() => break,
                }
            }
        });

        let result = work(lease.clone()).await;

        let _ = stop_tx.send(true);
        let _ = renew_task.await;
        if let Err(err) = self.engine.ref_store().release_repo_lease(&lease).await {
            tracing::warn!(
                tenant = %lease.tenant_id,
                scope = %lease.scope,
                key = %lease.key,
                %err,
                "failed to release repository maintenance lease"
            );
        }

        result.map(Some)
    }

    /// Discovers `(active_tenants, deleted_tenants)` by unioning cluster-scoped
    /// `tenant_placement` rows with `config.static_tenants` (never issuing
    /// cross-shard scans over tenant tables).
    ///
    /// # Errors
    /// Propagates store errors.
    pub async fn discover_tenants(&self) -> crate::Result<(Vec<TenantId>, Vec<TenantId>)> {
        if let Some(ref discoverer) = self.discoverer {
            return discoverer.discover().await;
        }
        let placed = self.engine.ref_store().list_placed_tenants().await?;
        let mut seen_active = HashSet::new();
        let mut seen_deleted = HashSet::new();
        let mut active = Vec::new();
        let mut deleted = Vec::new();
        for p in placed {
            let Ok(tid) = TenantId::from_postgres_tenant(&p.tenant_id) else {
                continue;
            };
            if p.status == "deleted" {
                if seen_deleted.insert(tid.raw_id().to_owned()) {
                    deleted.push(tid);
                }
            } else if seen_active.insert(tid.raw_id().to_owned()) {
                active.push(tid);
            }
        }
        for tid in &self.config.static_tenants {
            if !seen_deleted.contains(tid.raw_id()) && seen_active.insert(tid.raw_id().to_owned()) {
                active.push(tid.clone());
            }
        }
        Ok((active, deleted))
    }

    /// Runs geometric compaction for one repository under `("repos.compact", repo_id)`.
    /// Returns `Ok(None)` if another replica holds the compaction lease.
    ///
    /// # Errors
    /// Propagates engine or store errors.
    pub async fn run_repo_compaction_for(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> crate::Result<Option<CompactionReport>> {
        let store = self.tenant_store(tenant);
        let cfg = self.config.compaction.clone();
        let repo_id_owned = repo_id.to_owned();
        let engine = Arc::clone(&self.engine);
        let res = self
            .run_under_lease(tenant, SCOPE_COMPACT, repo_id, move |lease| async move {
                engine
                    .compact_repository(&store, &repo_id_owned, &cfg, Some(&lease))
                    .await
            })
            .await?;
        if let Some(ref report) = res {
            if report.compacted {
                self.metrics.record_compaction();
            }
        }
        Ok(res)
    }

    /// Runs a full repack (with connectivity check) for one repository under
    /// `("repos.compact", repo_id)`. When `force` is false, checks
    /// `full_repack_interval` first.
    ///
    /// # Errors
    /// Propagates engine or store errors.
    pub async fn run_repo_full_repack_for(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        force: bool,
    ) -> crate::Result<Option<FullRepackReport>> {
        let store = self.tenant_store(tenant);
        let repo_id_owned = repo_id.to_owned();
        let engine = Arc::clone(&self.engine);
        let interval = self.config.compaction.full_repack_interval;
        let res = self
            .run_under_lease(tenant, SCOPE_COMPACT, repo_id, move |lease| async move {
                if !force {
                    let Some(repo) = engine
                        .ref_store()
                        .get_repository(store.tenant(), &repo_id_owned)
                        .await?
                    else {
                        return Ok(FullRepackReport {
                            repacked: false,
                            retired_packs: 0,
                            new_pack_sha: None,
                            new_pack_bytes: 0,
                        });
                    };
                    if !needs_full_repack_now(&repo, interval) {
                        return Ok(FullRepackReport {
                            repacked: false,
                            retired_packs: 0,
                            new_pack_sha: None,
                            new_pack_bytes: 0,
                        });
                    }
                }
                engine
                    .full_repack_repository(&store, &repo_id_owned, Some(&lease))
                    .await
            })
            .await?;
        if let Some(ref report) = res {
            if report.repacked {
                self.metrics.record_full_repack();
            }
        }
        Ok(res)
    }

    /// Scans all repositories of `tenants` and runs geometric compaction and
    /// due weekly full repacks under per-repository `"repos.compact"` leases.
    pub async fn run_compaction_pass(&self, tenants: &[TenantId]) -> CompactionPassSummary {
        let mut summary = CompactionPassSummary::default();
        for tenant in tenants {
            let repos = match self.engine.ref_store().list_repositories(tenant).await {
                Ok(r) => r,
                Err(err) => {
                    tracing::warn!(tenant = %tenant.raw_id(), %err, "list_repositories failed");
                    self.metrics.record_maintenance_error();
                    summary.errors += 1;
                    continue;
                }
            };
            for repo in repos {
                if repo.state != RepositoryState::Ready {
                    continue;
                }
                let repack_due =
                    needs_full_repack_now(&repo, self.config.compaction.full_repack_interval);
                if repack_due {
                    match self
                        .run_repo_full_repack_for(tenant, &repo.repo_id, false)
                        .await
                    {
                        Ok(Some(rep)) if rep.repacked => {
                            summary.full_repacked_repos += 1;
                            continue;
                        }
                        Ok(Some(_)) => {}
                        Ok(None) => {
                            summary.skipped_leased += 1;
                            continue;
                        }
                        Err(err) => {
                            tracing::warn!(
                                tenant = %tenant.raw_id(),
                                repo_id = %repo.repo_id,
                                %err,
                                "weekly full repack failed"
                            );
                            self.metrics.record_maintenance_error();
                            summary.errors += 1;
                            continue;
                        }
                    }
                }

                // Pre-check pack thresholds before acquiring a DB lease to avoid
                // write churn on idle repositories.
                match self
                    .engine
                    .ref_store()
                    .list_live_packs(tenant, &repo.repo_id)
                    .await
                {
                    Ok(packs) if !needs_geometric_compaction(&packs, &self.config.compaction) => {
                        continue;
                    }
                    Ok(_) => {}
                    Err(err) => {
                        tracing::warn!(
                            tenant = %tenant.raw_id(),
                            repo_id = %repo.repo_id,
                            %err,
                            "list_live_packs failed during compaction scan"
                        );
                        self.metrics.record_maintenance_error();
                        summary.errors += 1;
                        continue;
                    }
                }

                match self.run_repo_compaction_for(tenant, &repo.repo_id).await {
                    Ok(Some(rep)) if rep.compacted => summary.compacted_repos += 1,
                    Ok(Some(_)) => {}
                    Ok(None) => summary.skipped_leased += 1,
                    Err(err) => {
                        tracing::warn!(
                            tenant = %tenant.raw_id(),
                            repo_id = %repo.repo_id,
                            %err,
                            "geometric compaction failed"
                        );
                        self.metrics.record_maintenance_error();
                        summary.errors += 1;
                    }
                }
            }
        }
        summary
    }

    /// Runs retired-pack deletion (> 7 days) for each tenant under `"repos.retention"`.
    pub async fn run_retention_pass(&self, tenants: &[TenantId]) -> SweepSummary {
        let mut summary = SweepSummary::default();
        for tenant in tenants {
            let store = self.tenant_store(tenant);
            let engine = Arc::clone(&self.engine);
            let age = self.config.retention.retired_pack_retention;
            let limit = self.config.retention.retired_pack_batch_limit;
            match self
                .run_under_lease(tenant, SCOPE_RETENTION, "", move |_lease| async move {
                    engine.sweep_retired_packs(&store, age, limit).await
                })
                .await
            {
                Ok(Some(n)) => {
                    summary.leases_acquired += 1;
                    summary.items_processed += n;
                    self.metrics.record_retired_packs_deleted(n);
                }
                Ok(None) => summary.skipped_leased += 1,
                Err(err) => {
                    tracing::warn!(tenant = %tenant.raw_id(), %err, "retired-pack sweep failed");
                    self.metrics.record_maintenance_error();
                    summary.errors += 1;
                }
            }
        }
        summary
    }

    /// Runs daily orphan pack sweep (> 24 h) for each tenant under `"repos.orphan-sweep"`.
    pub async fn run_orphan_sweep_pass(
        &self,
        tenants: &[TenantId],
        now: SystemTime,
    ) -> SweepSummary {
        let mut summary = SweepSummary::default();
        for tenant in tenants {
            let store = self.tenant_store(tenant);
            let engine = Arc::clone(&self.engine);
            let min_age = self.config.retention.orphan_min_age;
            match self
                .run_under_lease(tenant, SCOPE_ORPHAN_SWEEP, "", move |_lease| async move {
                    engine.sweep_orphan_packs(&store, min_age, now).await
                })
                .await
            {
                Ok(Some(n)) => {
                    summary.leases_acquired += 1;
                    summary.items_processed += n;
                    self.metrics.record_orphan_objects_deleted(n);
                }
                Ok(None) => summary.skipped_leased += 1,
                Err(err) => {
                    tracing::warn!(tenant = %tenant.raw_id(), %err, "orphan sweep failed");
                    self.metrics.record_maintenance_error();
                    summary.errors += 1;
                }
            }
        }
        summary
    }

    /// Runs unused-repository deletion (> 30 d) for each tenant under `"repos.delete-unused"`.
    pub async fn run_unused_repo_deletion_pass(&self, tenants: &[TenantId]) -> SweepSummary {
        let mut summary = SweepSummary::default();
        for tenant in tenants {
            let store = self.tenant_store(tenant);
            let engine = Arc::clone(&self.engine);
            let unused_for = self.config.retention.unused_repo_retention;
            match self
                .run_under_lease(tenant, SCOPE_DELETE_UNUSED, "", move |_lease| async move {
                    engine.sweep_unused_repositories(&store, unused_for).await
                })
                .await
            {
                Ok(Some(n)) => {
                    summary.leases_acquired += 1;
                    summary.items_processed += n;
                    self.metrics.record_repos_deleted(n);
                }
                Ok(None) => summary.skipped_leased += 1,
                Err(err) => {
                    tracing::warn!(tenant = %tenant.raw_id(), %err, "unused-repo sweep failed");
                    self.metrics.record_maintenance_error();
                    summary.errors += 1;
                }
            }
        }
        summary
    }

    /// Runs per-writer tenant deletion (`tenants/<t>/repos/` only) for deleted
    /// tenants under `"repos.tenant-delete"`.
    pub async fn run_tenant_deletion_pass(&self, deleted_tenants: &[TenantId]) -> SweepSummary {
        let mut summary = SweepSummary::default();
        for tenant in deleted_tenants {
            let store = self.tenant_store(tenant);
            let engine = Arc::clone(&self.engine);
            match self
                .run_under_lease(tenant, SCOPE_TENANT_DELETE, "", move |_lease| async move {
                    engine.delete_tenant_repos(&store).await
                })
                .await
            {
                Ok(Some(report)) => {
                    summary.leases_acquired += 1;
                    summary.items_processed += report.rows_deleted;
                    self.metrics.record_repos_deleted(report.rows_deleted);
                }
                Ok(None) => summary.skipped_leased += 1,
                Err(err) => {
                    tracing::warn!(tenant = %tenant.raw_id(), %err, "tenant repo deletion failed");
                    self.metrics.record_maintenance_error();
                    summary.errors += 1;
                }
            }
        }
        summary
    }

    /// Reconciles `repository.bytes_stored` quota counters for each tenant under `"repos.quota-upkeep"`.
    pub async fn run_quota_upkeep_pass(&self, tenants: &[TenantId]) -> SweepSummary {
        let mut summary = SweepSummary::default();
        for tenant in tenants {
            let engine = Arc::clone(&self.engine);
            let tid = tenant.clone();
            match self
                .run_under_lease(tenant, SCOPE_QUOTA_UPKEEP, "", move |_lease| async move {
                    engine.ref_store().reconcile_quota_counters(&tid).await
                })
                .await
            {
                Ok(Some(n)) => {
                    summary.leases_acquired += 1;
                    summary.items_processed += n;
                    self.metrics.record_quota_repairs(n);
                }
                Ok(None) => summary.skipped_leased += 1,
                Err(err) => {
                    tracing::warn!(tenant = %tenant.raw_id(), %err, "quota upkeep failed");
                    self.metrics.record_maintenance_error();
                    summary.errors += 1;
                }
            }
        }
        summary
    }

    /// Runs the background maintenance loop until `shutdown` resolves.
    pub async fn serve(self: Arc<Self>, shutdown: impl Future<Output = ()>) {
        let mut compaction_tick = tokio::time::interval(self.config.compaction_scan_interval);
        let mut retention_tick = tokio::time::interval(self.config.retention_interval);
        let mut orphan_tick = tokio::time::interval(self.config.orphan_sweep_interval);
        let mut unused_tick = tokio::time::interval(self.config.unused_repo_interval);
        let mut quota_tick = tokio::time::interval(self.config.quota_upkeep_interval);

        compaction_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        retention_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        orphan_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        unused_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        quota_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                () = &mut shutdown => {
                    tracing::info!("stopping repository maintenance loop");
                    break;
                }
                _ = compaction_tick.tick() => {
                    match self.discover_tenants().await {
                        Ok((active, _)) => {
                            let _ = self.run_compaction_pass(&active).await;
                        }
                        Err(err) => {
                            tracing::warn!(%err, "discover_tenants failed for compaction tick");
                            self.metrics.record_maintenance_error();
                        }
                    }
                }
                _ = retention_tick.tick() => {
                    match self.discover_tenants().await {
                        Ok((active, _)) => {
                            let _ = self.run_retention_pass(&active).await;
                        }
                        Err(err) => {
                            tracing::warn!(%err, "discover_tenants failed for retention tick");
                            self.metrics.record_maintenance_error();
                        }
                    }
                }
                _ = orphan_tick.tick() => {
                    match self.discover_tenants().await {
                        Ok((active, _)) => {
                            let _ = self.run_orphan_sweep_pass(&active, SystemTime::now()).await;
                        }
                        Err(err) => {
                            tracing::warn!(%err, "discover_tenants failed for orphan sweep tick");
                            self.metrics.record_maintenance_error();
                        }
                    }
                }
                _ = unused_tick.tick() => {
                    match self.discover_tenants().await {
                        Ok((active, deleted)) => {
                            let _ = self.run_unused_repo_deletion_pass(&active).await;
                            if !deleted.is_empty() {
                                let _ = self.run_tenant_deletion_pass(&deleted).await;
                            }
                        }
                        Err(err) => {
                            tracing::warn!(%err, "discover_tenants failed for unused-repo tick");
                            self.metrics.record_maintenance_error();
                        }
                    }
                }
                _ = quota_tick.tick() => {
                    match self.discover_tenants().await {
                        Ok((active, _)) => {
                            let _ = self.run_quota_upkeep_pass(&active).await;
                        }
                        Err(err) => {
                            tracing::warn!(%err, "discover_tenants failed for quota upkeep tick");
                            self.metrics.record_maintenance_error();
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EngineConfig;
    use crate::ref_store::{InMemoryRefStore, PlacedTenant};
    use intent_object_store::FsObjectStore;

    struct FixedDiscoverer {
        active: Vec<TenantId>,
        deleted: Vec<TenantId>,
    }

    #[async_trait]
    impl TenantDiscoverer for FixedDiscoverer {
        async fn discover(&self) -> crate::Result<(Vec<TenantId>, Vec<TenantId>)> {
            Ok((self.active.clone(), self.deleted.clone()))
        }
    }

    #[tokio::test]
    async fn discover_tenants_unions_static_and_supports_custom_discoverer() {
        let dir = tempfile::tempdir().expect("tempdir");
        let refs = Arc::new(InMemoryRefStore::new());
        refs.set_placed_tenants(vec![
            PlacedTenant {
                tenant_id: "placed-active".to_owned(),
                status: "active".to_owned(),
            },
            PlacedTenant {
                tenant_id: "placed-deleted".to_owned(),
                status: "deleted".to_owned(),
            },
        ]);
        let engine = Arc::new(
            RepoEngine::new(
                refs,
                EngineConfig::new(dir.path().join("cache"), dir.path().join("pre-receive")),
            )
            .expect("engine"),
        );
        let obj: Arc<dyn ObjectStore> = Arc::new(FsObjectStore::new(dir.path().join("objects")));

        let default_runner = MaintenanceRunner::new(
            Arc::clone(&engine),
            Arc::clone(&obj),
            Arc::new(NoopMaintenanceMetrics),
            MaintenanceConfig {
                static_tenants: vec![
                    TenantId::from_postgres_tenant("static-only").unwrap(),
                    TenantId::from_postgres_tenant("placed-deleted").unwrap(),
                ],
                ..MaintenanceConfig::default()
            },
        );
        let (active, deleted) = default_runner.discover_tenants().await.expect("discover");
        let active_ids: Vec<&str> = active.iter().map(TenantId::raw_id).collect();
        let deleted_ids: Vec<&str> = deleted.iter().map(TenantId::raw_id).collect();
        assert_eq!(active_ids, vec!["placed-active", "static-only"]);
        assert_eq!(deleted_ids, vec!["placed-deleted"]);

        let custom_runner = MaintenanceRunner::new(
            engine,
            obj,
            Arc::new(NoopMaintenanceMetrics),
            MaintenanceConfig::default(),
        )
        .with_discoverer(Arc::new(FixedDiscoverer {
            active: vec![TenantId::from_postgres_tenant("only-self-hosted").unwrap()],
            deleted: Vec::new(),
        }));
        let (custom_active, custom_deleted) = custom_runner
            .discover_tenants()
            .await
            .expect("discover custom");
        assert_eq!(
            custom_active
                .iter()
                .map(TenantId::raw_id)
                .collect::<Vec<_>>(),
            vec!["only-self-hosted"]
        );
        assert!(custom_deleted.is_empty());
    }
}
