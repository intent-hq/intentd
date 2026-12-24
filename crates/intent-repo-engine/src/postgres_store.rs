//! Postgres [`RefStore`] adapter backed by [`intent_store::postgres::RepositoryStore`].

use std::time::Duration;

use async_trait::async_trait;
use intent_core::Error as CoreError;
use intent_object_store::TenantId;
use intent_store::postgres::{self as pg, RepositoryStore, TenantId as PgTenantId};
use time::OffsetDateTime;

use crate::error::{EngineError, Result};
use crate::ref_store::{
    CommitPushOutcome, CreateRepoWithStateOutcome, EnsureRepository, EnsureRepositoryOutcome,
    InsertPackOutcome, NewRepositoryPack, PlacedTenant, RefConflict, RefExpectation, RefStore,
    RefUpdate, RefUpdateOutcome, RepoLease, RepositoryPackRecord, RepositoryRecord,
    RepositoryRefRecord, RepositoryState,
};

/// Adapter exposing [`intent_store::postgres::RepositoryStore`] as a [`RefStore`].
#[derive(Clone)]
pub struct PostgresRefStore {
    inner: RepositoryStore,
}

impl PostgresRefStore {
    #[must_use]
    pub fn new(inner: RepositoryStore) -> Self {
        Self { inner }
    }

    #[must_use]
    pub fn inner(&self) -> &RepositoryStore {
        &self.inner
    }
}

fn pg_tenant(tenant: &TenantId) -> Result<PgTenantId> {
    PgTenantId::new(tenant.raw_id())
        .map_err(|e| EngineError::InvalidInput(format!("invalid tenant id: {e}")))
}

fn map_err(err: CoreError) -> EngineError {
    match err {
        CoreError::NotFound(m) => EngineError::NotFound(m),
        CoreError::NotOwner(m) => EngineError::Fenced(m),
        CoreError::LeaseLost(m) => EngineError::LeaseLost(m),
        CoreError::InvalidParams(m) => EngineError::InvalidInput(m),
        other => EngineError::Internal(other.to_string()),
    }
}

fn map_state(s: pg::RepositoryState) -> RepositoryState {
    match s {
        pg::RepositoryState::Ready => RepositoryState::Ready,
        pg::RepositoryState::Deleting => RepositoryState::Deleting,
    }
}

fn map_repo(r: pg::RepositoryRecord) -> RepositoryRecord {
    RepositoryRecord {
        tenant_id: r.tenant_id,
        repo_id: r.repo_id,
        provider: r.provider,
        host: r.host,
        owner: r.owner,
        name: r.name,
        hub_key: r.hub_key,
        remote_url: r.remote_url,
        default_branch: r.default_branch,
        bytes_stored: r.bytes_stored,
        state: map_state(r.state),
        created_at: r.created_at,
        last_full_repack_at: r.last_full_repack_at,
        unused_since: r.unused_since,
    }
}

fn to_pg_lease(l: &RepoLease) -> pg::RepoLease {
    pg::RepoLease {
        tenant_id: l.tenant_id.clone(),
        scope: l.scope.clone(),
        key: l.key.clone(),
        holder: l.holder.clone(),
        lease_id: l.lease_id.clone(),
        token: l.token,
    }
}

fn map_lease(l: pg::RepoLease) -> RepoLease {
    RepoLease {
        tenant_id: l.tenant_id,
        scope: l.scope,
        key: l.key,
        holder: l.holder,
        lease_id: l.lease_id,
        token: l.token,
    }
}

fn map_pack(p: pg::RepositoryPackRecord) -> RepositoryPackRecord {
    RepositoryPackRecord {
        tenant_id: p.tenant_id,
        repo_id: p.repo_id,
        pack_sha: p.pack_sha,
        bytes: p.bytes,
        objects: p.objects,
        generation: p.generation,
        created_at: p.created_at,
        retired_at: p.retired_at,
    }
}

fn map_ref(r: pg::RepositoryRefRecord) -> RepositoryRefRecord {
    RepositoryRefRecord {
        tenant_id: r.tenant_id,
        repo_id: r.repo_id,
        name: r.name,
        target: r.target,
        updated_at: r.updated_at,
    }
}

fn to_pg_ensure(input: &EnsureRepository) -> pg::EnsureRepository {
    pg::EnsureRepository {
        repo_id: input.repo_id.clone(),
        provider: input.provider.clone(),
        host: input.host.clone(),
        owner: input.owner.clone(),
        name: input.name.clone(),
        hub_key: input.hub_key.clone(),
        remote_url: input.remote_url.clone(),
        default_branch: input.default_branch.clone(),
    }
}

fn to_pg_pack(p: &NewRepositoryPack) -> pg::NewRepositoryPack {
    pg::NewRepositoryPack {
        pack_sha: p.pack_sha.clone(),
        bytes: p.bytes,
        objects: p.objects,
        generation: p.generation,
    }
}

fn to_pg_update(u: &RefUpdate) -> pg::RefUpdate {
    pg::RefUpdate {
        name: u.name.clone(),
        expected: match &u.expected {
            RefExpectation::Absent => pg::RefExpectation::Absent,
            RefExpectation::Exact(v) => pg::RefExpectation::Exact(v.clone()),
            RefExpectation::Any => pg::RefExpectation::Any,
        },
        new_target: u.new_target.clone(),
    }
}

fn map_conflict(c: pg::RefConflict) -> RefConflict {
    RefConflict {
        name: c.name,
        expected: match c.expected {
            pg::RefExpectation::Absent => RefExpectation::Absent,
            pg::RefExpectation::Exact(v) => RefExpectation::Exact(v),
            pg::RefExpectation::Any => RefExpectation::Any,
        },
        actual: c.actual,
    }
}

#[async_trait]
impl RefStore for PostgresRefStore {
    async fn ensure_repository(
        &self,
        tenant: &TenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
    ) -> Result<EnsureRepositoryOutcome> {
        let t = pg_tenant(tenant)?;
        let out = self
            .inner
            .ensure_repository(&t, &to_pg_ensure(input), max_repos)
            .await
            .map_err(map_err)?;
        Ok(match out {
            pg::EnsureRepositoryOutcome::Created(r) => {
                EnsureRepositoryOutcome::Created(map_repo(r))
            }
            pg::EnsureRepositoryOutcome::Existing(r) => {
                EnsureRepositoryOutcome::Existing(map_repo(r))
            }
            pg::EnsureRepositoryOutcome::QuotaExceeded { active_repos } => {
                EnsureRepositoryOutcome::QuotaExceeded { active_repos }
            }
        })
    }

    async fn get_repository(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Option<RepositoryRecord>> {
        let t = pg_tenant(tenant)?;
        let rec = self
            .inner
            .get_repository(&t, repo_id)
            .await
            .map_err(map_err)?;
        Ok(rec.map(map_repo))
    }

    async fn get_repository_by_hub_key(
        &self,
        tenant: &TenantId,
        hub_key: &str,
    ) -> Result<Option<RepositoryRecord>> {
        let t = pg_tenant(tenant)?;
        let rec = self
            .inner
            .get_repository_by_hub_key(&t, hub_key)
            .await
            .map_err(map_err)?;
        Ok(rec.map(map_repo))
    }

    async fn list_live_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let t = pg_tenant(tenant)?;
        let packs = self
            .inner
            .list_live_packs(&t, repo_id)
            .await
            .map_err(map_err)?;
        Ok(packs.into_iter().map(map_pack).collect())
    }

    async fn insert_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack: &NewRepositoryPack,
        max_bytes: Option<u64>,
    ) -> Result<InsertPackOutcome> {
        let t = pg_tenant(tenant)?;
        let out = self
            .inner
            .insert_pack(&t, repo_id, &to_pg_pack(pack), max_bytes)
            .await
            .map_err(map_err)?;
        Ok(match out {
            pg::InsertPackOutcome::Inserted(p) => InsertPackOutcome::Inserted(map_pack(p)),
            pg::InsertPackOutcome::AlreadyExists(p) => {
                InsertPackOutcome::AlreadyExists(map_pack(p))
            }
            pg::InsertPackOutcome::QuotaExceeded { used_bytes } => {
                InsertPackOutcome::QuotaExceeded { used_bytes }
            }
        })
    }

    async fn list_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
    ) -> Result<Vec<RepositoryRefRecord>> {
        let t = pg_tenant(tenant)?;
        let refs = self
            .inner
            .list_refs_by_prefix(&t, repo_id, prefix)
            .await
            .map_err(map_err)?;
        Ok(refs.into_iter().map(map_ref).collect())
    }

    async fn update_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        updates: &[RefUpdate],
    ) -> Result<RefUpdateOutcome> {
        let t = pg_tenant(tenant)?;
        let pg_updates: Vec<pg::RefUpdate> = updates.iter().map(to_pg_update).collect();
        let out = self
            .inner
            .update_refs(&t, repo_id, tenant_lease_epoch, &pg_updates)
            .await
            .map_err(map_err)?;
        Ok(match out {
            pg::RefUpdateOutcome::Applied => RefUpdateOutcome::Applied,
            pg::RefUpdateOutcome::Conflict(c) => RefUpdateOutcome::Conflict(map_conflict(c)),
        })
    }

    async fn verify_lease(&self, tenant: &TenantId, tenant_lease_epoch: i64) -> Result<()> {
        let t = pg_tenant(tenant)?;
        self.inner
            .verify_lease(&t, tenant_lease_epoch)
            .await
            .map_err(map_err)
    }

    async fn create_repository_with_initial_state(
        &self,
        tenant: &TenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
        tenant_lease_epoch: i64,
        packs: &[NewRepositoryPack],
        max_bytes: Option<u64>,
        initial_refs: &[(String, String)],
    ) -> Result<CreateRepoWithStateOutcome> {
        let t = pg_tenant(tenant)?;
        let pg_packs: Vec<pg::NewRepositoryPack> = packs.iter().map(to_pg_pack).collect();
        let out = self
            .inner
            .create_repository_with_initial_state(
                &t,
                &to_pg_ensure(input),
                max_repos,
                tenant_lease_epoch,
                &pg_packs,
                max_bytes,
                initial_refs,
            )
            .await
            .map_err(map_err)?;
        Ok(match out {
            pg::CreateRepoWithStateOutcome::Created(r) => {
                CreateRepoWithStateOutcome::Created(map_repo(r))
            }
            pg::CreateRepoWithStateOutcome::Existing(r) => {
                CreateRepoWithStateOutcome::Existing(map_repo(r))
            }
            pg::CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos } => {
                CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos }
            }
            pg::CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes } => {
                CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes }
            }
        })
    }

    async fn commit_push(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        packs: &[NewRepositoryPack],
        max_bytes: Option<u64>,
        updates: &[RefUpdate],
    ) -> Result<CommitPushOutcome> {
        let t = pg_tenant(tenant)?;
        let pg_packs: Vec<pg::NewRepositoryPack> = packs.iter().map(to_pg_pack).collect();
        let pg_updates: Vec<pg::RefUpdate> = updates.iter().map(to_pg_update).collect();
        let out = self
            .inner
            .commit_push(
                &t,
                repo_id,
                tenant_lease_epoch,
                &pg_packs,
                max_bytes,
                &pg_updates,
            )
            .await
            .map_err(map_err)?;
        Ok(match out {
            pg::CommitPushOutcome::Applied => CommitPushOutcome::Applied,
            pg::CommitPushOutcome::Conflict(c) => CommitPushOutcome::Conflict(map_conflict(c)),
            pg::CommitPushOutcome::QuotaExceeded { used_bytes } => {
                CommitPushOutcome::QuotaExceeded { used_bytes }
            }
        })
    }

    async fn delete_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: Option<i64>,
    ) -> Result<u64> {
        let t = pg_tenant(tenant)?;
        self.inner
            .delete_refs_by_prefix(&t, repo_id, prefix, tenant_lease_epoch)
            .await
            .map_err(map_err)
    }

    async fn retire_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_shas: &[String],
        replacement: Option<&NewRepositoryPack>,
        lease: Option<&RepoLease>,
    ) -> Result<u64> {
        let t = pg_tenant(tenant)?;
        let pg_rep = replacement.map(to_pg_pack);
        let pg_lease = lease.map(to_pg_lease);
        self.inner
            .retire_packs_guarded(&t, repo_id, pack_shas, pg_rep.as_ref(), pg_lease.as_ref())
            .await
            .map_err(map_err)
    }

    async fn list_placed_tenants(&self) -> Result<Vec<PlacedTenant>> {
        let tenants = self.inner.list_placed_tenants().await.map_err(map_err)?;
        Ok(tenants
            .into_iter()
            .map(|p| PlacedTenant {
                tenant_id: p.tenant_id,
                kind: p.kind,
                status: p.status,
            })
            .collect())
    }

    async fn list_repositories(&self, tenant: &TenantId) -> Result<Vec<RepositoryRecord>> {
        let t = pg_tenant(tenant)?;
        let repos = self.inner.list_repositories(&t).await.map_err(map_err)?;
        Ok(repos.into_iter().map(map_repo).collect())
    }

    async fn list_all_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let t = pg_tenant(tenant)?;
        let packs = self
            .inner
            .list_all_packs(&t, repo_id)
            .await
            .map_err(map_err)?;
        Ok(packs.into_iter().map(map_pack).collect())
    }

    async fn snapshot_refs_and_live_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<(Vec<RepositoryRefRecord>, Vec<RepositoryPackRecord>)> {
        let t = pg_tenant(tenant)?;
        let (refs, packs) = self
            .inner
            .snapshot_refs_and_live_packs(&t, repo_id)
            .await
            .map_err(map_err)?;
        Ok((
            refs.into_iter().map(map_ref).collect(),
            packs.into_iter().map(map_pack).collect(),
        ))
    }

    async fn list_expired_retired_packs(
        &self,
        tenant: &TenantId,
        older_than: Duration,
        limit: u32,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let t = pg_tenant(tenant)?;
        let packs = self
            .inner
            .list_expired_retired_packs(&t, older_than, limit)
            .await
            .map_err(map_err)?;
        Ok(packs.into_iter().map(map_pack).collect())
    }

    async fn delete_retired_pack_row(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_sha: &str,
    ) -> Result<bool> {
        let t = pg_tenant(tenant)?;
        self.inner
            .delete_retired_pack_row(&t, repo_id, pack_sha)
            .await
            .map_err(map_err)
    }

    async fn record_full_repack(&self, tenant: &TenantId, repo_id: &str) -> Result<()> {
        let t = pg_tenant(tenant)?;
        self.inner
            .record_full_repack(&t, repo_id)
            .await
            .map_err(map_err)
    }

    async fn refresh_unused_status(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Option<OffsetDateTime>> {
        let t = pg_tenant(tenant)?;
        self.inner
            .refresh_unused_status(&t, repo_id)
            .await
            .map_err(map_err)
    }

    async fn list_unused_repositories(
        &self,
        tenant: &TenantId,
        unused_for: Duration,
    ) -> Result<Vec<RepositoryRecord>> {
        let t = pg_tenant(tenant)?;
        let repos = self
            .inner
            .list_unused_repositories(&t, unused_for)
            .await
            .map_err(map_err)?;
        Ok(repos.into_iter().map(map_repo).collect())
    }

    async fn mark_repository_deleting(&self, tenant: &TenantId, repo_id: &str) -> Result<bool> {
        let t = pg_tenant(tenant)?;
        self.inner
            .mark_repository_deleting(&t, repo_id)
            .await
            .map_err(map_err)
    }

    async fn delete_repository_row(&self, tenant: &TenantId, repo_id: &str) -> Result<bool> {
        let t = pg_tenant(tenant)?;
        self.inner
            .delete_repository_row(&t, repo_id)
            .await
            .map_err(map_err)
    }

    async fn delete_tenant_repositories(&self, tenant: &TenantId) -> Result<u64> {
        let t = pg_tenant(tenant)?;
        self.inner
            .delete_tenant_repositories(&t)
            .await
            .map_err(map_err)
    }

    async fn reconcile_quota_counters(&self, tenant: &TenantId) -> Result<u64> {
        let t = pg_tenant(tenant)?;
        self.inner
            .reconcile_quota_counters(&t)
            .await
            .map_err(map_err)
    }

    async fn acquire_repo_lease(
        &self,
        tenant: &TenantId,
        scope: &str,
        key: &str,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<RepoLease>> {
        let t = pg_tenant(tenant)?;
        let lease = self
            .inner
            .acquire_repo_lease(&t, scope, key, holder, ttl)
            .await
            .map_err(map_err)?;
        Ok(lease.map(map_lease))
    }

    async fn renew_repo_lease(&self, lease: &RepoLease, ttl: Duration) -> Result<bool> {
        self.inner
            .renew_repo_lease(&to_pg_lease(lease), ttl)
            .await
            .map_err(map_err)
    }

    async fn release_repo_lease(&self, lease: &RepoLease) -> Result<()> {
        self.inner
            .release_repo_lease(&to_pg_lease(lease))
            .await
            .map_err(map_err)
    }
}
