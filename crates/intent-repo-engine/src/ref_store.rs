//! Narrow [`RefStore`] trait shaped to match R3's Postgres `RepositoryStore`
//! (`intent-store`), plus an in-memory implementation for engine tests.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::RwLock;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use intent_object_store::TenantId;
pub use time::OffsetDateTime;

use crate::error::{EngineError, Result};

/// Lifecycle state of a repository row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepositoryState {
    Ready,
    Deleting,
}

/// Metadata row for a registered repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepositoryRecord {
    pub tenant_id: String,
    pub repo_id: String,
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: String,
    pub default_branch: Option<String>,
    pub bytes_stored: i64,
    pub state: RepositoryState,
    pub created_at: OffsetDateTime,
    pub last_full_repack_at: Option<OffsetDateTime>,
    pub unused_since: Option<OffsetDateTime>,
}

/// A `repos.*`-scoped lease held on the unified `lease` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoLease {
    pub tenant_id: String,
    pub scope: String,
    pub key: String,
    pub holder: String,
    pub lease_id: String,
    pub token: i64,
}

/// One placed tenant discovered from cluster-scoped `tenant_placement`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacedTenant {
    pub tenant_id: String,
    pub kind: String,
    pub status: String,
}

/// Input to [`RefStore::ensure_repository`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnsureRepository {
    pub repo_id: String,
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: String,
    pub default_branch: Option<String>,
}

/// Outcome of [`RefStore::ensure_repository`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnsureRepositoryOutcome {
    Created(RepositoryRecord),
    Existing(RepositoryRecord),
    QuotaExceeded { active_repos: u64 },
}

/// A live or retired pack row for a repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepositoryPackRecord {
    pub tenant_id: String,
    pub repo_id: String,
    pub pack_sha: String,
    pub bytes: i64,
    pub objects: i64,
    pub generation: i64,
    pub created_at: OffsetDateTime,
    pub retired_at: Option<OffsetDateTime>,
}

/// Input to [`RefStore::insert_pack`] or [`RefStore::commit_push`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewRepositoryPack {
    pub pack_sha: String,
    pub bytes: i64,
    pub objects: i64,
    pub generation: i64,
}

/// Outcome of [`RefStore::insert_pack`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InsertPackOutcome {
    Inserted(RepositoryPackRecord),
    AlreadyExists(RepositoryPackRecord),
    QuotaExceeded { used_bytes: u64 },
}

/// A ref row in `repository_ref`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepositoryRefRecord {
    pub tenant_id: String,
    pub repo_id: String,
    pub name: String,
    pub target: String,
    pub updated_at: OffsetDateTime,
}

/// Precondition on one ref inside a CAS ref update batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefExpectation {
    /// Ref must not exist (create-only).
    Absent,
    /// Ref must exist with this exact target.
    Exact(String),
    /// Any current state (absent or any target) is accepted.
    Any,
}

/// One ref mutation inside an all-or-nothing CAS update batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefUpdate {
    pub name: String,
    pub expected: RefExpectation,
    /// `Some(target)` creates or updates the ref; `None` deletes it.
    pub new_target: Option<String>,
}

/// Which ref failed its precondition in a CAS update batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefConflict {
    pub name: String,
    pub expected: RefExpectation,
    pub actual: Option<String>,
}

/// Outcome of [`RefStore::update_refs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefUpdateOutcome {
    Applied,
    Conflict(RefConflict),
}

/// Outcome of [`RefStore::commit_push`], which atomically checks the tenant-lease
/// fence, inserts packs (checking byte quota), and applies ref CAS updates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitPushOutcome {
    Applied,
    Conflict(RefConflict),
    QuotaExceeded { used_bytes: u64 },
}

/// Outcome of [`RefStore::create_repository_with_initial_state`], which
/// atomically publishes a `Ready` repository together with its initial packs
/// and refs in one fenced transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateRepoWithStateOutcome {
    Created(RepositoryRecord),
    Existing(RepositoryRecord),
    RepoQuotaExceeded { active_repos: u64 },
    ByteQuotaExceeded { used_bytes: u64 },
}

/// Persistence seam for repository metadata, live pack inventory, and fenced
/// compare-and-swap ref updates.
///
/// Shaped to match R3's Postgres `RepositoryStore` so wiring Postgres in R6 is
/// a thin adapter.
#[async_trait]
pub trait RefStore: Send + Sync {
    async fn ensure_repository(
        &self,
        tenant: &TenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
    ) -> Result<EnsureRepositoryOutcome>;

    async fn get_repository(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Option<RepositoryRecord>>;

    async fn get_repository_by_hub_key(
        &self,
        tenant: &TenantId,
        hub_key: &str,
    ) -> Result<Option<RepositoryRecord>>;

    async fn list_live_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Vec<RepositoryPackRecord>>;

    async fn insert_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack: &NewRepositoryPack,
        max_bytes: Option<u64>,
    ) -> Result<InsertPackOutcome>;

    async fn list_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
    ) -> Result<Vec<RepositoryRefRecord>>;

    async fn update_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        updates: &[RefUpdate],
    ) -> Result<RefUpdateOutcome>;

    /// Verify that `tenant_lease_epoch` matches the tenant's active lease.
    async fn verify_lease(&self, tenant: &TenantId, tenant_lease_epoch: i64) -> Result<()>;

    /// Atomically creates a `Ready` repository row together with its initial
    /// packs and refs in one fenced transaction, checking both repo-count and
    /// byte quotas. Never leaves a `Ready` repository without its packs/refs.
    #[expect(
        clippy::too_many_arguments,
        reason = "atomic initial repo creation carries repo metadata, quotas, lease fence, packs, and initial refs"
    )]
    async fn create_repository_with_initial_state(
        &self,
        tenant: &TenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
        tenant_lease_epoch: i64,
        packs: &[NewRepositoryPack],
        max_bytes: Option<u64>,
        initial_refs: &[(String, String)],
    ) -> Result<CreateRepoWithStateOutcome>;

    /// Atomically verifies `tenant_lease_epoch`, inserts all `packs`
    /// (enforcing `max_bytes`), and applies `updates` all-or-nothing.
    async fn commit_push(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        packs: &[NewRepositoryPack],
        max_bytes: Option<u64>,
        updates: &[RefUpdate],
    ) -> Result<CommitPushOutcome>;

    async fn delete_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: Option<i64>,
    ) -> Result<u64>;

    /// Atomically retires `pack_shas` and optionally inserts `replacement` in
    /// one transaction, guarding `lease` if provided.
    async fn retire_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_shas: &[String],
        replacement: Option<&NewRepositoryPack>,
        lease: Option<&RepoLease>,
    ) -> Result<u64>;

    async fn list_placed_tenants(&self) -> Result<Vec<PlacedTenant>>;

    async fn list_repositories(&self, tenant: &TenantId) -> Result<Vec<RepositoryRecord>>;

    async fn list_all_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Vec<RepositoryPackRecord>>;

    async fn snapshot_refs_and_live_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<(Vec<RepositoryRefRecord>, Vec<RepositoryPackRecord>)>;

    async fn list_expired_retired_packs(
        &self,
        tenant: &TenantId,
        older_than: Duration,
        limit: u32,
    ) -> Result<Vec<RepositoryPackRecord>>;

    async fn delete_retired_pack_row(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_sha: &str,
    ) -> Result<bool>;

    async fn record_full_repack(&self, tenant: &TenantId, repo_id: &str) -> Result<()>;

    async fn refresh_unused_status(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Option<OffsetDateTime>>;

    async fn list_unused_repositories(
        &self,
        tenant: &TenantId,
        unused_for: Duration,
    ) -> Result<Vec<RepositoryRecord>>;

    async fn mark_repository_deleting(&self, tenant: &TenantId, repo_id: &str) -> Result<bool>;

    async fn delete_repository_row(&self, tenant: &TenantId, repo_id: &str) -> Result<bool>;

    async fn delete_tenant_repositories(&self, tenant: &TenantId) -> Result<u64>;

    async fn reconcile_quota_counters(&self, tenant: &TenantId) -> Result<u64>;

    async fn acquire_repo_lease(
        &self,
        tenant: &TenantId,
        scope: &str,
        key: &str,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<RepoLease>>;

    async fn renew_repo_lease(&self, lease: &RepoLease, ttl: Duration) -> Result<bool>;

    async fn release_repo_lease(&self, lease: &RepoLease) -> Result<()>;
}

struct InMemoryLeaseRow {
    holder: Option<String>,
    lease_id: Option<String>,
    token: i64,
    expires_at: Instant,
}

#[derive(Default)]
struct InMemoryState {
    leases: HashMap<String, i64>,
    repo_leases: HashMap<(String, String, String), InMemoryLeaseRow>,
    placed_tenants: Vec<PlacedTenant>,
    repos: HashMap<(String, String), RepositoryRecord>,
    packs: HashMap<(String, String), Vec<RepositoryPackRecord>>,
    refs: HashMap<(String, String), BTreeMap<String, RepositoryRefRecord>>,
}

/// Thread-safe in-memory [`RefStore`] for unit and integration tests.
#[derive(Default)]
pub struct InMemoryRefStore {
    state: RwLock<InMemoryState>,
}

impl InMemoryRefStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the active tenant-lease epoch for `tenant`. Calls with any other
    /// epoch fail with [`EngineError::Fenced`].
    pub fn set_tenant_lease_epoch(&self, tenant: &TenantId, epoch: i64) {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.leases.insert(tenant.as_str().to_owned(), epoch);
    }

    fn check_fence(state: &InMemoryState, tenant: &TenantId, epoch: i64) -> Result<()> {
        match state.leases.get(tenant.as_str()) {
            Some(&current) if current == epoch => Ok(()),
            Some(&current) => Err(EngineError::Fenced(format!(
                "stale lease epoch {epoch} (current {current})"
            ))),
            None => Err(EngineError::Fenced(format!(
                "no active lease for tenant {}",
                tenant.as_str()
            ))),
        }
    }

    fn apply_updates_in_memory(
        refs_map: &mut BTreeMap<String, RepositoryRefRecord>,
        tenant: &TenantId,
        repo_id: &str,
        updates: &[RefUpdate],
    ) -> Result<RefUpdateOutcome> {
        let mut seen = BTreeSet::new();
        for u in updates {
            if !seen.insert(u.name.as_str()) {
                return Err(EngineError::InvalidInput(format!(
                    "duplicate ref name in batch: {}",
                    u.name
                )));
            }
        }
        // Validate all preconditions first so failure rolls back nothing.
        for u in updates {
            let current = refs_map.get(&u.name).map(|r| r.target.as_str());
            let ok = match &u.expected {
                RefExpectation::Absent => current.is_none(),
                RefExpectation::Exact(exp) => current == Some(exp.as_str()),
                RefExpectation::Any => true,
            };
            if !ok {
                return Ok(RefUpdateOutcome::Conflict(RefConflict {
                    name: u.name.clone(),
                    expected: u.expected.clone(),
                    actual: current.map(str::to_owned),
                }));
            }
        }
        let now = OffsetDateTime::now_utc();
        for u in updates {
            match &u.new_target {
                Some(target) => {
                    refs_map.insert(
                        u.name.clone(),
                        RepositoryRefRecord {
                            tenant_id: tenant.as_str().to_owned(),
                            repo_id: repo_id.to_owned(),
                            name: u.name.clone(),
                            target: target.clone(),
                            updated_at: now,
                        },
                    );
                }
                None => {
                    refs_map.remove(&u.name);
                }
            }
        }
        Ok(RefUpdateOutcome::Applied)
    }

    fn tenant_live_bytes(state: &InMemoryState, tenant: &str) -> u64 {
        state
            .packs
            .iter()
            .filter(|((t, _), _)| t == tenant)
            .flat_map(|(_, packs)| packs.iter())
            .filter(|p| p.retired_at.is_none())
            .map(|p| u64::try_from(p.bytes).unwrap_or_default())
            .sum()
    }
}

#[async_trait]
impl RefStore for InMemoryRefStore {
    async fn ensure_repository(
        &self,
        tenant: &TenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
    ) -> Result<EnsureRepositoryOutcome> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let t = tenant.as_str();
        if let Some(existing) = guard
            .repos
            .values()
            .find(|r| r.tenant_id == t && r.hub_key == input.hub_key)
            .cloned()
        {
            return Ok(EnsureRepositoryOutcome::Existing(existing));
        }
        if let Some(cap) = max_repos {
            let active_repos = guard
                .repos
                .values()
                .filter(|r| r.tenant_id == t && r.state == RepositoryState::Ready)
                .count() as u64;
            if active_repos >= cap {
                return Ok(EnsureRepositoryOutcome::QuotaExceeded { active_repos });
            }
        }
        let rec = RepositoryRecord {
            tenant_id: t.to_owned(),
            repo_id: input.repo_id.clone(),
            provider: input.provider.clone(),
            host: input.host.clone(),
            owner: input.owner.clone(),
            name: input.name.clone(),
            hub_key: input.hub_key.clone(),
            remote_url: input.remote_url.clone(),
            default_branch: input.default_branch.clone(),
            bytes_stored: 0,
            state: RepositoryState::Ready,
            created_at: OffsetDateTime::now_utc(),
            last_full_repack_at: None,
            unused_since: None,
        };
        guard
            .repos
            .insert((t.to_owned(), input.repo_id.clone()), rec.clone());
        Ok(EnsureRepositoryOutcome::Created(rec))
    }

    async fn get_repository(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Option<RepositoryRecord>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard
            .repos
            .get(&(tenant.as_str().to_owned(), repo_id.to_owned()))
            .cloned())
    }

    async fn get_repository_by_hub_key(
        &self,
        tenant: &TenantId,
        hub_key: &str,
    ) -> Result<Option<RepositoryRecord>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard
            .repos
            .values()
            .find(|r| r.tenant_id == tenant.as_str() && r.hub_key == hub_key)
            .cloned())
    }

    async fn list_live_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut packs: Vec<RepositoryPackRecord> = guard
            .packs
            .get(&(tenant.as_str().to_owned(), repo_id.to_owned()))
            .map(|list| {
                list.iter()
                    .filter(|p| p.retired_at.is_none())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        packs.sort_by(|a, b| {
            a.generation
                .cmp(&b.generation)
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.pack_sha.cmp(&b.pack_sha))
        });
        Ok(packs)
    }

    async fn insert_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack: &NewRepositoryPack,
        max_bytes: Option<u64>,
    ) -> Result<InsertPackOutcome> {
        if pack.bytes < 0 || pack.objects < 0 || pack.generation < 0 {
            return Err(EngineError::InvalidInput(
                "pack bytes, objects, and generation must be non-negative".to_owned(),
            ));
        }
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        if !guard.repos.contains_key(&key) {
            return Err(EngineError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        }
        if let Some(existing) = guard
            .packs
            .get(&key)
            .and_then(|list| list.iter().find(|p| p.pack_sha == pack.pack_sha))
            .cloned()
        {
            return Ok(InsertPackOutcome::AlreadyExists(existing));
        }
        if let Some(cap) = max_bytes {
            let used_bytes = Self::tenant_live_bytes(&guard, tenant.as_str());
            let add_bytes = u64::try_from(pack.bytes).unwrap_or_default();
            if used_bytes.saturating_add(add_bytes) > cap {
                return Ok(InsertPackOutcome::QuotaExceeded { used_bytes });
            }
        }
        let rec = RepositoryPackRecord {
            tenant_id: tenant.as_str().to_owned(),
            repo_id: repo_id.to_owned(),
            pack_sha: pack.pack_sha.clone(),
            bytes: pack.bytes,
            objects: pack.objects,
            generation: pack.generation,
            created_at: OffsetDateTime::now_utc(),
            retired_at: None,
        };
        guard
            .packs
            .entry(key.clone())
            .or_default()
            .push(rec.clone());
        let repo_bytes: i64 = guard.packs.get(&key).map_or(0, |list| {
            list.iter()
                .filter(|p| p.retired_at.is_none())
                .map(|p| p.bytes)
                .sum()
        });
        if let Some(repo) = guard.repos.get_mut(&key) {
            repo.bytes_stored = repo_bytes;
        }
        Ok(InsertPackOutcome::Inserted(rec))
    }

    async fn list_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
    ) -> Result<Vec<RepositoryRefRecord>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        Ok(guard
            .refs
            .get(&key)
            .map(|map| {
                map.values()
                    .filter(|r| r.name.starts_with(prefix))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn update_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        updates: &[RefUpdate],
    ) -> Result<RefUpdateOutcome> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::check_fence(&guard, tenant, tenant_lease_epoch)?;
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        if !guard.repos.contains_key(&key) {
            return Err(EngineError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        }
        let refs_map = guard.refs.entry(key).or_default();
        Self::apply_updates_in_memory(refs_map, tenant, repo_id, updates)
    }

    async fn verify_lease(&self, tenant: &TenantId, tenant_lease_epoch: i64) -> Result<()> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::check_fence(&guard, tenant, tenant_lease_epoch)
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
        for p in packs {
            if p.bytes < 0 || p.objects < 0 || p.generation < 0 {
                return Err(EngineError::InvalidInput(
                    "pack bytes, objects, and generation must be non-negative".to_owned(),
                ));
            }
        }
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::check_fence(&guard, tenant, tenant_lease_epoch)?;
        let t = tenant.as_str();
        if let Some(existing) = guard
            .repos
            .values()
            .find(|r| r.tenant_id == t && r.hub_key == input.hub_key)
            .cloned()
        {
            return Ok(CreateRepoWithStateOutcome::Existing(existing));
        }
        if let Some(cap) = max_repos {
            let active_repos = guard
                .repos
                .values()
                .filter(|r| r.tenant_id == t && r.state == RepositoryState::Ready)
                .count() as u64;
            if active_repos >= cap {
                return Ok(CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos });
            }
        }
        let add_bytes: u64 = packs
            .iter()
            .map(|p| u64::try_from(p.bytes).unwrap_or_default())
            .sum();
        if add_bytes > 0 {
            if let Some(cap) = max_bytes {
                let used_bytes = Self::tenant_live_bytes(&guard, t);
                if used_bytes.saturating_add(add_bytes) > cap {
                    return Ok(CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes });
                }
            }
        }
        let now = OffsetDateTime::now_utc();
        let bytes_stored: i64 = packs.iter().map(|p| p.bytes).sum();
        let rec = RepositoryRecord {
            tenant_id: t.to_owned(),
            repo_id: input.repo_id.clone(),
            provider: input.provider.clone(),
            host: input.host.clone(),
            owner: input.owner.clone(),
            name: input.name.clone(),
            hub_key: input.hub_key.clone(),
            remote_url: input.remote_url.clone(),
            default_branch: input.default_branch.clone(),
            bytes_stored,
            state: RepositoryState::Ready,
            created_at: now,
            last_full_repack_at: None,
            unused_since: None,
        };
        let key = (t.to_owned(), input.repo_id.clone());
        guard.repos.insert(key.clone(), rec.clone());
        for p in packs {
            guard
                .packs
                .entry(key.clone())
                .or_default()
                .push(RepositoryPackRecord {
                    tenant_id: t.to_owned(),
                    repo_id: input.repo_id.clone(),
                    pack_sha: p.pack_sha.clone(),
                    bytes: p.bytes,
                    objects: p.objects,
                    generation: p.generation,
                    created_at: now,
                    retired_at: None,
                });
        }
        let refs_map = guard.refs.entry(key).or_default();
        for (name, target) in initial_refs {
            refs_map.insert(
                name.clone(),
                RepositoryRefRecord {
                    tenant_id: t.to_owned(),
                    repo_id: input.repo_id.clone(),
                    name: name.clone(),
                    target: target.clone(),
                    updated_at: now,
                },
            );
        }
        Ok(CreateRepoWithStateOutcome::Created(rec))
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
        for p in packs {
            if p.bytes < 0 || p.objects < 0 || p.generation < 0 {
                return Err(EngineError::InvalidInput(
                    "pack bytes, objects, and generation must be non-negative".to_owned(),
                ));
            }
        }
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::check_fence(&guard, tenant, tenant_lease_epoch)?;
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        if !guard.repos.contains_key(&key) {
            return Err(EngineError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        }

        // Determine which packs are new (deduplicating within the batch too)
        // and check byte quota before mutating anything.
        let mut to_insert: Vec<&NewRepositoryPack> = Vec::new();
        let mut batch_seen: BTreeSet<&str> = BTreeSet::new();
        let mut add_bytes = 0u64;
        for p in packs {
            if !batch_seen.insert(p.pack_sha.as_str()) {
                continue;
            }
            let exists = guard
                .packs
                .get(&key)
                .is_some_and(|list| list.iter().any(|e| e.pack_sha == p.pack_sha));
            if !exists {
                add_bytes = add_bytes.saturating_add(u64::try_from(p.bytes).unwrap_or_default());
                to_insert.push(p);
            }
        }
        if !to_insert.is_empty() {
            if let Some(cap) = max_bytes {
                let used_bytes = Self::tenant_live_bytes(&guard, tenant.as_str());
                if used_bytes.saturating_add(add_bytes) > cap {
                    return Ok(CommitPushOutcome::QuotaExceeded { used_bytes });
                }
            }
        }

        // Apply ref updates (validates all preconditions before mutating).
        let refs_map = guard.refs.entry(key.clone()).or_default();
        match Self::apply_updates_in_memory(refs_map, tenant, repo_id, updates)? {
            RefUpdateOutcome::Applied => {}
            RefUpdateOutcome::Conflict(conflict) => {
                return Ok(CommitPushOutcome::Conflict(conflict));
            }
        }

        if !to_insert.is_empty() {
            let now = OffsetDateTime::now_utc();
            for p in to_insert {
                let rec = RepositoryPackRecord {
                    tenant_id: tenant.as_str().to_owned(),
                    repo_id: repo_id.to_owned(),
                    pack_sha: p.pack_sha.clone(),
                    bytes: p.bytes,
                    objects: p.objects,
                    generation: p.generation,
                    created_at: now,
                    retired_at: None,
                };
                guard.packs.entry(key.clone()).or_default().push(rec);
            }
            let repo_bytes: i64 = guard.packs.get(&key).map_or(0, |list| {
                list.iter()
                    .filter(|row| row.retired_at.is_none())
                    .map(|row| row.bytes)
                    .sum()
            });
            if let Some(repo) = guard.repos.get_mut(&key) {
                repo.bytes_stored = repo_bytes;
            }
        }

        Ok(CommitPushOutcome::Applied)
    }

    async fn delete_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: Option<i64>,
    ) -> Result<u64> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(epoch) = tenant_lease_epoch {
            Self::check_fence(&guard, tenant, epoch)?;
        }
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        let Some(refs_map) = guard.refs.get_mut(&key) else {
            return Ok(0);
        };
        let to_remove: Vec<String> = refs_map
            .keys()
            .filter(|name| name.starts_with(prefix))
            .cloned()
            .collect();
        let count = to_remove.len() as u64;
        for name in to_remove {
            refs_map.remove(&name);
        }
        Ok(count)
    }

    async fn retire_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_shas: &[String],
        replacement: Option<&NewRepositoryPack>,
        lease: Option<&RepoLease>,
    ) -> Result<u64> {
        if let Some(pack) = replacement {
            if pack.bytes < 0 || pack.objects < 0 || pack.generation < 0 {
                return Err(EngineError::InvalidInput(
                    "pack bytes, objects, and generation must be non-negative".to_owned(),
                ));
            }
            if pack_shas.iter().any(|sha| sha == &pack.pack_sha) {
                return Err(EngineError::InvalidInput(format!(
                    "replacement pack {} cannot also be in pack_shas to retire",
                    pack.pack_sha
                )));
            }
        }
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(l) = lease {
            let lkey = (l.tenant_id.clone(), l.scope.clone(), l.key.clone());
            let held = guard.repo_leases.get(&lkey).is_some_and(|row| {
                row.lease_id.as_deref() == Some(l.lease_id.as_str())
                    && row.token == l.token
                    && row.expires_at > Instant::now()
            });
            if !held {
                return Err(EngineError::LeaseLost(format!(
                    "repository lease {}/{} (token {}) is no longer held",
                    l.scope, l.key, l.token
                )));
            }
        }
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        let Some(repo) = guard.repos.get(&key) else {
            return Err(EngineError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        };
        if replacement.is_some() && repo.state != RepositoryState::Ready {
            return Err(EngineError::InvalidInput(format!(
                "repository {repo_id} is deleting and accepts no new writes"
            )));
        }

        let now = OffsetDateTime::now_utc();
        let list = guard.packs.entry(key.clone()).or_default();
        if let Some(pack) = replacement {
            if let Some(existing) = list.iter().find(|p| p.pack_sha == pack.pack_sha) {
                if existing.retired_at.is_some() {
                    return Err(EngineError::InvalidInput(format!(
                        "replacement pack {} is already retired",
                        pack.pack_sha
                    )));
                }
            } else {
                list.push(RepositoryPackRecord {
                    tenant_id: tenant.as_str().to_owned(),
                    repo_id: repo_id.to_owned(),
                    pack_sha: pack.pack_sha.clone(),
                    bytes: pack.bytes,
                    objects: pack.objects,
                    generation: pack.generation,
                    created_at: now,
                    retired_at: None,
                });
            }
        }

        let retire_set: BTreeSet<&str> = pack_shas.iter().map(String::as_str).collect();
        let mut retired = 0u64;
        for p in list.iter_mut() {
            if p.retired_at.is_none() && retire_set.contains(p.pack_sha.as_str()) {
                p.retired_at = Some(now);
                retired += 1;
            }
        }
        let live_bytes: i64 = list
            .iter()
            .filter(|p| p.retired_at.is_none())
            .map(|p| p.bytes)
            .sum();
        if let Some(repo) = guard.repos.get_mut(&key) {
            repo.bytes_stored = live_bytes;
        }
        Ok(retired)
    }

    async fn list_placed_tenants(&self) -> Result<Vec<PlacedTenant>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard.placed_tenants.clone())
    }

    async fn list_repositories(&self, tenant: &TenantId) -> Result<Vec<RepositoryRecord>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out: Vec<RepositoryRecord> = guard
            .repos
            .values()
            .filter(|r| r.tenant_id == tenant.as_str())
            .cloned()
            .collect();
        out.sort_by(|a, b| a.repo_id.cmp(&b.repo_id));
        Ok(out)
    }

    async fn list_all_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut packs = guard
            .packs
            .get(&(tenant.as_str().to_owned(), repo_id.to_owned()))
            .cloned()
            .unwrap_or_default();
        packs.sort_by(|a, b| {
            a.generation
                .cmp(&b.generation)
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.pack_sha.cmp(&b.pack_sha))
        });
        Ok(packs)
    }

    async fn snapshot_refs_and_live_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<(Vec<RepositoryRefRecord>, Vec<RepositoryPackRecord>)> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        let refs: Vec<RepositoryRefRecord> = guard
            .refs
            .get(&key)
            .map(|map| map.values().cloned().collect())
            .unwrap_or_default();
        let mut packs: Vec<RepositoryPackRecord> = guard
            .packs
            .get(&key)
            .map(|list| {
                list.iter()
                    .filter(|p| p.retired_at.is_none())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        packs.sort_by(|a, b| {
            a.generation
                .cmp(&b.generation)
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.pack_sha.cmp(&b.pack_sha))
        });
        Ok((refs, packs))
    }

    async fn list_expired_retired_packs(
        &self,
        tenant: &TenantId,
        older_than: Duration,
        limit: u32,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cutoff = OffsetDateTime::now_utc()
            - time::Duration::try_from(older_than).unwrap_or(time::Duration::MAX);
        let mut out: Vec<RepositoryPackRecord> = guard
            .packs
            .iter()
            .filter(|((t, _), _)| t == tenant.as_str())
            .flat_map(|(_, list)| list.iter())
            .filter(|p| p.retired_at.is_some_and(|r| r <= cutoff))
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            a.retired_at
                .cmp(&b.retired_at)
                .then_with(|| a.repo_id.cmp(&b.repo_id))
                .then_with(|| a.pack_sha.cmp(&b.pack_sha))
        });
        out.truncate(limit as usize);
        Ok(out)
    }

    async fn delete_retired_pack_row(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_sha: &str,
    ) -> Result<bool> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        let Some(list) = guard.packs.get_mut(&key) else {
            return Ok(false);
        };
        let before = list.len();
        list.retain(|p| !(p.pack_sha == pack_sha && p.retired_at.is_some()));
        Ok(list.len() < before)
    }

    async fn record_full_repack(&self, tenant: &TenantId, repo_id: &str) -> Result<()> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        if let Some(repo) = guard.repos.get_mut(&key) {
            repo.last_full_repack_at = Some(OffsetDateTime::now_utc());
        }
        Ok(())
    }

    async fn refresh_unused_status(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Option<OffsetDateTime>> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        let has_active_ref = guard.refs.get(&key).is_some_and(|map| {
            map.keys()
                .any(|n| !n.starts_with("refs/heads/") && !n.starts_with("refs/remotes/"))
        });
        let Some(repo) = guard.repos.get_mut(&key) else {
            return Ok(None);
        };
        if has_active_ref {
            repo.unused_since = None;
            Ok(None)
        } else {
            let ts = *repo
                .unused_since
                .get_or_insert_with(OffsetDateTime::now_utc);
            Ok(Some(ts))
        }
    }

    async fn list_unused_repositories(
        &self,
        tenant: &TenantId,
        unused_for: Duration,
    ) -> Result<Vec<RepositoryRecord>> {
        let guard = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cutoff = OffsetDateTime::now_utc()
            - time::Duration::try_from(unused_for).unwrap_or(time::Duration::MAX);
        let mut out = Vec::new();
        for (key, repo) in &guard.repos {
            if repo.tenant_id != tenant.as_str() {
                continue;
            }
            if repo.state == RepositoryState::Deleting {
                out.push(repo.clone());
                continue;
            }
            let has_active_ref = guard.refs.get(key).is_some_and(|map| {
                map.keys()
                    .any(|n| !n.starts_with("refs/heads/") && !n.starts_with("refs/remotes/"))
            });
            if !has_active_ref && repo.unused_since.is_some_and(|ts| ts <= cutoff) {
                out.push(repo.clone());
            }
        }
        out.sort_by(|a, b| a.repo_id.cmp(&b.repo_id));
        Ok(out)
    }

    async fn mark_repository_deleting(&self, tenant: &TenantId, repo_id: &str) -> Result<bool> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        let has_active_ref = guard.refs.get(&key).is_some_and(|map| {
            map.keys()
                .any(|n| !n.starts_with("refs/heads/") && !n.starts_with("refs/remotes/"))
        });
        let Some(repo) = guard.repos.get_mut(&key) else {
            return Ok(false);
        };
        if repo.state == RepositoryState::Deleting || !has_active_ref {
            repo.state = RepositoryState::Deleting;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn delete_repository_row(&self, tenant: &TenantId, repo_id: &str) -> Result<bool> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (tenant.as_str().to_owned(), repo_id.to_owned());
        if guard
            .repos
            .get(&key)
            .is_some_and(|r| r.state == RepositoryState::Deleting)
        {
            guard.repos.remove(&key);
            guard.packs.remove(&key);
            guard.refs.remove(&key);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn delete_tenant_repositories(&self, tenant: &TenantId) -> Result<u64> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let keys: Vec<(String, String)> = guard
            .repos
            .keys()
            .filter(|(t, _)| t == tenant.as_str())
            .cloned()
            .collect();
        let count = keys.len() as u64;
        for key in keys {
            guard.repos.remove(&key);
            guard.packs.remove(&key);
            guard.refs.remove(&key);
        }
        Ok(count)
    }

    async fn reconcile_quota_counters(&self, tenant: &TenantId) -> Result<u64> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let keys: Vec<(String, String)> = guard
            .repos
            .keys()
            .filter(|(t, _)| t == tenant.as_str())
            .cloned()
            .collect();
        let mut repaired = 0u64;
        for key in keys {
            let expected: i64 = guard.packs.get(&key).map_or(0, |list| {
                list.iter()
                    .filter(|p| p.retired_at.is_none())
                    .map(|p| p.bytes)
                    .sum()
            });
            if let Some(repo) = guard.repos.get_mut(&key) {
                if repo.bytes_stored != expected {
                    repo.bytes_stored = expected;
                    repaired += 1;
                }
            }
        }
        Ok(repaired)
    }

    async fn acquire_repo_lease(
        &self,
        tenant: &TenantId,
        scope: &str,
        key: &str,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<RepoLease>> {
        if !scope.starts_with("repos.") || scope.len() <= 6 {
            return Err(EngineError::InvalidInput(format!(
                "repository lease scope must start with \"repos.\", got {scope:?}"
            )));
        }
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lkey = (tenant.as_str().to_owned(), scope.to_owned(), key.to_owned());
        let now = Instant::now();
        let lease_id = uuid::Uuid::new_v4().to_string();
        let token = match guard.repo_leases.get_mut(&lkey) {
            Some(row) if row.lease_id.is_some() && row.expires_at > now => return Ok(None),
            Some(row) => {
                row.token += 1;
                row.holder = Some(holder.to_owned());
                row.lease_id = Some(lease_id.clone());
                row.expires_at = now + ttl;
                row.token
            }
            None => {
                guard.repo_leases.insert(
                    lkey,
                    InMemoryLeaseRow {
                        holder: Some(holder.to_owned()),
                        lease_id: Some(lease_id.clone()),
                        token: 1,
                        expires_at: now + ttl,
                    },
                );
                1
            }
        };
        Ok(Some(RepoLease {
            tenant_id: tenant.as_str().to_owned(),
            scope: scope.to_owned(),
            key: key.to_owned(),
            holder: holder.to_owned(),
            lease_id,
            token,
        }))
    }

    async fn renew_repo_lease(&self, lease: &RepoLease, ttl: Duration) -> Result<bool> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lkey = (
            lease.tenant_id.clone(),
            lease.scope.clone(),
            lease.key.clone(),
        );
        let now = Instant::now();
        if let Some(row) = guard.repo_leases.get_mut(&lkey) {
            if row.lease_id.as_deref() == Some(lease.lease_id.as_str())
                && row.token == lease.token
                && row.expires_at > now
            {
                row.expires_at = now + ttl;
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn release_repo_lease(&self, lease: &RepoLease) -> Result<()> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lkey = (
            lease.tenant_id.clone(),
            lease.scope.clone(),
            lease.key.clone(),
        );
        if let Some(row) = guard.repo_leases.get_mut(&lkey) {
            if row.lease_id.as_deref() == Some(lease.lease_id.as_str()) && row.token == lease.token
            {
                row.holder = None;
                row.lease_id = None;
                row.expires_at = Instant::now();
            }
        }
        Ok(())
    }
}

impl InMemoryRefStore {
    /// Test helper: register placed tenants returned by [`RefStore::list_placed_tenants`].
    pub fn set_placed_tenants(&self, tenants: Vec<PlacedTenant>) {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.placed_tenants = tenants;
    }

    /// Test helper: backdate a pack's `retired_at` timestamp for retention tests.
    pub fn set_pack_retired_at(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_sha: &str,
        retired_at: OffsetDateTime,
    ) {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(list) = guard
            .packs
            .get_mut(&(tenant.as_str().to_owned(), repo_id.to_owned()))
        {
            if let Some(p) = list.iter_mut().find(|p| p.pack_sha == pack_sha) {
                p.retired_at = Some(retired_at);
            }
        }
    }

    /// Test helper: backdate a repository's `unused_since` timestamp.
    pub fn set_repo_unused_since(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        unused_since: Option<OffsetDateTime>,
    ) {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(repo) = guard
            .repos
            .get_mut(&(tenant.as_str().to_owned(), repo_id.to_owned()))
        {
            repo.unused_since = unused_since;
        }
    }
}
