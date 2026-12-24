//! Storage maintenance operations for the repository engine (A3d-R8):
//! - Geometric compaction (merge small packs when > 32 packs or > 256 MiB in packs < 16 MiB)
//! - Weekly full repack with connectivity check from all refs
//! - Retired-pack retention deletion (7 days after `retired_at`)
//! - Daily orphan sweep (packs older than 24 h with no `repository_pack` row)
//! - Unused repository deletion (no refs outside `refs/heads/` and `refs/remotes/` for 30 days)
//! - Per-writer tenant deletion (`tenants/<tenant>/repos/` only)

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, SystemTime};

use intent_object_store::packs::{delete_pack, put_pack};
use intent_object_store::{ObjectKind, PutBody, TenantStore};
use time::OffsetDateTime;

use crate::engine::RepoEngine;
use crate::error::{EngineError, Result};
use crate::git_exec::{run_git_output, sanitized_git};
use crate::ref_store::{
    NewRepositoryPack, RefStore, RepoLease, RepositoryPackRecord, RepositoryRecord,
};
use crate::scratch::{collect_packs, ScratchRepo};

/// Default maximum live pack count before geometric compaction triggers (A3d design §5.1).
pub const DEFAULT_MAX_LIVE_PACKS: usize = 32;

/// Default threshold defining a "small" pack (16 MiB, A3d design §5.1).
pub const DEFAULT_SMALL_PACK_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;

/// Default byte budget for small packs before compaction triggers (256 MiB, A3d design §5.1).
pub const DEFAULT_SMALL_PACK_BUDGET_BYTES: u64 = 256 * 1024 * 1024;

/// Default geometric progression ratio (`git repack --geometric=2`).
pub const DEFAULT_GEOMETRIC_FACTOR: u64 = 2;

/// Default interval between full repacks per repository (7 days, A3d design §5.1).
pub const DEFAULT_FULL_REPACK_INTERVAL: Duration = Duration::from_secs(7 * 86_400);

/// Default retention window after `retired_at` before deleting pack objects (7 days, §5.2).
pub const DEFAULT_RETIRED_PACK_RETENTION: Duration = Duration::from_secs(7 * 86_400);

/// Default minimum age before an unreferenced S3 pack is swept as an orphan (24 h, §5.4).
pub const DEFAULT_ORPHAN_MIN_AGE: Duration = Duration::from_secs(24 * 3_600);

/// Default unused duration before a repository with no non-heads/remotes refs is deleted (30 d, §5.3).
pub const DEFAULT_UNUSED_REPO_RETENTION: Duration = Duration::from_secs(30 * 86_400);

/// Default per-sweep batch size for retired-pack deletion.
pub const DEFAULT_RETIRED_PACK_BATCH_LIMIT: u32 = 500;

/// Tuning parameters for geometric compaction and weekly full repack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionConfig {
    pub max_live_packs: usize,
    pub small_pack_threshold_bytes: u64,
    pub small_pack_budget_bytes: u64,
    pub geometric_factor: u64,
    pub full_repack_interval: Duration,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            max_live_packs: DEFAULT_MAX_LIVE_PACKS,
            small_pack_threshold_bytes: DEFAULT_SMALL_PACK_THRESHOLD_BYTES,
            small_pack_budget_bytes: DEFAULT_SMALL_PACK_BUDGET_BYTES,
            geometric_factor: DEFAULT_GEOMETRIC_FACTOR,
            full_repack_interval: DEFAULT_FULL_REPACK_INTERVAL,
        }
    }
}

/// Tuning parameters for retention, orphan sweep, and unused repository deletion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionConfig {
    pub retired_pack_retention: Duration,
    pub orphan_min_age: Duration,
    pub unused_repo_retention: Duration,
    pub retired_pack_batch_limit: u32,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            retired_pack_retention: DEFAULT_RETIRED_PACK_RETENTION,
            orphan_min_age: DEFAULT_ORPHAN_MIN_AGE,
            unused_repo_retention: DEFAULT_UNUSED_REPO_RETENTION,
            retired_pack_batch_limit: DEFAULT_RETIRED_PACK_BATCH_LIMIT,
        }
    }
}

/// Outcome of one geometric compaction run on a repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionReport {
    pub compacted: bool,
    pub merged_packs: usize,
    pub new_pack_sha: Option<String>,
    pub new_pack_bytes: i64,
}

/// Outcome of one full repack run on a repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullRepackReport {
    pub repacked: bool,
    pub retired_packs: u64,
    pub new_pack_sha: Option<String>,
    pub new_pack_bytes: i64,
}

/// Outcome of deleting a tenant's repository data (`tenants/<tenant>/repos/` only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantDeletionReport {
    pub rows_deleted: u64,
    pub objects_deleted: u64,
}

/// Determines whether `live_packs` exceeds the compaction thresholds (§5.1):
/// more than `cfg.max_live_packs` packs OR more than `cfg.small_pack_budget_bytes`
/// in packs under `cfg.small_pack_threshold_bytes`.
#[must_use]
pub fn needs_geometric_compaction(
    live_packs: &[RepositoryPackRecord],
    cfg: &CompactionConfig,
) -> bool {
    if live_packs.len() < 2 {
        return false;
    }
    if live_packs.len() > cfg.max_live_packs {
        return true;
    }
    let small_bytes: u64 = live_packs
        .iter()
        .map(|p| u64::try_from(p.bytes).unwrap_or_default())
        .filter(|&b| b < cfg.small_pack_threshold_bytes)
        .fold(0u64, u64::saturating_add);
    small_bytes > cfg.small_pack_budget_bytes
}

/// Selects the smallest prefix of `live_packs` to merge geometrically so that:
/// 1. The resulting pack count is at most `cfg.max_live_packs` (assuming 1 new pack).
/// 2. Remaining packs under `cfg.small_pack_threshold_bytes` stay within `cfg.small_pack_budget_bytes`.
/// 3. The geometric progression invariant holds: the first unmerged pack is at
///    least `cfg.geometric_factor` times the sum of all merged packs, avoiding
///    repeatedly rewriting a large base pack.
///
/// Returns an empty vector if compaction is not needed.
#[must_use]
pub fn select_packs_for_geometric_compaction(
    live_packs: &[RepositoryPackRecord],
    cfg: &CompactionConfig,
) -> Vec<RepositoryPackRecord> {
    if !needs_geometric_compaction(live_packs, cfg) {
        return Vec::new();
    }

    let mut sorted: Vec<RepositoryPackRecord> = live_packs.to_vec();
    sorted.sort_by(|a, b| {
        a.bytes
            .cmp(&b.bytes)
            .then_with(|| a.created_at.cmp(&b.created_at))
            .then_with(|| a.pack_sha.cmp(&b.pack_sha))
    });

    let total = sorted.len();
    let factor = cfg.geometric_factor.max(2);
    let min_merge_for_count = total
        .saturating_sub(cfg.max_live_packs)
        .saturating_add(1)
        .max(2);

    let total_small_bytes: u64 = sorted
        .iter()
        .map(|p| u64::try_from(p.bytes).unwrap_or_default())
        .filter(|&b| b < cfg.small_pack_threshold_bytes)
        .fold(0u64, u64::saturating_add);

    let mut split = 0usize;
    let mut running_bytes = 0u64;
    let mut merged_small_bytes = 0u64;

    while split < total {
        let pack_bytes = u64::try_from(sorted[split].bytes).unwrap_or_default();
        running_bytes = running_bytes.saturating_add(pack_bytes);
        if pack_bytes < cfg.small_pack_threshold_bytes {
            merged_small_bytes = merged_small_bytes.saturating_add(pack_bytes);
        }
        split += 1;

        if split < min_merge_for_count {
            continue;
        }
        let remaining_small_bytes = total_small_bytes.saturating_sub(merged_small_bytes);
        if remaining_small_bytes > cfg.small_pack_budget_bytes {
            continue;
        }
        if let Some(next_pack) = sorted.get(split) {
            let next_bytes = u64::try_from(next_pack.bytes).unwrap_or_default();
            if next_bytes < running_bytes.saturating_mul(factor) {
                continue;
            }
        }
        break;
    }

    sorted.truncate(split);
    sorted
}

/// Returns whether a repository is due for its weekly full repack.
#[must_use]
pub fn needs_full_repack(repo: &RepositoryRecord, interval: Duration, now: OffsetDateTime) -> bool {
    let Ok(span) = time::Duration::try_from(interval) else {
        return false;
    };
    let reference = repo.last_full_repack_at.unwrap_or(repo.created_at);
    now - reference >= span
}

/// Convenience wrapper around [`needs_full_repack`] using `OffsetDateTime::now_utc()`.
#[must_use]
pub fn needs_full_repack_now(repo: &RepositoryRecord, interval: Duration) -> bool {
    needs_full_repack(repo, interval, OffsetDateTime::now_utc())
}

/// Extracts `(repo_id, pack_sha)` from a repository pack key of the form
/// `tenants/<t>/repos/<repo_id>/packs/pack-<sha>.{pack,idx}`.
#[must_use]
pub fn parse_repo_pack_key(key: &str) -> Option<(&str, &str)> {
    let mut parts = key.split('/');
    if parts.next()? != "tenants" {
        return None;
    }
    let _tenant = parts.next()?;
    if parts.next()? != "repos" {
        return None;
    }
    let repo_id = parts.next()?;
    if parts.next()? != "packs" {
        return None;
    }
    let filename = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let rest = filename.strip_prefix("pack-")?;
    let sha = rest
        .strip_suffix(".pack")
        .or_else(|| rest.strip_suffix(".idx"))?;
    if !matches!(sha.len(), 40 | 64) {
        return None;
    }
    Some((repo_id, sha))
}

async fn read_pack_idx_oids(empty_hooks_dir: &Path, idx_path: &Path) -> Result<Vec<String>> {
    // Pass the pack index as a file-backed stdin so `git show-index` never
    // deadlocks against a full stdout pipe on large repositories.
    let idx_file = tokio::fs::File::open(idx_path).await?.into_std().await;
    let mut cmd = sanitized_git(empty_hooks_dir);
    cmd.arg("show-index")
        .stdin(Stdio::from(idx_file))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = cmd.output().await?;
    if !out.status.success() {
        return Err(EngineError::GitFailed(
            String::from_utf8_lossy(&out.stderr).trim().to_owned(),
        ));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut oids = Vec::new();
    for line in stdout.lines() {
        // `git show-index` output format: `<offset> <oid> (<crc>)`
        let mut parts = line.split_whitespace();
        let _offset = parts.next();
        if let Some(oid) = parts.next() {
            oids.push(oid.to_owned());
        }
    }
    Ok(oids)
}

async fn pack_oids_into_scratch(
    empty_hooks_dir: &Path,
    scratch_dir: &Path,
    oids: &[String],
) -> Result<Option<crate::scratch::CollectedPack>> {
    if oids.is_empty() {
        return Ok(None);
    }
    let pack_dir = scratch_dir.join("objects").join("pack");
    tokio::fs::create_dir_all(&pack_dir).await?;
    let base = pack_dir.join("pack");

    // Feed OIDs via a file-backed stdin so `git pack-objects` cannot deadlock
    // on pipe buffering even for repositories with hundreds of thousands of objects.
    let oids_path = scratch_dir.join(".pack-oids.txt");
    let mut buf = String::with_capacity(oids.len() * 41);
    for oid in oids {
        buf.push_str(oid);
        buf.push('\n');
    }
    tokio::fs::write(&oids_path, buf.as_bytes()).await?;
    let oids_file = tokio::fs::File::open(&oids_path).await?.into_std().await;

    let mut cmd = sanitized_git(empty_hooks_dir);
    cmd.arg("-C")
        .arg(scratch_dir)
        .args([
            "pack-objects",
            "--delta-base-offset",
            "--quiet",
            "--non-empty",
        ])
        .arg(&base)
        .stdin(Stdio::from(oids_file))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = cmd.output().await?;
    let _ = tokio::fs::remove_file(&oids_path).await;
    if !out.status.success() {
        return Err(EngineError::GitFailed(
            String::from_utf8_lossy(&out.stderr).trim().to_owned(),
        ));
    }

    let mut packs = collect_packs(
        scratch_dir,
        &scratch_dir.join("objects"),
        empty_hooks_dir,
        None,
    )
    .await?;
    Ok(packs.pop())
}

impl<R: RefStore + 'static> RepoEngine<R> {
    /// Runs geometric compaction on `(tenant, repo_id)` if it exceeds `cfg`'s
    /// pack count or small-pack byte thresholds.
    ///
    /// Merges the selected small packs into one new pack, uploads it to object
    /// storage and caches it locally, then atomically inserts the new pack live
    /// and retires only the selected inputs (leaving concurrently added packs
    /// untouched). When `lease` is provided, the retirement transaction guards
    /// the lease (`FOR SHARE`) and fails with [`EngineError::LeaseLost`] if the
    /// lease lapsed.
    ///
    /// # Errors
    /// Returns [`EngineError::LeaseLost`], [`EngineError::NotFound`], or git/store errors.
    pub async fn compact_repository(
        &self,
        tenant: &TenantStore,
        repo_id: &str,
        cfg: &CompactionConfig,
        lease: Option<&RepoLease>,
    ) -> Result<CompactionReport> {
        let live_packs = self
            .ref_store()
            .list_live_packs(tenant.tenant(), repo_id)
            .await?;
        let selected = select_packs_for_geometric_compaction(&live_packs, cfg);
        if selected.len() < 2 {
            return Ok(CompactionReport {
                compacted: false,
                merged_packs: 0,
                new_pack_sha: None,
                new_pack_bytes: 0,
            });
        }

        let cache_lease = self.cache().hydrate(tenant, repo_id, &selected).await?;
        let pack_dir = cache_lease.objects_dir().join("pack");
        let mut unique_oids = HashSet::new();
        for pack in &selected {
            let idx_path = pack_dir.join(format!("pack-{}.idx", pack.pack_sha));
            let oids = read_pack_idx_oids(self.empty_hooks_dir(), &idx_path).await?;
            unique_oids.extend(oids);
        }
        let mut oids: Vec<String> = unique_oids.into_iter().collect();
        oids.sort();

        let scratch = ScratchRepo::with_cache(self.empty_hooks_dir(), cache_lease).await?;
        let Some(new_pack) =
            pack_oids_into_scratch(self.empty_hooks_dir(), scratch.path(), &oids).await?
        else {
            return Ok(CompactionReport {
                compacted: false,
                merged_packs: 0,
                new_pack_sha: None,
                new_pack_bytes: 0,
            });
        };

        put_pack(
            tenant,
            repo_id,
            &new_pack.pack_sha,
            PutBody::from_file(&new_pack.pack_path),
            PutBody::from_file(&new_pack.idx_path),
        )
        .await?;
        self.cache()
            .install_local_pack(
                tenant.tenant().key_segment(),
                repo_id,
                &new_pack.pack_sha,
                &new_pack.pack_path,
                &new_pack.idx_path,
            )
            .await?;

        let max_gen = selected
            .iter()
            .map(|p| p.generation)
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let to_retire: Vec<String> = selected
            .iter()
            .map(|p| p.pack_sha.clone())
            .filter(|sha| sha != &new_pack.pack_sha)
            .collect();
        let replacement = NewRepositoryPack {
            pack_sha: new_pack.pack_sha.clone(),
            bytes: new_pack.bytes,
            objects: new_pack.objects,
            generation: max_gen,
        };
        self.ref_store()
            .retire_packs(
                tenant.tenant(),
                repo_id,
                &to_retire,
                Some(&replacement),
                lease,
            )
            .await?;

        Ok(CompactionReport {
            compacted: true,
            merged_packs: to_retire.len(),
            new_pack_sha: Some(new_pack.pack_sha),
            new_pack_bytes: new_pack.bytes,
        })
    }

    /// Runs a full repack of `(tenant, repo_id)` after verifying connectivity
    /// from all refs, dropping unreachable objects and retiring the snapshotted
    /// input packs in one transaction.
    ///
    /// Reads refs BEFORE live packs so any concurrent push's pack is either
    /// included or its ref is absent from the snapshot. If the connectivity
    /// check fails, aborts without retiring any packs.
    ///
    /// # Errors
    /// Returns [`EngineError::GitFailed`] on connectivity check failure,
    /// [`EngineError::LeaseLost`], or underlying store/object errors.
    pub async fn full_repack_repository(
        &self,
        tenant: &TenantStore,
        repo_id: &str,
        lease: Option<&RepoLease>,
    ) -> Result<FullRepackReport> {
        // Read refs and live packs from ONE REPEATABLE READ snapshot so a
        // concurrent push is either in both or in neither (never retiring a
        // concurrently pushed pack whose ref was missed).
        let (refs, live_packs) = self
            .ref_store()
            .snapshot_refs_and_live_packs(tenant.tenant(), repo_id)
            .await?;

        if refs.is_empty() || live_packs.is_empty() {
            self.ref_store()
                .record_full_repack(tenant.tenant(), repo_id)
                .await?;
            return Ok(FullRepackReport {
                repacked: false,
                retired_packs: 0,
                new_pack_sha: None,
                new_pack_bytes: 0,
            });
        }

        let cache_lease = self.cache().hydrate(tenant, repo_id, &live_packs).await?;
        let scratch = ScratchRepo::with_cache(self.empty_hooks_dir(), cache_lease).await?;
        let ref_pairs: Vec<(String, String)> =
            refs.into_iter().map(|r| (r.name, r.target)).collect();
        scratch
            .populate_refs(self.empty_hooks_dir(), &ref_pairs)
            .await?;

        // Connectivity check from all refs: fails if any ref points to a missing
        // or corrupt object, aborting before any pack is retired.
        let mut rev_list = sanitized_git(self.empty_hooks_dir());
        rev_list
            .arg("-C")
            .arg(scratch.path())
            .args(["rev-list", "--objects", "--all"]);
        let reachable_raw = run_git_output(rev_list, None).await?;

        let mut oids = Vec::new();
        for line in reachable_raw.lines() {
            if let Some(oid) = line.split_whitespace().next() {
                if !oid.is_empty() {
                    oids.push(oid.to_owned());
                }
            }
        }
        oids.sort();
        oids.dedup();

        let Some(new_pack) =
            pack_oids_into_scratch(self.empty_hooks_dir(), scratch.path(), &oids).await?
        else {
            self.ref_store()
                .record_full_repack(tenant.tenant(), repo_id)
                .await?;
            return Ok(FullRepackReport {
                repacked: false,
                retired_packs: 0,
                new_pack_sha: None,
                new_pack_bytes: 0,
            });
        };

        put_pack(
            tenant,
            repo_id,
            &new_pack.pack_sha,
            PutBody::from_file(&new_pack.pack_path),
            PutBody::from_file(&new_pack.idx_path),
        )
        .await?;
        self.cache()
            .install_local_pack(
                tenant.tenant().key_segment(),
                repo_id,
                &new_pack.pack_sha,
                &new_pack.pack_path,
                &new_pack.idx_path,
            )
            .await?;

        let max_gen = live_packs
            .iter()
            .map(|p| p.generation)
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let to_retire: Vec<String> = live_packs
            .iter()
            .map(|p| p.pack_sha.clone())
            .filter(|sha| sha != &new_pack.pack_sha)
            .collect();
        let replacement = NewRepositoryPack {
            pack_sha: new_pack.pack_sha.clone(),
            bytes: new_pack.bytes,
            objects: new_pack.objects,
            generation: max_gen,
        };
        let retired = self
            .ref_store()
            .retire_packs(
                tenant.tenant(),
                repo_id,
                &to_retire,
                Some(&replacement),
                lease,
            )
            .await?;
        self.ref_store()
            .record_full_repack(tenant.tenant(), repo_id)
            .await?;

        Ok(FullRepackReport {
            repacked: true,
            retired_packs: retired,
            new_pack_sha: Some(new_pack.pack_sha),
            new_pack_bytes: new_pack.bytes,
        })
    }

    /// Deletes retired packs older than `older_than` (default 7 days, §5.2):
    /// removes `.pack` and `.idx` from object storage first, then deletes the
    /// retired `repository_pack` row.
    ///
    /// # Errors
    /// Propagates store or object-store errors.
    pub async fn sweep_retired_packs(
        &self,
        tenant: &TenantStore,
        older_than: Duration,
        limit: u32,
    ) -> Result<u64> {
        let expired = self
            .ref_store()
            .list_expired_retired_packs(tenant.tenant(), older_than, limit)
            .await?;
        let mut deleted = 0u64;
        for pack in expired {
            delete_pack(tenant, &pack.repo_id, &pack.pack_sha).await?;
            if self
                .ref_store()
                .delete_retired_pack_row(tenant.tenant(), &pack.repo_id, &pack.pack_sha)
                .await?
            {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// Daily orphan sweep (§5.4): lists `tenants/<t>/repos/` and deletes pack
    /// objects older than `min_age` (default 24 h) that have no `repository_pack`
    /// row (neither live nor retired).
    ///
    /// # Errors
    /// Propagates store or object-store errors.
    pub async fn sweep_orphan_packs(
        &self,
        tenant: &TenantStore,
        min_age: Duration,
        now: SystemTime,
    ) -> Result<u64> {
        let repos_prefix = tenant.prefix(ObjectKind::Repos, &[])?;
        let objects = tenant.list_all(&repos_prefix).await?;

        let mut by_repo: BTreeMap<String, Vec<(String, intent_object_store::ListedObject)>> =
            BTreeMap::new();
        for obj in objects {
            if let Some((repo_id, pack_sha)) = parse_repo_pack_key(obj.key.as_str()) {
                by_repo
                    .entry(repo_id.to_owned())
                    .or_default()
                    .push((pack_sha.to_owned(), obj));
            }
        }

        let mut deleted = 0u64;
        for (repo_id, entries) in by_repo {
            let known: HashSet<String> = self
                .ref_store()
                .list_all_packs(tenant.tenant(), &repo_id)
                .await?
                .into_iter()
                .map(|p| p.pack_sha)
                .collect();
            for (pack_sha, obj) in entries {
                if !known.contains(&pack_sha) && obj.age(now) >= min_age {
                    tenant.delete(&obj.key).await?;
                    deleted += 1;
                }
            }
        }
        Ok(deleted)
    }

    /// Refreshes `unused_since` for every repository of `tenant` and deletes
    /// repositories with no refs outside `refs/heads/` and `refs/remotes/` for
    /// at least `unused_for` (default 30 days, §5.3): marks `deleting`, deletes
    /// rows, deletes `tenants/<t>/repos/<repo_id>/`, and evicts local cache.
    ///
    /// # Errors
    /// Propagates store or object-store errors.
    pub async fn sweep_unused_repositories(
        &self,
        tenant: &TenantStore,
        unused_for: Duration,
    ) -> Result<u64> {
        let repos = self.ref_store().list_repositories(tenant.tenant()).await?;
        for repo in &repos {
            let _ = self
                .ref_store()
                .refresh_unused_status(tenant.tenant(), &repo.repo_id)
                .await?;
        }

        let candidates = self
            .ref_store()
            .list_unused_repositories(tenant.tenant(), unused_for)
            .await?;
        let mut deleted = 0u64;
        for repo in candidates {
            if !self
                .ref_store()
                .mark_repository_deleting(tenant.tenant(), &repo.repo_id)
                .await?
            {
                continue;
            }
            // Delete S3 objects BEFORE removing the `deleting` DB row so a
            // failure or crash mid-delete leaves the `deleting` row intact for
            // retry on the next sweep.
            let prefix = tenant.prefix(ObjectKind::Repos, &[&repo.repo_id])?;
            let _ = tenant.delete_prefix(&prefix).await?;
            if self
                .ref_store()
                .delete_repository_row(tenant.tenant(), &repo.repo_id)
                .await?
            {
                self.cache()
                    .evict(tenant.tenant().key_segment(), &repo.repo_id)
                    .await;
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// Deletes all repository rows and object-store data for `tenant`, strictly
    /// scoped to `tenants/<tenant>/repos/` (least privilege, §5.3 / R9b).
    /// Never touches other object kinds (e.g. `attachments`, `note-assets`).
    ///
    /// # Errors
    /// Propagates store or object-store errors.
    pub async fn delete_tenant_repos(&self, tenant: &TenantStore) -> Result<TenantDeletionReport> {
        // Delete S3 prefix BEFORE DB rows so a failure or crash mid-delete
        // leaves the DB rows intact for retry on the next sweep.
        let prefix = tenant.prefix(ObjectKind::Repos, &[])?;
        let objects_deleted = tenant.delete_prefix(&prefix).await?;
        let rows_deleted = self
            .ref_store()
            .delete_tenant_repositories(tenant.tenant())
            .await?;
        self.cache()
            .evict_tenant(tenant.tenant().key_segment())
            .await;
        Ok(TenantDeletionReport {
            rows_deleted,
            objects_deleted,
        })
    }
}
