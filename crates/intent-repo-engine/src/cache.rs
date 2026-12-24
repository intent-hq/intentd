//! Local replica pack cache with per-repository hydration from
//! [`intent_object_store::TenantStore`] and LRU eviction under a disk budget.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use intent_object_store::packs::{pack_key, PackKind};
use intent_object_store::{ParallelDownloadConfig, TenantStore};

use crate::error::{EngineError, Result};
use crate::ref_store::RepositoryPackRecord;

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    tenant: String,
    repo_id: String,
}

#[derive(Debug)]
struct CacheEntry {
    bytes: u64,
    last_used: u64,
    pins: usize,
}

#[derive(Default)]
struct CacheState {
    entries: HashMap<CacheKey, CacheEntry>,
    total_bytes: u64,
    clock: u64,
    inflight: HashMap<CacheKey, Arc<tokio::sync::Mutex<()>>>,
}

struct CacheInner {
    root: PathBuf,
    budget_bytes: u64,
    state: Mutex<CacheState>,
}

impl CacheInner {
    fn repo_dir(&self, key: &CacheKey) -> PathBuf {
        self.root.join(&key.tenant).join(&key.repo_id)
    }

    fn objects_dir(&self, key: &CacheKey) -> PathBuf {
        self.repo_dir(key).join("objects")
    }

    fn pack_dir(&self, key: &CacheKey) -> PathBuf {
        self.objects_dir(key).join("pack")
    }

    fn touch_and_evict_locked(
        &self,
        state: &mut CacheState,
        key: &CacheKey,
        bytes: u64,
        pin_delta: usize,
    ) -> Vec<(PathBuf, tokio::sync::OwnedMutexGuard<()>)> {
        state.clock = state.clock.saturating_add(1);
        let now = state.clock;
        if let Some(entry) = state.entries.get_mut(key) {
            state.total_bytes = state
                .total_bytes
                .saturating_sub(entry.bytes)
                .saturating_add(bytes);
            entry.bytes = bytes;
            entry.last_used = now;
            entry.pins = entry.pins.saturating_add(pin_delta);
        } else {
            state.total_bytes = state.total_bytes.saturating_add(bytes);
            state.entries.insert(
                key.clone(),
                CacheEntry {
                    bytes,
                    last_used: now,
                    pins: pin_delta,
                },
            );
        }
        self.collect_evictions_locked(state)
    }

    fn collect_evictions_locked(
        &self,
        state: &mut CacheState,
    ) -> Vec<(PathBuf, tokio::sync::OwnedMutexGuard<()>)> {
        let mut to_remove = Vec::new();
        while state.total_bytes > self.budget_bytes {
            let mut candidates: Vec<(CacheKey, u64)> = state
                .entries
                .iter()
                .filter(|(_, e)| e.pins == 0)
                .map(|(k, e)| (k.clone(), e.last_used))
                .collect();
            candidates.sort_by_key(|(_, last_used)| *last_used);

            let mut evicted_one = false;
            for (victim_key, _) in candidates {
                let lock = state
                    .inflight
                    .entry(victim_key.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                    .clone();
                let Ok(guard) = lock.try_lock_owned() else {
                    continue;
                };
                if let Some(removed) = state.entries.remove(&victim_key) {
                    state.total_bytes = state.total_bytes.saturating_sub(removed.bytes);
                    to_remove.push((self.repo_dir(&victim_key), guard));
                    evicted_one = true;
                    break;
                }
            }
            if !evicted_one {
                break;
            }
        }
        state
            .inflight
            .retain(|k, lock| state.entries.contains_key(k) || Arc::strong_count(lock) > 1);
        to_remove
    }
}

/// RAII lease pinning one `(tenant, repo_id)` cache directory against LRU
/// eviction while an operation's scratch repository points its
/// `objects/info/alternates` at it.
pub struct CacheLease {
    inner: Arc<CacheInner>,
    key: CacheKey,
    objects_dir: PathBuf,
}

impl CacheLease {
    /// Path to `<cache_root>/<tenant>/<repo_id>/objects`.
    #[must_use]
    pub fn objects_dir(&self) -> &Path {
        &self.objects_dir
    }
}

impl Drop for CacheLease {
    fn drop(&mut self) {
        let mut guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.entries.get_mut(&self.key) {
            entry.pins = entry.pins.saturating_sub(1);
        }
    }
}

fn validate_path_component(label: &str, value: &str) -> Result<()> {
    if value.is_empty() || value == "." || value == ".." || value.contains(['/', '\\', '\0']) {
        return Err(EngineError::InvalidInput(format!(
            "invalid {label}: {value:?}"
        )));
    }
    Ok(())
}

async fn dir_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(mut rd) = tokio::fs::read_dir(dir).await else {
        return 0;
    };
    while let Ok(Some(entry)) = rd.next_entry().await {
        if let Ok(meta) = entry.metadata().await {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

async fn atomic_copy_file(src: &Path, dest: &Path) -> Result<()> {
    let tmp = dest.with_file_name(format!(
        ".tmp-pack-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let copy_res = tokio::fs::copy(src, &tmp).await;
    if let Err(e) = copy_res {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(e.into());
    }
    if let Err(e) = tokio::fs::rename(&tmp, dest).await {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(e.into());
    }
    Ok(())
}

/// Per-replica pack cache rooted at `<root>/<tenant>/<repo_id>/objects/pack/`.
pub struct RepoCache {
    inner: Arc<CacheInner>,
}

impl RepoCache {
    #[must_use]
    pub fn new(root: PathBuf, budget_bytes: u64) -> Self {
        Self {
            inner: Arc::new(CacheInner {
                root,
                budget_bytes,
                state: Mutex::new(CacheState::default()),
            }),
        }
    }

    fn inflight_lock(&self, key: &CacheKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .inflight
            .entry(key.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Hydrate any missing packs for `(tenant, repo_id)` from `store` and
    /// return a pinned [`CacheLease`].
    ///
    /// # Errors
    /// Returns [`EngineError`] on invalid identifiers, object store, or I/O failure.
    pub async fn hydrate(
        &self,
        store: &TenantStore,
        repo_id: &str,
        packs: &[RepositoryPackRecord],
    ) -> Result<CacheLease> {
        let tenant = store.tenant().key_segment();
        validate_path_component("tenant", tenant)?;
        validate_path_component("repo_id", repo_id)?;

        let key = CacheKey {
            tenant: tenant.to_owned(),
            repo_id: repo_id.to_owned(),
        };
        let lock = self.inflight_lock(&key);
        let _guard = lock.lock().await;

        let pack_dir = self.inner.pack_dir(&key);
        tokio::fs::create_dir_all(&pack_dir).await?;

        let dl_cfg = ParallelDownloadConfig::default();
        for pack in packs {
            validate_path_component("pack_sha", &pack.pack_sha)?;
            let pack_dest = pack_dir.join(format!("pack-{}.pack", pack.pack_sha));
            let idx_dest = pack_dir.join(format!("pack-{}.idx", pack.pack_sha));
            let pack_present = tokio::fs::try_exists(&pack_dest).await.unwrap_or(false);
            let idx_present = tokio::fs::try_exists(&idx_dest).await.unwrap_or(false);
            if pack_present && idx_present {
                continue;
            }
            let p_key = pack_key(store, repo_id, &pack.pack_sha, PackKind::Pack)?;
            let i_key = pack_key(store, repo_id, &pack.pack_sha, PackKind::Idx)?;
            store
                .download_parallel_to_file(&p_key, &pack_dest, dl_cfg)
                .await?;
            store
                .download_parallel_to_file(&i_key, &idx_dest, dl_cfg)
                .await?;
        }

        let bytes = dir_bytes(&pack_dir).await;
        let evicted = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.inner
                .touch_and_evict_locked(&mut state, &key, bytes, 1)
        };
        for (dir, _victim_guard) in evicted {
            let _ = tokio::fs::remove_dir_all(&dir).await;
        }

        Ok(CacheLease {
            inner: Arc::clone(&self.inner),
            objects_dir: self.inner.objects_dir(&key),
            key,
        })
    }

    /// Install a freshly uploaded pack + idx directly into the local cache so
    /// subsequent sessions on this replica need no object-store download.
    ///
    /// # Errors
    /// Returns [`EngineError`] on invalid identifiers or I/O failure.
    pub async fn install_local_pack(
        &self,
        tenant: &str,
        repo_id: &str,
        pack_sha: &str,
        pack_path: &Path,
        idx_path: &Path,
    ) -> Result<()> {
        validate_path_component("tenant", tenant)?;
        validate_path_component("repo_id", repo_id)?;
        validate_path_component("pack_sha", pack_sha)?;

        let key = CacheKey {
            tenant: tenant.to_owned(),
            repo_id: repo_id.to_owned(),
        };
        let lock = self.inflight_lock(&key);
        let _guard = lock.lock().await;

        let pack_dir = self.inner.pack_dir(&key);
        tokio::fs::create_dir_all(&pack_dir).await?;

        let pack_dest = pack_dir.join(format!("pack-{pack_sha}.pack"));
        let idx_dest = pack_dir.join(format!("pack-{pack_sha}.idx"));
        if !tokio::fs::try_exists(&pack_dest).await.unwrap_or(false) {
            atomic_copy_file(pack_path, &pack_dest).await?;
        }
        if !tokio::fs::try_exists(&idx_dest).await.unwrap_or(false) {
            atomic_copy_file(idx_path, &idx_dest).await?;
        }

        let bytes = dir_bytes(&pack_dir).await;
        let evicted = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.inner
                .touch_and_evict_locked(&mut state, &key, bytes, 0)
        };
        for (dir, _victim_guard) in evicted {
            let _ = tokio::fs::remove_dir_all(&dir).await;
        }
        Ok(())
    }

    /// Current tracked cached bytes across all repositories on this replica.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .total_bytes
    }

    /// Whether `(tenant, repo_id)` is currently tracked in the cache.
    #[must_use]
    pub fn contains(&self, tenant: &str, repo_id: &str) -> bool {
        let key = CacheKey {
            tenant: tenant.to_owned(),
            repo_id: repo_id.to_owned(),
        };
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entries
            .contains_key(&key)
    }

    /// Evict `(tenant, repo_id)` from the local cache if not currently pinned.
    pub async fn evict(&self, tenant: &str, repo_id: &str) {
        if validate_path_component("tenant", tenant).is_err()
            || validate_path_component("repo_id", repo_id).is_err()
        {
            return;
        }
        let key = CacheKey {
            tenant: tenant.to_owned(),
            repo_id: repo_id.to_owned(),
        };
        let lock = self.inflight_lock(&key);
        let _guard = lock.lock().await;
        let dir = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.entries.get(&key).is_some_and(|e| e.pins > 0) {
                return;
            }
            if let Some(removed) = state.entries.remove(&key) {
                state.total_bytes = state.total_bytes.saturating_sub(removed.bytes);
            }
            self.inner.repo_dir(&key)
        };
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    /// Evict all cached repositories belonging to `tenant` that are not pinned.
    pub async fn evict_tenant(&self, tenant: &str) {
        if validate_path_component("tenant", tenant).is_err() {
            return;
        }
        let repo_ids: Vec<String> = {
            let state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .entries
                .keys()
                .filter(|k| k.tenant == tenant)
                .map(|k| k.repo_id.clone())
                .collect()
        };
        for repo_id in repo_ids {
            self.evict(tenant, &repo_id).await;
        }
        let tenant_dir = self.inner.root.join(tenant);
        let _ = tokio::fs::remove_dir(&tenant_dir).await;
    }
}
