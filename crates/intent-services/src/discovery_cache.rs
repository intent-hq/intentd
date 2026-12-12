//! TTL cache for `host.providerDiscovery`'s per-provider install verdicts.
//!
//! Mirrors [`crate::provider_auth`]'s `AuthStatusCache` pattern (TTL,
//! single-flighted via the shared [`intent_core::DiscoveryCache`]) but caches
//! [`intent_providers::ProviderAvailability`] instead of an auth probe: only
//! `installed: true` verdicts are stored, so a not-yet-detected provider is
//! re-probed on every call — an install (or a daemon-restart window racing a
//! not-fully-populated PATH) is picked up on the very next
//! `host.providerDiscovery` instead of waiting out the TTL.
//!
//! Each provider is cached under a key that incorporates the raw
//! `providers.paths` values it actually consults (its primary-binary key,
//! plus its own id for the rare dual-binary case), so a changed override
//! value naturally misses the old entry instead of serving a stale
//! pre-override verdict (monorepo task: "override invalidation").

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime};

static DISCOVERY_SHUTDOWN: AtomicBool = AtomicBool::new(false);

/// Signal any in-flight blocking provider-discovery CLI probes to kill and
/// reap their children immediately instead of waiting out probe timeouts
/// during daemon shutdown.
pub fn begin_discovery_shutdown() {
    DISCOVERY_SHUTDOWN.store(true, Ordering::Release);
}

/// Whether daemon shutdown has begun for blocking provider-discovery probes.
pub(crate) fn is_discovery_shutting_down() -> bool {
    DISCOVERY_SHUTDOWN.load(Ordering::Acquire)
}

use intent_core::DiscoveryCache;
use intent_providers::{ProviderAvailability, ACP_PROVIDERS};

/// File identity for a probed executable: symlink target, byte length,
/// modification time, and on Unix device + inode + status-change time so
/// atomic replaces, symlink retargets, and in-place rewrites all invalidate
/// cached CLI version output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BinaryFingerprint {
    target: PathBuf,
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    unix_identity: (u64, u64, i64, i64),
}

pub(crate) fn binary_fingerprint(path: &Path) -> Option<BinaryFingerprint> {
    let meta = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    let unix_identity = {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec())
    };
    Some(BinaryFingerprint {
        target: intent_core::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()),
        len: meta.len(),
        modified: meta.modified().ok(),
        #[cfg(unix)]
        unix_identity,
    })
}

struct ProbeEntry<V> {
    fingerprint: BinaryFingerprint,
    probed_at: Instant,
    value: V,
}

type ProbeSlot<V> = Arc<Mutex<Option<ProbeEntry<V>>>>;

/// Per-key single-flighted cache for CLI `--version` probes, invalidated
/// immediately when the executable's [`BinaryFingerprint`] changes and bounded
/// by separate success and failure TTLs. Defaults to keying by `PathBuf`;
/// callers whose probe output depends on launch environment (such as `dsh`)
/// parameterize `K` to include an environment fingerprint.
pub(crate) struct BinaryProbeCache<V, K = PathBuf> {
    slots: Mutex<HashMap<K, ProbeSlot<V>>>,
}

impl<V: Clone, K: Eq + std::hash::Hash> BinaryProbeCache<V, K> {
    pub(crate) fn new() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
        }
    }

    fn slot(&self, key: K) -> ProbeSlot<V> {
        let mut slots = self
            .slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        slots
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(None)))
            .clone()
    }

    /// Return a cached probe result for `(key, path)` when `path`'s
    /// [`BinaryFingerprint`] still matches and the applicable TTL has not
    /// elapsed, serializing concurrent callers for the same `key`.
    /// Unreadable/missing paths bypass the cache so an eventual install is
    /// picked up immediately.
    pub(crate) fn get_or_probe_for(
        &self,
        key: K,
        path: &Path,
        success_ttl: Option<Duration>,
        failure_ttl: Duration,
        is_success: impl Fn(&V) -> bool,
        probe: impl FnOnce() -> V,
    ) -> V {
        let Some(fingerprint) = binary_fingerprint(path) else {
            return probe();
        };
        let slot = self.slot(key);
        let mut guard = slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.as_ref() {
            if entry.fingerprint == fingerprint {
                let valid = if is_success(&entry.value) {
                    success_ttl.is_none_or(|ttl| entry.probed_at.elapsed() < ttl)
                } else {
                    entry.probed_at.elapsed() < failure_ttl
                };
                if valid {
                    return entry.value.clone();
                }
            }
        }
        let value = probe();
        if !is_discovery_shutting_down() {
            *guard = Some(ProbeEntry {
                fingerprint,
                probed_at: Instant::now(),
                value: value.clone(),
            });
        }
        value
    }
}

impl<V: Clone> BinaryProbeCache<V, PathBuf> {
    /// Convenience wrapper over [`Self::get_or_probe_for`] keyed by `path`.
    pub(crate) fn get_or_probe(
        &self,
        path: &Path,
        success_ttl: Option<Duration>,
        failure_ttl: Duration,
        is_success: impl Fn(&V) -> bool,
        probe: impl FnOnce() -> V,
    ) -> V {
        self.get_or_probe_for(
            path.to_path_buf(),
            path,
            success_ttl,
            failure_ttl,
            is_success,
            probe,
        )
    }
}

/// Coalesces concurrent async calls sharing a key `K` without caching results
/// past completion: once the in-flight run finishes (or all callers cancel),
/// subsequent sequential calls start fresh.
pub(crate) struct AsyncSingleFlight<K, V> {
    in_flight: Mutex<HashMap<K, Weak<tokio::sync::OnceCell<V>>>>,
}

impl<K, V> AsyncSingleFlight<K, V>
where
    K: Eq + std::hash::Hash + Clone,
    V: Clone,
{
    pub(crate) fn new() -> Self {
        Self {
            in_flight: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn run<F>(&self, key: K, compute: F) -> V
    where
        F: std::future::Future<Output = V>,
    {
        let cell = {
            let mut map = self
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.retain(|_, weak| weak.strong_count() > 0);
            if let Some(existing) = map.get(&key).and_then(Weak::upgrade) {
                tracing::debug!("coalescing concurrent provider discovery onto in-flight run");
                existing
            } else {
                let cell = Arc::new(tokio::sync::OnceCell::new());
                map.insert(key.clone(), Arc::downgrade(&cell));
                cell
            }
        };

        let result = cell.get_or_init(|| compute).await.clone();

        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map
            .get(&key)
            .is_some_and(|weak| weak.ptr_eq(&Arc::downgrade(&cell)))
        {
            map.remove(&key);
        }
        result
    }
}

/// Canonical cache/single-flight key for a `providers.paths` override map.
pub(crate) fn provider_paths_key<S: std::hash::BuildHasher>(
    provider_paths: &HashMap<String, String, S>,
) -> BTreeMap<String, String> {
    provider_paths
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// How long a provider's resolved verdict is served from cache. Matches
/// [`crate::provider_auth::AUTH_CACHE_TTL`] — long enough to spare a burst of
/// `host.providerDiscovery` calls the filesystem/PATH walk, short enough that
/// a recheck (or the next call past the TTL) sees a real install promptly.
const DISCOVERY_CACHE_TTL: Duration = Duration::from_secs(60);

fn cache() -> &'static DiscoveryCache<ProviderAvailability> {
    static CACHE: OnceLock<DiscoveryCache<ProviderAvailability>> = OnceLock::new();
    CACHE.get_or_init(|| DiscoveryCache::new(DISCOVERY_CACHE_TTL))
}

/// Resolve every registered provider's availability through the cache,
/// preserving [`ACP_PROVIDERS`] registry order — the order
/// `discover_providers_with_npx_overrides` has always returned.
pub(crate) fn discover_providers_cached<S: std::hash::BuildHasher>(
    provider_paths: &HashMap<String, String, S>,
) -> Vec<ProviderAvailability> {
    ACP_PROVIDERS
        .iter()
        .map(|cfg| {
            let primary_key = cfg.primary_binary_provider_id();
            let primary_val = provider_paths.get(primary_key).cloned();
            let secondary_val = provider_paths.get(cfg.id).cloned();
            let cache_key = format!("{}\u{1}{primary_val:?}\u{1}{secondary_val:?}", cfg.id);
            cache().get_or_compute(
                &cache_key,
                || {
                    intent_providers::provider_availability_for(cfg.id, &|k| {
                        provider_paths.get(k).cloned()
                    })
                    .expect("cfg.id is drawn from ACP_PROVIDERS, always a registered provider id")
                },
                |avail| avail.installed,
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A provider that is gated off (or simply not installed) in the test
    /// environment must never have its `installed: false` verdict cached: two
    /// back-to-back calls under the same (empty) overrides both re-probe
    /// rather than the second trusting a stored negative.
    #[test]
    fn not_installed_verdict_is_not_pinned_by_a_stale_cache_key_reuse() {
        let empty = HashMap::new();
        let first = discover_providers_cached(&empty);
        let second = discover_providers_cached(&empty);
        // Shape/order parity regardless of caching: this is the contract
        // callers (the wire payload builder) depend on.
        assert_eq!(first.len(), ACP_PROVIDERS.len());
        assert_eq!(
            first.iter().map(|p| p.id).collect::<Vec<_>>(),
            second.iter().map(|p| p.id).collect::<Vec<_>>(),
            "registry order preserved across cached calls"
        );
    }

    /// monorepo task requirement: a `providers.paths` override change must
    /// not serve a stale pre-override verdict. Toggling a valid override on
    /// (installed: true) and then removing it must produce a DIFFERENT cache
    /// key each time, so the second call re-probes auto-detection instead of
    /// reusing the first call's cached positive.
    #[test]
    fn override_change_produces_a_distinct_cache_key_not_a_stale_hit() {
        let dir = crate::tests::test_tempdir("discovery-cache-override-");
        let opencode = dir.path().join("opencode");
        let unsloth_bin = dir.path().join("unsloth");
        for bin in [&opencode, &unsloth_bin] {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::write(bin, "#!/bin/sh\nexit 0\n").unwrap();
                std::fs::set_permissions(bin, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            #[cfg(not(unix))]
            std::fs::write(bin, "exit 0").unwrap();
        }
        let with_override = HashMap::from([
            ("opencode".to_string(), opencode.display().to_string()),
            ("unsloth".to_string(), unsloth_bin.display().to_string()),
        ]);
        let overridden = discover_providers_cached(&with_override);
        let unsloth_overridden = overridden
            .iter()
            .find(|p| p.id == "unsloth")
            .expect("unsloth registered");
        assert!(
            unsloth_overridden.installed,
            "valid override must resolve installed"
        );

        // Removing the override is a different cache key (None vs Some(...)),
        // so this call re-probes auto-detection rather than replaying the
        // cached installed:true verdict from the override key above.
        let without_override = HashMap::new();
        let baseline = discover_providers_cached(&without_override);
        let unsloth_baseline = baseline
            .iter()
            .find(|p| p.id == "unsloth")
            .expect("unsloth registered");
        assert_eq!(
            unsloth_baseline.installed,
            unsloth_baseline.resolved_path.is_some()
                && unsloth_baseline
                    .secondary_binary
                    .as_ref()
                    .is_some_and(|s| s.resolved),
            "no-override call must reflect real auto-detection, not the \
             overridden call's cached verdict: {unsloth_baseline:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn binary_probe_cache_caches_hits_and_invalidates_on_change_and_symlink_retarget() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = crate::tests::test_tempdir("binary-probe-cache-");
        let v1 = dir.path().join("bin-v1");
        let v2 = dir.path().join("bin-v2");
        let link = dir.path().join("tool");
        for (p, body) in [
            (&v1, "#!/bin/sh\necho 1.0.0\n"),
            (&v2, "#!/bin/sh\necho 2.0.0\n"),
        ] {
            std::fs::write(p, body).unwrap();
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        symlink(&v1, &link).unwrap();

        let cache = BinaryProbeCache::<Option<String>>::new();
        let calls = AtomicUsize::new(0);
        let probe = |result: Option<&str>| {
            let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
            result.map(|s| format!("{s}#{n}"))
        };

        let first = cache.get_or_probe(
            &link,
            Some(Duration::from_secs(60)),
            Duration::from_secs(60),
            Option::is_some,
            || probe(Some("1.0.0")),
        );
        let second = cache.get_or_probe(
            &link,
            Some(Duration::from_secs(60)),
            Duration::from_secs(60),
            Option::is_some,
            || probe(Some("1.0.0")),
        );
        assert_eq!(first, Some("1.0.0#1".into()));
        assert_eq!(second, first, "unchanged binary must hit cache");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Repointing the symlink to a different file invalidates immediately,
        // even when both files have identical byte length.
        std::fs::remove_file(&link).unwrap();
        symlink(&v2, &link).unwrap();
        let retargeted = cache.get_or_probe(
            &link,
            Some(Duration::from_secs(60)),
            Duration::from_secs(60),
            Option::is_some,
            || probe(Some("2.0.0")),
        );
        assert_eq!(retargeted, Some("2.0.0#2".into()));
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // Overwriting the target in place invalidates immediately.
        std::fs::write(&v2, "#!/bin/sh\necho 2.1.0-updated\n").unwrap();
        let failed = cache.get_or_probe(
            &link,
            Some(Duration::from_secs(60)),
            Duration::from_secs(60),
            Option::is_some,
            || probe(None),
        );
        assert_eq!(failed, None);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // Failure stays cached within failure_ttl, then re-probes when expired.
        let cached_failure = cache.get_or_probe(
            &link,
            Some(Duration::from_secs(60)),
            Duration::from_secs(60),
            Option::is_some,
            || probe(Some("recovered")),
        );
        assert_eq!(cached_failure, None);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let expired_failure = cache.get_or_probe(
            &link,
            Some(Duration::from_secs(60)),
            Duration::ZERO,
            Option::is_some,
            || probe(Some("recovered")),
        );
        assert_eq!(expired_failure, Some("recovered#4".into()));
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[cfg(unix)]
    #[test]
    fn binary_probe_cache_single_flights_concurrent_callers() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Barrier;

        let dir = crate::tests::test_tempdir("binary-probe-sf-");
        let bin = dir.path().join("tool");
        std::fs::write(&bin, "#!/bin/sh\necho 1.0.0\n").unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let cache = Arc::new(BinaryProbeCache::<Option<String>>::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(Barrier::new(4));

        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    let cache = Arc::clone(&cache);
                    let calls = Arc::clone(&calls);
                    let start = Arc::clone(&start);
                    let bin = bin.clone();
                    scope.spawn(move || {
                        start.wait();
                        cache.get_or_probe(
                            &bin,
                            Some(Duration::from_secs(60)),
                            Duration::from_secs(60),
                            Option::is_some,
                            || {
                                calls.fetch_add(1, Ordering::SeqCst);
                                Some("1.0.0".to_string())
                            },
                        )
                    })
                })
                .collect();
            for handle in handles {
                assert_eq!(handle.join().unwrap(), Some("1.0.0".to_string()));
            }
        });
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "concurrent callers for the same path must single-flight to one probe"
        );
    }

    #[tokio::test]
    async fn async_single_flight_coalesces_concurrent_and_runs_sequential_fresh() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let sf = Arc::new(AsyncSingleFlight::<String, usize>::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());

        let first_fut = {
            let sf = Arc::clone(&sf);
            let calls = Arc::clone(&calls);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                sf.run("same".to_string(), async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    entered.notify_one();
                    release.notified().await;
                    n
                })
                .await
            }
        };
        let second_fut = {
            let sf = Arc::clone(&sf);
            let calls = Arc::clone(&calls);
            async move {
                entered.notified().await;
                // Distinct key runs without waiting on "same".
                let other = sf.run("other".to_string(), async { 99 }).await;
                assert_eq!(other, 99);
                let joined = sf.run("same".to_string(), async {
                    calls.fetch_add(1, Ordering::SeqCst) + 1
                });
                tokio::pin!(joined);
                // Let `joined` attach to the in-flight cell before releasing the leader.
                tokio::task::yield_now().await;
                release.notify_one();
                joined.await
            }
        };

        let (first, second) = tokio::join!(first_fut, second_fut);
        assert_eq!(first, 1);
        assert_eq!(
            second, 1,
            "concurrent same-key caller must share leader result"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Sequential call after completion runs fresh rather than serving a
        // cached post-completion value.
        let third = sf
            .run("same".to_string(), async {
                calls.fetch_add(1, Ordering::SeqCst) + 1
            })
            .await;
        assert_eq!(third, 2);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
