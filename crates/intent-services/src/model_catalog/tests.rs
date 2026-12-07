//! Unit tests for the generic per-provider model cache (PROTOCOL §5.30):
//! fresh-window serving, stale-while-revalidate background refresh past
//! [`MODELS_STALE_AFTER`] (intent-hq/intent#3874), version-key invalidation,
//! forceRefresh bypass, failure fallback, single-flighting, negative
//! caching, and persistence.

use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{json, Value};

use super::*;

fn rows(tag: &str) -> Vec<Value> {
    vec![json!({ "id": tag, "name": tag, "provider": "test" })]
}

fn ok_fetch(tag: &'static str) -> impl FnOnce() -> BoxFuture<'static, ModelFetchResult> {
    move || {
        Box::pin(async move {
            ModelFetchResult {
                models: Some(rows(tag)),
                warning: None,
                warning_kind: None,
            }
        })
    }
}

fn failing_fetch() -> impl FnOnce() -> BoxFuture<'static, ModelFetchResult> {
    || {
        Box::pin(async {
            ModelFetchResult {
                models: None,
                warning: Some("probe failed".to_string()),
                warning_kind: None,
            }
        })
    }
}

fn panicking_fetch() -> impl FnOnce() -> BoxFuture<'static, ModelFetchResult> {
    || panic!("fetch must not be called on a fresh cache hit")
}

/// A fetch that counts its runs: only the single-flight leader's closure
/// actually executes, so the counter proves how many probes ran.
fn counting_fetch(
    calls: &Arc<AtomicUsize>,
    tag: &'static str,
) -> impl FnOnce() -> BoxFuture<'static, ModelFetchResult> {
    let calls = calls.clone();
    move || {
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            ModelFetchResult {
                models: Some(rows(tag)),
                warning: None,
                warning_kind: None,
            }
        })
    }
}

// `try_from` is not const-callable; the TTLs are far below `u64::MAX` millis.
#[expect(clippy::cast_possible_truncation)]
const NEG_TTL_MS: u64 = super::MODELS_NEGATIVE_TTL.as_millis() as u64;

/// The staleness threshold in millis (see `NEG_TTL_MS` for the cast note).
#[expect(clippy::cast_possible_truncation)]
const STALE_MS: u64 = super::MODELS_STALE_AFTER.as_millis() as u64;

/// Await a detached background-refresh outcome: poll `cond` until it holds
/// or the budget expires. Under a paused clock the sleeps auto-advance, so
/// this never slows a test down.
async fn wait_until(mut cond: impl FnMut() -> bool) {
    for _ in 0..1_000 {
        if cond() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("condition not reached within the polling budget");
}

#[test]
fn auggie_catalog_version_invalidates_pre_legacy_cache() {
    let source = source_for("auggie").expect("auggie source");
    assert_eq!((source.version_key)(), AUGGIE_CATALOG_VERSION);
    assert_ne!((source.version_key)(), "");
}

#[tokio::test]
async fn cache_hit_skips_fetch() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("cached"), 1_000);
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_001, panicking_fetch()).await;
    assert_eq!(r.models, Some(rows("cached")));
    assert!(!r.stale);
    assert!(r.warning.is_none());
}

#[tokio::test]
async fn entry_below_stale_threshold_is_served_without_probe() {
    // Just under the staleness threshold the entry is still a plain hit — a
    // non-forced read must not spawn a probe while the entry is fresh.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("aging"), 1_000);
    let r = resolve_with_cache(
        &cache,
        "p",
        "v1",
        false,
        1_000 + STALE_MS - 1,
        panicking_fetch(),
    )
    .await;
    assert_eq!(r.models, Some(rows("aging")));
    assert!(!r.stale);
    assert!(r.warning.is_none());
}

#[tokio::test]
async fn aged_entry_served_stale_while_background_refresh_stores_result() {
    // Stale-while-revalidate (intent-hq/intent#3874): an entry at or past
    // MODELS_STALE_AFTER is served immediately — labeled stale + warning —
    // and the refresh probe runs detached, so newly released provider models
    // still show up (intent-hq/intent#3682) without the read blocking.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("old"), 1_000);
    let now = 1_000 + STALE_MS;
    let r = resolve_with_cache(&cache, "p", "v1", false, now, ok_fetch("refreshed")).await;
    assert_eq!(r.models, Some(rows("old")), "the stale list serves as-is");
    assert!(r.stale);
    let warning = r.warning.expect("stale data must be labeled");
    assert!(
        warning.contains("refreshing in the background"),
        "{warning}"
    );
    // The background refresh lands in the cache and releases its slot; the
    // next read is then a plain fresh hit of the refreshed rows — no probe.
    wait_until(|| {
        cache.last_good("p", "v1") == Some(rows("refreshed"))
            && !cache.test_inflight_active("p", "v1")
    })
    .await;
    let r = resolve_with_cache(&cache, "p", "v1", false, now + 1, panicking_fetch()).await;
    assert_eq!(r.models, Some(rows("refreshed")));
    assert!(!r.stale);
    assert!(r.warning.is_none());
}

#[tokio::test]
async fn aged_entry_failed_background_refresh_arms_negative_window() {
    // An aged entry whose background refresh fails keeps serving: the read
    // that spawned the refresh already returned the stale-labeled last-good
    // list, the failure lands in the negative cache, and within the window
    // subsequent non-forced reads keep serving the stale list without
    // re-spawning the probe (and without spawning a background refresh —
    // panicking_fetch proves the closure is never invoked).
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("last-good"), 1_000);
    let now = 1_000 + STALE_MS;
    let r = resolve_with_cache(&cache, "p", "v1", false, now, failing_fetch()).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    assert!(r.warning.is_some());
    // The negative entry is stamped at probe *completion* (spawn `now` plus
    // the probe's real elapsed time), so observe it a little after `now`.
    wait_until(|| cache.test_negative_reason("p", "v1", now + 5_000).is_some()).await;
    assert!(!cache.test_inflight_active("p", "v1"), "slot released");
    let r = resolve_with_cache(
        &cache,
        "p",
        "v1",
        false,
        now + NEG_TTL_MS - 1,
        panicking_fetch(),
    )
    .await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    let warning = r.warning.expect("stale data must be labeled");
    assert!(warning.contains("probe failed"), "{warning}");
}

#[tokio::test]
async fn concurrent_aged_reads_single_flight_one_background_probe() {
    // Concurrent stale reads spawn at most one background probe — none of
    // them awaits it, and every response serves immediately (the stale list,
    // or the refreshed rows once the probe has landed).
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("old"), 1_000);
    let calls = Arc::new(AtomicUsize::new(0));
    let now = 1_000 + STALE_MS;
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let cache = cache.clone();
            let fetch = counting_fetch(&calls, "refreshed");
            tokio::spawn(
                async move { resolve_with_cache(&cache, "p", "v1", false, now, fetch).await },
            )
        })
        .collect();
    for h in handles {
        let r = h.await.expect("join");
        let models = r.models.expect("every read serves");
        if r.stale {
            assert_eq!(models, rows("old"));
        } else {
            assert_eq!(
                models,
                rows("refreshed"),
                "post-refresh reads are fresh hits"
            );
        }
    }
    wait_until(|| {
        cache.last_good("p", "v1") == Some(rows("refreshed"))
            && !cache.test_inflight_active("p", "v1")
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "exactly one probe runs");
}

#[tokio::test]
async fn stale_read_does_not_await_or_duplicate_running_probe() {
    // While a probe for the (provider, version key) is already in flight, a
    // stale-serving read neither starts a second probe (panicking_fetch
    // proves the closure is never invoked) nor awaits the running one — it
    // returns the stale list immediately.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("last-good"), 1_000);
    let _held = cache.join_inflight("p", "v1"); // simulate a running probe
    let now = 1_000 + STALE_MS;
    let r = resolve_with_cache(&cache, "p", "v1", false, now, panicking_fetch()).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    assert!(cache.test_inflight_active("p", "v1"), "slot still held");
}

#[tokio::test(start_paused = true)]
async fn background_refresh_timeout_releases_slot_and_negative_caches() {
    // A wedged background probe cannot pin the in-flight slot: at
    // MODELS_BACKGROUND_REFRESH_TIMEOUT the fetch future is dropped, the
    // timeout is recorded as a negative entry, and the slot is released —
    // while the stale entry keeps serving throughout.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("last-good"), 1_000);
    let now = 1_000 + STALE_MS;
    let wedged = || Box::pin(std::future::pending()) as BoxFuture<'static, ModelFetchResult>;
    let r = resolve_with_cache(&cache, "p", "v1", false, now, wedged).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    assert!(cache.test_inflight_active("p", "v1"), "probe in flight");
    // Advance the paused clock past the hard timeout (the sleep yields to
    // the background task, whose timeout then fires), then let the released
    // slot become observable.
    tokio::time::sleep(MODELS_BACKGROUND_REFRESH_TIMEOUT + std::time::Duration::from_secs(1)).await;
    wait_until(|| !cache.test_inflight_active("p", "v1")).await;
    // The negative entry is stamped at *completion* (spawn time + the ~30s
    // the probe spent timing out), so it runs its full TTL from when the
    // failure was observed: at `now + NEG_TTL_MS` — where a spawn-time stamp
    // would already have expired — the window is still armed.
    let reason = cache
        .test_negative_reason("p", "v1", now + NEG_TTL_MS)
        .expect("negative TTL counts from the timeout, not the spawn");
    assert!(reason.contains("timed out"), "{reason}");
    assert_eq!(cache.last_good("p", "v1"), Some(rows("last-good")));
}

#[tokio::test(start_paused = true)]
async fn background_refreshes_respect_global_concurrency_cap() {
    // Each (provider, version key) slot reaches the spawn independently, so
    // simultaneous stale reads across providers would otherwise fan out one
    // adapter/CLI spawn per provider at once; the cache-wide semaphore caps
    // concurrent background fetches at MODELS_BACKGROUND_REFRESH_CONCURRENCY
    // (the RPC cost contract's global cap on a rung-2 refresher). Excess
    // refreshes queue and still complete.
    let cache = Arc::new(ModelCatalogCache::new(None));
    let providers: Vec<String> = (0..5).map(|i| format!("p{i}")).collect();
    for p in &providers {
        cache.store(p, "v1", rows("old"), 1_000);
    }
    let now = 1_000 + STALE_MS;
    let current = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    for p in &providers {
        let current = current.clone();
        let max_seen = max_seen.clone();
        let fetch = move || -> BoxFuture<'static, ModelFetchResult> {
            Box::pin(async move {
                let running = current.fetch_add(1, Ordering::SeqCst) + 1;
                max_seen.fetch_max(running, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                current.fetch_sub(1, Ordering::SeqCst);
                ModelFetchResult {
                    models: Some(rows("refreshed")),
                    warning: None,
                    warning_kind: None,
                }
            })
        };
        let r = resolve_with_cache(&cache, p, "v1", false, now, fetch).await;
        assert_eq!(r.models, Some(rows("old")), "every read serves immediately");
        assert!(r.stale);
    }
    wait_until(|| {
        providers
            .iter()
            .all(|p| cache.last_good(p, "v1") == Some(rows("refreshed")))
    })
    .await;
    assert!(
        max_seen.load(Ordering::SeqCst) <= MODELS_BACKGROUND_REFRESH_CONCURRENCY,
        "at most {MODELS_BACKGROUND_REFRESH_CONCURRENCY} refreshes may run concurrently, saw {}",
        max_seen.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn aged_entry_empty_success_background_refresh_stores_nothing() {
    // Pins the documented empty-success edge (see `resolve_with_cache`): a
    // background refresh that returns an empty success stores nothing and
    // clears no ground for negative caching — the aged last-good list keeps
    // serving, and the next non-forced read spawns another refresh (which,
    // succeeding non-empty here, finally replaces the entry). Acceptable
    // while all empty-success sources are cheap env checks; a costly source
    // must convert empty to failure instead.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("last-good"), 1_000);
    let now = 1_000 + STALE_MS;
    let empty_fetch = || {
        Box::pin(async {
            ModelFetchResult {
                models: Some(vec![]),
                warning: None,
                warning_kind: None,
            }
        }) as BoxFuture<'static, ModelFetchResult>
    };
    let r = resolve_with_cache(&cache, "p", "v1", false, now, empty_fetch).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    wait_until(|| !cache.test_inflight_active("p", "v1")).await;
    // Not stored: the last-good list is untouched and still aged, and no
    // negative window suppresses the next read's refresh.
    assert_eq!(cache.last_good("p", "v1"), Some(rows("last-good")));
    assert!(cache.test_negative_reason("p", "v1", now).is_none());
    let r = resolve_with_cache(&cache, "p", "v1", false, now + 1, ok_fetch("recovered")).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    wait_until(|| cache.last_good("p", "v1") == Some(rows("recovered"))).await;
}

#[tokio::test]
async fn entry_fetched_in_the_future_is_still_served() {
    // System clock moved backwards: age uses saturating subtraction, so a
    // future-stamped entry reads as age zero (fresh) and is served like any
    // hit; the wall clock eventually catches up and the TTL applies again.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("future"), 10_000);
    let r = resolve_with_cache(&cache, "p", "v1", false, 5_000, panicking_fetch()).await;
    assert_eq!(r.models, Some(rows("future")));
    assert!(!r.stale);
}

#[tokio::test]
async fn cache_miss_awaits_probe_and_stores() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let now = 1_000;
    let r = resolve_with_cache(&cache, "p", "v1", false, now, ok_fetch("new")).await;
    assert_eq!(r.models, Some(rows("new")));
    assert!(!r.stale);
    // The result was stored: a later read is a hit, no probe.
    let r = resolve_with_cache(&cache, "p", "v1", false, now + 1, panicking_fetch()).await;
    assert_eq!(r.models, Some(rows("new")));
}

#[tokio::test]
async fn version_key_bump_invalidates_cached_entry() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("pinned-old"), 1_000);
    // Same instant, new version key → cache miss, fetch served + stored.
    let r = resolve_with_cache(&cache, "p", "v2", false, 1_001, ok_fetch("pinned-new")).await;
    assert_eq!(r.models, Some(rows("pinned-new")));
    // And a failed probe must not fall back to rows from another version key.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("pinned-old"), 1_000);
    let r = resolve_with_cache(&cache, "p", "v2", false, 1_001, failing_fetch()).await;
    assert!(r.models.is_none());
}

#[tokio::test]
async fn managed_codex_upgrade_reprobes_persisted_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MODELS_CACHE_FILE);
    let cache = ModelCatalogCache::new(Some(path.clone()));
    // The old adapter omitted GPT-6 Sol and Luna. A daemon upgrade must
    // invalidate that persisted list even while it is inside the 24h TTL.
    cache.store(
        "codex",
        "@agentclientprotocol/codex-acp@1.9.0",
        rows("old-catalog"),
        1_000,
    );
    let reloaded = Arc::new(ModelCatalogCache::new(Some(path)));
    let key = intent_providers::config::CODEX_ACP_NPX_PACKAGE;
    let result =
        resolve_with_cache(&reloaded, "codex", key, false, 1_001, ok_fetch("gpt-6-sol")).await;
    assert_eq!(result.models, Some(rows("gpt-6-sol")));
    assert!(!result.stale);
    // The refreshed entry is now reusable without another provider call.
    let cached = resolve_with_cache(&reloaded, "codex", key, false, 1_002, panicking_fetch()).await;
    assert_eq!(cached.models, result.models);
}

#[tokio::test]
async fn force_refresh_bypasses_cache() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("cached"), 1_000);
    let r = resolve_with_cache(&cache, "p", "v1", true, 1_001, ok_fetch("forced")).await;
    assert_eq!(r.models, Some(rows("forced")));
    assert!(!r.stale);
    assert_eq!(cache.last_good("p", "v1"), Some(rows("forced")));
}

#[tokio::test]
async fn force_refresh_failure_serves_last_good_with_warning() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("last-good"), 1_000);
    let r = resolve_with_cache(&cache, "p", "v1", true, 1_001, failing_fetch()).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    let warning = r.warning.expect("stale data must be labeled");
    assert!(warning.contains("probe failed"), "{warning}");
}

#[tokio::test]
async fn failure_without_last_good_reports_nothing_to_serve() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_000, failing_fetch()).await;
    assert!(r.models.is_none());
    assert!(!r.stale);
    assert_eq!(r.warning.as_deref(), Some("probe failed"));
}

#[tokio::test]
async fn empty_success_is_served_but_not_cached() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let empty = || -> BoxFuture<'static, ModelFetchResult> {
        Box::pin(async {
            ModelFetchResult {
                models: Some(Vec::new()),
                warning: Some("gated".to_string()),
                warning_kind: None,
            }
        })
    };
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_000, empty).await;
    assert_eq!(r.models, Some(Vec::new()));
    assert_eq!(r.warning.as_deref(), Some("gated"));
    assert!(cache.last_good("p", "v1").is_none());
}

#[test]
fn persistence_roundtrips_across_instances() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MODELS_CACHE_FILE);
    let cache = ModelCatalogCache::new(Some(path.clone()));
    cache.store("p", "v1", rows("persisted"), 1_000);
    let reloaded = ModelCatalogCache::new(Some(path.clone()));
    assert_eq!(reloaded.last_good("p", "v1"), Some(rows("persisted")));
    // `fetchedAtMs` survives the reload: staleness carries across a daemon
    // restart — an entry persisted past the threshold is not a fresh hit
    // (the first read after restart re-probes) while the last-good list
    // remains available as the failure fallback.
    assert_eq!(
        reloaded.fresh_hit("p", "v1", 1_000 + STALE_MS - 1),
        Some(rows("persisted"))
    );
    assert!(reloaded.fresh_hit("p", "v1", 1_000 + STALE_MS).is_none());
    // A version-key bump invalidates the reloaded entry too.
    assert!(reloaded.last_good("p", "v2").is_none());
    // Corrupt files are ignored, not errors.
    std::fs::write(&path, b"not json").unwrap();
    let corrupt = ModelCatalogCache::new(Some(path));
    assert!(corrupt.last_good("p", "v1").is_none());
}

#[test]
fn persistence_roundtrips_model_metadata_without_transform() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MODELS_CACHE_FILE);
    let cache = ModelCatalogCache::new(Some(path.clone()));
    let models = vec![json!({
        "id": "legacy", "name": "Legacy", "provider": "auggie",
        "isLegacyModel": true
    })];
    cache.store("auggie", AUGGIE_CATALOG_VERSION, models.clone(), 1_000);

    let reloaded = ModelCatalogCache::new(Some(path));
    assert_eq!(
        reloaded.last_good("auggie", AUGGIE_CATALOG_VERSION),
        Some(models)
    );
}

#[test]
fn persistence_load_drops_stale_default_pseudo_row() {
    // A snapshot persisted by a daemon predating the parse-time pseudo-row
    // resolution stays valid under the same version key (the adapter pin), so
    // the load path must drop the pseudo-row when real rows exist next to it.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(MODELS_CACHE_FILE);
    let cache = ModelCatalogCache::new(Some(path.clone()));
    let stale = vec![
        json!({ "id": "default", "name": "Default (recommended)", "provider": "claude-code",
                "description": "Opus 5 with 1M context · Best for everyday, complex tasks" }),
        json!({ "id": "opus[1m]", "name": "Opus (1M context)", "provider": "claude-code",
                "description": "Opus 5 with 1M context · Best for everyday, complex tasks" }),
        json!({ "id": "sonnet", "name": "Sonnet", "provider": "claude-code" }),
    ];
    cache.store("claude-code", "pin@1", stale, 1_000);

    let reloaded = ModelCatalogCache::new(Some(path.clone()));
    let served = reloaded.last_good("claude-code", "pin@1").unwrap();
    let ids: Vec<&str> = served.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["opus[1m]", "sonnet"]);

    // A sole pseudo-row is kept — the load never empties a catalog (D1).
    let cache = ModelCatalogCache::new(Some(path.clone()));
    let only_default = vec![
        json!({ "id": "default", "name": "Default (recommended)", "provider": "claude-code" }),
    ];
    cache.store("claude-code", "pin@1", only_default.clone(), 2_000);
    let reloaded = ModelCatalogCache::new(Some(path.clone()));
    assert_eq!(
        reloaded.last_good("claude-code", "pin@1"),
        Some(only_default)
    );

    // A list with no real rows (even several pseudo-rows) is left untouched —
    // retain never produces a stored-empty entry.
    let cache = ModelCatalogCache::new(Some(path.clone()));
    let all_pseudo = vec![
        json!({ "id": "default", "name": "Default", "provider": "claude-code" }),
        json!({ "id": "DEFAULT", "name": "Default (dup)", "provider": "claude-code" }),
    ];
    cache.store("claude-code", "pin@1", all_pseudo.clone(), 3_000);
    let reloaded = ModelCatalogCache::new(Some(path.clone()));
    assert_eq!(reloaded.last_good("claude-code", "pin@1"), Some(all_pseudo));

    // Sanitization is scoped to the pseudo-row-resolving providers: for any
    // other provider a `default` id is a legitimate model and survives load.
    let cache = ModelCatalogCache::new(Some(path.clone()));
    let opencode = vec![
        json!({ "id": "default", "name": "Default", "provider": "opencode" }),
        json!({ "id": "gpt-6", "name": "GPT-6", "provider": "opencode" }),
    ];
    cache.store("opencode", "pin@1", opencode.clone(), 4_000);
    let reloaded = ModelCatalogCache::new(Some(path));
    assert_eq!(reloaded.last_good("opencode", "pin@1"), Some(opencode));
}

/// cortex is hidden by default (gated on `INTENTD_ENABLE_CORTEX`, unset in
/// the test environment): its source serves an empty list with a gating
/// warning naming the env var — the default-deny shape.
#[tokio::test]
async fn cortex_source_serves_gated_empty_list_by_default() {
    let r = (source_for("cortex").unwrap().fetch)().await;
    assert_eq!(r.models, Some(Vec::new()));
    let warning = r.warning.expect("gated cortex carries a warning");
    assert!(
        warning.contains("INTENTD_ENABLE_CORTEX"),
        "gate warning names the env var: {warning}"
    );
}

/// droid is hidden by default (gated on `INTENTD_ENABLE_DROID`, unset in the
/// test environment): its source serves an empty list with a gating warning
/// without probing the droid binary.
#[tokio::test]
async fn droid_source_serves_gated_empty_list_by_default() {
    let r = (source_for("droid").unwrap().fetch)().await;
    assert_eq!(r.models, Some(Vec::new()));
    let warning = r.warning.expect("gated droid carries a warning");
    assert!(
        warning.contains("INTENTD_ENABLE_DROID"),
        "gate warning names the env var: {warning}"
    );
}

#[test]
fn registry_covers_dynamic_providers() {
    for provider in [
        "antigravity",
        "auggie",
        "cortex",
        "claude-code",
        "codex",
        "pi",
        "droid",
        "opencode",
        "grok",
        "cursor",
        "unsloth",
    ] {
        assert!(source_for(provider).is_some(), "{provider} not registered");
    }
    assert!(source_for("no-such-provider").is_none());
}

#[test]
fn registry_version_keys_follow_adapter_pins() {
    let key = |provider: &str| (source_for(provider).unwrap().version_key)();
    assert_eq!(key("auggie"), AUGGIE_CATALOG_VERSION);
    assert_eq!(key("cortex"), "");
    // Keyed on the full npx package spec (name + version), not just the
    // version constant, so a package rename also invalidates cache entries.
    assert_eq!(
        key("claude-code"),
        intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE
    );
    assert_eq!(key("pi"), intent_providers::PI_ACP_NPX_PACKAGE);
    assert_eq!(key("droid"), "");
    assert_eq!(key("opencode"), "");
    assert_eq!(key("grok"), "");
    assert_eq!(key("unsloth"), "");
    // Codex always uses the pinned adapter, including hosts with native or
    // JavaScript codex-acp executables installed.
    assert_eq!(
        key("codex"),
        intent_providers::config::CODEX_ACP_NPX_PACKAGE
    );
}

#[test]
fn codex_catalog_does_not_reuse_native_adapter_cache() {
    let cache = ModelCatalogCache::new(None);
    let models = vec![json!({"id": "gpt-5.5", "provider": "codex", "isDefault": true})];
    cache.store("codex", "", models.clone(), 1_000);
    assert_eq!(cache.reader(None).cached_default_model("codex"), None);
    assert_eq!(
        cache.reader(None).cached_catalog_claims("codex", "gpt-5.5"),
        None
    );

    cache.store(
        "codex",
        intent_providers::config::CODEX_ACP_NPX_PACKAGE,
        models,
        1_000,
    );
    assert_eq!(
        cache.reader(None).cached_default_model("codex"),
        Some("gpt-5.5".to_string())
    );
    assert_eq!(
        cache.reader(None).cached_catalog_claims("codex", "gpt-5.5"),
        Some(true)
    );
}

#[tokio::test]
async fn provider_fetch_failure_yields_stale_last_good_through_cache() {
    // A provider_models probe failure (models: None + warning) adapted via
    // `from_provider_fetch` must flow into the cache's stale fallback. Forced
    // read: a non-forced one would serve the cached entry without probing.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("droid", "", rows("droid-last-good"), 1_000);
    let failed = || -> BoxFuture<'static, ModelFetchResult> {
        Box::pin(async {
            from_provider_fetch(crate::provider_models::ProviderModelsFetch {
                models: None,
                warning: Some("droid: droid binary not found".to_string()),
                warning_kind: None,
            })
        })
    };
    let r = resolve_with_cache(&cache, "droid", "", true, 1_001, failed).await;
    assert_eq!(r.models, Some(rows("droid-last-good")));
    assert!(r.stale);
    let warning = r.warning.expect("stale data must be labeled");
    assert!(warning.contains("droid binary not found"), "{warning}");
}

#[tokio::test]
async fn concurrent_cold_reads_single_flight_one_probe() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let calls = Arc::new(AtomicUsize::new(0));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let cache = cache.clone();
            let fetch = counting_fetch(&calls, "shared");
            tokio::spawn(
                async move { resolve_with_cache(&cache, "p", "v1", false, 1_000, fetch).await },
            )
        })
        .collect();
    for h in handles {
        let r = h.await.expect("join");
        assert_eq!(r.models, Some(rows("shared")));
        assert!(!r.stale);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1, "exactly one probe runs");
}

#[tokio::test]
async fn concurrent_forced_reads_single_flight_one_probe() {
    // forceRefresh bypasses the caches but still coalesces into one probe.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("cached"), 1_000);
    let calls = Arc::new(AtomicUsize::new(0));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let cache = cache.clone();
            let fetch = counting_fetch(&calls, "forced");
            tokio::spawn(
                async move { resolve_with_cache(&cache, "p", "v1", true, 1_001, fetch).await },
            )
        })
        .collect();
    for h in handles {
        assert_eq!(h.await.expect("join").models, Some(rows("forced")));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1, "exactly one probe runs");
}

#[tokio::test]
async fn inflight_slot_is_released_after_probe() {
    // A later (post-completion) read must run its own probe, not the stale
    // shared cell — i.e. finish_inflight released the slot.
    let cache = Arc::new(ModelCatalogCache::new(None));
    let calls = Arc::new(AtomicUsize::new(0));
    let r = resolve_with_cache(
        &cache,
        "p",
        "v1",
        false,
        1_000,
        counting_fetch(&calls, "one"),
    )
    .await;
    assert_eq!(r.models, Some(rows("one")));
    let r = resolve_with_cache(
        &cache,
        "p",
        "v1",
        true,
        1_001,
        counting_fetch(&calls, "two"),
    )
    .await;
    assert_eq!(r.models, Some(rows("two")));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn negative_window_suppresses_reprobe_without_last_good() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_000, failing_fetch()).await;
    assert!(r.models.is_none());
    // Within the negative window the fetch must not run again.
    let r = resolve_with_cache(
        &cache,
        "p",
        "v1",
        false,
        1_000 + NEG_TTL_MS - 1,
        panicking_fetch(),
    )
    .await;
    assert!(r.models.is_none());
    assert!(!r.stale);
    assert_eq!(r.warning.as_deref(), Some("probe failed"));
}

#[tokio::test]
async fn cache_hit_ignores_negative_window() {
    // A cached entry under the current version key is a hit — no probe would
    // run — so a fresh negative entry (e.g. a failed forced probe moments
    // ago) never degrades a non-forced read to the stale fallback.
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("last-good"), 1_000);
    let r = resolve_with_cache(&cache, "p", "v1", true, 1_001, failing_fetch()).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    // Within the negative window: the entry is served plainly, no re-probe.
    let r = resolve_with_cache(
        &cache,
        "p",
        "v1",
        false,
        1_001 + NEG_TTL_MS - 1,
        panicking_fetch(),
    )
    .await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(!r.stale);
    assert!(r.warning.is_none());
}

#[tokio::test]
async fn negative_entry_expires_and_reprobe_succeeds() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_000, failing_fetch()).await;
    assert!(r.models.is_none());
    // Past the negative TTL the probe runs again; success clears the entry.
    let now = 1_000 + NEG_TTL_MS;
    let r = resolve_with_cache(&cache, "p", "v1", false, now, ok_fetch("recovered")).await;
    assert_eq!(r.models, Some(rows("recovered")));
    assert!(!r.stale);
    assert!(cache.negative_reason("p", "v1", now).is_none());
}

#[tokio::test]
async fn force_refresh_bypasses_negative_window() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_000, failing_fetch()).await;
    assert!(r.models.is_none());
    // Within the window a forced read still probes — and its success clears
    // the negative entry for subsequent non-forced reads.
    let r = resolve_with_cache(&cache, "p", "v1", true, 1_001, ok_fetch("forced")).await;
    assert_eq!(r.models, Some(rows("forced")));
    assert_eq!(cache.last_good("p", "v1"), Some(rows("forced")));
}

#[tokio::test]
async fn only_the_leader_records_the_probe_outcome() {
    // Followers must not re-record the shared result: a late-scheduled
    // follower of a failed probe would otherwise re-arm the negative window
    // after a newer forced probe succeeded and cleared it. Recording lives
    // inside the get_or_init initializer, so a pre-resolved cell (follower's
    // view) must leave the caches untouched.
    let cache = Arc::new(ModelCatalogCache::new(None));
    let cell = cache.join_inflight("p", "v1");
    assert!(cell
        .set(ModelFetchResult {
            models: None,
            warning: Some("stale failure".to_string()),
            warning_kind: None,
        })
        .is_ok());
    // Simulate the newer probe's success landing first.
    cache.store("p", "v1", rows("recovered"), 1_000);
    // The "follower" resolves against the pre-resolved cell: it serves the
    // shared failure view but must not write a negative entry.
    let r = resolve_with_cache(&cache, "p", "v1", true, 1_001, panicking_fetch()).await;
    assert_eq!(r.models, Some(rows("recovered")));
    assert!(r.stale);
    assert!(
        cache.negative_reason("p", "v1", 1_001).is_none(),
        "follower must not record a negative entry"
    );
    // And the recovered rows were not clobbered.
    assert_eq!(cache.last_good("p", "v1"), Some(rows("recovered")));
}

#[tokio::test]
async fn negative_entry_is_version_key_scoped() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_000, failing_fetch()).await;
    assert!(r.models.is_none());
    // A version-key bump must not be blocked by the old key's failure.
    let r = resolve_with_cache(&cache, "p", "v2", false, 1_001, ok_fetch("bumped")).await;
    assert_eq!(r.models, Some(rows("bumped")));
}

// --- cached-catalog ownership evidence (monorepo#607) ---
// These use real registry provider ids (`source_for` gates the lookup):
// auggie uses a wire-shape version; grok remains version-pin-free.

#[test]
fn cached_catalog_claims_matches_bare_and_compound_row_ids() {
    let cache = ModelCatalogCache::new(None);
    cache.store(
        "auggie",
        AUGGIE_CATALOG_VERSION,
        vec![
            json!({ "id": "fable-5", "name": "Fable 5", "provider": "auggie" }),
            json!({ "id": "auggie:fable-6", "name": "Fable 6", "provider": "auggie" }),
            json!({ "id": "grok:foreign-model", "name": "Foreign", "provider": "grok" }),
        ],
        1_000,
    );
    // Exact bare id and the bare part of a self-prefixed compound row id
    // both claim.
    assert_eq!(
        cache
            .reader(None)
            .cached_catalog_claims("auggie", "fable-5"),
        Some(true)
    );
    assert_eq!(
        cache
            .reader(None)
            .cached_catalog_claims("auggie", "fable-6"),
        Some(true)
    );
    // A foreign-prefixed row id is not an ownership claim.
    assert_eq!(
        cache
            .reader(None)
            .cached_catalog_claims("auggie", "foreign-model"),
        Some(false)
    );
    // Present catalog without the id is affirmative disproof.
    assert_eq!(
        cache
            .reader(None)
            .cached_catalog_claims("auggie", "grok-4-fast"),
        Some(false)
    );
    // Prefix/substring must not match.
    assert_eq!(
        cache.reader(None).cached_catalog_claims("auggie", "fable"),
        Some(false)
    );
}

#[test]
fn cached_effort_levels_reads_matching_row() {
    let cache = ModelCatalogCache::new(None);
    cache.store(
        "auggie",
        AUGGIE_CATALOG_VERSION,
        vec![
            json!({ "id": "fable-5", "name": "Fable 5", "provider": "auggie",
                    "effortLevels": ["low", "high"] }),
            json!({ "id": "auggie:fable-6", "name": "Fable 6", "provider": "auggie" }),
        ],
        1_000,
    );
    assert_eq!(
        cache.reader(None).cached_effort_levels("fable-5"),
        Some(vec!["low".to_string(), "high".to_string()])
    );
    // A compound id scopes the search to its provider and matches the bare part.
    assert_eq!(
        cache.reader(None).cached_effort_levels("auggie:fable-5"),
        Some(vec!["low".to_string(), "high".to_string()])
    );
    // A row that declares no levels, an unknown id, and a foreign-scoped
    // compound id all carry no evidence.
    assert_eq!(cache.reader(None).cached_effort_levels("fable-6"), None);
    assert_eq!(
        cache.reader(None).cached_effort_levels("unknown-model"),
        None
    );
    assert_eq!(
        cache.reader(None).cached_effort_levels("grok:fable-5"),
        None
    );
}

#[test]
fn cached_catalog_claims_none_without_usable_entry() {
    let cache = ModelCatalogCache::new(None);
    // No entry at all → no evidence.
    assert_eq!(
        cache.reader(None).cached_catalog_claims("grok", "fable-5"),
        None
    );
    // Unregistered provider id → no evidence.
    cache.store("not-a-provider", "", rows("fable-5"), 1_000);
    assert_eq!(
        cache
            .reader(None)
            .cached_catalog_claims("not-a-provider", "fable-5"),
        None
    );
    // Version-key mismatch (stale pin) → the entry is not evidence.
    cache.store(
        "codex",
        "stale-pin",
        vec![json!({ "id": "fable-5", "name": "x", "provider": "codex" })],
        1_000,
    );
    assert_eq!(
        cache.reader(None).cached_catalog_claims("codex", "fable-5"),
        None
    );
}

#[test]
fn cached_default_model_reads_is_default_row() {
    let cache = ModelCatalogCache::new(None);
    cache.store(
        "auggie",
        AUGGIE_CATALOG_VERSION,
        vec![
            json!({ "id": "fable-5", "name": "Fable 5", "provider": "auggie" }),
            json!({ "id": "sonnet5", "name": "Sonnet 5", "provider": "auggie",
                    "isDefault": true }),
        ],
        1_000,
    );
    assert_eq!(
        cache.reader(None).cached_default_model("auggie"),
        Some("sonnet5".to_string())
    );
}

#[test]
fn cached_default_model_none_without_usable_entry() {
    let cache = ModelCatalogCache::new(None);
    // No entry at all → None.
    assert_eq!(cache.reader(None).cached_default_model("auggie"), None);
    // Catalog without an isDefault row (including an explicit false) → None.
    cache.store(
        "auggie",
        AUGGIE_CATALOG_VERSION,
        vec![
            json!({ "id": "fable-5", "name": "Fable 5", "provider": "auggie" }),
            json!({ "id": "sonnet5", "name": "Sonnet 5", "provider": "auggie",
                    "isDefault": false }),
        ],
        1_000,
    );
    assert_eq!(cache.reader(None).cached_default_model("auggie"), None);
    // Unregistered provider id → None.
    cache.store(
        "not-a-provider",
        "",
        vec![
            json!({ "id": "m", "name": "M", "provider": "not-a-provider",
                     "isDefault": true }),
        ],
        1_000,
    );
    assert_eq!(
        cache.reader(None).cached_default_model("not-a-provider"),
        None
    );
    // Version-key mismatch (stale pin) → the entry is not usable.
    cache.store(
        "codex",
        "stale-pin",
        vec![json!({ "id": "gpt-5", "name": "GPT-5", "provider": "codex",
                     "isDefault": true })],
        1_000,
    );
    assert_eq!(cache.reader(None).cached_default_model("codex"), None);
}

#[test]
fn providers_claiming_model_cached_walks_registry() {
    let cache = ModelCatalogCache::new(None);
    assert!(cache
        .reader(None)
        .providers_claiming_model_cached("fable-5")
        .is_empty());
    cache.store(
        "auggie",
        AUGGIE_CATALOG_VERSION,
        vec![json!({ "id": "fable-5", "name": "Fable 5", "provider": "auggie" })],
        1_000,
    );
    cache.store(
        "grok",
        "",
        vec![json!({ "id": "grok-4-fast", "name": "Grok", "provider": "grok" })],
        1_000,
    );
    assert_eq!(
        cache
            .reader(None)
            .providers_claiming_model_cached("fable-5"),
        vec!["auggie".to_string()]
    );
    assert_eq!(
        cache
            .reader(None)
            .providers_claiming_model_cached("grok-4-fast"),
        vec!["grok".to_string()]
    );
}

#[cfg(unix)]
fn antigravity_executables() -> (tempfile::TempDir, String, String) {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let paths: Vec<_> = ["provider-a", "provider-b"]
        .into_iter()
        .map(|name| {
            let path = dir.path().join(name);
            std::fs::write(&path, "#!/bin/sh\nexit 99\n").unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
            path.to_str().unwrap().to_string()
        })
        .collect();
    (dir, paths[0].clone(), paths[1].clone())
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_identity_scopes_persisted_fallback_and_cache_only_evidence() {
    let (dir, a, b) = antigravity_executables();
    let key_a = AntigravityModelSource::resolve(Some(&a)).version_key;
    let key_b = AntigravityModelSource::resolve(Some(&b)).version_key;
    assert_ne!(key_a, key_b);
    let path = dir.path().join("models.json");
    let cache = Arc::new(ModelCatalogCache::new(Some(path.clone())));
    let models = vec![json!({"id":"model-a", "isDefault":true, "effortLevels":["high"]})];
    cache.store("antigravity", "", models.clone(), 1);
    assert_eq!(
        cache
            .reader(Some(a.clone()))
            .cached_default_model("antigravity"),
        None
    );
    cache.store("antigravity", &key_a, models, 1);
    let a_reader = cache.reader(Some(a.clone()));
    assert_eq!(
        a_reader.cached_default_model("antigravity").as_deref(),
        Some("model-a")
    );
    assert_eq!(
        a_reader.cached_catalog_claims("antigravity", "model-a"),
        Some(true)
    );
    assert_eq!(
        a_reader.cached_effort_levels("antigravity:model-a"),
        Some(vec!["high".into()])
    );
    assert!(a_reader
        .providers_claiming_model_cached("model-a")
        .contains(&"antigravity".into()));
    let cache = Arc::new(ModelCatalogCache::new(Some(path)));
    let reader = cache.reader(Some(b));
    assert_eq!(reader.cached_default_model("antigravity"), None);
    assert_eq!(reader.cached_default_or_first_model("antigravity"), None);
    assert_eq!(reader.cached_catalog_claims("antigravity", "model-a"), None);
    assert_eq!(reader.cached_effort_levels("antigravity:model-a"), None);
    assert!(!reader
        .providers_claiming_model_cached("model-a")
        .contains(&"antigravity".into()));
    let failed = resolve_with_cache(&cache, "antigravity", &key_b, false, 2, failing_fetch()).await;
    assert!(
        failed.models.is_none(),
        "A cannot be B's last-good fallback"
    );
    let fresh =
        resolve_with_cache(&cache, "antigravity", &key_a, false, 2, panicking_fetch()).await;
    assert_eq!(fresh.models.unwrap()[0]["id"], "model-a");
}

#[cfg(unix)]
#[tokio::test]
async fn antigravity_inflight_and_negative_results_cannot_cross_executables() {
    let (_dir, a, b) = antigravity_executables();
    let key_a = AntigravityModelSource::resolve(Some(&a)).version_key;
    let key_b = AntigravityModelSource::resolve(Some(&b)).version_key;
    let cache = Arc::new(ModelCatalogCache::new(None));
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
    let other = cache.clone();
    let old_key = key_a.clone();
    let pending = tokio::spawn(async move {
        resolve_with_cache(&other, "antigravity", &old_key, false, 1, || {
            Box::pin(async {
                started_tx.send(()).unwrap();
                finish_rx.await.unwrap();
                ModelFetchResult {
                    models: Some(rows("model-a")),
                    warning: None,
                    warning_kind: None,
                }
            })
        })
        .await
    });
    started_rx.await.unwrap();
    let b_result =
        resolve_with_cache(&cache, "antigravity", &key_b, false, 1, ok_fetch("model-b")).await;
    assert_eq!(b_result.models.unwrap()[0]["id"], "model-b");
    finish_tx.send(()).unwrap();
    assert_eq!(pending.await.unwrap().models.unwrap()[0]["id"], "model-a");
    let b_result =
        resolve_with_cache(&cache, "antigravity", &key_b, false, 2, ok_fetch("model-b")).await;
    assert_eq!(b_result.models.unwrap()[0]["id"], "model-b");
    let _ = resolve_with_cache(&cache, "antigravity", &key_a, true, 3, failing_fetch()).await;
    let b_result = resolve_with_cache(
        &cache,
        "antigravity",
        &key_b,
        true,
        3,
        ok_fetch("model-b-new"),
    )
    .await;
    assert_eq!(b_result.models.unwrap()[0]["id"], "model-b-new");
}

fn installed_selection(key: &str) -> super::InstalledSelection {
    super::InstalledSelection {
        observed: tokio::time::Instant::now(),
        profile_key: None,
        key: key.into(),
        command: Err("must not start a CLI on a cached read".into()),
        account_models: None,
    }
}

#[tokio::test]
async fn forced_read_after_a_clear_never_reuses_a_probe_started_before_it() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let key = "claude-test:v1";
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
    let other = cache.clone();
    let before_clear = tokio::spawn(async move {
        resolve_with_cache(&other, "claude-code", key, false, 1, || {
            Box::pin(async {
                started_tx.send(()).unwrap();
                finish_rx.await.unwrap();
                ModelFetchResult {
                    models: Some(rows("claude-fable-5-1[1m]")),
                    warning: None,
                    warning_kind: None,
                }
            })
        })
        .await
    });
    started_rx.await.unwrap();

    let other = cache.clone();
    let refresh = tokio::spawn(async move {
        other.retire_inflight("claude-code", key).await;
        resolve_with_cache(&other, "claude-code", key, true, 2, ok_fetch("fable")).await
    });
    // Let the refresh reach the running probe before that probe finishes.
    tokio::task::yield_now().await;
    finish_tx.send(()).unwrap();

    let old = before_clear.await.unwrap().models.unwrap();
    assert_eq!(old[0]["id"], "claude-fable-5-1[1m]");
    let fresh = refresh.await.unwrap().models.unwrap();
    assert_eq!(
        fresh[0]["id"], "fable",
        "the refresh probed after the clear"
    );
    assert_eq!(
        cache.last_good("claude-code", key).unwrap()[0]["id"],
        "fable",
        "the earlier probe cannot overwrite the refreshed list"
    );
}

#[tokio::test]
async fn claude_cached_catalog_warns_when_account_models_cannot_refresh() {
    let home = tempfile::tempdir().unwrap();
    let answered = ModelCatalogCache::now_ms() - 30 * 24 * 60 * 60 * 1000;
    std::fs::write(
        home.path().join(".claude.json"),
        format!(
            r#"{{"additionalModelOptionsAnsweredAt":{answered},
                "additionalModelOptionsCache":[{{"value":"claude-fable-5-1[1m]"}}]}}"#
        ),
    )
    .unwrap();
    let check = crate::claude_account_models::AccountModelsCheck::from_env(|key| match key {
        "CLAUDE_CODE_OAUTH_TOKEN" => Some("tok".into()),
        "HOME" => Some(home.path().into()),
        _ => None,
    });
    assert!(check.is_some());
    let cache = Arc::new(ModelCatalogCache::new(None));
    let key = "installed-test:claude";
    let insert = |account_models| {
        cache.installed.lock().unwrap().insert(
            "claude-code".into(),
            super::InstalledSelection {
                account_models,
                ..installed_selection(key)
            },
        );
    };
    insert(check);
    cache.test_store(
        "claude-code",
        key,
        vec![json!({"id":"claude-fable-5-1[1m]"})],
        ModelCatalogCache::now_ms(),
    );
    for _ in 0..2 {
        let resolved = cache.resolve_installed("claude-code", false).await;
        assert_eq!(resolved.models.unwrap()[0]["id"], "claude-fable-5-1[1m]");
        assert!(!resolved.stale);
        assert_eq!(resolved.warning_kind, None);
        assert_eq!(
            resolved.warning,
            Some(crate::claude_account_models::warning_text(30)),
            "every cached read carries the warning"
        );
    }

    insert(None);
    let resolved = cache.resolve_installed("claude-code", false).await;
    assert_eq!(
        resolved.warning, None,
        "a full sign-in refreshes on its own"
    );
}

#[tokio::test]
async fn installed_cli_cached_reads_do_not_start_version_or_adapter_processes() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let key = "installed-test:cached";
    cache
        .installed
        .lock()
        .unwrap()
        .insert("codex".into(), installed_selection(key));
    cache.test_store(
        "codex",
        key,
        vec![serde_json::json!({"id":"new-model"})],
        ModelCatalogCache::now_ms(),
    );
    for _ in 0..5 {
        let resolved = cache.resolve_installed("codex", false).await;
        assert_eq!(resolved.models.unwrap()[0]["id"], "new-model");
        assert!(!resolved.stale);
    }
    assert_eq!(
        cache
            .reader(None)
            .cached_catalog_claims("codex", "new-model"),
        Some(true)
    );
}

#[tokio::test]
async fn installed_cli_obsolete_inflight_probe_cannot_overwrite_or_serve_new_source() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache
        .installed
        .lock()
        .unwrap()
        .insert("codex".into(), installed_selection("installed-test:old"));
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let old_cache = cache.clone();
    let old = tokio::spawn(async move {
        resolve_with_cache(
            &old_cache,
            "codex",
            "installed-test:old",
            true,
            ModelCatalogCache::now_ms(),
            move || {
                Box::pin(async move {
                    started_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                    ModelFetchResult {
                        models: Some(vec![serde_json::json!({"id":"old"})]),
                        warning: None,
                        warning_kind: None,
                    }
                })
            },
        )
        .await
    });
    started_rx.await.unwrap();
    cache
        .installed
        .lock()
        .unwrap()
        .insert("codex".into(), installed_selection("installed-test:new"));
    cache.test_store(
        "codex",
        "installed-test:new",
        vec![serde_json::json!({"id":"new"})],
        ModelCatalogCache::now_ms(),
    );
    release_tx.send(()).unwrap();
    let result = old.await.unwrap();
    assert!(result.models.is_none());
    assert_eq!(
        cache.last_good("codex", "installed-test:new").unwrap()[0]["id"],
        "new"
    );
}

#[tokio::test]
async fn installed_cli_failed_refresh_only_serves_same_runtime_and_auth_last_good() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let key = "installed-test:account-a";
    cache
        .installed
        .lock()
        .unwrap()
        .insert("codex".into(), installed_selection(key));
    cache.test_store(
        "codex",
        key,
        vec![serde_json::json!({"id":"a-model"})],
        ModelCatalogCache::now_ms(),
    );
    let failure = || {
        Box::pin(async {
            ModelFetchResult {
                models: None,
                warning: Some("offline".into()),
                warning_kind: None,
            }
        }) as intent_core::BoxFuture<'static, ModelFetchResult>
    };
    let same = resolve_with_cache(
        &cache,
        "codex",
        key,
        true,
        ModelCatalogCache::now_ms(),
        failure,
    )
    .await;
    assert!(same.stale);
    assert_eq!(same.models.unwrap()[0]["id"], "a-model");
    let next = "installed-test:account-b";
    cache
        .installed
        .lock()
        .unwrap()
        .insert("codex".into(), installed_selection(next));
    let changed = resolve_with_cache(
        &cache,
        "codex",
        next,
        true,
        ModelCatalogCache::now_ms(),
        failure,
    )
    .await;
    assert!(changed.models.is_none());
    assert!(!changed.stale);
}

/// Run production discovery in a fresh process so cached shell state and the
/// developer's credentials cannot participate in this account-change test.
#[cfg(target_os = "linux")]
#[test]
fn installed_cli_credential_file_rotation_rejects_last_good_account() {
    use intent_core::WorkspaceApi;
    use std::os::unix::fs::PermissionsExt;
    const CHILD: &str = "INTENT_TEST_CREDENTIAL_FILE";
    if let Ok(key) = std::env::var(CHILD) {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let root = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
            let services = crate::Services::new_isolated(
                intent_store::Store::open(&root.join("test.db"))
                    .await
                    .unwrap(),
            );
            let first = services
                .models_list(Some("claude-code".into()), true)
                .await
                .unwrap();
            assert_eq!(first["models"][0]["id"], "account-a", "{key}: {first}");
            // Failed fingerprinting must invalidate access to the previous
            // account's models, even while its last-good entry is still fresh.
            let credential = root.join("credential");
            std::fs::remove_file(&credential).unwrap();
            std::fs::create_dir(&credential).unwrap();
            let unreadable = services
                .models_list(Some("claude-code".into()), true)
                .await
                .unwrap();
            assert_eq!(
                unreadable["models"],
                serde_json::json!([]),
                "{key}: {unreadable}"
            );
            assert!(!unreadable["stale"].as_bool().unwrap_or(false));
            let cached_failure = services
                .models_list(Some("claude-code".into()), false)
                .await
                .unwrap();
            assert_eq!(cached_failure["models"], serde_json::json!([]));
            std::fs::remove_dir(&credential).unwrap();
            std::fs::write(&credential, "account-a").unwrap();
            if key == "CLAUDE_CODE_CLIENT_KEY" {
                let config = root.join(".claude.json");
                std::fs::write(
                    &config,
                    serde_json::json!({"history":"x".repeat(1024 * 1024)}).to_string(),
                )
                .unwrap();
                let oversized = services
                    .models_list(Some("claude-code".into()), true)
                    .await
                    .unwrap();
                assert_eq!(oversized["models"], serde_json::json!([]), "{oversized}");
                assert!(!oversized["stale"].as_bool().unwrap_or(false));
                std::fs::remove_file(config).unwrap();
            }
            std::fs::write(root.join("fail"), "").unwrap();
            let unchanged = services
                .models_list(Some("claude-code".into()), true)
                .await
                .unwrap();
            assert_eq!(unchanged["models"], first["models"], "{key}: {unchanged}");
            assert_eq!(unchanged["stale"], true, "{key}: {unchanged}");
            std::fs::write(root.join("credential"), "account-b").unwrap();
            let second = services
                .models_list(Some("claude-code".into()), true)
                .await
                .unwrap();
            assert_eq!(
                second["models"].as_array().unwrap().len(),
                0,
                "{key}: {second}"
            );
            assert!(
                !second["stale"].as_bool().unwrap_or(false),
                "{key}: {second}"
            );
        });
        return;
    }
    let node = intent_providers::find_node().expect("Node required");
    for key in [
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_CONFIG_FILE",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AZURE_FEDERATED_TOKEN_FILE",
        "AZURE_CLIENT_CERTIFICATE_PATH",
        "CLAUDE_CODE_CLIENT_CERT",
        "CLAUDE_CODE_CLIENT_KEY",
    ] {
        let root = tempfile::tempdir().unwrap();
        let bin = root.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        // Discovery pairs npx with the real Node location. A symlink would
        // select the host's npx, so keep a launcher inside the fixture directory.
        let launcher = format!(
            "#!/bin/sh\nexec '{}' \"$@\"\n",
            node.to_string_lossy().replace('\'', "'\\''")
        );
        std::fs::write(bin.join("node"), launcher).unwrap();
        std::fs::set_permissions(bin.join("node"), std::fs::Permissions::from_mode(0o755)).unwrap();
        let claude = format!(
            "#!/bin/sh\nprintf '%s\\n' '{}'\n",
            intent_providers::test_support::current_cli_version(
                intent_providers::installed_cli::InstalledCli::Claude
            )
        );
        for (name, script) in [
            ("claude", claude.as_str()),
            (
                "npx",
                r"#!/usr/bin/env node
const fs=require('fs'),path=require('path'),root=process.env.HOME;
if(process.argv.includes('--version')) { console.log('11.0.0');process.exit(0); }
if(process.env.CLAUDE_CODE_EXECUTABLE!==path.join(root,'bin/claude')) process.exit(8);
require('readline').createInterface({input:process.stdin}).on('line',line=>{
 const m=JSON.parse(line); if(m.id===undefined)return;
 if(m.method==='session/new' && fs.existsSync(path.join(root,'fail'))) {
  console.log(JSON.stringify({jsonrpc:'2.0',id:m.id,error:{code:-32000,message:'fixture auth unavailable'}}));return;
 }
 const token=fs.readFileSync(process.env[process.env.INTENT_TEST_CREDENTIAL_FILE],'utf8');
 const result=m.method==='initialize'?{protocolVersion:1,agentCapabilities:{}}:
 {sessionId:'fixture',models:{availableModels:[{modelId:token,name:token}],currentModelId:token}};
 console.log(JSON.stringify({jsonrpc:'2.0',id:m.id,result}));
});
",
            ),
        ] {
            let file = bin.join(name);
            std::fs::write(&file, script).unwrap();
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let credential = root.path().join("credential");
        std::fs::write(&credential, "account-a").unwrap();
        let output=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "model_catalog::tests::installed_cli_credential_file_rotation_rejects_last_good_account", "--nocapture"])
            .env_clear()
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
            .env("HOME",root.path()).env("SHELL","/bin/sh")
            .env("PATH",std::env::join_paths([bin,std::path::PathBuf::from("/usr/bin"),std::path::PathBuf::from("/bin")]).unwrap())
            .env(CHILD,key).env(key,&credential).output().unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{key}: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

fn profile_env(reference: &str, fingerprint: &str) -> Arc<intent_acp::ProfileEnv> {
    Arc::new(intent_acp::ProfileEnv::new(
        reference,
        fingerprint,
        Vec::new(),
    ))
}

fn profile_selection(key: &str, profile: &intent_acp::ProfileEnv) -> super::InstalledSelection {
    super::InstalledSelection {
        profile_key: Some(profile.cache_key()),
        ..installed_selection(key)
    }
}

#[tokio::test]
async fn profile_catalogs_never_cross_references_or_the_default() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let work = profile_env("codex@work", "f1");
    let personal = profile_env("codex@personal", "f1");
    for (reference, profile, model) in [
        ("codex@work", &work, "work-model"),
        ("codex@personal", &personal, "personal-model"),
    ] {
        let key = format!("installed-test:{reference}");
        cache
            .installed
            .lock()
            .unwrap()
            .insert(reference.into(), profile_selection(&key, profile));
        cache.test_store(
            reference,
            &key,
            vec![serde_json::json!({ "id": model })],
            ModelCatalogCache::now_ms(),
        );
    }
    let resolved = cache
        .resolve_installed_for("codex@work", Some(work.clone()), false)
        .await;
    assert_eq!(resolved.models.unwrap()[0]["id"], "work-model");
    let resolved = cache
        .resolve_installed_for("codex@personal", Some(personal.clone()), false)
        .await;
    assert_eq!(resolved.models.unwrap()[0]["id"], "personal-model");
    // The Default configuration has its own (here empty) slot.
    cache.installed.lock().unwrap().insert(
        "codex".into(),
        installed_selection("installed-test:default"),
    );
    let resolved = cache.resolve_installed("codex", false).await;
    assert!(resolved.models.is_none());
}

#[test]
fn installed_selection_is_reused_only_for_the_same_profile_settings() {
    let now = tokio::time::Instant::now();
    let earlier = now.checked_sub(std::time::Duration::from_secs(1)).unwrap();
    let work = profile_env("codex@work", "f1");
    let edited = profile_env("codex@work", "f2");
    let prior = profile_selection("installed-test:work", &work);
    let current = Some(work.cache_key());
    assert!(super::reusable_selection(
        &prior,
        earlier,
        false,
        current.as_deref()
    ));
    assert!(!super::reusable_selection(
        &prior,
        earlier,
        false,
        Some(edited.cache_key()).as_deref()
    ));
    assert!(!super::reusable_selection(&prior, earlier, false, None));
    assert!(!super::reusable_selection(
        &installed_selection("installed-test:default"),
        earlier,
        false,
        current.as_deref()
    ));
}

fn failing_fetch_kind(
    kind: ModelWarningKind,
) -> impl FnOnce() -> BoxFuture<'static, ModelFetchResult> {
    move || {
        Box::pin(async move {
            ModelFetchResult {
                models: None,
                warning: Some("probe failed".to_string()),
                warning_kind: Some(kind),
            }
        })
    }
}

#[test]
fn warning_kind_wire_values_are_kebab_case() {
    assert_eq!(ModelWarningKind::CliMissing.as_wire(), "cli-missing");
    assert_eq!(
        ModelWarningKind::PrerequisiteMissing.as_wire(),
        "prerequisite-missing"
    );
    let mut out = json!({ "warning": "w" });
    insert_warning_kind(&mut out, Some(ModelWarningKind::CliMissing));
    assert_eq!(out["warningKind"], "cli-missing");
    let mut out = json!({ "warning": "w" });
    insert_warning_kind(&mut out, None);
    assert!(out.get("warningKind").is_none());
    // Never without a warning (PROTOCOL §5.30 "Warning kind").
    let mut out = json!({ "models": [] });
    insert_warning_kind(&mut out, Some(ModelWarningKind::CliMissing));
    assert!(out.get("warningKind").is_none());
}

#[tokio::test]
async fn failed_probe_kind_is_served_and_kept_in_negative_window() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let kind = ModelWarningKind::CliMissing;
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_000, failing_fetch_kind(kind)).await;
    assert!(r.models.is_none());
    assert_eq!(r.warning_kind, Some(kind));
    let r = resolve_with_cache(
        &cache,
        "p",
        "v1",
        false,
        1_000 + NEG_TTL_MS - 1,
        panicking_fetch(),
    )
    .await;
    assert!(r.models.is_none());
    assert_eq!(r.warning.as_deref(), Some("probe failed"));
    assert_eq!(r.warning_kind, Some(kind));
}

#[tokio::test]
async fn stale_fallback_carries_the_failure_kind() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let kind = ModelWarningKind::PrerequisiteMissing;
    cache.store("p", "v1", rows("last-good"), 0);
    let aged = STALE_MS + 10;
    // Forced failure: last-good served stale with the failure's kind.
    let r = resolve_with_cache(&cache, "p", "v1", true, aged, failing_fetch_kind(kind)).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    assert_eq!(r.warning_kind, Some(kind));
    // Aged entry re-served inside the negative window: same kind.
    let r = resolve_with_cache(&cache, "p", "v1", false, aged + 1, panicking_fetch()).await;
    assert_eq!(r.models, Some(rows("last-good")));
    assert!(r.stale);
    assert_eq!(r.warning_kind, Some(kind));
}

#[tokio::test]
async fn generic_failure_and_background_refresh_notice_have_no_kind() {
    let cache = Arc::new(ModelCatalogCache::new(None));
    let r = resolve_with_cache(&cache, "p", "v1", false, 1_000, failing_fetch()).await;
    assert!(r.warning.is_some());
    assert_eq!(r.warning_kind, None);
    let cache = Arc::new(ModelCatalogCache::new(None));
    cache.store("p", "v1", rows("last-good"), 0);
    let r = resolve_with_cache(&cache, "p", "v1", false, STALE_MS + 10, ok_fetch("new")).await;
    assert!(r.stale);
    assert!(r.warning.is_some());
    assert_eq!(r.warning_kind, None);
}

#[tokio::test]
async fn installed_cli_command_error_kind_reaches_the_resolved_catalog() {
    for kind in [
        Some(ModelWarningKind::CliMissing),
        Some(ModelWarningKind::PrerequisiteMissing),
        None,
    ] {
        let cache = Arc::new(ModelCatalogCache::new(None));
        let mut selection = installed_selection("installed-unavailable:codex");
        selection.command = Err(crate::provider_models::CatalogUnavailable {
            reason: "codex catalog unavailable".into(),
            kind,
        });
        cache
            .installed
            .lock()
            .unwrap()
            .insert("codex".into(), selection);
        let resolved = cache.resolve_installed("codex", false).await;
        assert!(resolved.models.is_none());
        assert_eq!(
            resolved.warning.as_deref(),
            Some("codex catalog unavailable")
        );
        assert_eq!(resolved.warning_kind, kind);
    }
}

#[tokio::test]
async fn a_changed_installed_cli_failure_is_not_served_the_old_cached_kind() {
    // Installing Node.js fixes the npx prerequisite but the CLI is still
    // missing: inside the 60s negative window the new cause must win.
    let cache = Arc::new(ModelCatalogCache::new(None));
    for (kind, reason) in [
        (ModelWarningKind::PrerequisiteMissing, "npx missing"),
        (ModelWarningKind::CliMissing, "codex missing"),
    ] {
        cache.test_install_selection_error(
            "codex",
            crate::provider_models::CatalogUnavailable {
                reason: reason.into(),
                kind: Some(kind),
            },
        );
        let resolved = cache.resolve_installed("codex", false).await;
        assert_eq!(resolved.warning.as_deref(), Some(reason));
        assert_eq!(resolved.warning_kind, Some(kind));
    }
}

/// A named profile's catalog cache key follows the configured executable of
/// its base (`providers.paths.<base>`), so pointing Cursor or DSH at another
/// binary never serves the previous binary's rows as fresh.
#[cfg(unix)]
#[test]
fn profile_cache_key_follows_the_configured_executable() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    for (command, base) in [
        ("cursor-agent", "cursor"),
        ("dsh", "dsh"),
        ("agy", "antigravity"),
    ] {
        let [a, b] = ["a", "b"].map(|name| {
            let path = dir.path().join(command).join(name).join(command);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "#!/bin/sh\n").unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        });
        let key_a = super::profile_base_version_key(base, a.to_str());
        let key_b = super::profile_base_version_key(base, b.to_str());
        assert_ne!(key_a, key_b, "{base}");
        assert_eq!(
            key_a,
            super::profile_base_version_key(base, a.to_str()),
            "{base}"
        );
    }
}

/// The Cursor catalog cache key follows the resolved `cursor-agent`, so a
/// `providers.paths.cursor` change never serves another binary's rows.
#[cfg(unix)]
#[test]
fn cursor_version_key_tracks_the_resolved_executable() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let [a, b] = ["a", "b"].map(|name| {
        let path = dir.path().join(name).join("cursor-agent");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    });
    let key_a = super::CursorModelSource::resolve(a.to_str()).version_key;
    let key_b = super::CursorModelSource::resolve(b.to_str()).version_key;
    assert!(key_a.starts_with("cursor-executable-v1:"), "{key_a}");
    assert_ne!(key_a, key_b);
    assert_eq!(
        key_a,
        super::CursorModelSource::resolve(a.to_str()).version_key
    );
    assert_eq!(
        super::CursorModelSource::resolve(a.to_str())
            .binary
            .as_deref(),
        Some(a.as_path())
    );
}
