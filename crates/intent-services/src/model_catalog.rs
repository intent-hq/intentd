//! Generic per-provider model-catalog cache + source registry (PROTOCOL §5.30).
//!
//! One cache implementation serves every provider: entries are keyed by
//! provider id and carry a version key (e.g. a pinned ACP adapter version) so
//! a pin bump invalidates the cached list automatically. Successful non-empty
//! fetches are persisted in the daemon data dir and served as fresh for
//! [`MODELS_STALE_AFTER`] (empty-but-successful results are served but not
//! cached). A non-forced read never blocks on a probe while there is any
//! last-good list to serve (intent-hq/intent#3874, stale-while-revalidate):
//! a fresh entry is a plain hit, and an **aged** entry (at or past the
//! staleness threshold) is served immediately — labeled `stale` with a
//! `warning` — while a refresh probe runs in the background so newly
//! released provider models appear without a manual refresh. A blocking
//! probe remains only where it is unavoidable: a true cache miss (no entry
//! for the provider under its current version key) and a `force_refresh`
//! read; each falls back to the last-good list — labeled `stale` with a
//! `warning` — only when the probe fails, so an aged entry whose provider
//! is unreachable never degrades below the last-good list.
//!
//! Probes are bounded four ways so a broken adapter cannot be re-spawned on
//! every `models.list` call: concurrent fetches for one (provider, version
//! key) are **single-flighted** (one probe runs; blocking callers share its
//! result, and a stale-serving read neither starts a second probe nor awaits
//! the running one), a failed probe is **negatively cached** for
//! [`MODELS_NEGATIVE_TTL`] — within that window a non-forced read that is
//! not a fresh hit skips the probe and serves what the cache has: the
//! stale-labeled last-good list for an aged entry (a fresh entry is a plain
//! hit before the negative window is even consulted), or nothing to serve on
//! a true miss — a background refresh is bounded by a hard timeout
//! ([`MODELS_BACKGROUND_REFRESH_TIMEOUT`]) that records a negative entry and
//! releases the in-flight slot, so a wedged probe cannot pin it forever, and
//! background refreshes across providers share a daemon-wide concurrency cap
//! ([`MODELS_BACKGROUND_REFRESH_CONCURRENCY`]), so simultaneous stale reads
//! cannot fan out one adapter/CLI spawn per provider at once.
//! `force_refresh` bypasses the negative entry but still single-flights.
//!
//! The registry lists every provider with a daemon-side model source: auggie
//! (rich CLI fetch), cortex (empty catalog — the provider CLI owns model
//! selection), the
//! ACP-probe sources (claude-code/codex/pi/droid), the native-CLI sources
//! (opencode, grok), and the HTTP-fetch source (unsloth) via
//! [`crate::provider_models`].

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use intent_core::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::OnceCell;

/// File name of the persisted cache inside the daemon data dir.
pub(crate) const MODELS_CACHE_FILE: &str = "models-cache.json";

/// How long a failed probe suppresses re-fetching (negative cache TTL): the
/// probe spawns an adapter/CLI, so a persistent failure must not be retried
/// on every `models.list` call (PROTOCOL §5.30).
pub(crate) const MODELS_NEGATIVE_TTL: std::time::Duration = std::time::Duration::from_secs(60);

/// How long a cached success is served as fresh before a non-forced read
/// re-probes the provider (age-based staleness threshold): without it a
/// cached catalog is served forever and newly released provider models never
/// appear until a manual forced refresh (intent-hq/intent#3682). A failed
/// re-probe never degrades service — the aged entry keeps being served,
/// labeled `stale` + `warning` (PROTOCOL §5.30).
pub(crate) const MODELS_STALE_AFTER: std::time::Duration =
    std::time::Duration::from_secs(24 * 60 * 60);

/// Hard cap on a background stale-while-revalidate refresh probe
/// (intent-hq/intent#3874): on expiry the probe is abandoned (the fetch
/// future is dropped), the failure is negatively cached like any other probe
/// failure, and the in-flight slot is released — a wedged adapter can never
/// pin the slot and block future refreshes. Generous relative to observed
/// probe latency (~1s): the timeout only exists to unwedge, not to race.
pub(crate) const MODELS_BACKGROUND_REFRESH_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(30);

/// Daemon-wide cap on concurrently running background refresh probes — the
/// global concurrency cap the RPC cost contract requires on a rung-2
/// (stale-while-revalidate) refresher (AGENTS.md → Performance). Every
/// (provider, version key) slot reaches the spawn independently, so without
/// this cap simultaneous stale reads across providers would spawn one
/// adapter/CLI subprocess per provider at once. Excess refreshes queue on
/// the semaphore — they are detached and latency-insensitive — and the hard
/// timeout starts only once the fetch actually runs.
pub(crate) const MODELS_BACKGROUND_REFRESH_CONCURRENCY: usize = 2;

/// Machine-readable cause of a failed catalog fetch, served as the
/// provider-scoped `models.list` `warningKind` (PROTOCOL §5.30 "Warning
/// kind"). Only causes a client can act on get a kind; every other failure
/// carries none, so clients key presentation on this, never on `warning`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelWarningKind {
    /// The provider CLI binary the catalog requires is not installed.
    CliMissing,
    /// A runtime the pinned adapter needs (Node.js with `npx`) is missing.
    PrerequisiteMissing,
    /// The probe, or its wait for a free adapter slot, timed out.
    Timeout,
    /// The provider CLI or adapter reported that authentication is required or expired.
    AuthRequired,
}

impl ModelWarningKind {
    /// The wire value.
    #[must_use]
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::CliMissing => "cli-missing",
            Self::PrerequisiteMissing => "prerequisite-missing",
            Self::Timeout => "timeout",
            Self::AuthRequired => "auth-required",
        }
    }
}

/// Add `warningKind` to a provider-scoped `models.list` response object.
/// A no-op without a kind or without a `warning` (the kind only ever
/// qualifies a warning).
pub(crate) fn insert_warning_kind(out: &mut Value, kind: Option<ModelWarningKind>) {
    let Some(kind) = kind else { return };
    if let Some(obj) = out.as_object_mut().filter(|o| o.contains_key("warning")) {
        obj.insert("warningKind".into(), Value::String(kind.as_wire().into()));
    }
}

/// Outcome of one provider model probe: `models: None` means the probe failed
/// (CLI unavailable / nothing parseable) and the caller may fall back;
/// `warning` carries a human-readable reason either way.
#[derive(Clone)]
pub struct ModelFetchResult {
    /// The fetched wire `ModelInfo` rows, or `None` on probe failure.
    pub models: Option<Vec<Value>>,
    /// Human-readable degradation reason, when applicable.
    pub warning: Option<String>,
    /// Machine-readable cause of a failed fetch, when known.
    pub warning_kind: Option<ModelWarningKind>,
}

/// One registered provider model source: how to probe it and which version
/// key its cache entries are pinned to.
pub struct ModelSource {
    /// Provider id (`auggie`, `cortex`, …).
    pub provider_id: &'static str,
    /// Cache version key (adapter pin such as `CLAUDE_AGENT_ACP_VERSION`
    /// where applicable; empty when the source has no version pin).
    pub version_key: fn() -> String,
    /// Async probe returning the provider's current model list.
    pub fetch: fn() -> BoxFuture<'static, ModelFetchResult>,
}

/// No version pin: sources whose output does not depend on a pinned adapter.
fn no_version() -> String {
    String::new()
}

/// Resolve once so the cache key and probe refer to the same executable.
/// No provider process is started by this lookup or by cache-only readers.
pub(crate) struct AntigravityModelSource {
    pub binary: Option<PathBuf>,
    pub version_key: String,
}

impl AntigravityModelSource {
    pub(crate) fn resolve(explicit_path: Option<&str>) -> Self {
        use sha2::{Digest, Sha256};
        let binary = intent_providers::find_provider_binary(
            "antigravity",
            intent_providers::antigravity::COMMAND,
            explicit_path,
        );
        let version_key = binary.as_ref().map_or_else(
            || "antigravity-agy-v1:missing".to_string(),
            |path| {
                use std::fmt::Write;
                Sha256::digest(path.as_os_str().as_encoded_bytes())
                    .iter()
                    .fold("antigravity-agy-v1:".to_string(), |mut key, byte| {
                        let _ = write!(key, "{byte:02x}");
                        key
                    })
            },
        );
        Self {
            binary,
            version_key,
        }
    }
}

fn antigravity_version_key() -> String {
    AntigravityModelSource::resolve(None).version_key
}

/// The `cursor-agent` binary a Cursor catalog probe runs, resolved once so
/// the cache key and the probe agree (`providers.paths.cursor` honored).
/// The key changes with the executable, so switching installs or overrides
/// never serves the previous binary's rows as fresh.
pub(crate) struct CursorModelSource {
    pub binary: Option<PathBuf>,
    pub version_key: String,
}

impl CursorModelSource {
    pub(crate) fn resolve(explicit_path: Option<&str>) -> Self {
        use sha2::{Digest, Sha256};
        // Built from the bare prefix so the key never reads as an `ns:name`
        // event-type literal to the emit taxonomy scanner.
        const PREFIX: &str = "cursor-executable-v1:";
        let binary = crate::provider_models::cursor_binary(explicit_path);
        let version_key = binary.as_ref().map_or_else(
            || format!("{PREFIX}missing"),
            |path| {
                use std::fmt::Write;
                Sha256::digest(path.as_os_str().as_encoded_bytes())
                    .iter()
                    .fold(PREFIX.to_string(), |mut key, byte| {
                        let _ = write!(key, "{byte:02x}");
                        key
                    })
            },
        );
        Self {
            binary,
            version_key,
        }
    }
}

/// The `dsh` a DSH catalog probe runs, resolved once so the cache key and
/// the probe agree (`providers.paths.dsh` honored). The key also records
/// whether a DeepSeek API key is known: a signed-out DSH lists only its
/// built-in fallback model.
pub(crate) struct DshModelSource {
    pub binary: Option<PathBuf>,
    pub version_key: String,
}

impl DshModelSource {
    pub(crate) fn resolve(explicit_path: Option<&str>) -> Self {
        use sha2::{Digest, Sha256};
        use std::fmt::Write;
        const PREFIX: &str = "dsh-executable-v1:";
        let key = if crate::dsh_cli::api_key_known() {
            "key"
        } else {
            "nokey"
        };
        let binary = crate::provider_models::dsh_binary(explicit_path);
        let mut version_key = binary.as_ref().map_or_else(
            || format!("{PREFIX}missing"),
            |path| {
                Sha256::digest(path.as_os_str().as_encoded_bytes())
                    .iter()
                    .fold(PREFIX.to_string(), |mut acc, byte| {
                        let _ = write!(acc, "{byte:02x}");
                        acc
                    })
            },
        );
        let _ = write!(version_key, ":{key}");
        Self {
            binary,
            version_key,
        }
    }
}

/// The base version part of a named profile's catalog cache key: Cursor and
/// DSH follow the configured executable (`providers.paths.<base>`) their
/// profile probe runs, other bases their source's own key.
pub(crate) fn profile_base_version_key(base: &str, override_path: Option<&str>) -> String {
    match base {
        "cursor" => CursorModelSource::resolve(override_path).version_key,
        intent_providers::dsh::PROVIDER_ID => DshModelSource::resolve(override_path).version_key,
        intent_providers::antigravity::PROVIDER_ID => {
            AntigravityModelSource::resolve(override_path).version_key
        }
        _ => source_for(base)
            .map(|source| (source.version_key)())
            .unwrap_or_default(),
    }
}

fn dsh_version_key() -> String {
    DshModelSource::resolve(None).version_key
}

fn cursor_version_key() -> String {
    CursorModelSource::resolve(None).version_key
}

/// Auggie catalog wire-shape version. Bump when daemon-side filtering or
/// metadata projection changes so persisted rows from the old shape cannot be
/// served indefinitely by the last-good cache.
pub(crate) const AUGGIE_CATALOG_VERSION: &str = "preserve-legacy-v1";

fn auggie_catalog_version() -> String {
    AUGGIE_CATALOG_VERSION.to_string()
}

/// Auggie registry source. The models.list handler uses its Services-aware
/// fetch so tests and configured binaries keep working; this plain function is
/// retained for registry uniformity while the entry supplies the shared cache
/// version key and remains usable by registry-level consumers.
fn auggie_fetch() -> BoxFuture<'static, ModelFetchResult> {
    Box::pin(async {
        match crate::agent_ops::fetch_auggie_models_rich(None).await {
            Some(models) => ModelFetchResult {
                models: Some(models),
                warning: None,
                warning_kind: None,
            },
            None => ModelFetchResult {
                models: None,
                warning: Some("auggie CLI unavailable or returned no models".to_string()),
                warning_kind: None,
            },
        }
    })
}

/// Evaluate a provider's registry gate ([`intent_providers::gated_reason`] —
/// the single gate shared with `providers.catalog` and discovery's
/// `gatedOff`). A missing provider config is treated as gated (explicit
/// default-deny), not as an open gate.
fn source_gated_reason(provider_id: &str) -> Option<String> {
    match intent_providers::find_provider(provider_id) {
        None => Some("provider config missing".to_string()),
        Some(cfg) => intent_providers::gated_reason(cfg),
    }
}

/// cortex source: registry-gated catalog. Cortex is gated behind
/// `INTENTD_ENABLE_CORTEX` (hidden by default — not yet well-tested); a
/// closed gate means an empty list + warning (mirroring the reference FE's
/// default-deny). Cortex has no dynamic model discovery (and the static tier
/// catalog is retired), so an open gate also serves an empty list — the
/// provider CLI owns model selection.
fn cortex_fetch() -> BoxFuture<'static, ModelFetchResult> {
    Box::pin(async {
        ModelFetchResult {
            models: Some(Vec::new()),
            warning: source_gated_reason("cortex")
                .map(|reason| format!("Cortex not available ({reason})")),
            warning_kind: None,
        }
    })
}

/// Adapt a completed [`crate::provider_models`] fetch into the cache's fetch
/// result (same `Option<rows>` + warning semantics, so a probe failure flows
/// into the cache's last-good/stale fallback).
pub(crate) fn from_provider_fetch(
    fetched: crate::provider_models::ProviderModelsFetch,
) -> ModelFetchResult {
    ModelFetchResult {
        models: fetched.models,
        warning: fetched.warning,
        warning_kind: fetched.warning_kind,
    }
}

/// Probe a [`crate::provider_models`] source through its
/// [`crate::provider_models::fetch_provider_models`] dispatcher — the single
/// provider→fetch mapping, so the registry cannot drift from it.
fn provider_models_fetch(provider_id: &'static str) -> BoxFuture<'static, ModelFetchResult> {
    Box::pin(async move {
        from_provider_fetch(crate::provider_models::fetch_provider_models(provider_id).await)
    })
}

/// claude-code source: ACP probe via the pinned npx adapter.
fn claude_code_fetch() -> BoxFuture<'static, ModelFetchResult> {
    provider_models_fetch("claude-code")
}

/// claude-code cache entries are keyed to the full pinned npx package spec
/// (name + version) so both a version bump and a package rename invalidate
/// them automatically.
fn claude_code_version() -> String {
    intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE.to_string()
}

/// codex source: ACP probe via the pinned npx adapter.
fn codex_fetch() -> BoxFuture<'static, ModelFetchResult> {
    provider_models_fetch("codex")
}

/// Codex always uses this adapter pin. Native/custom adapter installations
/// cannot change the model source or reuse their old unpinned cache entries.
fn codex_version() -> String {
    intent_providers::config::CODEX_ACP_NPX_PACKAGE.to_string()
}

/// pi source: ACP probe via the pinned npx adapter.
fn pi_fetch() -> BoxFuture<'static, ModelFetchResult> {
    provider_models_fetch("pi")
}

/// pi cache entries are keyed to the adapter pin (the probe always runs the
/// pinned npx package).
fn pi_version() -> String {
    intent_providers::PI_ACP_NPX_PACKAGE.to_string()
}

/// droid source: ACP probe via a resolved `droid` binary (no adapter pin).
/// Droid is gated behind `INTENTD_ENABLE_DROID` (hidden by default — not yet
/// well-tested): a closed gate serves an empty list + warning without ever
/// probing the binary (empty successes are never cached, so a gated probe
/// cannot masquerade as a last-good list).
fn droid_fetch() -> BoxFuture<'static, ModelFetchResult> {
    Box::pin(async {
        if let Some(reason) = source_gated_reason("droid") {
            return ModelFetchResult {
                models: Some(Vec::new()),
                warning: Some(format!("Droid not available ({reason})")),
                warning_kind: None,
            };
        }
        from_provider_fetch(crate::provider_models::fetch_provider_models("droid").await)
    })
}

/// opencode source: native `opencode models` CLI (no adapter pin).
fn opencode_fetch() -> BoxFuture<'static, ModelFetchResult> {
    provider_models_fetch("opencode")
}

/// grok source: native `grok models` CLI (no adapter pin).
fn grok_fetch() -> BoxFuture<'static, ModelFetchResult> {
    provider_models_fetch("grok")
}

/// unsloth source: Hugging Face `unsloth` org GGUF catalog (no adapter pin —
/// the fetch is a plain HTTP call, not a spawned/pinned adapter).
fn unsloth_fetch() -> BoxFuture<'static, ModelFetchResult> {
    provider_models_fetch("unsloth")
}

/// The provider→source registry: every provider with a daemon-side model
/// source.
static SOURCES: &[ModelSource] = &[
    ModelSource {
        provider_id: "antigravity",
        version_key: antigravity_version_key,
        fetch: || provider_models_fetch("antigravity"),
    },
    ModelSource {
        provider_id: "auggie",
        version_key: auggie_catalog_version,
        fetch: auggie_fetch,
    },
    ModelSource {
        provider_id: "cortex",
        version_key: no_version,
        fetch: cortex_fetch,
    },
    ModelSource {
        provider_id: "claude-code",
        version_key: claude_code_version,
        fetch: claude_code_fetch,
    },
    ModelSource {
        provider_id: "codex",
        version_key: codex_version,
        fetch: codex_fetch,
    },
    ModelSource {
        provider_id: "pi",
        version_key: pi_version,
        fetch: pi_fetch,
    },
    ModelSource {
        provider_id: "droid",
        version_key: no_version,
        fetch: droid_fetch,
    },
    ModelSource {
        provider_id: "opencode",
        version_key: no_version,
        fetch: opencode_fetch,
    },
    ModelSource {
        provider_id: "grok",
        version_key: no_version,
        fetch: grok_fetch,
    },
    ModelSource {
        provider_id: "cursor",
        version_key: cursor_version_key,
        fetch: || provider_models_fetch("cursor"),
    },
    ModelSource {
        provider_id: intent_providers::dsh::PROVIDER_ID,
        version_key: dsh_version_key,
        fetch: || provider_models_fetch(intent_providers::dsh::PROVIDER_ID),
    },
    ModelSource {
        provider_id: "unsloth",
        version_key: no_version,
        fetch: unsloth_fetch,
    },
];

/// Look up the registered source for a provider id.
#[cfg_attr(
    any(test, feature = "test-hooks"),
    expect(
        clippy::must_use_candidate,
        reason = "exported only for tests, through the doc-hidden feature API"
    )
)]
pub fn source_for(provider_id: &str) -> Option<&'static ModelSource> {
    SOURCES.iter().find(|s| s.provider_id == provider_id)
}

/// One persisted cache entry: the version key it was fetched under, the
/// fetch instant (unix millis), and the rows.
#[derive(Clone, Serialize, Deserialize)]
struct CacheEntry {
    #[serde(rename = "versionKey")]
    version_key: String,
    #[serde(rename = "fetchedAtMs")]
    fetched_at_ms: u64,
    models: Vec<Value>,
}

/// The persisted on-disk shape: a schema version plus per-provider entries.
#[derive(Serialize, Deserialize)]
struct PersistedCache {
    version: u32,
    entries: HashMap<String, CacheEntry>,
}

/// Schema version of [`PersistedCache`]; unknown versions are discarded.
const PERSIST_VERSION: u32 = 2;

/// One in-memory negative entry: a probe failure under `version_key` at
/// `failed_at_ms`, with the human-readable `reason` served to callers within
/// the [`MODELS_NEGATIVE_TTL`] window. Never persisted — a daemon restart
/// retries immediately.
struct NegativeEntry {
    version_key: String,
    failed_at_ms: u64,
    reason: String,
    kind: Option<ModelWarningKind>,
}

/// A shared in-flight probe slot: the first caller initializes the cell (runs
/// the fetch), concurrent callers await and clone the same result.
type InflightCell = Arc<OnceCell<ModelFetchResult>>;

/// The generic per-provider model cache: in-memory entries, optionally
/// mirrored to a JSON file in the daemon data dir so a restart keeps the
/// last-good lists. Shared across [`crate::Services`] clones via `Arc`.
pub struct ModelCatalogCache {
    entries: Mutex<HashMap<String, CacheEntry>>,
    persist_path: Option<PathBuf>,
    /// Per-provider negative entries (probe failures); in-memory only.
    /// Keyed by provider id — mirroring `entries` — because at most one
    /// version key is live per provider at a time (keys come from
    /// process-wide adapter pins); a key bump simply replaces the entry.
    negative: Mutex<HashMap<String, NegativeEntry>>,
    /// In-flight probes keyed by (provider id, version key).
    inflight: Mutex<HashMap<(String, String), InflightCell>>,
    /// Cache-wide permit pool bounding concurrent background refresh probes
    /// ([`MODELS_BACKGROUND_REFRESH_CONCURRENCY`]); the production daemon
    /// holds one cache, so this is the daemon-wide refresher cap the RPC
    /// cost contract requires. Never closed.
    installed: Mutex<HashMap<String, InstalledSelection>>,
    installed_refresh: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    refresh_permits: tokio::sync::Semaphore,
}

/// One cached catalog row as a provider picker option: bare `id`, display
/// `name` (falls back to the id) and `description` (may be empty).
pub(crate) struct CachedModelRow {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) description: String,
}

/// A probe-free catalog view using a snapshot of the effective provider settings.
pub struct ModelCatalogReader<'a> {
    cache: &'a ModelCatalogCache,
    antigravity_path: Option<String>,
}

impl crate::Services {
    #[expect(
        clippy::must_use_candidate,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn cached_models(&self) -> ModelCatalogReader<'_> {
        self.models_catalog.reader(
            self.effective_settings()
                .providers
                .paths
                .get("antigravity")
                .cloned(),
        )
    }
}

impl ModelCatalogReader<'_> {
    fn version_key(&self, source: &ModelSource) -> String {
        if intent_providers::installed_cli::InstalledCli::for_provider(source.provider_id).is_some()
        {
            self.cache
                .installed_key(source.provider_id)
                .unwrap_or_else(|| {
                    // Test-only synthetic seeding retains registry-based
                    // fixtures, including for feature-crate tests (test-hooks).
                    #[cfg(any(test, feature = "test-hooks"))]
                    {
                        (source.version_key)()
                    }
                    #[cfg(not(any(test, feature = "test-hooks")))]
                    {
                        "installed-unobserved".to_owned()
                    }
                })
        } else if source.provider_id == "antigravity" {
            AntigravityModelSource::resolve(self.antigravity_path.as_deref()).version_key
        } else {
            (source.version_key)()
        }
    }

    /// Destination evidence for a destructive import fallback. Unlike the
    /// ownership guards, an aged last-good list or a failed refresh must not
    /// prove that a transferred model/effort has disappeared. Cache-only:
    /// import never starts a provider or makes a model request.
    #[expect(
        clippy::must_use_candidate,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn fresh_catalog(&self, provider_id: &str) -> Option<Vec<Value>> {
        let source = source_for(provider_id)?;
        let version = self.version_key(source);
        let now = ModelCatalogCache::now_ms();
        if self
            .cache
            .negative_reason(provider_id, &version, now)
            .is_some()
        {
            return None;
        }
        self.cache
            .fresh_hit(provider_id, &version, now)
            .filter(|rows| !rows.is_empty())
    }

    /// Cached-catalog ownership evidence for one provider (monorepo#607):
    /// `Some(claims)` when `provider_id` holds an in-memory last-good entry
    /// under its **current** registry version key ([`source_for`]), `None`
    /// when there is no usable entry (unregistered provider, no entry, or a
    /// version-key mismatch — stale-pin entries are not evidence).
    /// Synchronous and read-only: no probe, no negative-cache interaction —
    /// the bare-model ownership guard must never block on or trigger a fetch.
    /// Trade-off of consulting entries regardless of age: a `Some(false)`
    /// disproof can outlive the provider's real catalog (e.g. a model added
    /// upstream after the last fetch keeps being rejected until the entry
    /// ages past [`MODELS_STALE_AFTER`] and a `models.list` read — or a
    /// forced refresh — replaces it); a stale entry is repaired by the next
    /// catalog refresh, so callers are never wedged for good.
    #[expect(
        clippy::missing_panics_doc,
        clippy::must_use_candidate,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn cached_catalog_claims(&self, provider_id: &str, bare_id: &str) -> Option<bool> {
        let source = source_for(provider_id)?;
        let version_key = self.version_key(source);
        let entries = self
            .cache
            .entries
            .lock()
            .expect("model catalog cache poisoned");
        let entry = entries.get(provider_id)?;
        (entry.version_key == version_key)
            .then(|| rows_claim_model(provider_id, &entry.models, bare_id))
    }

    /// The cached catalog's default-model id for `provider_id` (PROTOCOL
    /// §5.5 "Creation-time default-model resolution", catalog-default rung):
    /// the `id` of the row marked `isDefault: true` in the provider's
    /// last-good entry under its **current** registry version key
    /// ([`source_for`]). Synchronous, read-only, and probe-free like
    /// [`Self::cached_catalog_claims`]: the creation path must never block on
    /// or trigger a fetch — an unregistered provider, cold cache, stale-pin
    /// entry, or a catalog with no marked row all return `None` (the provider
    /// CLI default applies). The registry version-key function runs only when
    /// a cached entry with a marked row exists, and outside the cache lock so
    /// executable-based source resolution never stalls other cache readers.
    pub(crate) fn cached_default_model(&self, provider_id: &str) -> Option<String> {
        let source = source_for(provider_id)?;
        let (entry_version_key, default_id) = {
            let entries = self
                .cache
                .entries
                .lock()
                .expect("model catalog cache poisoned");
            let entry = entries.get(provider_id)?;
            let default_id = entry
                .models
                .iter()
                .find(|row| row.get("isDefault").and_then(Value::as_bool) == Some(true))
                .and_then(|row| row.get("id"))
                .and_then(Value::as_str)
                .map(str::to_string)?;
            (entry.version_key.clone(), default_id)
        };
        (entry_version_key == self.version_key(source)).then_some(default_id)
    }

    /// The cached catalog's default-model id for `provider_id`, falling back
    /// to the FIRST row of the provider's last-good entry when no row is
    /// marked `isDefault` (default-provider self-heal, monorepo#3044). Same
    /// synchronous, read-only, probe-free contract as
    /// [`Self::cached_default_model`]: an unregistered provider, cold cache,
    /// stale-pin entry, or an empty catalog all return `None` (the caller
    /// then persists the provider without a model).
    pub(crate) fn cached_default_or_first_model(&self, provider_id: &str) -> Option<String> {
        if let Some(m) = self.cached_default_model(provider_id) {
            return Some(m);
        }
        let source = source_for(provider_id)?;
        let (entry_version_key, first_id) = {
            let entries = self
                .cache
                .entries
                .lock()
                .expect("model catalog cache poisoned");
            let entry = entries.get(provider_id)?;
            let first_id = entry
                .models
                .first()
                .and_then(|row| row.get("id"))
                .and_then(Value::as_str)
                .map(str::to_string)?;
            (entry.version_key.clone(), first_id)
        };
        (entry_version_key == self.version_key(source)).then_some(first_id)
    }

    /// Cached `effortLevels` evidence for a model id (PROTOCOL §5.30/§5.11).
    /// `model_id` is a bare id (searched across every registered provider in
    /// registry order); a legacy compound `provider:model` value from an old
    /// session row still restricts the search to its named provider.
    /// Returns the first non-empty `effortLevels` list found
    /// on a matching cached row, or `None` when there is no evidence — no
    /// cached entry, no matching row, or a row that declares no levels.
    /// Synchronous, read-only, and probe-free like
    /// [`Self::cached_catalog_claims`]: the delegation effort guard must never
    /// block on a catalog fetch, and absence of evidence is never a rejection.
    pub(crate) fn cached_effort_levels(&self, model_id: &str) -> Option<Vec<String>> {
        let (scoped_provider, bare_id) = match model_id.split_once(':') {
            Some((prefix, bare)) if source_for(prefix).is_some() => (Some(prefix), bare),
            _ => (None, model_id),
        };
        // Release the entries lock before reading source identities: catalog
        // publication takes the installed-identity lock before the entry lock.
        let entries = self
            .cache
            .entries
            .lock()
            .expect("model catalog cache poisoned")
            .clone();
        for source in SOURCES {
            if scoped_provider.is_some_and(|p| p != source.provider_id) {
                continue;
            }
            let Some(entry) = entries.get(source.provider_id) else {
                continue;
            };
            if entry.version_key != self.version_key(source) {
                continue;
            }
            let levels = entry
                .models
                .iter()
                .find(|row| {
                    row.get("id")
                        .and_then(Value::as_str)
                        .is_some_and(|id| row_id_matches(source.provider_id, id, bare_id))
                })
                .and_then(|row| row.get("effortLevels"))
                .and_then(Value::as_array)
                .map(|levels| {
                    levels
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect::<Vec<String>>()
                })
                .filter(|levels| !levels.is_empty());
            if levels.is_some() {
                return levels;
            }
        }
        None
    }

    /// Provider ids whose cached catalog claims `bare_id` (see
    /// [`Self::cached_catalog_claims`]), in registry order.
    pub(crate) fn providers_claiming_model_cached(&self, bare_id: &str) -> Vec<String> {
        SOURCES
            .iter()
            .filter(|s| self.cached_catalog_claims(s.provider_id, bare_id) == Some(true))
            .map(|s| s.provider_id.to_string())
            .collect()
    }

    /// The cached catalog rows for a provider reference
    /// (intent-hq/intent#7121): `Some(rows)` when the reference holds a
    /// non-empty last-good entry under its **current** version key, `None`
    /// otherwise (no evidence). A bare id normalizes legacy default aliases
    /// like [`Self::cached_catalog_claims`]. A named profile (`<base>@<id>`)
    /// reads only its own cache slot, versioned by its observed installed
    /// identity — never the base's Default catalog, whose model set may
    /// differ. Synchronous, read-only and probe-free.
    pub(crate) fn cached_catalog_rows(&self, provider_ref: &str) -> Option<Vec<CachedModelRow>> {
        let profile = provider_ref.contains(crate::provider_profiles::REF_SEPARATOR);
        let slot = if profile {
            provider_ref
        } else {
            intent_providers::provider_config(provider_ref).id
        };
        let base = slot
            .split_once(crate::provider_profiles::REF_SEPARATOR)
            .map_or(slot, |(base, _)| base);
        let source = source_for(base)?;
        let version_key = if profile {
            self.cache.installed_key(slot)?
        } else {
            self.version_key(source)
        };
        let entries = self
            .cache
            .entries
            .lock()
            .expect("model catalog cache poisoned");
        let entry = entries.get(slot)?;
        if entry.version_key != version_key {
            return None;
        }
        let text =
            |row: &Value, key: &str| row.get(key).and_then(Value::as_str).map(str::to_string);
        let rows: Vec<CachedModelRow> = entry
            .models
            .iter()
            .filter_map(|row| {
                let id = text(row, "id")?;
                let id = id
                    .split_once(':')
                    .filter(|(prefix, _)| *prefix == base)
                    .map_or(id.as_str(), |(_, bare)| bare)
                    .to_string();
                Some(CachedModelRow {
                    name: text(row, "name").unwrap_or_else(|| id.clone()),
                    description: text(row, "description").unwrap_or_default(),
                    id,
                })
            })
            .collect();
        (!rows.is_empty()).then_some(rows)
    }
}

/// Identity observations are refreshed at explicit refreshes and at most once
/// per minute on ordinary reads. The command owns its isolated profile and the
/// exact environment used for its version observation and subsequent probe.
#[derive(Clone)]
struct InstalledSelection {
    observed: tokio::time::Instant,
    /// The profile reference + settings fingerprint the command was prepared
    /// under (`None` = Default). A saved edit never reuses the old command.
    profile_key: Option<String>,
    key: String,
    command:
        Result<crate::acp_adapter::AcpAdapterCommand, crate::provider_models::CatalogUnavailable>,
    /// Claude only: set when the launch cannot refresh its account models.
    account_models: Option<crate::claude_account_models::AccountModelsCheck>,
}

/// Whether a prior installed selection still describes the requested launch:
/// observed after the request (or recently, when not forced) and prepared
/// under exactly the same profile settings.
/// Cache key for an installed-CLI catalog whose command could not be
/// prepared. The failure's kind is part of it, so a changed cause (Node.js
/// installed, CLI still missing) never reads the previous cause's negative
/// entry — and its `warningKind` — for the rest of the 60s window.
fn unavailable_key(provider: &str, kind: Option<ModelWarningKind>) -> String {
    match kind {
        Some(kind) => format!("installed-unavailable:{provider}:{}", kind.as_wire()),
        None => format!("installed-unavailable:{provider}"),
    }
}

fn reusable_selection(
    prior: &InstalledSelection,
    requested: tokio::time::Instant,
    force: bool,
    profile_key: Option<&str>,
) -> bool {
    prior.profile_key.as_deref() == profile_key
        && (prior.observed >= requested
            || !force && prior.observed.elapsed() < std::time::Duration::from_secs(60))
}

impl ModelCatalogCache {
    fn installed_key(&self, provider: &str) -> Option<String> {
        self.installed
            .lock()
            .expect("installed catalog poisoned")
            .get(provider)
            .map(|s| s.key.clone())
    }

    #[cfg(test)]
    pub(crate) async fn resolve_installed(
        self: &Arc<Self>,
        provider: &str,
        force: bool,
    ) -> ResolvedModels {
        self.resolve_installed_for(provider, None, force).await
    }

    /// [`Self::resolve_installed`] for a provider reference. A named profile
    /// (`<base>@<id>` with its resolved overlay) gets its own cache slot keyed
    /// by the reference; its version key folds in the profile's settings
    /// fingerprint and effective configuration, so cached catalogs never cross
    /// profiles, the Default configuration or saved edits.
    pub(crate) async fn resolve_installed_for(
        self: &Arc<Self>,
        provider: &str,
        profile: Option<Arc<intent_acp::ProfileEnv>>,
        force: bool,
    ) -> ResolvedModels {
        let base = provider
            .split_once(crate::provider_profiles::REF_SEPARATOR)
            .map_or(provider, |(base, _)| base)
            .to_owned();
        let profile_key = profile.as_ref().map(|p| p.cache_key());
        let requested = tokio::time::Instant::now();
        let lock = self
            .installed_refresh
            .lock()
            .expect("installed refresh map poisoned")
            .entry(provider.to_owned())
            .or_default()
            .clone();
        let selection = {
            let _guard = lock.lock().await;
            let prior = self
                .installed
                .lock()
                .expect("installed catalog poisoned")
                .get(provider)
                .cloned();
            if let Some(prior) =
                prior.filter(|s| reusable_selection(s, requested, force, profile_key.as_deref()))
            {
                prior
            } else {
                let command =
                    crate::provider_models::installed_model_command(&base, profile.clone()).await;
                let key = command
                    .as_ref()
                    .ok()
                    .and_then(crate::acp_adapter::AcpAdapterCommand::installed_key)
                    .unwrap_or_else(|| {
                        unavailable_key(provider, command.as_ref().err().and_then(|e| e.kind))
                    });
                let account_models = command
                    .as_ref()
                    .ok()
                    .filter(|_| base == "claude-code")
                    .and_then(|c| {
                        crate::claude_account_models::AccountModelsCheck::from_env(|k| {
                            c.installed_env_var(k)
                        })
                    });
                let selection = InstalledSelection {
                    observed: tokio::time::Instant::now(),
                    profile_key: profile_key.clone(),
                    key,
                    command,
                    account_models,
                };
                self.installed
                    .lock()
                    .expect("installed catalog poisoned")
                    .insert(provider.to_owned(), selection.clone());
                selection
            }
        };
        let key = selection.key.clone();
        let account_models = selection.account_models.clone();
        if let Some(check) = account_models.as_ref().filter(|_| force) {
            match check.clear_stale(Self::now_ms()).await {
                Ok(true) => {
                    tracing::info!(
                        provider,
                        "cleared Claude Code's stale saved account models before the refresh"
                    );
                    self.retire_inflight(provider, &key).await;
                }
                Ok(false) => {}
                Err(e) => tracing::warn!(
                    provider,
                    error = %e,
                    "could not clear Claude Code's stale saved account models"
                ),
            }
        }
        let cache = self.clone();
        let provider_owned = provider.to_owned();
        let fetch_key = key.clone();
        let result = resolve_with_cache(self, provider, &key, force, Self::now_ms(), move || {
            Box::pin(async move {
                let command = match selection.command {
                    Ok(c) => c,
                    Err(err) => {
                        return ModelFetchResult {
                            models: None,
                            warning: Some(err.reason),
                            warning_kind: err.kind,
                        }
                    }
                };
                let fetched =
                    crate::provider_models::fetch_installed_models_at(&base, command).await;
                // A post-probe runtime/auth change invalidates even the last-good
                // entry: it no longer belongs to the current execution context.
                if fetched
                    .warning
                    .as_deref()
                    .is_some_and(|w| w.contains(crate::provider_models::INSTALLED_SOURCE_CHANGED))
                {
                    let mut active = cache.installed.lock().expect("installed catalog poisoned");
                    if active
                        .get(&provider_owned)
                        .is_some_and(|s| s.key == fetch_key)
                    {
                        active.remove(&provider_owned);
                    }
                }
                from_provider_fetch(fetched)
            })
        })
        .await;
        if self.installed_key(provider).as_deref() != Some(&key) {
            return ResolvedModels {
                models: None,
                stale: false,
                warning: Some(crate::provider_models::INSTALLED_SOURCE_CHANGED.to_owned()),
                warning_kind: None,
            };
        }
        let mut result = result;
        // Checked on every read: a cache hit would otherwise drop it.
        if let Some(check) = account_models.filter(|_| {
            result.warning.is_none() && result.models.as_ref().is_some_and(|m| !m.is_empty())
        }) {
            result.warning = check.warning(Self::now_ms()).await;
        }
        result
    }

    pub(crate) fn reader(&self, antigravity_path: Option<String>) -> ModelCatalogReader<'_> {
        ModelCatalogReader {
            cache: self,
            antigravity_path,
        }
    }

    /// Build the cache, seeding from `persist_path` when it holds a readable
    /// current-version snapshot (corrupt/old files are ignored, not errors).
    pub fn new(persist_path: Option<PathBuf>) -> Self {
        let entries = persist_path
            .as_deref()
            .and_then(load_persisted)
            .unwrap_or_default();
        Self {
            entries: Mutex::new(entries),
            persist_path,
            negative: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            installed: Mutex::new(HashMap::new()),
            installed_refresh: Mutex::new(HashMap::new()),
            refresh_permits: tokio::sync::Semaphore::new(MODELS_BACKGROUND_REFRESH_CONCURRENCY),
        }
    }

    /// Current unix time in milliseconds (the cache clock).
    #[cfg_attr(
        any(test, feature = "test-hooks"),
        expect(
            clippy::must_use_candidate,
            reason = "exported only for tests, through the doc-hidden feature API"
        )
    )]
    pub fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }

    /// The last successfully fetched rows for `provider_id` regardless of
    /// age, provided they were fetched under `version_key` — a version-pin
    /// bump invalidates automatically. This is the failure fallback source:
    /// entries never expire by age for fallback purposes (the fresh-serving
    /// read is [`Self::fresh_hit`]).
    fn last_good(&self, provider_id: &str, version_key: &str) -> Option<Vec<Value>> {
        let entries = self.entries.lock().expect("model catalog cache poisoned");
        let entry = entries.get(provider_id)?;
        (entry.version_key == version_key).then(|| entry.models.clone())
    }

    /// The cache-hit read: [`Self::last_good`] restricted to entries younger
    /// than [`MODELS_STALE_AFTER`]. Age is a saturating subtraction, so an
    /// entry stamped ahead of `now` (system clock moved backwards) reads as
    /// age zero — served as fresh until the wall clock catches up.
    fn fresh_hit(&self, provider_id: &str, version_key: &str, now_ms: u64) -> Option<Vec<Value>> {
        let entries = self.entries.lock().expect("model catalog cache poisoned");
        let entry = entries.get(provider_id)?;
        if entry.version_key != version_key {
            return None;
        }
        let age = now_ms.saturating_sub(entry.fetched_at_ms);
        (age < u64::try_from(MODELS_STALE_AFTER.as_millis()).unwrap_or(u64::MAX))
            .then(|| entry.models.clone())
    }

    /// Seed a cache entry from tests in other modules (the real
    /// [`Self::store`] is module-private). No persistence side effects: the
    /// snapshot write is skipped when no `persist_path` is configured.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn store_for_test(&self, provider_id: &str, version_key: &str, models: Vec<Value>) {
        self.store(provider_id, version_key, models, Self::now_ms());
    }

    /// Record a successful fetch and best-effort persist the snapshot. The
    /// write happens under the entries lock (the file is tiny — a handful of
    /// model rows) so concurrent stores for different providers cannot land
    /// their snapshots on disk out of order; temp-file + rename keeps a crash
    /// mid-write from corrupting the previous snapshot.
    fn store(&self, provider_id: &str, version_key: &str, models: Vec<Value>, now_ms: u64) {
        let mut entries = self.entries.lock().expect("model catalog cache poisoned");
        entries.insert(
            provider_id.to_string(),
            CacheEntry {
                version_key: version_key.to_string(),
                fetched_at_ms: now_ms,
                models,
            },
        );
        if let Some(path) = &self.persist_path {
            let persisted = PersistedCache {
                version: PERSIST_VERSION,
                entries: entries
                    .iter()
                    .filter(|(_, e)| !e.version_key.starts_with("installed-"))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            };
            if let Ok(bytes) = serde_json::to_vec(&persisted) {
                let tmp = path.with_extension("json.tmp");
                if std::fs::write(&tmp, bytes).is_ok() {
                    let _ = std::fs::rename(&tmp, path);
                }
            }
        }
    }

    /// The negative entry's failure reason when it is still within
    /// [`MODELS_NEGATIVE_TTL`] **and** was recorded under `version_key`. An
    /// entry stamped ahead of `now` (system clock moved backwards) is not
    /// fresh, so a negative entry can never outlive its TTL through clock
    /// adjustments.
    fn negative_reason(
        &self,
        provider_id: &str,
        version_key: &str,
        now_ms: u64,
    ) -> Option<(String, Option<ModelWarningKind>)> {
        let negative = self.negative.lock().expect("model negative cache poisoned");
        let entry = negative.get(provider_id)?;
        if entry.version_key != version_key || now_ms < entry.failed_at_ms {
            return None;
        }
        let age = now_ms - entry.failed_at_ms;
        (age < u64::try_from(MODELS_NEGATIVE_TTL.as_millis()).unwrap_or(u64::MAX))
            .then(|| (entry.reason.clone(), entry.kind))
    }

    /// Record a probe failure so non-forced reads within
    /// [`MODELS_NEGATIVE_TTL`] do not re-spawn the adapter.
    fn store_negative(
        &self,
        provider_id: &str,
        version_key: &str,
        reason: String,
        kind: Option<ModelWarningKind>,
        now_ms: u64,
    ) {
        self.negative
            .lock()
            .expect("model negative cache poisoned")
            .insert(
                provider_id.to_string(),
                NegativeEntry {
                    version_key: version_key.to_string(),
                    failed_at_ms: now_ms,
                    reason,
                    kind,
                },
            );
    }

    /// Drop the provider's negative entry (any successful probe clears it).
    fn clear_negative(&self, provider_id: &str) {
        self.negative
            .lock()
            .expect("model negative cache poisoned")
            .remove(provider_id);
    }

    /// Join (or create) the in-flight probe slot for `(provider_id,
    /// version_key)`. All concurrent callers get the same cell, so
    /// `get_or_init` runs exactly one fetch and everyone shares its result.
    /// Two coalescing consequences, both accepted: a `force_refresh` caller
    /// may join a probe that started *before* its request, and a caller
    /// landing in the record→[`Self::finish_inflight`] window joins an
    /// already-resolved cell and returns its result without a new probe.
    fn join_inflight(&self, provider_id: &str, version_key: &str) -> InflightCell {
        let mut inflight = self.inflight.lock().expect("model inflight map poisoned");
        inflight
            .entry((provider_id.to_string(), version_key.to_string()))
            .or_default()
            .clone()
    }

    /// Claim the in-flight probe slot for `(provider_id, version_key)` only
    /// when none exists — the stale-while-revalidate entry point
    /// (intent-hq/intent#3874): a stale-serving read must neither start a
    /// second probe nor await the running one, so `None` (a probe is already
    /// in flight) means "do nothing".
    fn try_claim_inflight(&self, provider_id: &str, version_key: &str) -> Option<InflightCell> {
        let mut inflight = self.inflight.lock().expect("model inflight map poisoned");
        match inflight.entry((provider_id.to_string(), version_key.to_string())) {
            std::collections::hash_map::Entry::Occupied(_) => None,
            std::collections::hash_map::Entry::Vacant(slot) => {
                Some(slot.insert(InflightCell::default()).clone())
            }
        }
    }

    /// Let a probe already running for this key record its outcome, then drop
    /// its slot, so the next read starts a new probe instead of joining one
    /// whose inputs changed after it started (a cleared Claude config).
    pub(crate) async fn retire_inflight(&self, provider_id: &str, version_key: &str) {
        let cell = self
            .inflight
            .lock()
            .expect("model inflight map poisoned")
            .get(&(provider_id.to_string(), version_key.to_string()))
            .cloned();
        let Some(cell) = cell else { return };
        // Waits for a running initializer; never sets a value of its own.
        let _ = cell
            .get_or_try_init(|| async { Err::<ModelFetchResult, ()>(()) })
            .await;
        self.finish_inflight(provider_id, version_key, &cell);
    }

    /// Release the in-flight slot once its outcome has been recorded in the
    /// success/negative caches. Only removes `cell` itself (`ptr_eq`), so a
    /// late finisher cannot evict a newer probe's slot.
    fn finish_inflight(&self, provider_id: &str, version_key: &str, cell: &InflightCell) {
        let mut inflight = self.inflight.lock().expect("model inflight map poisoned");
        let key = (provider_id.to_string(), version_key.to_string());
        if inflight.get(&key).is_some_and(|cur| Arc::ptr_eq(cur, cell)) {
            inflight.remove(&key);
        }
    }

    /// Test-only cache seeding: production code must go through
    /// [`resolve_with_cache`] so the negative-window / single-flight
    /// invariants hold.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn test_store(
        &self,
        provider_id: &str,
        version_key: &str,
        models: Vec<Value>,
        now_ms: u64,
    ) {
        self.store(provider_id, version_key, models, now_ms);
    }

    /// Test-only: record a fresh installed-CLI selection for `provider`
    /// whose command could not be prepared, so the next read serves `err`
    /// without discovering a real CLI.
    #[cfg(test)]
    pub(crate) fn test_install_selection_error(
        &self,
        provider: &str,
        err: crate::provider_models::CatalogUnavailable,
    ) {
        self.installed
            .lock()
            .expect("installed catalog poisoned")
            .insert(
                provider.to_owned(),
                InstalledSelection {
                    observed: tokio::time::Instant::now(),
                    profile_key: None,
                    key: unavailable_key(provider, err.kind),
                    command: Err(err),
                    account_models: None,
                },
            );
    }

    /// Test-only negative-window observation (see [`Self::test_store`]).
    #[cfg(test)]
    pub(crate) fn test_negative_reason(
        &self,
        provider_id: &str,
        version_key: &str,
        now_ms: u64,
    ) -> Option<String> {
        self.negative_reason(provider_id, version_key, now_ms)
            .map(|(reason, _)| reason)
    }

    /// Test-only in-flight observation: whether the `(provider_id,
    /// version_key)` probe slot is currently held — lets tests prove a
    /// background refresh released (or still holds) the slot.
    #[cfg(test)]
    pub(crate) fn test_inflight_active(&self, provider_id: &str, version_key: &str) -> bool {
        self.inflight
            .lock()
            .expect("model inflight map poisoned")
            .contains_key(&(provider_id.to_string(), version_key.to_string()))
    }
}

/// Read the persisted snapshot, discarding unreadable or version-mismatched
/// files. Loaded entries are sanitized: an adapter's `default` pseudo-row is
/// dropped when real rows exist next to it — a snapshot persisted by a daemon
/// predating the parse-time pseudo-row resolution stays valid under the same
/// version key (the adapter pin, not the daemon version), so without this the
/// stale row would be served indefinitely.
fn load_persisted(path: &Path) -> Option<HashMap<String, CacheEntry>> {
    let bytes = std::fs::read(path).ok()?;
    let persisted: PersistedCache = serde_json::from_slice(&bytes).ok()?;
    (persisted.version == PERSIST_VERSION)
        .then_some(persisted.entries)
        .map(|mut entries| {
            for (provider_id, entry) in &mut entries {
                if PSEUDO_ROW_RESOLVING_PROVIDERS.contains(&provider_id.as_str()) {
                    drop_stale_pseudo_row(&mut entry.models);
                }
            }
            entries
        })
}

/// Providers whose catalogs go through the shared ACP row parser and its
/// `default` pseudo-row resolution (`parse_acp_models`). Only their persisted
/// entries are sanitized on load — for any other provider a row with id
/// `default` would be a legitimate model the parse path serves as-is.
const PSEUDO_ROW_RESOLVING_PROVIDERS: [&str; 3] = ["claude-code", "pi", "droid"];

/// Drop the `default` pseudo-row(s) from a persisted row list when at least
/// one real (non-pseudo) row exists (mirrors the parse-time rule in
/// [`crate::provider_models::is_default_pseudo_row`]'s caller): a list with
/// no real rows is left untouched so a catalog never loads empty because of
/// this.
fn drop_stale_pseudo_row(models: &mut Vec<Value>) {
    if models
        .iter()
        .any(|row| !crate::provider_models::is_default_pseudo_row(row))
    {
        models.retain(|row| !crate::provider_models::is_default_pseudo_row(row));
    }
}

/// Outcome of [`resolve_with_cache`]: the rows to serve (or `None` when the
/// provider has nothing — probe failed and no last-good list), whether they
/// are stale (last-good served after a failed probe), and any warning.
pub struct ResolvedModels {
    /// Rows to serve, or `None` when the caller must fall back.
    pub models: Option<Vec<Value>>,
    /// `true` when `models` is the last-good list after a failed probe.
    pub stale: bool,
    /// Human-readable degradation reason, when applicable.
    pub warning: Option<String>,
    /// Machine-readable cause of the failure behind `warning`, when known.
    pub warning_kind: Option<ModelWarningKind>,
}

/// The single cache policy every provider goes through (PROTOCOL §5.30):
/// non-forced reads serve a cached entry while it is fresh (younger than
/// [`MODELS_STALE_AFTER`]), and an **aged** entry is served immediately —
/// labeled `stale` + `warning` — while a refresh probe runs in the
/// background (stale-while-revalidate, intent-hq/intent#3874): the read
/// never blocks while any last-good list exists under the current version
/// key. A blocking probe runs only on a true miss (no entry under the
/// current version key) or on a forced read; a fresh negative entry (recent
/// probe failure) short-circuits a miss or aged read to the failure fallback
/// without probing — an aged entry within the negative window keeps being
/// served as the stale-labeled last-good list with no background refresh
/// (`force_refresh` skips both cache reads). Concurrent probes for one
/// (provider, version key) are single-flighted — at most one fetch runs;
/// blocking callers share its result, and a stale-serving read whose slot is
/// already taken simply skips spawning (it neither starts a second probe nor
/// awaits the running one). A background refresh is additionally bounded by
/// [`MODELS_BACKGROUND_REFRESH_TIMEOUT`]: on expiry the fetch future is
/// dropped, the timeout is recorded as a negative entry, and the slot is
/// released. Outcome recording is identical on both paths: a successful
/// non-empty probe is stored (empty successes are served but not cached, so
/// they never masquerade as a last-good list) and any success clears the
/// negative entry; a failed probe records a negative entry and — on the
/// blocking path — falls back to the last-good list labeled `stale` +
/// `warning`, or reports nothing to serve.
///
/// Empty-success edge: a probe that returns an **empty success** stores
/// nothing and clears no ground for negative caching, so while an aged entry
/// sits next to an empty-success source every non-forced read serves the
/// stale list and spawns another background refresh — bounded only by
/// single-flighting, with no negative-window suppression (a blocking miss
/// read serves the empty list inline, uncached, and re-probes likewise).
/// This is acceptable while every registered empty-success source is a cheap
/// env-var check (cortex/droid gating; unsloth converts empty to failure);
/// a future source with a costly probe that can return empty success would
/// need its own guard (e.g. converting empty to failure like unsloth does).
pub async fn resolve_with_cache<F>(
    cache: &Arc<ModelCatalogCache>,
    provider_id: &str,
    version_key: &str,
    force_refresh: bool,
    now_ms: u64,
    fetch: F,
) -> ResolvedModels
where
    F: FnOnce() -> BoxFuture<'static, ModelFetchResult> + Send + 'static,
{
    if !force_refresh {
        if let Some(models) = cache.fresh_hit(provider_id, version_key, now_ms) {
            return ResolvedModels {
                models: Some(models),
                stale: false,
                warning: None,
                warning_kind: None,
            };
        }
        if let Some((reason, kind)) = cache.negative_reason(provider_id, version_key, now_ms) {
            return failure_fallback(cache, provider_id, version_key, reason, kind);
        }
        // Stale-while-revalidate: any last-good list under the current
        // version key is served immediately; the refresh runs detached.
        if let Some(models) = cache.last_good(provider_id, version_key) {
            spawn_background_refresh(cache, provider_id, version_key, now_ms, fetch);
            return ResolvedModels {
                models: Some(models),
                stale: true,
                warning: Some(format!(
                    "cached model list for '{provider_id}' is stale; refreshing in the background"
                )),
                warning_kind: None,
            };
        }
    }
    let cell = cache.join_inflight(provider_id, version_key);
    // Recording happens inside the initializer, so exactly one waiter — the
    // one whose fetch actually runs — records the outcome, and it does so
    // before the in-flight slot is released. Followers only consume the
    // shared result: a late-scheduled follower can never re-record a stale
    // outcome over a newer probe's caches.
    let fetched = cell
        .get_or_init(|| async {
            let fetched = fetch().await;
            record_probe_outcome(cache, provider_id, version_key, &fetched, now_ms);
            fetched
        })
        .await
        .clone();
    cache.finish_inflight(provider_id, version_key, &cell);
    if version_key.starts_with("installed-")
        && cache.installed_key(provider_id).as_deref() != Some(version_key)
    {
        return ResolvedModels {
            models: None,
            stale: false,
            warning: Some(crate::provider_models::INSTALLED_SOURCE_CHANGED.to_owned()),
            warning_kind: None,
        };
    }
    if let Some(models) = fetched.models {
        ResolvedModels {
            models: Some(models),
            stale: false,
            warning: fetched.warning,
            // A kind only ever qualifies a failed fetch (§5.30).
            warning_kind: None,
        }
    } else {
        let reason = fetched
            .warning
            .unwrap_or_else(|| format!("model discovery for '{provider_id}' failed"));
        failure_fallback(
            cache,
            provider_id,
            version_key,
            reason,
            fetched.warning_kind,
        )
    }
}

/// Record one probe outcome in the success/negative caches — the shared
/// tail of the blocking and background paths, so stale-while-revalidate
/// cannot drift from the blocking semantics: a success clears the negative
/// entry and stores non-empty rows; a failure records a negative entry.
fn record_probe_outcome(
    cache: &ModelCatalogCache,
    provider_id: &str,
    version_key: &str,
    fetched: &ModelFetchResult,
    now_ms: u64,
) {
    // Keep selection stable until the entry is recorded. Otherwise an old
    // finisher could pass this check, race a new selection, then overwrite it.
    let active = version_key
        .starts_with("installed-")
        .then(|| cache.installed.lock().expect("installed catalog poisoned"));
    if active
        .as_ref()
        .is_some_and(|a| a.get(provider_id).is_none_or(|s| s.key != version_key))
    {
        return;
    }
    if let Some(models) = &fetched.models {
        cache.clear_negative(provider_id);
        if !models.is_empty() {
            cache.store(provider_id, version_key, models.clone(), now_ms);
        }
    } else {
        let reason = fetched
            .warning
            .clone()
            .unwrap_or_else(|| format!("model discovery for '{provider_id}' failed"));
        cache.store_negative(
            provider_id,
            version_key,
            reason,
            fetched.warning_kind,
            now_ms,
        );
    }
}

/// Kick off the detached stale-while-revalidate refresh probe
/// (intent-hq/intent#3874) — a no-op when the (provider, version key) slot
/// is already in flight, so concurrent stale reads spawn at most one probe.
/// The claimed cell is initialized through the same `get_or_init` protocol
/// as the blocking path, so a `force_refresh` caller arriving mid-refresh
/// joins this probe and awaits its result rather than racing a second fetch.
/// The fetch waits for a cache-wide permit
/// ([`MODELS_BACKGROUND_REFRESH_CONCURRENCY`]) before running — the
/// daemon-wide cap on concurrent refresh adapter/CLI spawns — and is then
/// capped at [`MODELS_BACKGROUND_REFRESH_TIMEOUT`]; on expiry the future is
/// dropped, the timeout is negatively cached (like any probe failure, so
/// stale reads within [`MODELS_NEGATIVE_TTL`] do not re-spawn a wedged
/// adapter), and the slot is released either way. Outcomes are stamped at
/// **completion** time (`now_ms` + elapsed on the tokio clock), so the
/// negative window always runs its full TTL from when the failure was
/// observed — a probe that spends 30s timing out must not burn 30s of the
/// 60s window before it even starts.
fn spawn_background_refresh<F>(
    cache: &Arc<ModelCatalogCache>,
    provider_id: &str,
    version_key: &str,
    now_ms: u64,
    fetch: F,
) where
    F: FnOnce() -> BoxFuture<'static, ModelFetchResult> + Send + 'static,
{
    let Some(cell) = cache.try_claim_inflight(provider_id, version_key) else {
        return;
    };
    let cache = Arc::clone(cache);
    let provider_id = provider_id.to_string();
    let version_key = version_key.to_string();
    intent_core::spawn_daemon(async move {
        let started = tokio::time::Instant::now();
        let outcome_ms = |started: tokio::time::Instant| {
            now_ms.saturating_add(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX))
        };
        cell.get_or_init(|| async {
            let _permit = cache
                .refresh_permits
                .acquire()
                .await
                .expect("refresh semaphore is never closed");
            let fetched = tokio::time::timeout(MODELS_BACKGROUND_REFRESH_TIMEOUT, fetch())
                .await
                .unwrap_or_else(|_| ModelFetchResult {
                    models: None,
                    warning: Some(format!(
                        "model discovery for '{provider_id}' timed out after {}s",
                        MODELS_BACKGROUND_REFRESH_TIMEOUT.as_secs()
                    )),
                    warning_kind: None,
                });
            record_probe_outcome(
                &cache,
                &provider_id,
                &version_key,
                &fetched,
                outcome_ms(started),
            );
            fetched
        })
        .await;
        cache.finish_inflight(&provider_id, &version_key, &cell);
    });
}

/// What a failed (or negatively cached) probe serves: the last-good list
/// labeled `stale` + `warning`, or nothing (the caller falls back to its
/// static catalog).
fn failure_fallback(
    cache: &ModelCatalogCache,
    provider_id: &str,
    version_key: &str,
    reason: String,
    kind: Option<ModelWarningKind>,
) -> ResolvedModels {
    match cache.last_good(provider_id, version_key) {
        Some(models) => ResolvedModels {
            models: Some(models),
            stale: true,
            warning: Some(format!("{reason}; serving last known model list")),
            warning_kind: kind,
        },
        None => ResolvedModels {
            models: None,
            stale: false,
            warning: Some(reason),
            warning_kind: kind,
        },
    }
}

/// Whether any cached wire row (`{ id, name, provider }`, §5.30) in
/// `provider_id`'s catalog names `bare_id`. Row ids are matched exactly,
/// tolerating a compound `provider:model` id by comparing its bare part —
/// but only when the prefix names the owning provider itself: a foreign-
/// prefixed row (`other:foo` in this provider's catalog) is not an ownership
/// claim (monorepo#607).
fn rows_claim_model(provider_id: &str, rows: &[Value], bare_id: &str) -> bool {
    rows.iter()
        .filter_map(|row| row.get("id").and_then(Value::as_str))
        .any(|id| row_id_matches(provider_id, id, bare_id))
}

/// Whether one cached row id (`row_id`, from `provider_id`'s catalog) names
/// `bare_id` under [`rows_claim_model`]'s matching rules.
fn row_id_matches(provider_id: &str, row_id: &str, bare_id: &str) -> bool {
    row_id == bare_id
        || row_id
            .split_once(':')
            .is_some_and(|(prefix, bare)| prefix == provider_id && bare == bare_id)
}

#[cfg(test)]
mod tests;
