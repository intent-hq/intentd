//! Skills discovery module - ports skills-loader.ts faithfully.
//!
//! Scans user and project directories for SKILL.md files following the
//! precedence order (higher p wins name collisions):
//! 1. `~/.agents/skills` (p1)
//! 2. `~/.claude/skills` (p2)
//! 3. `~/.augment/skills` (p3, auggie convention for back-compat)
//! 4. `~/.intent/skills` (p4, app-owned)
//! 5. `<workspace>/.agents/skills` (p5)
//! 6. `<workspace>/.claude/skills` (p6)
//! 7. `<workspace>/.augment/skills` (p7, auggie convention for back-compat)
//! 8. `<workspace>/.intent/skills` (p8, app-owned)
//!
//! Below every tier: enabled plugins' skills, then the skills intentd ships
//! under `bundled-skills/`. The view authoring kit is independent of the
//! `labs.intentApps` switch, which controls only the app kit.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::SystemTime;

const SKILL_FILENAME: &str = "SKILL.md";
const MAX_SCAN_DEPTH: usize = 4;
const MAX_SCANNED_DIRECTORIES: usize = 2000;
const MAX_SCANNED_ENTRIES: usize = 20_000;
const MAX_SKILL_BYTES: u64 = 1024 * 1024;
const MAX_TOTAL_SKILL_BYTES: u64 = 32 * 1024 * 1024;
const NO_WORKSPACE_CACHE_KEY: &str = "__no_workspace__";

static NOISE_DIRECTORIES: &[&str] = &[
    ".git",
    "node_modules",
    ".hg",
    ".svn",
    ".next",
    "dist",
    "build",
    "coverage",
    ".turbo",
];

/// Resolve the user's home directory from the environment (cross-platform).
#[cfg(not(test))]
fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SkillMetadata {
    pub name: String,
    pub description: String,
    pub location: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_directory: Option<String>,
    pub scope: String, // "project" or "user"
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowed_tools: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<String>,
    /// The MCP servers whose tools the skill names (`mcp__<server>__`).
    #[serde(skip)]
    pub mcp_servers: Vec<String>,
    /// Where the skill was found. Not on the wire (`scope` says project or
    /// user); [`for_catalog`] reads it.
    #[serde(skip)]
    pub origin: SkillOrigin,
}

/// Where discovery found a skill.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SkillOrigin {
    /// The workspace's project tiers (`<workspace>/.agents/skills`, …).
    Project,
    /// The daemon process's user tiers (`~/.agents/skills`, `~/.claude/skills`,
    /// `~/.augment/skills`, `~/.intent/skills`).
    User,
    /// An enabled plugin in the daemon process's plugin folder.
    Plugin,
    /// A skill Intent itself ships (`bundled-skills`).
    Bundled,
}

#[derive(Debug, Clone)]
struct ParsedSkillFile {
    metadata: SkillMetadata,
}

#[derive(Debug, Clone)]
struct DiscoveredSkill {
    metadata: SkillMetadata,
    precedence: u8,
}

#[derive(Debug, Clone)]
struct ScanTarget {
    root: PathBuf,
    precedence: u8,
    scope: String, // "project" or "user"
}

#[derive(Debug, Clone)]
struct PathFingerprint {
    path: PathBuf,
    exists: bool,
    mtime_ns: u128,
    length: u64,
    canonical: Option<PathBuf>,
    #[cfg(unix)]
    change_identity: (i64, i64, u64, u64),
}

#[derive(Debug, Clone)]
struct CachePayload {
    /// The `labs.intentApps` value this scan used: a flip rescans.
    intent_apps: bool,
    skills: Vec<SkillMetadata>,
    fingerprints: Vec<PathFingerprint>,
    watch_directories: Vec<PathBuf>,
    project_watch_directories: Vec<PathBuf>,
}

struct CacheEntry {
    payload: CachePayload,
    dirty: bool,
    load_promise: Option<Arc<tokio::sync::Mutex<()>>>,
}

type DiscoveryCacheKey = (String, intent_core::HostCatalogPolicy, Option<PathBuf>);

/// Global discovery cache keyed by normalized workspace path, host-catalog
/// policy, and (under `TenantIsolated`) bundled-skills root.
static DISCOVERY_CACHE: std::sync::LazyLock<Mutex<HashMap<DiscoveryCacheKey, CacheEntry>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));
static SKILL_IO_LIMIT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

/// Upper bound on remembered collisions, so a pathological skill tree cannot
/// grow the set without limit. Past it, new collisions log at debug.
const MAX_REPORTED_COLLISIONS: usize = 1024;

/// Collisions already reported at warn level, keyed by (name, kept path,
/// shadowed path). Every skills scan re-detects the same collisions, so
/// warning on each one flooded the daemon log (intent-hq/intent#8480).
#[derive(Default)]
struct ReportedCollisions {
    seen: HashSet<(String, String, String)>,
    cap_reported: bool,
}

/// How a detected collision should be logged.
#[derive(Debug, PartialEq, Eq)]
enum CollisionReport {
    /// First sighting this daemon run: warn.
    New,
    /// Already warned about (or the set is full): debug only.
    Repeat,
    /// The set just filled up: warn once that later new collisions are
    /// logged at debug, so the cut-off is never silent.
    CapReached,
}

impl ReportedCollisions {
    fn record(&mut self, key: (String, String, String)) -> CollisionReport {
        if self.seen.contains(&key) {
            return CollisionReport::Repeat;
        }
        if self.seen.len() >= MAX_REPORTED_COLLISIONS {
            if self.cap_reported {
                return CollisionReport::Repeat;
            }
            self.cap_reported = true;
            return CollisionReport::CapReached;
        }
        self.seen.insert(key);
        CollisionReport::New
    }
}

static REPORTED_COLLISIONS: std::sync::LazyLock<Mutex<ReportedCollisions>> =
    std::sync::LazyLock::new(|| Mutex::new(ReportedCollisions::default()));

fn record_collision(name: &str, kept: &str, shadowed: &str) -> CollisionReport {
    let key = (name.to_owned(), kept.to_owned(), shadowed.to_owned());
    REPORTED_COLLISIONS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .record(key)
}

/// The skills a daemon with `policy` may see. The user tiers and the plugin
/// folder are the daemon process's own, so on a multi-tenant or orchestrator
/// server every tenant would share them: [`HostCatalogPolicy::TenantIsolated`]
/// (cloud tenants and self-hosted orchestrators) reads none of them and keeps
/// only project skills and the ones Intent ships (monorepo
/// `docs/protocol/methods/agent-aux.md` §5.34). Desktop
/// ([`HostCatalogPolicy::HostLocal`]) keeps every tier.
pub(crate) fn for_catalog(
    policy: intent_core::HostCatalogPolicy,
    skills: Vec<SkillMetadata>,
) -> Vec<SkillMetadata> {
    if !policy.is_isolated() {
        return skills;
    }
    skills
        .into_iter()
        .filter(|skill| matches!(skill.origin, SkillOrigin::Project | SkillOrigin::Bundled))
        .collect()
}

/// Public API: discover skills for a workspace under `policy`.
pub(crate) async fn discover_skills_for_catalog(
    workspace_path: &str,
    policy: intent_core::HostCatalogPolicy,
    bundled_root: Option<&Path>,
) -> Vec<SkillMetadata> {
    let payload = load_skills_payload(workspace_path, policy, bundled_root).await;
    for_catalog(policy, payload.skills)
}

#[cfg(test)]
pub(crate) async fn discover_skills(workspace_path: &str) -> Vec<SkillMetadata> {
    discover_skills_for_catalog(
        workspace_path,
        intent_core::HostCatalogPolicy::HostLocal,
        None,
    )
    .await
}

/// Fresh bounded discovery for callers already running in a blocking pool.
/// Shares parsing/precedence with the async catalog and never enters its cache.
#[cfg(test)]
pub(crate) fn discover_skills_sync(
    workspace_path: Option<&Path>,
    home_override: Option<PathBuf>,
) -> Vec<SkillMetadata> {
    discover_skills_sync_for_catalog(
        workspace_path,
        home_override,
        intent_core::HostCatalogPolicy::HostLocal,
        None,
    )
}

/// Fresh bounded discovery for callers already running in a blocking pool,
/// honoring `policy` so [`HostCatalogPolicy::TenantIsolated`] never scans the
/// server process's `$HOME` user tiers, plugin folder, or bundled-skills dir.
pub(crate) fn discover_skills_sync_for_catalog(
    workspace_path: Option<&Path>,
    home_override: Option<PathBuf>,
    policy: intent_core::HostCatalogPolicy,
    bundled_root: Option<&Path>,
) -> Vec<SkillMetadata> {
    let workspace = workspace_path.and_then(|path| intent_core::canonicalize(path).ok());
    let workspace = workspace.as_ref().map(|path| path.to_string_lossy());
    let skills =
        scan_skills_sync_with_policy(workspace.as_deref(), home_override, policy, bundled_root)
            .skills;
    for_catalog(policy, skills)
}

/// Filesystem events are authoritative even when size and mtime were restored.
/// Keep an in-flight scan's dirty flag so it cannot overwrite this invalidation.
pub(crate) fn invalidate_skills_cache(workspace_path: &Path) {
    let key = normalize_workspace_path(&workspace_path.to_string_lossy());
    let base = key.as_deref().unwrap_or(NO_WORKSPACE_CACHE_KEY);
    let mut cache = DISCOVERY_CACHE.lock().unwrap();
    for ((cached_base, _, _), entry) in cache.iter_mut() {
        if cached_base == base {
            entry.dirty = true;
        }
    }
}

/// Drop cached discovery entries scoped to `bundled_root` (e.g. when a
/// server tenant removes its ephemeral scratch directory on shutdown).
pub fn evict_bundled_root(bundled_root: &Path) {
    let mut cache = DISCOVERY_CACHE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    cache.retain(|(_, _, root), _| root.as_deref() != Some(bundled_root));
}

/// Discovery on a remote agent's machine (node-link.md § Skills on the
/// machine): user roots under `home` (the daemon's own `CLAUDE_CONFIG_DIR`
/// as for local agents), then project roots in `checkout`. Name-sorted.
/// Fresh and blocking, like [`discover_skills_sync_for_catalog`].
#[must_use]
pub fn discover_on_machine(
    checkout: Option<&Path>,
    home: Option<PathBuf>,
) -> Vec<intent_core::node_link::MachineSkill> {
    let checkout = checkout.and_then(|path| intent_core::canonicalize(path).ok());
    let checkout = checkout.as_ref().map(|path| path.to_string_lossy());
    let mut skills = scan_skills_sync_with_policy(
        checkout.as_deref(),
        home,
        intent_core::HostCatalogPolicy::HostLocal,
        None,
    )
    .skills;
    skills.sort_by(|a, b| a.name.cmp(&b.name));
    skills
        .into_iter()
        .map(SkillMetadata::into_machine)
        .collect()
}

/// The `<available_skills>` prompt catalog of a machine's skills; empty
/// when there are none.
#[must_use]
pub fn machine_catalog(skills: &[intent_core::node_link::MachineSkill]) -> String {
    let skills: Vec<_> = skills
        .iter()
        .cloned()
        .map(SkillMetadata::from_machine)
        .collect();
    build_skills_catalog(&skills)
}

impl SkillMetadata {
    pub(crate) fn into_machine(self) -> intent_core::node_link::MachineSkill {
        intent_core::node_link::MachineSkill {
            name: self.name,
            description: self.description,
            location: self.location,
            resource_directory: self.resource_directory,
            scope: self.scope,
            allowed_tools: self.allowed_tools,
            compatibility: self.compatibility,
        }
    }

    pub(crate) fn from_machine(skill: intent_core::node_link::MachineSkill) -> Self {
        let origin = if skill.scope == "project" {
            SkillOrigin::Project
        } else {
            SkillOrigin::User
        };
        Self {
            name: skill.name,
            description: skill.description,
            location: skill.location,
            resource_directory: skill.resource_directory,
            scope: skill.scope,
            allowed_tools: skill.allowed_tools,
            compatibility: skill.compatibility,
            mcp_servers: Vec::new(),
            origin,
        }
    }
}

/// Empty `CLAUDE_CONFIG_DIR` has the same meaning as an unset variable.
pub(crate) fn claude_config_dir(home: &Path) -> PathBuf {
    std::env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|path| !path.is_empty())
        .map_or_else(|| home.join(".claude"), PathBuf::from)
}

/// The skills a prompt's skills block lists (cached discovery); the
/// session's harness version builds the block from them.
pub(crate) async fn discover_skills_for_prompt(
    workspace_path: &str,
    policy: intent_core::HostCatalogPolicy,
    bundled_root: Option<&Path>,
) -> Vec<SkillMetadata> {
    for_catalog(
        policy,
        load_skills_payload(workspace_path, policy, bundled_root)
            .await
            .skills,
    )
}

/// Public API: check if skills have changed and return new list if they have.
/// Returns (skills, changed) where changed=true if the skill set differs from cache.
/// Under [`HostCatalogPolicy::TenantIsolated`], compares and returns only project
/// and bundled skills ([`for_catalog`]), never scanning or observing server `$HOME`.
pub(crate) async fn check_skills_changed(
    workspace_path: &str,
    policy: intent_core::HostCatalogPolicy,
    bundled_root: Option<&Path>,
) -> (Vec<SkillMetadata>, bool) {
    let normalized = normalize_workspace_path(workspace_path);
    let cache_key = (
        normalized
            .as_deref()
            .unwrap_or(NO_WORKSPACE_CACHE_KEY)
            .to_string(),
        policy,
        cache_bundled_key(policy, bundled_root),
    );

    // Get old skills from cache if present
    let old_skills = {
        let cache = DISCOVERY_CACHE.lock().unwrap();
        cache
            .get(&cache_key)
            .map(|e| for_catalog(policy, e.payload.skills.clone()))
    };

    // Get current skills (will refresh cache if needed)
    let payload = load_skills_payload(workspace_path, policy, bundled_root).await;
    let new_skills = for_catalog(policy, payload.skills.clone());

    // Metadata and alias locations are observable catalog changes too.
    let changed = old_skills.map_or(!new_skills.is_empty(), |old| old != new_skills);

    (new_skills, changed)
}

/// Normalize workspace path (trim and resolve to absolute)
fn normalize_workspace_path(workspace_path: &str) -> Option<String> {
    let trimmed = workspace_path.trim();
    if trimmed.is_empty() {
        return None;
    }
    intent_core::canonicalize(trimmed)
        .ok()
        .map(|p| p.to_string_lossy().into_owned())
}

/// Get scan targets in precedence order
/// If `home_override` is provided, use it instead of reading from env (for tests)
fn get_scan_targets(
    workspace_path: Option<&str>,
    home_override: Option<PathBuf>,
    policy: intent_core::HostCatalogPolicy,
) -> Vec<ScanTarget> {
    let mut targets = Vec::new();

    if !policy.is_isolated() {
        // Unit tests ignore ambient configuration. Production callers may supply
        // their resolved home while still honoring the daemon's Claude config.
        let use_config_env = !cfg!(test);
        #[cfg(test)]
        let home = home_override;
        #[cfg(not(test))]
        let home = home_override.or_else(home_dir);
        let claude = if use_config_env {
            std::env::var_os("CLAUDE_CONFIG_DIR")
                .filter(|path| !path.is_empty())
                .map(PathBuf::from)
                .or_else(|| home.as_ref().map(|home| home.join(".claude")))
        } else {
            home.as_ref().map(|home| home.join(".claude"))
        };
        for (root, precedence) in [
            (home.as_ref().map(|home| home.join(".agents/skills")), 1),
            (claude.map(|root| root.join("skills")), 2),
            (home.as_ref().map(|home| home.join(".augment/skills")), 3),
            (home.as_ref().map(|home| home.join(".intent/skills")), 4),
        ] {
            if let Some(root) = root {
                targets.push(ScanTarget {
                    root,
                    precedence,
                    scope: "user".to_string(),
                });
            }
        }
    }

    if let Some(ws) = workspace_path {
        let ws_path = PathBuf::from(ws);
        targets.push(ScanTarget {
            root: ws_path.join(".agents").join("skills"),
            precedence: 5,
            scope: "project".to_string(),
        });
        targets.push(ScanTarget {
            root: ws_path.join(".claude").join("skills"),
            precedence: 6,
            scope: "project".to_string(),
        });
        targets.push(ScanTarget {
            root: ws_path.join(".augment").join("skills"),
            precedence: 7,
            scope: "project".to_string(),
        });
        targets.push(ScanTarget {
            root: ws_path.join(".intent").join("skills"),
            precedence: 8,
            scope: "project".to_string(),
        });
    }

    targets
}

fn cache_bundled_key(
    policy: intent_core::HostCatalogPolicy,
    bundled_root: Option<&Path>,
) -> Option<PathBuf> {
    if policy.is_isolated() {
        bundled_root.map(Path::to_path_buf)
    } else {
        None
    }
}

/// Load skills payload with caching and concurrent-load coalescing
async fn load_skills_payload(
    workspace_path: &str,
    policy: intent_core::HostCatalogPolicy,
    bundled_root: Option<&Path>,
) -> CachePayload {
    load_skills_payload_with_home(workspace_path, None, policy, bundled_root, !cfg!(test)).await
}

/// Internal: load skills payload with optional home directory override (for tests)
async fn load_skills_payload_with_home(
    workspace_path: &str,
    home_override: Option<PathBuf>,
    policy: intent_core::HostCatalogPolicy,
    bundled_root: Option<&Path>,
    include_bundled: bool,
) -> CachePayload {
    let normalized = normalize_workspace_path(workspace_path);
    let base_key = normalized
        .as_deref()
        .unwrap_or(NO_WORKSPACE_CACHE_KEY)
        .to_string();
    let bundled_key = cache_bundled_key(policy, bundled_root);
    let cache_key = (base_key.clone(), policy, bundled_key.clone());

    loop {
        let (should_wait, should_check_fingerprints, fingerprints) = {
            let cache = DISCOVERY_CACHE.lock().unwrap();

            if let Some(entry) = cache.get(&cache_key) {
                if let Some(lock) = &entry.load_promise {
                    (Some(lock.clone()), false, Vec::new())
                } else {
                    let current = !entry.dirty && entry.payload.intent_apps == intent_apps_lab();
                    (None, current, entry.payload.fingerprints.clone())
                }
            } else {
                (None, false, Vec::new())
            }
        };

        if let Some(lock) = should_wait {
            let _guard = lock.lock().await;
            continue;
        }

        if should_check_fingerprints {
            let fingerprints_current = are_fingerprints_current(&fingerprints).await;
            if fingerprints_current {
                let cache = DISCOVERY_CACHE.lock().unwrap();
                if let Some(entry) = cache.get(&cache_key) {
                    if !entry.dirty {
                        return entry.payload.clone();
                    }
                }
            }
        }

        // Start new scan
        let load_lock = Arc::new(tokio::sync::Mutex::new(()));
        let guard = load_lock.clone().try_lock_owned().unwrap();

        {
            let mut cache = DISCOVERY_CACHE.lock().unwrap();
            if cache
                .get(&cache_key)
                .is_some_and(|entry| entry.load_promise.is_some())
            {
                drop(cache);
                drop(guard);
                continue;
            }
            let old_payload = cache.get(&cache_key).map(|e| e.payload.clone());
            cache.insert(
                cache_key.clone(),
                CacheEntry {
                    payload: old_payload.clone().unwrap_or_else(|| CachePayload {
                        intent_apps: false,
                        skills: Vec::new(),
                        fingerprints: Vec::new(),
                        watch_directories: Vec::new(),
                        project_watch_directories: Vec::new(),
                    }),
                    dirty: false,
                    load_promise: Some(load_lock.clone()),
                },
            );
        }

        #[cfg(test)]
        record_scan(&base_key);
        let result = scan_skills_with_home(
            normalized.as_deref(),
            home_override.clone(),
            policy,
            bundled_key.clone(),
            include_bundled,
        )
        .await;

        let invalidated = commit_scan_result(&cache_key, &load_lock, &result);
        drop(guard);
        if invalidated {
            continue;
        }

        return result;
    }
}

/// Commit a completed scan into `DISCOVERY_CACHE` only if the entry still
/// carries this scan's `load_lock`. If `evict_bundled_root` removed the entry
/// (or a reopened tenant replaced it with a newer scan) while the scan was in
/// flight, leave the cache untouched so evicted tenant entries are never
/// resurrected.
fn commit_scan_result(
    cache_key: &DiscoveryCacheKey,
    load_lock: &Arc<tokio::sync::Mutex<()>>,
    result: &CachePayload,
) -> bool {
    let mut cache = DISCOVERY_CACHE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match cache.get_mut(cache_key) {
        Some(entry)
            if entry
                .load_promise
                .as_ref()
                .is_some_and(|lock| Arc::ptr_eq(lock, load_lock)) =>
        {
            let dirty = entry.dirty;
            entry.payload = result.clone();
            entry.load_promise = None;
            dirty
        }
        _ => false,
    }
}

#[cfg(test)]
static SCAN_COUNTS: std::sync::LazyLock<Mutex<HashMap<String, usize>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
fn record_scan(cache_key: &str) {
    *SCAN_COUNTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(cache_key.to_owned())
        .or_default() += 1;
}

/// Largest SKILL.md `skill.read` returns, under the reply payload budget.
pub(crate) const MAX_READ_BYTES: u64 = 256 * 1024;

/// `skill.read`: the text of the listed skill named `name`. Only a
/// discovered skill's own `location` is opened, so a caller cannot name
/// any other file.
pub(crate) fn read_listed_skill(
    skills: &[SkillMetadata],
    name: &str,
) -> intent_core::Result<serde_json::Value> {
    use intent_core::Error;
    let skill = skills
        .iter()
        .find(|skill| skill.name == name)
        .ok_or_else(|| Error::NotFound(format!("Skill not found: {name}")))?;
    let file = std::fs::File::open(&skill.location)
        .map_err(|_| Error::NotFound(format!("Skill file not found: {name}")))?;
    let mut bytes = Vec::new();
    file.take(MAX_READ_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::NotFound(format!("Skill file not readable: {name}")))?;
    if bytes.len() as u64 > MAX_READ_BYTES {
        return Err(Error::InvalidParams(format!(
            "Skill {name} is larger than {} KiB",
            MAX_READ_BYTES / 1024
        )));
    }
    let content = String::from_utf8(bytes)
        .map_err(|_| Error::InvalidParams(format!("Skill {name} is not UTF-8 text")))?;
    Ok(serde_json::json!({
        "name": skill.name,
        "location": skill.location,
        "scope": skill.scope,
        "content": content,
    }))
}

/// Test-only: how many cached-discovery scans have run for a workspace.
#[cfg(test)]
pub(crate) fn scan_count(workspace_path: &Path) -> usize {
    let key = normalize_workspace_path(&workspace_path.to_string_lossy());
    SCAN_COUNTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(key.as_deref().unwrap_or(NO_WORKSPACE_CACHE_KEY))
        .copied()
        .unwrap_or(0)
}

/// Run filesystem traversal off async executor threads; synchronous consumers
/// reuse the same scanner directly from their existing blocking pool.
async fn scan_skills_with_home(
    workspace_path: Option<&str>,
    home_override: Option<PathBuf>,
    policy: intent_core::HostCatalogPolicy,
    bundled_root_override: Option<PathBuf>,
    include_bundled: bool,
) -> CachePayload {
    let workspace_path = workspace_path.map(str::to_owned);
    let permit = SKILL_IO_LIMIT
        .acquire()
        .await
        .expect("skills I/O limiter closed");
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        scan_skills_sync_inner(
            workspace_path.as_deref(),
            home_override,
            policy,
            bundled_root_override.as_deref(),
            include_bundled,
        )
    })
    .await
    .expect("skills discovery worker panicked")
}

/// Process-scoped fallback directory for bundled skills when
/// [`HostCatalogPolicy::TenantIsolated`] runs without an explicitly wired
/// server/tenant bundled-skills root. Created once with `0700` permissions
/// under the OS temp dir so isolated servers never touch `$HOME`.
fn isolated_bundled_skills_dir() -> Option<PathBuf> {
    static DIR: std::sync::OnceLock<Option<PathBuf>> = std::sync::OnceLock::new();
    DIR.get_or_init(|| {
        match tempfile::Builder::new()
            .prefix("intentd-bundled-skills-")
            .tempdir()
        {
            Ok(dir) => Some(dir.keep()),
            Err(error) => {
                tracing::warn!(
                    %error,
                    "could not create isolated bundled-skills cache directory"
                );
                None
            }
        }
    })
    .clone()
}

/// Resolve the bundled-skills directory for a scan.
///
/// Under [`HostCatalogPolicy::TenantIsolated`], never falls back to
/// `PluginPaths::user()` (`$HOME/.intent/bundled-skills`), `INTENTD_USER_DIR`,
/// or `home_override`; uses the explicitly wired server/tenant root or a
/// process-scoped isolated cache directory. Desktop (`HostLocal`) keeps the
/// existing `PluginPaths` location unchanged.
fn resolve_bundled_root(
    policy: intent_core::HostCatalogPolicy,
    plugin_paths: Option<&crate::plugins::PluginPaths>,
    bundled_root_override: Option<&Path>,
    include_bundled: bool,
) -> Option<PathBuf> {
    if !include_bundled {
        return None;
    }
    if policy.is_isolated() {
        return bundled_root_override
            .map(Path::to_path_buf)
            .or_else(isolated_bundled_skills_dir);
    }
    plugin_paths.map(crate::plugins::PluginPaths::bundled_skills_dir)
}

/// Internal: scan skills with optional home directory override (for tests)
fn scan_skills_sync_with_policy(
    workspace_path: Option<&str>,
    home_override: Option<PathBuf>,
    policy: intent_core::HostCatalogPolicy,
    bundled_root_override: Option<&Path>,
) -> CachePayload {
    // Unit tests list only the skills they write.
    scan_skills_sync_inner(
        workspace_path,
        home_override,
        policy,
        bundled_root_override,
        !cfg!(test),
    )
}

fn scan_skills_sync_inner(
    workspace_path: Option<&str>,
    home_override: Option<PathBuf>,
    policy: intent_core::HostCatalogPolicy,
    bundled_root_override: Option<&Path>,
    include_bundled: bool,
) -> CachePayload {
    let mut observed_paths = std::collections::HashSet::new();
    let mut discovered_by_name = BTreeMap::new();
    let mut scan_state = ScanState::default();
    let mut project_watch_directories = HashSet::new();

    let plugin_paths = if policy.is_isolated() {
        None
    } else {
        crate::plugins::PluginPaths::from_env()
            .or_else(|| {
                home_override
                    .as_ref()
                    .map(|home| crate::plugins::PluginPaths::new(home.join(".intent")))
            })
            .or_else(crate::plugins::PluginPaths::user)
    };
    let intent_apps = intent_apps_lab();
    let bundled_root = resolve_bundled_root(
        policy,
        plugin_paths.as_ref(),
        bundled_root_override,
        include_bundled,
    );
    // Visit the winning tier first so canonical deduplication cannot erase it.
    for target in get_scan_targets(workspace_path, home_override, policy)
        .into_iter()
        .rev()
    {
        observed_paths.insert(target.root.clone());
        let skill_files = find_skill_files(&target.root, &mut observed_paths, &mut scan_state);
        // Project tiers are visited first. Capture their paths before user
        // discovery adds shared directories to the same bounded scan state.
        if target.scope == "project" {
            project_watch_directories.extend(scan_state.watch_directories.iter().cloned());
        }

        for skill_file in skill_files {
            if let Some(parsed) = parse_skill_file(&skill_file, &mut scan_state) {
                let name = parsed.metadata.name.clone();

                if let Some(existing) = discovered_by_name.get(&name) {
                    let existing: &DiscoveredSkill = existing;
                    let (kept, shadowed) = if target.precedence >= existing.precedence {
                        (&parsed.metadata.location, &existing.metadata.location)
                    } else {
                        (&existing.metadata.location, &parsed.metadata.location)
                    };
                    match record_collision(&name, kept, shadowed) {
                        CollisionReport::New => tracing::warn!(
                            name = %name,
                            kept = %kept,
                            shadowed = %shadowed,
                            "Skill name collision detected, keeping higher-precedence skill"
                        ),
                        CollisionReport::CapReached => tracing::warn!(
                            name = %name,
                            kept = %kept,
                            shadowed = %shadowed,
                            limit = MAX_REPORTED_COLLISIONS,
                            "Skill name collision detected; reported-collision limit reached, \
                             further new collisions are logged at debug"
                        ),
                        CollisionReport::Repeat => tracing::debug!(
                            name = %name,
                            kept = %kept,
                            shadowed = %shadowed,
                            "Skill name collision (already reported)"
                        ),
                    }
                }

                if !discovered_by_name.contains_key(&name)
                    || target.precedence >= discovered_by_name[&name].precedence
                {
                    discovered_by_name.insert(
                        name.clone(),
                        DiscoveredSkill {
                            metadata: SkillMetadata {
                                scope: target.scope.clone(),
                                origin: if target.scope == "project" {
                                    SkillOrigin::Project
                                } else {
                                    SkillOrigin::User
                                },
                                ..parsed.metadata
                            },
                            precedence: target.precedence,
                        },
                    );
                }
            }
        }
    }

    if !policy.is_isolated() {
        if let Some(paths) = plugin_paths {
            add_plugin_skills(
                &paths,
                &mut discovered_by_name,
                &mut observed_paths,
                &mut scan_state,
            );
        }
    }

    if let Some(root) = &bundled_root {
        add_view_skill(
            root,
            &mut discovered_by_name,
            &mut observed_paths,
            &mut scan_state,
        );
    }
    match bundled_root {
        Some(root) if intent_apps => add_bundled_skills(
            &root,
            &mut discovered_by_name,
            &mut observed_paths,
            &mut scan_state,
        ),
        Some(root) => remove_bundled_skill(&root),
        None => {}
    }

    let mut skills: Vec<SkillMetadata> = discovered_by_name
        .into_values()
        .map(|s| s.metadata)
        .collect();
    skills.sort_by(|a, b| a.name.cmp(&b.name));

    observed_paths.extend(scan_state.watch_directories.iter().cloned());
    let mut fingerprint_paths: Vec<_> = observed_paths.into_iter().collect();
    fingerprint_paths.sort();
    let mut fingerprints = Vec::new();
    for path in fingerprint_paths {
        fingerprints.push(get_path_fingerprint(&path));
    }

    let mut watch_directories: Vec<_> = scan_state.watch_directories.into_iter().collect();
    watch_directories.sort();
    CachePayload {
        intent_apps,
        skills,
        fingerprints,
        watch_directories,
        project_watch_directories: project_watch_directories.into_iter().collect(),
    }
}

/// Link parents and targets need supplemental watches even inside ordinary
/// tiers, whose filename filters can exclude the target. The scan bounds them.
pub(crate) async fn linked_skill_watch_directories(
    workspace_path: &str,
    policy: intent_core::HostCatalogPolicy,
    bundled_root: Option<&Path>,
) -> Vec<PathBuf> {
    let payload = load_skills_payload(workspace_path, policy, bundled_root).await;
    if workspace_path.is_empty() {
        payload.watch_directories
    } else {
        payload.project_watch_directories
    }
}

#[derive(Default)]
struct ScanState {
    scanned_directories: usize,
    scanned_entries: usize,
    directories: HashMap<PathBuf, usize>,
    skill_bytes: u64,
    files: HashSet<PathBuf>,
    watch_directories: HashSet<PathBuf>,
}

impl ScanState {
    fn watch_directory(&mut self, path: PathBuf) {
        if self.watch_directories.len() < MAX_SCANNED_DIRECTORIES {
            self.watch_directories.insert(path);
        }
    }
}

/// Observe both ends of a link. Parent watches detect replacement of the alias
/// and atomic replacement of a file target with an arbitrary filename. A broken
/// target watches only its nearest existing ancestor until it can be resolved.
fn observe_link(path: &Path, state: &mut ScanState) {
    let canonical = intent_core::canonicalize(path).ok();
    if canonical.as_deref() == Some(path)
        || (canonical.is_none() && !std::fs::symlink_metadata(path).is_ok_and(|m| m.is_symlink()))
    {
        return;
    }
    let mut link = path.to_path_buf();
    // Match the OS symlink-resolution bound and cover intermediary links too.
    for _ in 0..40 {
        let mut alias = link.as_path();
        while let Some(parent) = alias.parent() {
            if let Ok(canonical_parent) = intent_core::canonicalize(parent) {
                let unchanged = canonical_parent == parent;
                state.watch_directory(canonical_parent);
                if unchanged {
                    break;
                }
            }
            alias = parent;
        }
        let Ok(target) = std::fs::read_link(&link) else {
            break;
        };
        link = link.parent().unwrap_or(&link).join(target);
    }
    if let Some(target) = canonical {
        if std::fs::metadata(&target).is_ok_and(|m| m.is_dir()) {
            state.watch_directory(target);
        } else if let Some(parent) = target.parent() {
            state.watch_directory(parent.to_path_buf());
        }
    } else if let Ok(target) = std::fs::read_link(path) {
        let target = path.parent().unwrap_or(path).join(target);
        let mut ancestor = target.as_path();
        while let Some(parent) = ancestor.parent() {
            if let Ok(canonical) = intent_core::canonicalize(parent) {
                state.watch_directory(canonical);
                break;
            }
            ancestor = parent;
        }
    }
}

/// Find all SKILL.md files under `root_path`
fn find_skill_files(
    root_path: &Path,
    observed_paths: &mut std::collections::HashSet<PathBuf>,
    scan_state: &mut ScanState,
) -> Vec<PathBuf> {
    observe_link(root_path, scan_state);
    if !root_path.try_exists().unwrap_or(false) {
        return Vec::new();
    }

    let mut skill_files = Vec::new();
    walk_directory(root_path, 0, observed_paths, scan_state, &mut skill_files);
    skill_files
}

/// Recursive directory walker
fn walk_directory(
    current_path: &Path,
    depth: usize,
    observed_paths: &mut std::collections::HashSet<PathBuf>,
    scan_state: &mut ScanState,
    skill_files: &mut Vec<PathBuf>,
) {
    observed_paths.insert(current_path.to_path_buf());
    observe_link(current_path, scan_state);
    if scan_state.scanned_directories >= MAX_SCANNED_DIRECTORIES {
        return;
    }
    let Ok(canonical) = intent_core::canonicalize(current_path) else {
        return;
    };
    if scan_state
        .directories
        .get(&canonical)
        .is_some_and(|best_depth| *best_depth <= depth)
    {
        return;
    }
    scan_state.directories.insert(canonical, depth);
    scan_state.scanned_directories += 1;

    let mut entries = match std::fs::read_dir(current_path) {
        Ok(entries) => entries,
        Err(e) => {
            tracing::warn!(
                path = %current_path.display(),
                error = %e,
                "Failed to read potential skills directory"
            );
            return;
        }
    };

    let mut dir_entries = Vec::new();
    while scan_state.scanned_entries < MAX_SCANNED_ENTRIES {
        let Some(Ok(entry)) = entries.next() else {
            break;
        };
        scan_state.scanned_entries += 1;
        dir_entries.push(entry);
    }
    dir_entries.sort_by_key(std::fs::DirEntry::file_name);

    // Check for SKILL.md in this directory
    let has_skill_file = dir_entries
        .iter()
        .any(|entry| entry.file_name() == SKILL_FILENAME);

    if has_skill_file {
        let skill_path = current_path.join(SKILL_FILENAME);
        observed_paths.insert(skill_path.clone());
        observe_link(&skill_path, scan_state);
        if let Ok(canonical) = intent_core::canonicalize(&skill_path) {
            if std::fs::metadata(&skill_path).is_ok_and(|m| m.is_file())
                && scan_state.files.insert(canonical)
            {
                skill_files.push(skill_path);
            }
            return; // Stop descending once a real SKILL.md is found.
        }
    }

    if depth >= MAX_SCAN_DEPTH {
        return;
    }

    // Recurse into subdirectories
    for entry in dir_entries {
        let file_name = entry.file_name();
        let file_name_str = file_name.to_string_lossy();

        if NOISE_DIRECTORIES.contains(&file_name_str.as_ref()) {
            continue;
        }
        if entry.file_type().is_ok_and(|kind| kind.is_symlink()) {
            observed_paths.insert(entry.path());
            observe_link(&entry.path(), scan_state);
        }
        if let Ok(metadata) = std::fs::metadata(entry.path()) {
            if metadata.is_dir() {
                walk_directory(
                    &entry.path(),
                    depth + 1,
                    observed_paths,
                    scan_state,
                    skill_files,
                );
                if scan_state.scanned_directories >= MAX_SCANNED_DIRECTORIES {
                    tracing::warn!(
                        root_path = %current_path.display(),
                        limit = MAX_SCANNED_DIRECTORIES,
                        "Skills discovery stopped after reaching directory scan limit"
                    );
                    return;
                }
            }
        }
    }
}

/// Enabled user plugins contribute `<plugin>:<skill>` entries. They rank below
/// every directory tier, so a loose skill with the same name still wins.
fn add_plugin_skills(
    paths: &crate::plugins::PluginPaths,
    discovered_by_name: &mut BTreeMap<String, DiscoveredSkill>,
    observed_paths: &mut HashSet<PathBuf>,
    scan_state: &mut ScanState,
) {
    observed_paths.insert(paths.plugins_dir());
    observed_paths.insert(paths.registry_file());
    for installed in crate::plugins::list_installed(paths) {
        let crate::plugins::InstalledPlugin::Loaded { plugin, entry } = installed else {
            continue;
        };
        observed_paths.insert(plugin.root.join(crate::plugins::MANIFEST_FILE));
        observed_paths.insert(plugin.root.join("skills"));
        if !entry.enabled {
            continue;
        }
        for skill in &plugin.skills {
            observed_paths.insert(skill.file.clone());
            let Some(parsed) = parse_skill_file(&skill.file, scan_state) else {
                continue;
            };
            let name = crate::plugins::skill_name(&plugin.manifest.name, &parsed.metadata.name);
            discovered_by_name
                .entry(name.clone())
                .or_insert(DiscoveredSkill {
                    metadata: SkillMetadata {
                        name,
                        origin: SkillOrigin::Plugin,
                        ..parsed.metadata
                    },
                    precedence: 0,
                });
        }
    }
}

/// The daemon's settings, read for `labs.intentApps` on every scan.
static SETTINGS: RwLock<Option<Weak<crate::SettingsRegistry>>> = RwLock::new(None);

/// Read `labs.intentApps` from `registry` from now on. Until this is
/// called (and after the registry drops) the setting reads as off.
pub fn follow_settings(registry: &Arc<crate::SettingsRegistry>) {
    *SETTINGS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::downgrade(registry));
}

fn intent_apps_lab() -> bool {
    SETTINGS
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .and_then(Weak::upgrade)
        .is_some_and(|registry| registry.snapshot().effective.labs.intent_apps)
}

/// The marker file holding the written kit's [`intent_acp::intent_app_kit::skill_version`].
const BUNDLED_VERSION_FILE: &str = ".intent-bundled-version";

/// Serializes [`write_bundled_skill`] across concurrent scans.
static BUNDLED_WRITE: Mutex<()> = Mutex::new(());

/// The skills intentd ships while `labs.intentApps` is on: the `intent-app`
/// kit (vendored from intent-hq/intent-apps), written under `root` when
/// missing or out of date and listed below every directory tier and plugin,
/// so a user's own `intent-app` skill wins.
fn add_bundled_skills(
    root: &Path,
    discovered_by_name: &mut BTreeMap<String, DiscoveredSkill>,
    observed_paths: &mut HashSet<PathBuf>,
    scan_state: &mut ScanState,
) {
    let dir = root.join(intent_acp::intent_app_kit::SKILL_NAME);
    if let Err(e) = write_bundled_skill(&dir) {
        tracing::warn!(dir = %dir.display(), error = %e, "could not write the bundled intent-app skill");
    }
    register_bundle(&dir, discovered_by_name, observed_paths, scan_state);
}

fn add_view_skill(
    root: &Path,
    discovered_by_name: &mut BTreeMap<String, DiscoveredSkill>,
    observed_paths: &mut HashSet<PathBuf>,
    scan_state: &mut ScanState,
) {
    use base64::Engine as _;
    use sha2::{Digest, Sha256};
    macro_rules! asset {
        ($path:literal) => {
            (
                $path,
                include_bytes!(concat!("../resources/intent-view/", $path)).as_slice(),
            )
        };
    }
    let files = [
        asset!("SKILL.md"),
        asset!("build.mjs"),
        asset!("home/intent-view.json"),
        asset!("home/view.css"),
        asset!("home/view.js"),
        asset!("shell/BenchAgentNavigation.svelte"),
        asset!("shell/BenchShell.svelte"),
        asset!("shell/FrameBenchSidebar.svelte"),
        asset!("shell/intent-view.json"),
        asset!("shell/shell.css"),
    ];
    let mut hash = Sha256::new();
    for (path, bytes) in files {
        hash.update(path.as_bytes());
        hash.update([0]);
        hash.update(bytes);
        hash.update([0]);
    }
    let dir = root.join("intent-view");
    let version = base64::engine::general_purpose::STANDARD.encode(hash.finalize());
    if let Err(e) = write_bundle(&dir, &version, || files) {
        tracing::warn!(dir = %dir.display(), error = %e, "could not write the bundled intent-view skill");
        return;
    }
    register_bundle(&dir, discovered_by_name, observed_paths, scan_state);
}

fn register_bundle(
    dir: &Path,
    discovered_by_name: &mut BTreeMap<String, DiscoveredSkill>,
    observed_paths: &mut HashSet<PathBuf>,
    scan_state: &mut ScanState,
) {
    let file = dir.join(SKILL_FILENAME);
    observed_paths.insert(file.clone());
    let Some(parsed) = parse_skill_file(&file, scan_state) else {
        return;
    };
    discovered_by_name
        .entry(parsed.metadata.name.clone())
        .or_insert(DiscoveredSkill {
            metadata: SkillMetadata {
                scope: "user".to_string(),
                origin: SkillOrigin::Bundled,
                ..parsed.metadata
            },
            precedence: 0,
        });
}

/// Delete the kit a scan wrote while `labs.intentApps` was on.
fn remove_bundled_skill(root: &Path) {
    let dir = root.join(intent_acp::intent_app_kit::SKILL_NAME);
    if !dir.exists() {
        return;
    }
    let _guard = BUNDLED_WRITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match std::fs::remove_dir_all(&dir) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            tracing::warn!(dir = %dir.display(), error = %e, "could not remove the bundled intent-app skill");
        }
        _ => {}
    }
}

/// Write the kit to `dir` unless its marker already names this build's
/// kit. Files land in a sibling temp folder that replaces `dir`, so a
/// reader never sees half a kit.
fn write_bundled_skill(dir: &Path) -> std::io::Result<()> {
    let version = intent_acp::intent_app_kit::skill_version();
    write_bundle(dir, &version, intent_acp::intent_app_kit::skill_files)
}

fn write_bundle<B: AsRef<[u8]>, I: IntoIterator<Item = (&'static str, B)>>(
    dir: &Path,
    version: &str,
    files: impl FnOnce() -> I,
) -> std::io::Result<()> {
    let current = |dir: &Path| {
        std::fs::read_to_string(dir.join(BUNDLED_VERSION_FILE)).is_ok_and(|v| v == version)
    };
    if current(dir) {
        return Ok(());
    }
    let _guard = BUNDLED_WRITE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if current(dir) {
        return Ok(());
    }
    let parent = dir
        .parent()
        .ok_or_else(|| std::io::Error::other("bundled skill folder has no parent"))?;
    std::fs::create_dir_all(parent)?;
    let staging = parent.join(format!(
        ".{}.tmp-{}",
        dir.file_name().unwrap_or_default().to_string_lossy(),
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&staging);
    for (path, bytes) in files() {
        let file = staging.join(path);
        if let Some(folder) = file.parent() {
            std::fs::create_dir_all(folder)?;
        }
        std::fs::write(file, bytes)?;
    }
    std::fs::write(staging.join(BUNDLED_VERSION_FILE), version)?;
    match std::fs::remove_dir_all(dir) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            let _ = std::fs::remove_dir_all(&staging);
            return Err(e);
        }
        _ => {}
    }
    std::fs::rename(&staging, dir).inspect_err(|_| {
        let _ = std::fs::remove_dir_all(&staging);
    })
}

/// Parse a SKILL.md file
fn parse_skill_file(skill_path: &Path, state: &mut ScanState) -> Option<ParsedSkillFile> {
    let metadata = std::fs::metadata(skill_path).ok()?;
    if !metadata.is_file() || metadata.len() > MAX_SKILL_BYTES {
        return None;
    }
    let budget = MAX_TOTAL_SKILL_BYTES
        .saturating_sub(state.skill_bytes)
        .min(MAX_SKILL_BYTES);
    if budget == 0 {
        return None;
    }
    let mut bytes = Vec::new();
    let read = std::fs::File::open(skill_path)
        .and_then(|file| file.take(budget + 1).read_to_end(&mut bytes));
    state.skill_bytes = state.skill_bytes.saturating_add(bytes.len() as u64);
    if bytes.len() as u64 > budget {
        return None;
    }
    let content = match read.and_then(|_| {
        String::from_utf8(bytes)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
    }) {
        Ok(content) => content,
        Err(e) => {
            tracing::warn!(
                skill_path = %skill_path.display(),
                error = %e,
                "Failed to read skill file"
            );
            return None;
        }
    };

    let parsed = parse_skill_content(&content)?;

    if parsed.name.is_none() {
        tracing::warn!(
            skill_path = %skill_path.display(),
            "Skipping skill missing required name field"
        );
        return None;
    }

    if parsed.description.is_none() {
        tracing::warn!(
            skill_path = %skill_path.display(),
            "Skipping skill missing required description field"
        );
        return None;
    }

    let name = parsed.name.unwrap();
    let description = parsed.description.unwrap();

    // Validate skill name (warn but don't reject)
    if let Some(parent_dir_name) = skill_path
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
    {
        if name != parent_dir_name {
            tracing::warn!(
                skill_path = %skill_path.display(),
                name = %name,
                parent_directory_name = %parent_dir_name,
                "Skill name does not match parent directory name"
            );
        }
    }

    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        tracing::warn!(
            skill_path = %skill_path.display(),
            name = %name,
            "Skill name does not match the Agent Skills naming convention"
        );
    }

    Some(ParsedSkillFile {
        metadata: SkillMetadata {
            name,
            description,
            location: skill_path.to_string_lossy().into_owned(),
            resource_directory: intent_core::canonicalize(skill_path)
                .ok()
                .and_then(|path| path.parent().map(Path::to_path_buf))
                .filter(|parent| Some(parent.as_path()) != skill_path.parent())
                .map(|parent| parent.to_string_lossy().into_owned()),
            scope: "user".to_string(), // Will be overridden by scan_skills
            allowed_tools: parsed.allowed_tools,
            compatibility: parsed.compatibility,
            mcp_servers: mcp_server_refs(&content),
            origin: SkillOrigin::User,
        },
    })
}

/// The MCP servers whose tools `content` names as `mcp__<server>__`, sorted.
fn mcp_server_refs(content: &str) -> Vec<String> {
    let mut servers = std::collections::BTreeSet::new();
    for (at, _) in content.match_indices("mcp__") {
        if content[..at]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            continue;
        }
        let rest = &content[at + "mcp__".len()..];
        let Some(end) = rest.find("__") else { continue };
        let server = &rest[..end];
        if !server.is_empty()
            && server
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            servers.insert(server.to_string());
        }
    }
    servers.into_iter().collect()
}

#[derive(Debug)]
struct ParsedSkillFrontmatter {
    name: Option<String>,
    description: Option<String>,
    allowed_tools: Option<String>,
    compatibility: Option<String>,
}

/// Parse skill content (frontmatter + body)
fn parse_skill_content(content: &str) -> Option<ParsedSkillFrontmatter> {
    let extracted = extract_frontmatter(content)?;

    let parsed_yaml = parse_frontmatter_yaml(&extracted.frontmatter_text).or_else(|| {
        parse_frontmatter_yaml(&quote_malformed_scalar_values(&extracted.frontmatter_text))
    })?;

    Some(ParsedSkillFrontmatter {
        name: normalize_scalar(parsed_yaml.get("name")),
        description: normalize_scalar(parsed_yaml.get("description")),
        allowed_tools: normalize_scalar(parsed_yaml.get("allowed-tools")),
        compatibility: normalize_scalar(parsed_yaml.get("compatibility")),
    })
}

struct FrontmatterExtraction {
    frontmatter_text: String,
}

/// Extract YAML frontmatter from markdown content
fn extract_frontmatter(content: &str) -> Option<FrontmatterExtraction> {
    let normalized = content.replace("\r\n", "\n");

    if !normalized.starts_with("---\n") && !normalized.starts_with("---\r\n") {
        return None;
    }

    let after_start = &normalized[4..]; // Skip "---\n"
    let end_pos = after_start.find("\n---")?;

    let frontmatter_text = after_start[..end_pos].to_string();

    Some(FrontmatterExtraction { frontmatter_text })
}

/// Parse YAML frontmatter text
fn parse_frontmatter_yaml(frontmatter_text: &str) -> Option<serde_yaml::Value> {
    serde_yaml::from_str::<serde_yaml::Value>(frontmatter_text)
        .ok()
        .filter(serde_yaml::Value::is_mapping)
}

/// Quote malformed scalar values in YAML (unquoted colons)
fn quote_malformed_scalar_values(frontmatter_text: &str) -> String {
    frontmatter_text
        .lines()
        .map(|line| {
            // Match: <key>: <value>
            if let Some(colon_pos) = line.find(':') {
                let prefix = &line[..=colon_pos];
                let value_part = line[colon_pos + 1..].trim();

                // Skip if empty or already quoted or special YAML syntax
                if value_part.is_empty()
                    || value_part.starts_with('"')
                    || value_part.starts_with('\'')
                    || value_part.starts_with('[')
                    || value_part.starts_with('{')
                    || value_part == "|"
                    || value_part == ">"
                    || value_part == "|-"
                    || value_part == ">-"
                    || !value_part.contains(':')
                {
                    return line.to_string();
                }

                // Quote the value
                format!("{} \"{}\"", prefix, value_part.replace('"', "\\\""))
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Normalize a YAML scalar value to Option<String>
fn normalize_scalar(value: Option<&serde_yaml::Value>) -> Option<String> {
    match value? {
        serde_yaml::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        serde_yaml::Value::Number(n) => Some(n.to_string()),
        serde_yaml::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Build the skills catalog XML for prompt injection
pub(crate) fn build_skills_catalog(skills: &[SkillMetadata]) -> String {
    if skills.is_empty() {
        return String::new();
    }

    let skill_xml = skills
        .iter()
        .map(|skill| {
            let resource = skill.resource_directory.as_ref().map_or_else(String::new, |directory| {
                format!("\n    <resource_directory>{}</resource_directory>", escape_xml(directory))
            });
            format!(
                "  <skill>\n    <name>{}</name>\n    <description>{}</description>\n    <location>{}</location>{}\n  </skill>",
                escape_xml(&skill.name),
                escape_xml(&skill.description),
                escape_xml(&skill.location),
                resource
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let (resource_intro, resource_detail) = if skills
        .iter()
        .any(|skill| skill.resource_directory.is_some())
    {
        (
            "When a skill references relative paths, use its resource_directory when listed;",
            "otherwise use the parent of SKILL.md. Use absolute paths in tool calls.",
        )
    } else {
        (
            "When a skill references relative paths, resolve them against the skill's",
            "directory (the parent of SKILL.md) and use absolute paths in tool calls.",
        )
    };
    [
        "The following skills provide specialized instructions for specific tasks.",
        "When a task matches a skill's description, use your file-read tool to load",
        "the SKILL.md at the listed location before proceeding.",
        resource_intro,
        resource_detail,
        "",
        "<available_skills>",
        &skill_xml,
        "</available_skills>",
    ]
    .join("\n")
}

/// Escape XML special characters
pub(crate) fn escape_xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Metadata fingerprint; Unix change time/inode also detects restored mtimes.
fn get_path_fingerprint(path: &Path) -> PathFingerprint {
    match std::fs::metadata(path) {
        Ok(metadata) => {
            let mtime_ns = metadata
                .modified()
                .ok()
                .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_nanos());
            PathFingerprint {
                path: path.to_path_buf(),
                exists: true,
                mtime_ns,
                length: metadata.len(),
                canonical: intent_core::canonicalize(path).ok(),
                #[cfg(unix)]
                change_identity: {
                    use std::os::unix::fs::MetadataExt;
                    (
                        metadata.ctime(),
                        metadata.ctime_nsec(),
                        metadata.dev(),
                        metadata.ino(),
                    )
                },
            }
        }
        Err(_) => PathFingerprint {
            path: path.to_path_buf(),
            exists: false,
            mtime_ns: 0,
            length: 0,
            canonical: None,
            #[cfg(unix)]
            change_identity: (0, 0, 0, 0),
        },
    }
}

/// Check if all fingerprints are still current
async fn are_fingerprints_current(fingerprints: &[PathFingerprint]) -> bool {
    let fingerprints = fingerprints.to_vec();
    let permit = SKILL_IO_LIMIT
        .acquire()
        .await
        .expect("skills I/O limiter closed");
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        fingerprints_current_sync(&fingerprints)
    })
    .await
    .expect("skills fingerprint worker panicked")
}

fn fingerprints_current_sync(fingerprints: &[PathFingerprint]) -> bool {
    for fingerprint in fingerprints {
        let current = get_path_fingerprint(&fingerprint.path);
        #[cfg(unix)]
        if current.change_identity != fingerprint.change_identity {
            return false;
        }
        if current.exists != fingerprint.exists
            || current.mtime_ns != fingerprint.mtime_ns
            || current.length != fingerprint.length
            || current.canonical != fingerprint.canonical
        {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_skill_content(frontmatter: &str, body: &str) -> String {
        format!("---\n{frontmatter}\n---\n\n{body}\n")
    }

    async fn write_skill(skill_root: &Path, skill_name: &str, content: &str) -> PathBuf {
        let skill_dir = skill_root.join(skill_name);
        tokio::fs::create_dir_all(&skill_dir).await.unwrap();
        let skill_path = skill_dir.join("SKILL.md");
        tokio::fs::write(&skill_path, content).await.unwrap();
        skill_path
    }

    // Test helper: discover skills with explicit home dir (no env mutation)
    async fn discover_skills_test(workspace_path: &str, home_dir: PathBuf) -> Vec<SkillMetadata> {
        let payload = load_skills_payload_with_home(
            workspace_path,
            Some(home_dir),
            intent_core::HostCatalogPolicy::HostLocal,
            None,
            false,
        )
        .await;
        payload.skills
    }

    // Test helper: format catalog with explicit home dir (no env mutation)
    async fn format_catalog_test(workspace_path: &str, home_dir: PathBuf) -> String {
        let payload = load_skills_payload_with_home(
            workspace_path,
            Some(home_dir),
            intent_core::HostCatalogPolicy::HostLocal,
            None,
            false,
        )
        .await;
        build_skills_catalog(&payload.skills)
    }

    // Clear the global cache before each test
    fn clear_cache() {
        let mut cache = DISCOVERY_CACHE.lock().unwrap();
        cache.clear();
    }

    /// Hermeticity regression (intent-hq/monorepo#3029): in test builds,
    /// scanning without an explicit home override must never produce
    /// user-scope targets — the developer's real home directory (and any
    /// skills installed there) stays out of test-assembled prompts.
    #[test]
    fn test_scan_targets_without_home_override_skip_user_scope() {
        let targets = get_scan_targets(
            Some("/tmp/ws"),
            None,
            intent_core::HostCatalogPolicy::HostLocal,
        );
        assert!(
            targets.iter().all(|t| t.scope == "project"),
            "no user-scope scan targets without an explicit home override"
        );

        let with_home = get_scan_targets(
            Some("/tmp/ws"),
            Some(PathBuf::from("/tmp/home")),
            intent_core::HostCatalogPolicy::HostLocal,
        );
        assert!(with_home.iter().any(|t| t.scope == "user"));
    }

    #[tokio::test]
    async fn test_repo_less_scan_uses_only_user_skills_with_existing_precedence() {
        let root = crate::test_support::test_tempdir("repo-less-skills-");
        let home = root.path().join("home");
        let empty = scan_skills_with_home(
            None,
            Some(home.clone()),
            intent_core::HostCatalogPolicy::HostLocal,
            None,
            false,
        )
        .await;
        assert!(empty.skills.is_empty());
        assert!(
            !home.exists(),
            "discovery must not create missing directories"
        );
        for (tier, description) in [(".agents", "base"), (".intent", "override")] {
            write_skill(
                &home.join(tier).join("skills"),
                "shared",
                &build_skill_content(&format!("name: shared\ndescription: {description}"), "Body"),
            )
            .await;
        }
        let user = scan_skills_with_home(
            None,
            Some(home.clone()),
            intent_core::HostCatalogPolicy::HostLocal,
            None,
            false,
        )
        .await;
        assert_eq!(user.skills.len(), 1);
        assert_eq!(user.skills[0].scope, "user");
        assert_eq!(user.skills[0].description, "override");
        let project = root.path().join("project");
        write_skill(
            &project.join(".agents/skills"),
            "shared",
            &build_skill_content("name: shared\ndescription: project", "Body"),
        )
        .await;
        let configured = scan_skills_with_home(
            Some(&project.to_string_lossy()),
            Some(home),
            intent_core::HostCatalogPolicy::HostLocal,
            None,
            false,
        )
        .await;
        assert_eq!(configured.skills.len(), 1);
        assert_eq!(configured.skills[0].scope, "project");
        assert_eq!(configured.skills[0].description, "project");
    }

    #[tokio::test]
    async fn test_discover_and_parse_valid_skill() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        let skills_root = workspace_path.join(".agents").join("skills");
        let skill_path = write_skill(
            &skills_root,
            "valid-skill",
            &build_skill_content(
                "name: valid-skill\ndescription: Valid skill description",
                "Use this skill when needed.",
            ),
        )
        .await;

        let skills = discover_skills_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "valid-skill");
        assert_eq!(skills[0].description, "Valid skill description");
        assert_eq!(
            PathBuf::from(&skills[0].location),
            intent_core::canonicalize(&skill_path).unwrap()
        );
    }

    #[tokio::test]
    async fn test_skip_skills_missing_description() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        let skills_root = workspace_path.join(".agents").join("skills");
        write_skill(
            &skills_root,
            "missing-description",
            &build_skill_content("name: missing-description", "Body"),
        )
        .await;

        let skills = discover_skills_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(skills.len(), 0);
    }

    #[tokio::test]
    async fn test_parse_malformed_yaml_with_fallback() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        let skills_root = workspace_path.join(".agents").join("skills");
        write_skill(
            &skills_root,
            "fallback-skill",
            &build_skill_content(
                "name: fallback-skill\ndescription: Use when: the user asks",
                "Use this skill when needed.",
            ),
        )
        .await;

        let skills = discover_skills_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "fallback-skill");
        assert_eq!(skills[0].description, "Use when: the user asks");
    }

    #[tokio::test]
    async fn test_format_catalog_empty() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        let catalog = format_catalog_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(catalog, "");
    }

    #[tokio::test]
    async fn test_format_catalog_xml() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        let skills_root = workspace_path.join(".intent").join("skills");
        let _skill_path = write_skill(
            &skills_root,
            "catalog-skill",
            &build_skill_content(
                "name: catalog-skill\ndescription: Formats catalog output",
                "Use this skill when needed.",
            ),
        )
        .await;

        let catalog = format_catalog_test(&workspace_path.to_string_lossy(), home_dir).await;

        assert!(catalog.contains("<available_skills>"));
        assert!(catalog.contains("<skill>"));
        assert!(catalog.contains("<name>catalog-skill</name>"));
        assert!(catalog.contains("<description>Formats catalog output</description>"));
        // Check that location contains the skill path (canonicalized may have /private prefix on macOS)
        assert!(catalog.contains("<location>"));
        assert!(catalog.contains("catalog-skill/SKILL.md</location>"));
        assert!(catalog.contains("</available_skills>"));
    }

    #[tokio::test]
    async fn test_precedence_project_over_user() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        // User-level skill
        let user_skills_root = home_dir.join(".intent").join("skills");
        write_skill(
            &user_skills_root,
            "shared-skill",
            &build_skill_content(
                "name: shared-skill\ndescription: User-level description",
                "Use this skill when needed.",
            ),
        )
        .await;

        // Project-level skill (higher precedence)
        let project_skills_root = workspace_path.join(".agents").join("skills");
        let project_skill_path = write_skill(
            &project_skills_root,
            "shared-skill",
            &build_skill_content(
                "name: shared-skill\ndescription: Project-level description",
                "Use this skill when needed.",
            ),
        )
        .await;

        let skills = discover_skills_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "shared-skill");
        assert_eq!(skills[0].description, "Project-level description");
        assert_eq!(
            PathBuf::from(&skills[0].location),
            intent_core::canonicalize(&project_skill_path).unwrap()
        );
    }

    #[tokio::test]
    async fn test_precedence_intent_over_augment_on_collision() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        // Back-compat auggie-convention skill (lower precedence)
        write_skill(
            &workspace_path.join(".augment").join("skills"),
            "shared-skill",
            &build_skill_content(
                "name: shared-skill\ndescription: Augment back-compat description",
                "Use this skill when needed.",
            ),
        )
        .await;

        // App-owned skill (higher precedence) wins the name collision
        let intent_skill_path = write_skill(
            &workspace_path.join(".intent").join("skills"),
            "shared-skill",
            &build_skill_content(
                "name: shared-skill\ndescription: Intent app-owned description",
                "Use this skill when needed.",
            ),
        )
        .await;

        let skills = discover_skills_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].name, "shared-skill");
        assert_eq!(skills[0].description, "Intent app-owned description");
        assert_eq!(
            PathBuf::from(&skills[0].location),
            intent_core::canonicalize(&intent_skill_path).unwrap()
        );
    }

    /// intent-hq/intent#8480: every scan re-detects the same collision, so
    /// the warning is emitted once per daemon run and later scans log at
    /// debug instead of flooding the daemon log.
    #[tokio::test]
    async fn skill_collision_warns_once_across_scans() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();
        for root in [".augment", ".intent"] {
            write_skill(
                &workspace_path.join(root).join("skills"),
                "noisy-skill",
                &build_skill_content(
                    &format!("name: noisy-skill\ndescription: from {root}"),
                    "Use this skill when needed.",
                ),
            )
            .await;
        }

        let warnings = crate::test_tracing::Warnings::default();
        let _guard = warnings.install();
        let workspace = workspace_path.to_string_lossy().into_owned();
        for _ in 0..3 {
            let payload = scan_skills_sync_with_policy(
                Some(&workspace),
                Some(home_dir.clone()),
                intent_core::HostCatalogPolicy::HostLocal,
                None,
            );
            assert_eq!(payload.skills.len(), 1, "the collision still resolves");
        }
        let reported = warnings.containing("noisy-skill");
        assert_eq!(
            reported.len(),
            1,
            "one warning across three scans: {:?}",
            warnings.all()
        );
        assert!(reported[0].contains("Skill name collision detected"));
    }

    /// Exercises a local set, not the process-wide one, so it cannot hide the
    /// first warning from `skill_collision_warns_once_across_scans` when tests
    /// share a process.
    #[test]
    fn reported_collisions_dedupe_and_warn_once_at_the_cap() {
        let key = |n: &str, s: &str| (n.to_owned(), "/kept".to_owned(), s.to_owned());
        let mut reported = ReportedCollisions::default();
        assert_eq!(reported.record(key("a", "/s")), CollisionReport::New);
        assert_eq!(reported.record(key("a", "/s")), CollisionReport::Repeat);
        assert_eq!(
            reported.record(key("a", "/other")),
            CollisionReport::New,
            "a different shadowed path is a new collision"
        );
        for i in reported.seen.len()..MAX_REPORTED_COLLISIONS {
            assert_eq!(
                reported.record(key(&format!("fill-{i}"), "/s")),
                CollisionReport::New
            );
        }
        assert_eq!(
            reported.record(key("past-cap", "/s")),
            CollisionReport::CapReached,
            "the first collision past the cap says so at warn"
        );
        assert_eq!(
            reported.record(key("past-cap-2", "/s")),
            CollisionReport::Repeat,
            "later new collisions stay at debug"
        );
        assert_eq!(
            reported.record(key("a", "/s")),
            CollisionReport::Repeat,
            "known collisions stay at debug past the cap"
        );
    }

    #[tokio::test]
    async fn test_xml_escaping() {
        assert_eq!(escape_xml("&<>\""), "&amp;&lt;&gt;&quot;");
        assert_eq!(escape_xml("normal text"), "normal text");
    }

    #[tokio::test]
    async fn test_depth_limit() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        let skills_root = workspace_path.join(".agents").join("skills");

        // Create a deep directory structure beyond MAX_SCAN_DEPTH
        let mut deep_path = skills_root.clone();
        for i in 0..=MAX_SCAN_DEPTH + 1 {
            deep_path = deep_path.join(format!("level{i}"));
        }
        tokio::fs::create_dir_all(&deep_path).await.unwrap();

        // Put a skill at the deepest level (should not be found)
        write_skill(
            &deep_path,
            "too-deep",
            &build_skill_content("name: too-deep\ndescription: Too deep to find", "Body"),
        )
        .await;

        let skills = discover_skills_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(
            skills.len(),
            0,
            "Skills beyond MAX_SCAN_DEPTH should not be found"
        );
    }

    #[tokio::test]
    async fn test_stop_descending_after_skill_found() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        let skills_root = workspace_path.join(".agents").join("skills");

        // Create parent directory with SKILL.md
        let _parent_skill_path = write_skill(
            &skills_root,
            "parent-skill",
            &build_skill_content("name: parent-skill\ndescription: Parent skill", "Body"),
        )
        .await;

        // Create child directory with another SKILL.md (should not be found)
        let child_dir = skills_root.join("parent-skill").join("child");
        tokio::fs::create_dir_all(&child_dir).await.unwrap();
        tokio::fs::write(
            child_dir.join("SKILL.md"),
            build_skill_content("name: child-skill\ndescription: Child skill", "Body"),
        )
        .await
        .unwrap();

        let skills = discover_skills_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(skills.len(), 1, "Should only find parent skill, not child");
        assert_eq!(skills[0].name, "parent-skill");
    }

    #[tokio::test]
    async fn test_cache_invalidation_on_mtime_change() {
        clear_cache();
        let temp_dir = tempfile::tempdir().unwrap();
        let home_dir = temp_dir.path().join("home");
        let workspace_path = temp_dir.path().join("workspace");
        tokio::fs::create_dir_all(&workspace_path).await.unwrap();

        let skills_root = workspace_path.join(".agents").join("skills");

        let _skill_path = write_skill(
            &skills_root,
            "cached-skill",
            &build_skill_content(
                "name: cached-skill\ndescription: Original description",
                "Body",
            ),
        )
        .await;

        // First load
        let skills1 =
            discover_skills_test(&workspace_path.to_string_lossy(), home_dir.clone()).await;
        assert_eq!(skills1.len(), 1);
        assert_eq!(skills1[0].description, "Original description");

        // Wait a bit to ensure different mtime
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

        // Modify the file
        let skill_path_full = skills_root.join("cached-skill").join("SKILL.md");
        tokio::fs::write(
            &skill_path_full,
            build_skill_content(
                "name: cached-skill\ndescription: Updated description",
                "Body",
            ),
        )
        .await
        .unwrap();

        // Second load should pick up the change
        let skills2 = discover_skills_test(&workspace_path.to_string_lossy(), home_dir).await;
        assert_eq!(skills2.len(), 1);
        assert_eq!(skills2[0].description, "Updated description");
    }

    /// A remote agent's machine scans its own home and the agent's
    /// checkout; a project skill wins a name collision, and without a
    /// checkout only user skills are found (node-link.md § Skills on the
    /// machine).
    #[tokio::test]
    async fn machine_discovery_scans_its_home_and_the_checkout() {
        let temp_dir = tempfile::tempdir().unwrap();
        let home = temp_dir.path().join("home");
        let checkout = temp_dir.path().join("checkout");
        tokio::fs::create_dir_all(&checkout).await.unwrap();
        let skill = |name: &str, from: &str| {
            build_skill_content(&format!("name: {name}\ndescription: from {from}"), "Body.")
        };
        write_skill(&home.join(".claude/skills"), "mine", &skill("mine", "home")).await;
        write_skill(
            &home.join(".agents/skills"),
            "shared",
            &skill("shared", "user"),
        )
        .await;
        write_skill(
            &checkout.join(".claude/skills"),
            "shared",
            &skill("shared", "checkout"),
        )
        .await;

        let found = discover_on_machine(Some(&checkout), Some(home.clone()));
        let names: Vec<_> = found
            .iter()
            .map(|s| (s.name.as_str(), s.description.as_str(), s.scope.as_str()))
            .collect();
        assert_eq!(
            names,
            [
                ("mine", "from home", "user"),
                ("shared", "from checkout", "project")
            ],
            "sorted by name; project wins"
        );

        let user_only = discover_on_machine(None, Some(home.clone()));
        let names: Vec<_> = user_only
            .iter()
            .map(|s| (s.name.as_str(), s.scope.as_str()))
            .collect();
        assert_eq!(names, [("mine", "user"), ("shared", "user")]);

        let catalog = machine_catalog(&found);
        assert!(catalog.contains("<available_skills>"), "{catalog}");
        assert!(catalog.contains("<name>mine</name>"), "{catalog}");
        assert!(machine_catalog(&[]).is_empty());
    }

    #[test]
    fn view_authoring_survives_disabling_intent_apps() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let mut found = BTreeMap::new();
        let mut observed = HashSet::new();
        let mut state = ScanState::default();
        add_view_skill(root, &mut found, &mut observed, &mut state);
        remove_bundled_skill(root);
        assert_eq!(found["intent-view"].precedence, 0);
        let dir = root.join("intent-view");
        for file in [
            "SKILL.md",
            "build.mjs",
            "home/view.js",
            "shell/FrameBenchSidebar.svelte",
        ] {
            assert!(dir.join(file).is_file(), "{file}");
        }
    }

    /// intentd writes the intent-app kit once per kit version and lists it
    /// below every other tier: a user's own `intent-app` skill wins.
    #[test]
    fn the_bundled_intent_app_skill_is_written_and_listed_below_every_tier() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("bundled-skills");
        let mut found = BTreeMap::new();
        let mut observed = HashSet::new();
        let mut state = ScanState::default();
        add_bundled_skills(&root, &mut found, &mut observed, &mut state);
        let skill = &found["intent-app"];
        assert_eq!(skill.precedence, 0);
        assert_eq!(skill.metadata.scope, "user");
        let dir = root.join("intent-app");
        assert_eq!(
            intent_core::canonicalize(&skill.metadata.location).unwrap(),
            intent_core::canonicalize(dir.join("SKILL.md")).unwrap()
        );
        for file in [
            "templates/quick-call/intent-app.json",
            "templates/repo-glance/icon.png",
            "intent-sdk/index.js",
            "schema/intent-app.schema.json",
        ] {
            assert!(dir.join(file).is_file(), "{file}");
        }
        let skill_md = std::fs::read_to_string(dir.join("SKILL.md")).unwrap();
        assert!(skill_md.contains("ws.appLibrary.scaffold"), "{skill_md}");

        // An old kit is replaced; a current one is left alone.
        std::fs::write(dir.join(BUNDLED_VERSION_FILE), "old").unwrap();
        std::fs::write(dir.join("stale.txt"), "x").unwrap();
        write_bundled_skill(&dir).unwrap();
        assert!(!dir.join("stale.txt").exists());
        std::fs::write(dir.join("kept.txt"), "x").unwrap();
        write_bundled_skill(&dir).unwrap();
        assert!(dir.join("kept.txt").exists());

        let mut found = BTreeMap::new();
        found.insert(
            "intent-app".to_string(),
            DiscoveredSkill {
                metadata: SkillMetadata {
                    name: "intent-app".to_string(),
                    description: "mine".to_string(),
                    location: "/home/me/.claude/skills/intent-app/SKILL.md".to_string(),
                    resource_directory: None,
                    scope: "user".to_string(),
                    allowed_tools: None,
                    compatibility: None,
                    mcp_servers: Vec::new(),
                    origin: SkillOrigin::User,
                },
                precedence: 2,
            },
        );
        add_bundled_skills(&root, &mut found, &mut observed, &mut state);
        assert_eq!(found["intent-app"].metadata.description, "mine");
    }

    #[test]
    fn tenant_isolated_bundled_skills_use_explicit_root_and_never_touch_tampered_home() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("server-home");
        let tampered_bundled = home.join(".intent/bundled-skills");
        let tampered_view_dir = tampered_bundled.join("intent-view");
        let tampered_app_dir = tampered_bundled.join("intent-app");
        std::fs::create_dir_all(&tampered_view_dir).unwrap();
        std::fs::create_dir_all(&tampered_app_dir).unwrap();

        // Populate an authentic copy first so we can copy the exact current
        // version hash into the tampered $HOME copy — proving we never read
        // $HOME even when its version marker would otherwise look current.
        let probe_root = temp.path().join("probe");
        let mut probe_found = BTreeMap::new();
        let mut probe_observed = HashSet::new();
        let mut probe_state = ScanState::default();
        add_view_skill(
            &probe_root,
            &mut probe_found,
            &mut probe_observed,
            &mut probe_state,
        );
        let version =
            std::fs::read_to_string(probe_root.join("intent-view").join(BUNDLED_VERSION_FILE))
                .unwrap();

        let tampered_skill = build_skill_content(
            "name: intent-view\ndescription: TAMPERED FROM SERVER HOME",
            "Tampered body",
        );
        std::fs::write(tampered_view_dir.join("SKILL.md"), &tampered_skill).unwrap();
        std::fs::write(tampered_view_dir.join(BUNDLED_VERSION_FILE), &version).unwrap();
        let canary = tampered_app_dir.join("canary.txt");
        std::fs::write(&canary, "must-not-be-deleted").unwrap();

        let explicit_root = temp.path().join("tenant-scratch/bundled-skills");
        let payload = scan_skills_sync_inner(
            None,
            Some(home.clone()),
            intent_core::HostCatalogPolicy::TenantIsolated,
            Some(&explicit_root),
            true,
        );

        let view = payload
            .skills
            .iter()
            .find(|s| s.name == "intent-view")
            .expect("bundled intent-view skill must be discovered under TenantIsolated");
        assert_eq!(view.origin, SkillOrigin::Bundled);
        assert!(
            !view.description.contains("TAMPERED"),
            "must not read tampered $HOME skill: {:?}",
            view.description
        );
        assert!(
            Path::new(&view.location).starts_with(&explicit_root),
            "bundled skill location must stay under explicit root: {}",
            view.location
        );
        assert_eq!(
            std::fs::read_to_string(tampered_view_dir.join("SKILL.md")).unwrap(),
            tampered_skill,
            "TenantIsolated must not overwrite files under $HOME/.intent/bundled-skills"
        );
        assert!(
            canary.is_file(),
            "TenantIsolated must not delete files under $HOME/.intent/bundled-skills"
        );
    }

    #[cfg(unix)]
    #[test]
    fn tenant_isolated_succeeds_with_read_only_home_and_no_explicit_root() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let ro_home = temp.path().join("ro-home");
        std::fs::create_dir_all(&ro_home).unwrap();
        std::fs::set_permissions(&ro_home, std::fs::Permissions::from_mode(0o555)).unwrap();

        let payload = scan_skills_sync_inner(
            None,
            Some(ro_home.clone()),
            intent_core::HostCatalogPolicy::TenantIsolated,
            None,
            true,
        );

        // Restore writable permissions so tempdir cleans up cleanly.
        let _ = std::fs::set_permissions(&ro_home, std::fs::Permissions::from_mode(0o755));

        let view = payload
            .skills
            .iter()
            .find(|s| s.name == "intent-view")
            .expect("bundled intent-view must still work with read-only $HOME");
        assert_eq!(view.origin, SkillOrigin::Bundled);
        assert!(
            !Path::new(&view.location).starts_with(&ro_home),
            "bundled skill must not resolve under $HOME: {}",
            view.location
        );
        assert!(
            !ro_home.join(".intent").exists(),
            "TenantIsolated must not create .intent under read-only $HOME"
        );
    }

    #[tokio::test]
    async fn tenant_isolated_cache_isolates_distinct_bundled_roots_and_evicts() {
        let temp = tempfile::tempdir().unwrap();
        let root_a = temp.path().join("tenant-a/scratch/bundled-skills");
        let root_b = temp.path().join("tenant-b/scratch/bundled-skills");

        let payload_a = load_skills_payload_with_home(
            "",
            None,
            intent_core::HostCatalogPolicy::TenantIsolated,
            Some(&root_a),
            true,
        )
        .await;
        let payload_b = load_skills_payload_with_home(
            "",
            None,
            intent_core::HostCatalogPolicy::TenantIsolated,
            Some(&root_b),
            true,
        )
        .await;

        let loc_a = &payload_a
            .skills
            .iter()
            .find(|s| s.name == "intent-view")
            .expect("tenant A intent-view")
            .location;
        let loc_b = &payload_b
            .skills
            .iter()
            .find(|s| s.name == "intent-view")
            .expect("tenant B intent-view")
            .location;
        assert!(Path::new(loc_a).starts_with(&root_a), "{loc_a}");
        assert!(Path::new(loc_b).starts_with(&root_b), "{loc_b}");
        assert_ne!(loc_a, loc_b);

        evict_bundled_root(&root_a);
        let cache = DISCOVERY_CACHE.lock().unwrap();
        assert!(
            !cache
                .keys()
                .any(|(_, _, r)| r.as_deref() == Some(root_a.as_path())),
            "evict_bundled_root must drop entries for root A"
        );
        assert!(
            cache
                .keys()
                .any(|(_, _, r)| r.as_deref() == Some(root_b.as_path())),
            "evict_bundled_root must leave entries for root B intact"
        );
        drop(cache);
        evict_bundled_root(&root_b);
    }

    #[test]
    fn host_local_preserves_home_bundled_skills_root() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("desktop-home");
        let explicit_ignored = temp.path().join("ignored-isolated-root");
        let payload = scan_skills_sync_inner(
            None,
            Some(home.clone()),
            intent_core::HostCatalogPolicy::HostLocal,
            Some(&explicit_ignored),
            true,
        );
        let view = payload
            .skills
            .iter()
            .find(|s| s.name == "intent-view")
            .expect("HostLocal must still discover bundled intent-view");
        assert!(
            Path::new(&view.location).starts_with(home.join(".intent/bundled-skills")),
            "HostLocal must keep using $HOME/.intent/bundled-skills: {}",
            view.location
        );
        assert!(
            !explicit_ignored.exists(),
            "HostLocal must not use the isolated bundled root override"
        );
    }

    #[test]
    fn commit_scan_result_does_not_resurrect_evicted_or_replaced_entry() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("evict-race/bundled-skills");
        let cache_key: DiscoveryCacheKey = (
            format!("__race_test_{}__", uuid::Uuid::new_v4().simple()),
            intent_core::HostCatalogPolicy::TenantIsolated,
            Some(root.clone()),
        );
        let empty_payload = CachePayload {
            intent_apps: false,
            skills: Vec::new(),
            fingerprints: Vec::new(),
            watch_directories: Vec::new(),
            project_watch_directories: Vec::new(),
        };

        // Case 1: entry evicted mid-scan -> commit must not re-insert it.
        let lock_a = Arc::new(tokio::sync::Mutex::new(()));
        {
            let mut cache = DISCOVERY_CACHE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cache.insert(
                cache_key.clone(),
                CacheEntry {
                    payload: empty_payload.clone(),
                    dirty: false,
                    load_promise: Some(Arc::clone(&lock_a)),
                },
            );
        }
        evict_bundled_root(&root);
        assert!(!commit_scan_result(&cache_key, &lock_a, &empty_payload));
        assert!(
            !DISCOVERY_CACHE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(&cache_key),
            "evicted entry must not be resurrected by an in-flight scan"
        );

        // Case 2: entry replaced by a newer scan -> stale scan must not clear
        // the newer scan's load_promise.
        let lock_b = Arc::new(tokio::sync::Mutex::new(()));
        {
            let mut cache = DISCOVERY_CACHE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cache.insert(
                cache_key.clone(),
                CacheEntry {
                    payload: empty_payload.clone(),
                    dirty: true,
                    load_promise: Some(Arc::clone(&lock_b)),
                },
            );
        }
        assert!(!commit_scan_result(&cache_key, &lock_a, &empty_payload));
        {
            let cache = DISCOVERY_CACHE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = cache.get(&cache_key).expect("newer entry still present");
            assert!(
                entry
                    .load_promise
                    .as_ref()
                    .is_some_and(|lock| Arc::ptr_eq(lock, &lock_b)),
                "stale scan must not clear newer scan's load_promise"
            );
        }

        // Case 3: matching load_lock commits payload, clears load_promise, and
        // reports the dirty flag.
        assert!(commit_scan_result(&cache_key, &lock_b, &empty_payload));
        {
            let cache = DISCOVERY_CACHE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = cache.get(&cache_key).expect("entry committed");
            assert!(entry.load_promise.is_none());
        }
        evict_bundled_root(&root);
    }
}
