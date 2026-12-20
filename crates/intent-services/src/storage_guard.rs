//! Storage monitoring, native Rust `gdu`-strategy parallel disk scanner,
//! consumption-rate prediction, and prioritized proactive cleanup (§5.61).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::Metadata;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use intent_core::events::{STORAGE_CLEANUP_COMPLETED, STORAGE_UPDATED};
use intent_core::storage::{
    StorageCategoryTotal, StorageCleanupFailure, StorageCleanupItemResult, StorageCleanupLogEntry,
    StorageDeleteResponse, StorageDiskSample, StorageInventorySnapshot, StorageRateSummary,
    StorageReclaimableItem, StorageRunCleanupResponse, StorageScanResponse, StorageStatusResponse,
    StorageVolumeSnapshot,
};
use intent_core::{
    Error, GitRemoteUrl, Result, Workspace, WorkspaceId, WorkspaceListFilter, WorkspaceStatus,
};
use intent_store::NewEvent;
use sha2::{Digest, Sha256};

use crate::settings_registry::SettingOrigin;
use crate::{now_iso, publish_event, system_actor, try_workspaces_provisioning_parent, Services};

const GIB: u64 = 1024 * 1024 * 1024;
/// Minimum consumption rate (100 MiB/h) before we compute a time-to-full
/// prediction or trigger predictive cleanup.
const RATE_NOISE_FLOOR_BYTES_PER_SEC: f64 = (100.0 * 1024.0 * 1024.0) / 3600.0;
/// Cap history points returned on `storage.status` to keep payloads well under
/// `READ_PAYLOAD_BUDGET_BYTES`.
const MAX_HISTORY_POINTS: usize = 288;
/// Cap inventory items returned on `storage.status`.
const MAX_INVENTORY_ITEMS: usize = 200;
/// Cap recent cleanup audit rows returned on `storage.status`.
const MAX_RECENT_CLEANUPS: u32 = 50;
/// Maximum items accepted in a single `storage.delete` call.
const MAX_DELETE_BATCH: usize = 100;
/// Stale-while-revalidate TTL for cached inventory reads on `storage.status`.
const INVENTORY_STALE_AFTER: Duration = Duration::from_secs(15 * 60);
/// Disk sample persistence interval.
const SAMPLE_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// Disk sample retention window (30 days).
const SAMPLE_RETENTION_DAYS: i64 = 30;
/// Cleanup audit log retention window (90 days).
const CLEANUP_LOG_RETENTION_DAYS: i64 = 90;
/// Minimum size (4 KiB) to list OS temp/trash entries.
const MIN_TEMP_ITEM_BYTES: u64 = 4 * 1024;
/// Minimum size (64 KiB) to list build artifacts or workspace entries.
const MIN_ARTIFACT_ITEM_BYTES: u64 = 64 * 1024;
/// Grace window before treating OS temp files as stale.
const OS_TEMP_GRACE_SECS: f64 = 3600.0;
/// Grace window before treating `.deleting-*` / staging folders as stale.
const TRASH_GRACE_SECS: f64 = 600.0;

const BUILD_ARTIFACT_NAMES: &[&str] = &[
    "target",
    "node_modules",
    ".svelte-kit",
    ".next",
    ".nuxt",
    ".turbo",
    ".vite",
    ".parcel-cache",
    ".cache",
    "dist",
    "build",
    "out",
    ".venv",
    "venv",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    "DerivedData",
    ".build",
    ".gradle",
    ".dev",
    "ct-full-runs",
    "playwright-report",
    "test-results",
    ".nextest",
    ".angular",
    "coverage",
    ".nyc_output",
    "Pods",
];

const INTENT_TEMP_PREFIXES: &[&str] = &[
    "intentd-tmp-",
    "intentd-codex-home-",
    "intentd-npx-",
    "intentd-test-",
    "intentd-askpass-",
    "intentd-sandbox-",
    "intentd-git-",
    "intentd-agent-cfg-",
    "intentd-agent-logs-",
    "intentd-chief-cwd-",
    "intentd-sf-",
    "intent-acp-",
    "intent-live-rig-",
    "cloudlands-",
];

#[derive(Debug, Clone)]
pub(crate) struct StoragePolicy {
    pub auto_cleanup_enabled: bool,
    pub low_space_threshold_gb: u32,
    pub target_free_space_gb: u32,
    pub predict_horizon_hours: u32,
    pub idle_artifact_age_hours: u32,
    pub auto_cleanup_include_archived_workspaces: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoragePressureState {
    Normal,
    LowSpace,
    PredictedExhaustion,
}

#[derive(Default)]
struct CachedStorageState {
    inventory: StorageInventorySnapshot,
    /// Full prioritized inventory (`tier ASC, bytes DESC, path ASC`) retained
    /// for server-side category filtering, fair cross-category selection, and
    /// proactive cleanup passes.
    all_items: Vec<StorageReclaimableItem>,
    items_by_id: HashMap<String, StorageReclaimableItem>,
    scanned_instant: Option<Instant>,
    latest_volume: Option<StorageVolumeSnapshot>,
    last_pressure_state: Option<StoragePressureState>,
}

/// Shared process-local state for storage scanning, caching, and cleanup.
pub(crate) struct StorageGuard {
    state: RwLock<CachedStorageState>,
    scanning: AtomicBool,
    /// Optional test override for temp roots (so tests stay hermetic and never
    /// touch the host's `/tmp` or OS temp dir).
    temp_roots_override: RwLock<Option<Vec<PathBuf>>>,
}

impl StorageGuard {
    pub(crate) fn new() -> Self {
        Self {
            state: RwLock::new(CachedStorageState::default()),
            scanning: AtomicBool::new(false),
            temp_roots_override: RwLock::new(None),
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn set_temp_roots_override(&self, roots: Option<Vec<PathBuf>>) {
        *self
            .temp_roots_override
            .write()
            .expect("storage temp_roots_override lock poisoned") = roots;
    }

    fn resolve_temp_roots(&self) -> Vec<PathBuf> {
        let custom = self
            .temp_roots_override
            .read()
            .expect("storage temp_roots_override lock poisoned")
            .clone();
        if let Some(custom) = custom {
            return custom;
        }
        default_temp_roots()
    }
}

fn default_temp_roots() -> Vec<PathBuf> {
    let mut roots = Vec::new();
    let mut seen = HashSet::new();
    let mut push_unique = |p: PathBuf| {
        if !p.exists() {
            return;
        }
        let canon = intent_core::canonicalize(&p).unwrap_or(p);
        if seen.insert(canon.clone()) {
            roots.push(canon);
        }
    };
    push_unique(std::env::temp_dir());
    #[cfg(unix)]
    push_unique(PathBuf::from("/tmp"));
    roots
}

/// Physical size + regular file count for one subtree.
#[derive(Debug, Default, Clone, Copy)]
struct TreeStats {
    bytes: u64,
    file_count: u64,
}

/// Native Rust `gdu`-strategy parallel directory size walker:
/// - Bounded worker pool (`min(cores, 6)`) pulling directories from a shared queue
/// - Allocated physical bytes (`st_blocks * 512` on Unix, `len()` on Windows)
/// - Deduplicates hard links by `(st_dev, st_ino)` **only when `nlink > 1`**
/// - Never follows symlinks and never crosses mount boundaries (`st_dev`)
fn measure_tree_parallel(root: &Path) -> TreeStats {
    let Ok(root_meta) = std::fs::symlink_metadata(root) else {
        return TreeStats::default();
    };
    if !root_meta.is_dir() {
        return TreeStats {
            bytes: allocated_bytes(&root_meta),
            file_count: u64::from(root_meta.is_file()),
        };
    }

    #[cfg(unix)]
    let root_dev = root_meta.dev();

    let workers = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(2, 6));

    let queue = Mutex::new((VecDeque::from([root.to_path_buf()]), 0usize));
    let cv = Condvar::new();
    #[cfg(unix)]
    let seen_hardlinks: Mutex<HashSet<(u64, u64)>> = Mutex::new(HashSet::new());
    let totals = Mutex::new(TreeStats::default());

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                let mut local = TreeStats::default();
                let mut local_dirs: Vec<PathBuf> = Vec::new();
                loop {
                    let next_dir = {
                        let mut guard = queue.lock().expect("walk queue poisoned");
                        loop {
                            if let Some(dir) = guard.0.pop_front() {
                                guard.1 += 1;
                                break Some(dir);
                            }
                            if guard.1 == 0 {
                                cv.notify_all();
                                break None;
                            }
                            guard = cv.wait(guard).expect("walk condvar poisoned");
                        }
                    };

                    let Some(dir) = next_dir else {
                        break;
                    };

                    local_dirs.clear();
                    if let Ok(entries) = std::fs::read_dir(&dir) {
                        for entry in entries.flatten() {
                            let Ok(meta) = entry.metadata() else {
                                continue;
                            };
                            #[cfg(unix)]
                            if meta.dev() != root_dev {
                                continue;
                            }
                            if meta.is_dir() {
                                local_dirs.push(entry.path());
                            } else {
                                #[cfg(unix)]
                                if meta.nlink() > 1 {
                                    let mut seen =
                                        seen_hardlinks.lock().expect("hardlink set poisoned");
                                    if !seen.insert((meta.dev(), meta.ino())) {
                                        continue;
                                    }
                                }
                                local.bytes = local.bytes.saturating_add(allocated_bytes(&meta));
                                if meta.is_file() {
                                    local.file_count = local.file_count.saturating_add(1);
                                }
                            }
                        }
                    }

                    let mut guard = queue.lock().expect("walk queue poisoned");
                    guard.1 -= 1;
                    if !local_dirs.is_empty() {
                        guard.0.extend(local_dirs.drain(..));
                        cv.notify_all();
                    } else if guard.0.is_empty() && guard.1 == 0 {
                        cv.notify_all();
                    }
                }

                let mut t = totals.lock().expect("totals poisoned");
                t.bytes = t.bytes.saturating_add(local.bytes);
                t.file_count = t.file_count.saturating_add(local.file_count);
            });
        }
    });

    totals.into_inner().expect("totals poisoned")
}

#[cfg(unix)]
fn allocated_bytes(meta: &Metadata) -> u64 {
    meta.blocks().saturating_mul(512)
}

#[cfg(not(unix))]
fn allocated_bytes(meta: &Metadata) -> u64 {
    meta.len()
}

fn stable_item_id(path: &Path) -> String {
    let mut hasher = Sha256::new();
    hasher.update(path.to_string_lossy().as_bytes());
    let digest = hasher.finalize();
    format!("st-{}", hex_prefix(&digest, 8))
}

fn hex_prefix(bytes: &[u8], count: usize) -> String {
    let mut out = String::with_capacity(count * 2);
    for b in bytes.iter().take(count) {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn mtime_age_secs(path: &Path, now_secs: f64) -> f64 {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return 0.0;
    };
    let Ok(modified) = meta.modified() else {
        return 0.0;
    };
    let Ok(dur) = modified.duration_since(UNIX_EPOCH) else {
        return 0.0;
    };
    (now_secs - dur.as_secs_f64()).max(0.0)
}

#[expect(clippy::cast_precision_loss)]
fn parse_rfc3339_epoch_secs(iso: &str) -> Option<f64> {
    let parsed =
        time::OffsetDateTime::parse(iso, &time::format_description::well_known::Rfc3339).ok()?;
    Some(parsed.unix_timestamp() as f64 + f64::from(parsed.nanosecond()) / 1_000_000_000.0)
}

fn sample_volume_for_root(root: &Path) -> Option<StorageVolumeSnapshot> {
    let target = intent_core::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let disks = sysinfo::Disks::new_with_refreshed_list().ok()?;
    let best = disks
        .iter()
        .filter(|d| target.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len())?;
    let available = best.available_space();
    let total = best.total_space();
    Some(StorageVolumeSnapshot {
        mount_point: Some(best.mount_point().to_string_lossy().into_owned()),
        available_bytes: available,
        total_bytes: total,
        used_bytes: total.saturating_sub(available),
        sampled_at: now_iso(),
    })
}

fn is_build_artifact_name(name: &str) -> bool {
    BUILD_ARTIFACT_NAMES.contains(&name)
}

fn is_intent_temp_name(name: &str) -> bool {
    INTENT_TEMP_PREFIXES.iter().any(|pre| name.starts_with(pre))
}

/// Find candidate build artifact directories under `dir` up to `max_depth`,
/// never entering `.git`, never selecting a directory that is itself a Git
/// repository root, and never recursing inside an already matched artifact
/// directory (preventing double-counting).
fn find_build_artifact_dirs(
    dir: &Path,
    depth: usize,
    max_depth: usize,
    out: &mut Vec<(PathBuf, String)>,
) {
    if depth > max_depth {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_dir() || ft.is_symlink() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == ".git" {
            continue;
        }
        let child = entry.path();
        // Never treat a Git checkout/repository root named e.g. `build` or
        // `target` as a disposable build artifact; recurse inside it instead.
        if is_build_artifact_name(&name) && !child.join(".git").exists() {
            out.push((child, name));
            continue;
        }
        find_build_artifact_dirs(&child, depth + 1, max_depth, out);
    }
}

/// Returns `true` if `dir` contains a nested `.git` entry anywhere in its
/// subtree, or if any directory/entry metadata cannot be inspected (fail closed
/// so unreadable subtrees or deep nested repositories are always protected).
fn contains_nested_git_dir(dir: &Path) -> bool {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&cur) else {
            return true;
        };
        for entry_res in entries {
            let Ok(entry) = entry_res else {
                return true;
            };
            if entry.file_name() == ".git" {
                return true;
            }
            let Ok(ft) = entry.file_type() else {
                return true;
            };
            if ft.is_dir() && !ft.is_symlink() {
                stack.push(entry.path());
            }
        }
    }
    false
}

/// Find enclosing git repository root for `path` (stopping at `stop_at`).
fn enclosing_git_root(path: &Path, stop_at: &Path) -> Option<PathBuf> {
    let mut cur = path.parent()?;
    loop {
        if cur.join(".git").exists() {
            return Some(cur.to_path_buf());
        }
        if cur == stop_at {
            return None;
        }
        cur = cur.parent()?;
    }
}

/// Verify that a candidate build artifact directory is neither itself a Git
/// repository root nor enclosing a nested Git repository, and has ZERO
/// git-tracked files in any enclosing repository.
fn is_artifact_untracked(artifact_path: &Path, workspaces_root: &Path) -> bool {
    if artifact_path.join(".git").exists() || contains_nested_git_dir(artifact_path) {
        return false;
    }
    let Some(git_root) = enclosing_git_root(artifact_path, workspaces_root) else {
        return true;
    };
    let Ok(rel) = artifact_path.strip_prefix(&git_root) else {
        return false;
    };
    let mut ls_cmd = Command::new("git");
    intent_git::apply_enhanced_git_path(&mut ls_cmd);
    let Ok(output) = ls_cmd
        .arg("-C")
        .arg(&git_root)
        .arg("ls-files")
        .arg("--")
        .arg(rel)
        .output()
    else {
        return false;
    };
    output.status.success() && output.stdout.iter().all(u8::is_ascii_whitespace)
}

/// Verify whether an entire workspace folder has zero uncommitted edits and
/// zero unpushed / local-only commits across every git repo inside it.
fn git_workspace_is_clean(ws_dir: &Path) -> Result<bool> {
    let mut git_dirs = Vec::new();
    if ws_dir.join(".git").exists() {
        git_dirs.push(ws_dir.to_path_buf());
    }
    if let Ok(entries) = std::fs::read_dir(ws_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() && p.join(".git").exists() {
                git_dirs.push(p);
            }
        }
    }
    if git_dirs.is_empty() {
        return Ok(false);
    }
    for gd in git_dirs {
        let mut status_cmd = Command::new("git");
        intent_git::apply_enhanced_git_path(&mut status_cmd);
        let status = status_cmd
            .arg("-C")
            .arg(&gd)
            .args(["status", "--porcelain", "--untracked-files=normal"])
            .output()
            .map_err(|e| Error::Internal(format!("git status check failed: {e}")))?;
        if !status.status.success() || !status.stdout.iter().all(u8::is_ascii_whitespace) {
            return Ok(false);
        }
        let mut ahead_cmd = Command::new("git");
        intent_git::apply_enhanced_git_path(&mut ahead_cmd);
        let ahead = ahead_cmd
            .arg("-C")
            .arg(&gd)
            .args(["rev-list", "--count", "@{u}..HEAD"])
            .output()
            .map_err(|e| Error::Internal(format!("git rev-list check failed: {e}")))?;
        if ahead.status.success() {
            let count: u64 = String::from_utf8_lossy(&ahead.stdout)
                .trim()
                .parse()
                .unwrap_or(1);
            if count > 0 {
                return Ok(false);
            }
        } else {
            // No upstream configured: verify HEAD is reachable from at least one remote-tracking ref.
            let mut remote_cmd = Command::new("git");
            intent_git::apply_enhanced_git_path(&mut remote_cmd);
            let remote = remote_cmd
                .arg("-C")
                .arg(&gd)
                .args(["branch", "-r", "--contains", "HEAD"])
                .output()
                .map_err(|e| Error::Internal(format!("git branch -r check failed: {e}")))?;
            if !remote.status.success() || remote.stdout.iter().all(u8::is_ascii_whitespace) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn strip_git_suffix(name: &str) -> &str {
    if let Some(split) = name.len().checked_sub(4) {
        if name
            .get(split..)
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(".git"))
        {
            return &name[..split];
        }
    }
    name
}

fn workspace_display_title(ws: &Workspace) -> Option<String> {
    let trimmed = ws.title.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn format_git_remote_repository(url: &str) -> Option<String> {
    if let Some(parsed) = GitRemoteUrl::parse(url) {
        let is_remote_host =
            !parsed.host().is_empty() && !parsed.host().eq_ignore_ascii_case("localhost");
        let mut segments: Vec<&str> = parsed.path().split('/').filter(|s| !s.is_empty()).collect();
        let last = strip_git_suffix(segments.pop()?);
        if last.is_empty() {
            return None;
        }
        if is_remote_host && !segments.is_empty() {
            segments.push(last);
            return Some(segments.join("/"));
        }
        return Some(last.to_string());
    }
    let trimmed = url.trim().trim_end_matches(['/', '\\']);
    let leaf = Path::new(trimmed).file_name()?.to_str()?;
    let clean = strip_git_suffix(leaf);
    (!clean.is_empty()).then(|| clean.to_string())
}

fn detect_git_repository_in_dir(dir: &Path) -> Option<String> {
    let mut candidates: Vec<(PathBuf, bool)> = Vec::new();
    if dir.join(".git").exists() {
        candidates.push((dir.to_path_buf(), false));
    } else if let Ok(entries) = std::fs::read_dir(dir) {
        let mut children: Vec<PathBuf> = entries
            .flatten()
            .filter(|entry| {
                entry
                    .file_type()
                    .is_ok_and(|ft| ft.is_dir() && !ft.is_symlink())
            })
            .map(|entry| entry.path())
            .filter(|path| path.join(".git").exists())
            .collect();
        children.sort();
        for child in children {
            candidates.push((child, true));
        }
    }

    for (git_dir, is_child) in candidates {
        if let Ok(Some(url)) = intent_git::remote::origin_url(&git_dir) {
            if let Some(repo) = format_git_remote_repository(&url) {
                return Some(repo);
            }
        }
        if is_child {
            if let Some(name) = git_dir.file_name().and_then(|n| n.to_str()) {
                let clean = strip_git_suffix(name.trim());
                if !clean.is_empty() {
                    return Some(clean.to_string());
                }
            }
        }
    }
    None
}

fn resolve_workspace_repository(ws: Option<&Workspace>, ws_dir: Option<&Path>) -> Option<String> {
    if ws.is_some_and(|w| w.plain_folder) {
        return None;
    }

    if let Some(w) = ws {
        let owner = w
            .repository_owner
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let name = w
            .repository_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let (Some(owner), Some(name)) = (owner, name) {
            return Some(format!("{owner}/{name}"));
        }
    }

    if let Some(repo) = ws_dir.and_then(detect_git_repository_in_dir) {
        return Some(repo);
    }

    if let Some(w) = ws {
        for candidate in [w.worktree_path.as_deref(), w.repository_path.as_deref()] {
            if let Some(path) = candidate
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .map(Path::new)
                .filter(|p| p.exists())
            {
                if let Some(repo) = detect_git_repository_in_dir(path) {
                    return Some(repo);
                }
            }
        }

        if let Some(name) = w
            .repository_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(name.to_string());
        }

        if !w.branch.trim().is_empty() || w.worktree_path.is_some() {
            if let Some(repo_path) = w
                .repository_path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if let Some(leaf) = Path::new(repo_path).file_name().and_then(|n| n.to_str()) {
                    let clean = strip_git_suffix(leaf.trim());
                    if !clean.is_empty() {
                        return Some(clean.to_string());
                    }
                }
            }
        }
    }

    None
}

/// Scan individual per-repo slots under `<workspaces_root>/.repo-cache` via
/// the canonical upkeep slot list (leaving `.evicted` recovery metadata,
/// `.staging`, `.warm-state`, and `qualified` untouched). Only `.trash` is
/// classified as Tier 1 disposable trash.
fn collect_repo_cache_slots(
    cache_root: &Path,
    now_secs: f64,
    items: &mut Vec<StorageReclaimableItem>,
) {
    let trash_dir = cache_root.join(".trash");
    if trash_dir.is_dir()
        && !std::fs::symlink_metadata(&trash_dir).map_or(true, |m| m.file_type().is_symlink())
    {
        let age = mtime_age_secs(&trash_dir, now_secs);
        if age >= TRASH_GRACE_SECS {
            let stats = measure_tree_parallel(&trash_dir);
            if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                items.push(StorageReclaimableItem {
                    id: stable_item_id(&trash_dir),
                    tier: 1,
                    category: "orphaned_trash".to_string(),
                    label: ".repo-cache/.trash".to_string(),
                    path: trash_dir.to_string_lossy().into_owned(),
                    bytes: stats.bytes,
                    file_count: stats.file_count,
                    idle_days: age / 86_400.0,
                    workspace_id: None,
                    workspace_title: None,
                    repository: None,
                    artifact_type: None,
                    auto_eligible: true,
                    reason: "Trashed repo cache directory".to_string(),
                });
            }
        }
    }

    for slot in intent_git::repo_cache::upkeep::list_cache_slots(cache_root) {
        let age = mtime_age_secs(&slot.path, now_secs);
        if age < TRASH_GRACE_SECS {
            continue;
        }
        let stats = measure_tree_parallel(&slot.path);
        if stats.bytes >= MIN_ARTIFACT_ITEM_BYTES {
            let repo_slug = format!("{}/{}", slot.owner, slot.repo);
            items.push(StorageReclaimableItem {
                id: stable_item_id(&slot.path),
                tier: 2,
                category: "repo_cache".to_string(),
                label: format!("Repo cache · {repo_slug}"),
                path: slot.path.to_string_lossy().into_owned(),
                bytes: stats.bytes,
                file_count: stats.file_count,
                idle_days: age / 86_400.0,
                workspace_id: None,
                workspace_title: None,
                repository: Some(repo_slug),
                artifact_type: None,
                auto_eligible: true,
                reason: "Warm repository cache (automatically rebuilt on next checkout)"
                    .to_string(),
            });
        }
    }
}

fn is_old_rotated_daemon_log(name: &str, today: &str) -> bool {
    let Some(date) = name
        .strip_prefix("intentd.")
        .and_then(|rest| rest.strip_suffix(".log"))
    else {
        return false;
    };
    let b = date.as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit)
        && date < today
}

struct ScanInputs {
    workspaces_root: Option<PathBuf>,
    runner_work_dir: Option<PathBuf>,
    data_dir: PathBuf,
    temp_roots: Vec<PathBuf>,
    workspaces: Vec<Workspace>,
    active_workspace_ids: HashSet<String>,
    active_agent_tmp_dirs: HashSet<PathBuf>,
    active_agent_ids: HashSet<String>,
    agent_id_to_workspace_id: HashMap<String, String>,
    agent_tmp_name_to_workspace_id: HashMap<String, String>,
    policy: StoragePolicy,
}

/// Heuristic defense-in-depth check: whether `dir` looks like a runner
/// credential directory (`<8-hex>` containing `.agent` children or a `homes/`
/// subdirectory with `.home`/`workspace` markers). Prevents Storage Guard from
/// treating runner checkouts as orphaned local workspaces even when paths
/// overlap via hand-edited config or env vars.
fn looks_like_runner_dir(dir: &Path) -> bool {
    let Some(name) = dir.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    if name.len() != 8 || !name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return false;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        if !entry.file_type().is_ok_and(|ft| ft.is_dir()) {
            continue;
        }
        let p = entry.path();
        if p.join(".agent").is_file() {
            return true;
        }
        if entry.file_name() == "homes" {
            if let Ok(homes) = std::fs::read_dir(&p) {
                for home in homes.flatten() {
                    if !home.file_type().is_ok_and(|ft| ft.is_dir()) {
                        continue;
                    }
                    let hp = home.path();
                    if hp.join(".home").is_file() || hp.join("workspace").is_file() {
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// Whether `dir` is a runner work base directory containing at least one
/// 8-hex credential subdirectory matching [`looks_like_runner_dir`]. Protects
/// a former `<workspaces_root>/w` (or nested runner base) from being flagged as
/// an orphaned workspace even after `remoteAgents.workDir` moves elsewhere.
fn looks_like_runner_base(dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        if entry.file_type().is_ok_and(|ft| ft.is_dir()) && looks_like_runner_dir(&entry.path()) {
            return true;
        }
    }
    false
}

fn sort_reclaimable_items(items: &mut [StorageReclaimableItem]) {
    items.sort_by(|a, b| {
        a.tier
            .cmp(&b.tier)
            .then_with(|| b.bytes.cmp(&a.bytes))
            .then_with(|| a.path.cmp(&b.path))
    });
}

/// Select up to `limit` wire items from `all_items` (assumed sorted by
/// `tier ASC, bytes DESC, path ASC`).
///
/// - When `category` is `Some(cat)`, returns the top `limit` items in `cat`.
/// - When `category` is `None`, allocates `limit` fairly across all non-empty
///   categories via water-filling (prioritizing the largest categories by total
///   bytes on remainder slots) so thousands of small Tier 1 temp entries never
///   crowd out higher-tier categories like `build_artifact` or
///   `archived_workspace`.
fn select_wire_items(
    all_items: &[StorageReclaimableItem],
    category: Option<&str>,
    limit: usize,
) -> Vec<StorageReclaimableItem> {
    if limit == 0 || all_items.is_empty() {
        return Vec::new();
    }
    if let Some(cat) = category {
        return all_items
            .iter()
            .filter(|item| item.category == cat)
            .take(limit)
            .cloned()
            .collect();
    }
    if all_items.len() <= limit {
        return all_items.to_vec();
    }

    let mut by_cat: BTreeMap<&str, (u64, Vec<usize>)> = BTreeMap::new();
    for (idx, item) in all_items.iter().enumerate() {
        let entry = by_cat
            .entry(item.category.as_str())
            .or_insert_with(|| (0, Vec::new()));
        entry.0 = entry.0.saturating_add(item.bytes);
        entry.1.push(idx);
    }

    let mut buckets: Vec<(&str, u64, Vec<usize>)> = by_cat
        .into_iter()
        .map(|(cat, (bytes, indices))| (cat, bytes, indices))
        .collect();
    buckets.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));

    let mut allocations = vec![0usize; buckets.len()];
    let mut remaining = limit;
    let mut active: Vec<usize> = (0..buckets.len()).collect();

    while remaining > 0 && !active.is_empty() {
        let share = remaining / active.len();
        if share == 0 {
            for &bucket_idx in active.iter().take(remaining) {
                allocations[bucket_idx] += 1;
            }
            break;
        }
        let mut next_active = Vec::with_capacity(active.len());
        for &bucket_idx in &active {
            let cap = buckets[bucket_idx].2.len();
            let want = cap.saturating_sub(allocations[bucket_idx]);
            let take = want.min(share);
            allocations[bucket_idx] += take;
            remaining -= take;
            if allocations[bucket_idx] < cap {
                next_active.push(bucket_idx);
            }
        }
        active = next_active;
    }

    let mut selected = Vec::with_capacity(limit);
    for (bucket_idx, &count) in allocations.iter().enumerate() {
        for &item_idx in buckets[bucket_idx].2.iter().take(count) {
            selected.push(all_items[item_idx].clone());
        }
    }
    sort_reclaimable_items(&mut selected);
    selected
}

fn run_blocking_scan(
    inputs: &ScanInputs,
) -> (
    StorageInventorySnapshot,
    Vec<StorageReclaimableItem>,
    HashMap<String, StorageReclaimableItem>,
) {
    let started = Instant::now();
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64());

    let mut items: Vec<StorageReclaimableItem> = Vec::new();
    let mut active_workspaces_bytes: u64 = 0;
    let mut protected_dirty_count: u64 = 0;
    let mut protected_tracked_count: u64 = 0;

    let ws_by_id: HashMap<String, &Workspace> = inputs
        .workspaces
        .iter()
        .map(|w| (w.id.as_str().to_string(), w))
        .collect();
    let mut ws_repo_cache: HashMap<String, Option<String>> = HashMap::new();
    let mut resolve_repo_for_ws = |ws: &Workspace, ws_dir: Option<&Path>| -> Option<String> {
        let key = ws.id.as_str();
        if let Some(cached) = ws_repo_cache.get(key) {
            return cached.clone();
        }
        let fallback_dir = ws_dir.map(Path::to_path_buf).or_else(|| {
            inputs
                .workspaces_root
                .as_ref()
                .map(|root| root.join(key))
                .filter(|dir| dir.is_dir())
        });
        let repo = resolve_workspace_repository(Some(ws), fallback_dir.as_deref());
        ws_repo_cache.insert(key.to_string(), repo.clone());
        repo
    };

    let current_agent_tmp_root = intent_core::agent_tmp::agent_tmp_root(&inputs.data_dir);
    let current_agent_tmp_canon = intent_core::canonicalize(&current_agent_tmp_root)
        .unwrap_or_else(|_| current_agent_tmp_root.clone());

    // 1. OS Temp directories (std::env::temp_dir() + /tmp) — Tier 1
    for temp_root in &inputs.temp_roots {
        let Ok(entries) = std::fs::read_dir(temp_root) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !is_intent_temp_name(&name) {
                continue;
            }
            let p = entry.path();
            let p_canon = intent_core::canonicalize(&p).unwrap_or_else(|_| p.clone());
            if name.starts_with(intent_core::agent_tmp::AGENT_TMP_ROOT_PREFIX)
                && p_canon == current_agent_tmp_canon
            {
                // Inspect individual per-agent subdirs inside this daemon's tmp root.
                if let Ok(subs) = std::fs::read_dir(&p) {
                    for sub in subs.flatten() {
                        let sp = sub.path();
                        let sp_canon =
                            intent_core::canonicalize(&sp).unwrap_or_else(|_| sp.clone());
                        if inputs.active_agent_tmp_dirs.contains(&sp_canon) {
                            continue;
                        }
                        let age = mtime_age_secs(&sp, now_secs);
                        if age < OS_TEMP_GRACE_SECS {
                            continue;
                        }
                        let stats = measure_tree_parallel(&sp);
                        if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                            let sub_name = sub.file_name().to_string_lossy().into_owned();
                            let ws = inputs
                                .agent_tmp_name_to_workspace_id
                                .get(&sub_name)
                                .and_then(|ws_id| ws_by_id.get(ws_id).copied());
                            let ws_title = ws.and_then(workspace_display_title);
                            let ws_repo = ws.and_then(|w| resolve_repo_for_ws(w, None));
                            items.push(StorageReclaimableItem {
                                id: stable_item_id(&sp),
                                tier: 1,
                                category: "agent_tmp".to_string(),
                                label: format!(
                                    "Agent temp · {}",
                                    ws_title.as_deref().unwrap_or(&sub_name)
                                ),
                                path: sp.to_string_lossy().into_owned(),
                                bytes: stats.bytes,
                                file_count: stats.file_count,
                                idle_days: age / 86_400.0,
                                workspace_id: ws.map(|w| w.id.as_str().to_string()),
                                workspace_title: ws_title,
                                repository: ws_repo,
                                artifact_type: None,
                                auto_eligible: true,
                                reason: "Stale per-agent temp folder".to_string(),
                            });
                        }
                    }
                }
                continue;
            }

            let age = mtime_age_secs(&p, now_secs);
            if age < OS_TEMP_GRACE_SECS {
                continue;
            }
            let stats = measure_tree_parallel(&p);
            if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                items.push(StorageReclaimableItem {
                    id: stable_item_id(&p),
                    tier: 1,
                    category: "os_temp".to_string(),
                    label: format!("Temp · {name}"),
                    path: p.to_string_lossy().into_owned(),
                    bytes: stats.bytes,
                    file_count: stats.file_count,
                    idle_days: age / 86_400.0,
                    workspace_id: None,
                    workspace_title: None,
                    repository: None,
                    artifact_type: None,
                    auto_eligible: true,
                    reason: "Stale Intent temporary artifact in OS temp directory".to_string(),
                });
            }
        }
    }

    // 2. Intent Daemon Data Directory — Tiers 1 & 2
    if inputs.data_dir.exists() {
        let today = {
            let now = time::OffsetDateTime::now_utc();
            format!(
                "{:04}-{:02}-{:02}",
                now.year(),
                u8::from(now.month()),
                now.day()
            )
        };
        if let Ok(entries) = std::fs::read_dir(&inputs.data_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                let p = entry.path();
                if name == "pulls" && p.is_dir() {
                    let age = mtime_age_secs(&p, now_secs);
                    if age >= TRASH_GRACE_SECS {
                        let stats = measure_tree_parallel(&p);
                        if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                            items.push(StorageReclaimableItem {
                                id: stable_item_id(&p),
                                tier: 1,
                                category: "orphaned_trash".to_string(),
                                label: "Stale transfer pulls".to_string(),
                                path: p.to_string_lossy().into_owned(),
                                bytes: stats.bytes,
                                file_count: stats.file_count,
                                idle_days: age / 86_400.0,
                                workspace_id: None,
                                workspace_title: None,
                                repository: None,
                                artifact_type: None,
                                auto_eligible: true,
                                reason: "Stale checkout transfer staging folder".to_string(),
                            });
                        }
                    }
                } else if name == "script-output" && p.is_dir() {
                    if let Ok(ws_dirs) = std::fs::read_dir(&p) {
                        for ws_dir in ws_dirs.flatten() {
                            let ws_name = ws_dir.file_name().to_string_lossy().into_owned();
                            if inputs.active_workspace_ids.contains(&ws_name) {
                                continue;
                            }
                            let wp = ws_dir.path();
                            let age = mtime_age_secs(&wp, now_secs);
                            if age < OS_TEMP_GRACE_SECS {
                                continue;
                            }
                            let stats = measure_tree_parallel(&wp);
                            if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                                let ws = ws_by_id.get(&ws_name).copied();
                                let ws_title = ws.and_then(workspace_display_title);
                                let ws_repo = ws.and_then(|w| resolve_repo_for_ws(w, None));
                                items.push(StorageReclaimableItem {
                                    id: stable_item_id(&wp),
                                    tier: 2,
                                    category: "daemon_script_output".to_string(),
                                    label: format!(
                                        "Script logs · {}",
                                        ws_title.as_deref().unwrap_or(&ws_name)
                                    ),
                                    path: wp.to_string_lossy().into_owned(),
                                    bytes: stats.bytes,
                                    file_count: stats.file_count,
                                    idle_days: age / 86_400.0,
                                    workspace_id: Some(ws_name),
                                    workspace_title: ws_title,
                                    repository: ws_repo,
                                    artifact_type: None,
                                    auto_eligible: true,
                                    reason: "Saved script output logs for inactive workspace"
                                        .to_string(),
                                });
                            }
                        }
                    }
                } else if name == "agent-logs" && p.is_dir() {
                    if let Ok(agent_dirs) = std::fs::read_dir(&p) {
                        for agent_dir in agent_dirs.flatten() {
                            let agent_name = agent_dir.file_name().to_string_lossy().into_owned();
                            if inputs.active_agent_ids.contains(&agent_name) {
                                continue;
                            }
                            let ap = agent_dir.path();
                            let age = mtime_age_secs(&ap, now_secs);
                            if age < 86_400.0 {
                                continue;
                            }
                            let stats = measure_tree_parallel(&ap);
                            if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                                let ws = inputs
                                    .agent_id_to_workspace_id
                                    .get(&agent_name)
                                    .and_then(|ws_id| ws_by_id.get(ws_id).copied());
                                let ws_title = ws.and_then(workspace_display_title);
                                let ws_repo = ws.and_then(|w| resolve_repo_for_ws(w, None));
                                items.push(StorageReclaimableItem {
                                    id: stable_item_id(&ap),
                                    tier: 2,
                                    category: "daemon_agent_logs".to_string(),
                                    label: format!(
                                        "Agent logs · {}",
                                        ws_title.as_deref().unwrap_or(&agent_name)
                                    ),
                                    path: ap.to_string_lossy().into_owned(),
                                    bytes: stats.bytes,
                                    file_count: stats.file_count,
                                    idle_days: age / 86_400.0,
                                    workspace_id: ws.map(|w| w.id.as_str().to_string()),
                                    workspace_title: ws_title,
                                    repository: ws_repo,
                                    artifact_type: None,
                                    auto_eligible: true,
                                    reason: "Agent stderr logs older than 24 hours".to_string(),
                                });
                            }
                        }
                    }
                } else if p.is_file() && is_old_rotated_daemon_log(&name, &today) {
                    let stats = measure_tree_parallel(&p);
                    if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                        items.push(StorageReclaimableItem {
                            id: stable_item_id(&p),
                            tier: 2,
                            category: "daemon_old_logs".to_string(),
                            label: format!("Daemon log · {name}"),
                            path: p.to_string_lossy().into_owned(),
                            bytes: stats.bytes,
                            file_count: stats.file_count,
                            idle_days: mtime_age_secs(&p, now_secs) / 86_400.0,
                            workspace_id: None,
                            workspace_title: None,
                            repository: None,
                            artifact_type: None,
                            auto_eligible: true,
                            reason: "Rotated daemon log file".to_string(),
                        });
                    }
                }
            }
        }
    }

    // 3. Workspaces root — Tiers 1–5
    if let Some(ws_root) = inputs.workspaces_root.as_ref().filter(|p| p.exists()) {
        let idle_cutoff_secs = f64::from(inputs.policy.idle_artifact_age_hours) * 3600.0;

        if let Ok(entries) = std::fs::read_dir(ws_root) {
            for entry in entries.flatten() {
                let Ok(ft) = entry.file_type() else {
                    continue;
                };
                if !ft.is_dir() || ft.is_symlink() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                let p = entry.path();

                if name.contains(".deleting-")
                    || name == ".export-staging"
                    || name == ".import-staging"
                {
                    let age = mtime_age_secs(&p, now_secs);
                    if age >= TRASH_GRACE_SECS {
                        let stats = measure_tree_parallel(&p);
                        if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                            let deleting_ws = name
                                .split_once(".deleting-")
                                .map(|(prefix, _)| prefix)
                                .filter(|prefix| !prefix.is_empty())
                                .and_then(|prefix| ws_by_id.get(prefix).copied());
                            let ws_title = deleting_ws.and_then(workspace_display_title);
                            let ws_repo = resolve_workspace_repository(deleting_ws, Some(&p));
                            items.push(StorageReclaimableItem {
                                id: stable_item_id(&p),
                                tier: 1,
                                category: "orphaned_trash".to_string(),
                                label: format!("Staging · {name}"),
                                path: p.to_string_lossy().into_owned(),
                                bytes: stats.bytes,
                                file_count: stats.file_count,
                                idle_days: age / 86_400.0,
                                workspace_id: None,
                                workspace_title: ws_title,
                                repository: ws_repo,
                                artifact_type: None,
                                auto_eligible: true,
                                reason: "Orphaned worktree trash or transfer staging folder"
                                    .to_string(),
                            });
                        }
                    }
                    continue;
                }

                if name == ".repo-cache" {
                    collect_repo_cache_slots(&p, now_secs, &mut items);
                    continue;
                }

                if name == ".workspace" || name == "__chief__" || name.starts_with('.') {
                    continue;
                }

                let ws = ws_by_id.get(&name).copied();
                // Always skip any directory enclosing or equal to `runner_work_dir`
                // (even if it matches a known workspace), and skip unknown
                // directories matching the default `w` runner subdir, inside
                // `runner_work_dir`, or matching runner markers.
                if inputs
                    .runner_work_dir
                    .as_deref()
                    .is_some_and(|runner| intent_core::settings_file::path_contains(&p, runner))
                    || (ws.is_none()
                        && (name == "w"
                            || inputs.runner_work_dir.as_deref().is_some_and(|runner| {
                                intent_core::settings_file::paths_overlap(&p, runner)
                            })
                            || looks_like_runner_dir(&p)
                            || looks_like_runner_base(&p)))
                {
                    continue;
                }
                let is_active_agent = inputs.active_workspace_ids.contains(&name);
                let ws_title = ws.and_then(workspace_display_title);

                let (ws_state, idle_secs) = match ws {
                    None => ("orphaned", mtime_age_secs(&p, now_secs)),
                    Some(w) if w.retired_at.is_some() => {
                        ("retired_residual", mtime_age_secs(&p, now_secs))
                    }
                    Some(w) if w.archived || w.status == WorkspaceStatus::Archived => {
                        let ts = w
                            .last_activity
                            .as_deref()
                            .or(Some(w.updated_at.as_str()))
                            .and_then(parse_rfc3339_epoch_secs);
                        let age = ts.map_or_else(
                            || mtime_age_secs(&p, now_secs),
                            |t| (now_secs - t).max(0.0),
                        );
                        ("archived", age)
                    }
                    Some(w) => {
                        let ts = w
                            .last_activity
                            .as_deref()
                            .or(Some(w.updated_at.as_str()))
                            .and_then(parse_rfc3339_epoch_secs);
                        let age = ts.map_or_else(
                            || mtime_age_secs(&p, now_secs),
                            |t| (now_secs - t).max(0.0),
                        );
                        ("active", age)
                    }
                };

                if is_active_agent || (ws_state == "active" && idle_secs < idle_cutoff_secs) {
                    let stats = measure_tree_parallel(&p);
                    active_workspaces_bytes = active_workspaces_bytes.saturating_add(stats.bytes);
                    continue;
                }

                let ws_repo = match ws {
                    Some(w) => resolve_repo_for_ws(w, Some(&p)),
                    None => resolve_workspace_repository(None, Some(&p)),
                };

                // Spilled tool outputs inside inactive/archived workspaces (Tier 2).
                let tool_outputs = p.join("tool-outputs");
                if tool_outputs.is_dir() {
                    let stats = measure_tree_parallel(&tool_outputs);
                    if stats.bytes >= MIN_TEMP_ITEM_BYTES {
                        items.push(StorageReclaimableItem {
                            id: stable_item_id(&tool_outputs),
                            tier: 2,
                            category: "tool_outputs".to_string(),
                            label: format!(
                                "{} · tool-outputs",
                                ws_title.as_deref().unwrap_or(&name)
                            ),
                            path: tool_outputs.to_string_lossy().into_owned(),
                            bytes: stats.bytes,
                            file_count: stats.file_count,
                            idle_days: idle_secs / 86_400.0,
                            workspace_id: ws.map(|w| w.id.as_str().to_string()),
                            workspace_title: ws_title.clone(),
                            repository: ws_repo.clone(),
                            artifact_type: Some("tool-outputs".to_string()),
                            auto_eligible: true,
                            reason: format!("Spilled tool outputs in {ws_state} workspace"),
                        });
                    }
                }

                // Archived / retired-residual / orphaned workspaces: check if entire folder is git-clean.
                if matches!(ws_state, "archived" | "retired_residual" | "orphaned") {
                    let clean = git_workspace_is_clean(&p).unwrap_or(false);
                    if clean {
                        let stats = measure_tree_parallel(&p);
                        if stats.bytes >= MIN_ARTIFACT_ITEM_BYTES {
                            let category = if ws_state == "archived" {
                                "archived_workspace"
                            } else {
                                "orphaned_workspace"
                            };
                            items.push(StorageReclaimableItem {
                                id: stable_item_id(&p),
                                tier: 5,
                                category: category.to_string(),
                                label: ws_title.clone().unwrap_or_else(|| name.clone()),
                                path: p.to_string_lossy().into_owned(),
                                bytes: stats.bytes,
                                file_count: stats.file_count,
                                idle_days: idle_secs / 86_400.0,
                                workspace_id: ws.map(|w| w.id.as_str().to_string()),
                                workspace_title: ws_title,
                                repository: ws_repo,
                                artifact_type: None,
                                auto_eligible: inputs.policy.auto_cleanup_include_archived_workspaces,
                                reason: format!(
                                    "Clean {ws_state} workspace (all changes pushed; DB history preserved)"
                                ),
                            });
                            continue;
                        }
                    } else {
                        protected_dirty_count = protected_dirty_count.saturating_add(1);
                    }
                }

                // Idle active workspaces OR dirty/unpushed archived/orphaned workspaces:
                // only verified-untracked build artifact subdirectories are eligible.
                let mut artifact_dirs = Vec::new();
                find_build_artifact_dirs(&p, 0, 5, &mut artifact_dirs);
                for (art_path, art_name) in artifact_dirs {
                    if !is_artifact_untracked(&art_path, ws_root) {
                        protected_tracked_count = protected_tracked_count.saturating_add(1);
                        continue;
                    }
                    let stats = measure_tree_parallel(&art_path);
                    if stats.bytes < MIN_ARTIFACT_ITEM_BYTES {
                        continue;
                    }
                    let tier = if ws_state == "active" { 4 } else { 3 };
                    let ws_label = ws_title.as_deref().unwrap_or(&name);
                    items.push(StorageReclaimableItem {
                        id: stable_item_id(&art_path),
                        tier,
                        category: "build_artifact".to_string(),
                        label: format!("{ws_label} · {art_name}"),
                        path: art_path.to_string_lossy().into_owned(),
                        bytes: stats.bytes,
                        file_count: stats.file_count,
                        idle_days: idle_secs / 86_400.0,
                        workspace_id: ws.map(|w| w.id.as_str().to_string()),
                        workspace_title: ws_title.clone(),
                        repository: ws_repo.clone(),
                        artifact_type: Some(art_name.clone()),
                        auto_eligible: true,
                        reason: if ws_state == "active" {
                            format!("Untracked {art_name} in idle workspace")
                        } else {
                            format!("Untracked {art_name} in {ws_state} workspace (source kept)")
                        },
                    });
                }
            }
        }
    }

    sort_reclaimable_items(&mut items);

    let total_reclaimable_bytes: u64 = items.iter().map(|i| i.bytes).sum();
    let mut cat_map: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    for item in &items {
        let entry = cat_map.entry(item.category.clone()).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(item.bytes);
        entry.1 = entry.1.saturating_add(1);
    }
    let mut by_category: Vec<StorageCategoryTotal> = cat_map
        .into_iter()
        .map(|(category, (bytes, count))| StorageCategoryTotal {
            category,
            bytes,
            count,
        })
        .collect();
    by_category.sort_by(|a, b| {
        b.bytes
            .cmp(&a.bytes)
            .then_with(|| a.category.cmp(&b.category))
    });

    let items_by_id: HashMap<String, StorageReclaimableItem> =
        items.iter().map(|i| (i.id.clone(), i.clone())).collect();
    let wire_items = select_wire_items(&items, None, MAX_INVENTORY_ITEMS);

    let snapshot = StorageInventorySnapshot {
        scanned_at: Some(now_iso()),
        scan_duration_ms: Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)),
        scanning: false,
        total_reclaimable_bytes,
        active_workspaces_bytes,
        protected_dirty_count,
        protected_tracked_count,
        by_category,
        items: wire_items,
    };

    (snapshot, items, items_by_id)
}

/// Downsample raw persisted samples to at most `MAX_HISTORY_POINTS`, attach
/// smoothed per-point consumption rates for the chart's right axis, and
/// compute the summary consumption rate + predicted time to exhaustion via
/// linear regression over the recent window.
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
pub(crate) fn compute_rate_and_history(
    raw_samples: &[intent_store::DiskSpaceSampleRow],
    volume: Option<&StorageVolumeSnapshot>,
) -> (StorageRateSummary, Vec<StorageDiskSample>) {
    if raw_samples.is_empty() {
        return (
            StorageRateSummary {
                consumption_bytes_per_sec: 0.0,
                window_hours: 1.0,
                sample_count: 0,
                predicted_time_to_full_secs: None,
            },
            Vec::new(),
        );
    }

    let parsed: Vec<(f64, &intent_store::DiskSpaceSampleRow)> = raw_samples
        .iter()
        .filter_map(|s| parse_rfc3339_epoch_secs(&s.sampled_at).map(|t| (t, s)))
        .collect();

    if parsed.is_empty() {
        return (
            StorageRateSummary {
                consumption_bytes_per_sec: 0.0,
                window_hours: 1.0,
                sample_count: 0,
                predicted_time_to_full_secs: None,
            },
            Vec::new(),
        );
    }

    // Downsample evenly if more than MAX_HISTORY_POINTS.
    let stride = if parsed.len() > MAX_HISTORY_POINTS {
        (parsed.len() as f64 / MAX_HISTORY_POINTS as f64).ceil() as usize
    } else {
        1
    };
    let mut reduced: Vec<(f64, &intent_store::DiskSpaceSampleRow)> =
        parsed.iter().step_by(stride).copied().collect();
    if let Some(&last) = parsed.last() {
        if reduced.last().map(|(t, _)| *t) != Some(last.0) {
            reduced.push(last);
        }
    }

    let mut history = Vec::with_capacity(reduced.len());
    for i in 0..reduced.len() {
        let (t_now, row) = reduced[i];
        let local_rate = if i == 0 {
            None
        } else {
            let lookback = i.saturating_sub(3);
            let (t_prev, prev_row) = reduced[lookback];
            let dt = t_now - t_prev;
            if dt > 1.0 {
                // Positive rate = available space shrinking (disk being consumed).
                Some((prev_row.available_bytes as f64 - row.available_bytes as f64) / dt)
            } else {
                None
            }
        };
        history.push(StorageDiskSample {
            sampled_at: row.sampled_at.clone(),
            available_bytes: row.available_bytes,
            total_bytes: row.total_bytes,
            consumption_bytes_per_sec: local_rate,
        });
    }

    // Recent-window linear regression for summary rate + exhaustion prediction.
    let latest_t = parsed.last().map_or(0.0, |(t, _)| *t);
    let mut window_secs = 3600.0;
    let mut window_pts: Vec<(f64, f64)> = parsed
        .iter()
        .filter(|(t, _)| latest_t - *t <= window_secs)
        .map(|(t, r)| (*t, r.available_bytes as f64))
        .collect();
    if window_pts.len() < 2 {
        window_secs = 6.0 * 3600.0;
        window_pts = parsed
            .iter()
            .filter(|(t, _)| latest_t - *t <= window_secs)
            .map(|(t, r)| (*t, r.available_bytes as f64))
            .collect();
    }
    if window_pts.len() < 2 {
        window_pts = parsed
            .iter()
            .map(|(t, r)| (*t, r.available_bytes as f64))
            .collect();
        if let (Some(first), Some(last)) = (window_pts.first(), window_pts.last()) {
            window_secs = (last.0 - first.0).max(60.0);
        }
    }

    let rate = linear_regression_consumption_rate(&window_pts);
    let avail = volume
        .map(|v| v.available_bytes)
        .or_else(|| parsed.last().map(|(_, r)| r.available_bytes));
    let predicted_time_to_full_secs = if rate > RATE_NOISE_FLOOR_BYTES_PER_SEC {
        avail.map(|a| (a as f64 / rate).max(0.0).min(u64::MAX as f64) as u64)
    } else {
        None
    };

    (
        StorageRateSummary {
            consumption_bytes_per_sec: rate,
            window_hours: (window_secs / 3600.0).max(0.01),
            sample_count: window_pts.len() as u64,
            predicted_time_to_full_secs,
        },
        history,
    )
}

#[expect(clippy::cast_precision_loss)]
fn linear_regression_consumption_rate(points: &[(f64, f64)]) -> f64 {
    if points.len() < 2 {
        return 0.0;
    }
    let t0 = points[0].0;
    let n = points.len() as f64;
    let mut sum_x = 0.0;
    let mut sum_y = 0.0;
    for &(t, y) in points {
        sum_x += t - t0;
        sum_y += y;
    }
    let mean_x = sum_x / n;
    let mean_y = sum_y / n;
    let mut num = 0.0;
    let mut den = 0.0;
    for &(t, y) in points {
        let dx = (t - t0) - mean_x;
        let dy = y - mean_y;
        num += dx * dy;
        den += dx * dx;
    }
    if den <= 1.0 {
        return 0.0;
    }
    // Slope of available_bytes vs time is negative when consuming space.
    -(num / den)
}

// Internal-only containment gate: all operands stay verbatim on Windows so
// `starts_with` / `strip_prefix` match even when a nested path exceeds
// MAX_PATH, and no canonical path escapes this function.
#[expect(clippy::disallowed_methods)]
fn is_path_within_managed_roots(
    target: &Path,
    workspaces_root: Option<&Path>,
    data_dir: &Path,
    temp_roots: &[PathBuf],
) -> bool {
    let Ok(canon) = std::fs::canonicalize(target) else {
        return false;
    };
    if let Some(ws_root) = workspaces_root {
        if let Ok(ws_canon) = std::fs::canonicalize(ws_root) {
            if canon.starts_with(&ws_canon) && canon != ws_canon {
                return true;
            }
        }
    }
    if let Ok(data_canon) = std::fs::canonicalize(data_dir) {
        if canon.starts_with(&data_canon) && canon != data_canon {
            return true;
        }
    }
    for tr in temp_roots {
        if let Ok(tr_canon) = std::fs::canonicalize(tr) {
            if let Ok(rel) = canon.strip_prefix(&tr_canon) {
                if let Some(first) = rel.components().next() {
                    let top = first.as_os_str().to_string_lossy();
                    if is_intent_temp_name(&top) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn remove_path_safely(target: &Path, workspaces_root: Option<&Path>) -> std::io::Result<()> {
    let meta = std::fs::symlink_metadata(target)?;
    if !meta.is_dir() {
        return std::fs::remove_file(target);
    }
    // When removing a directory inside workspaces_root, rename to a `.deleting-`
    // sibling first so a crash mid-delete is swept cleanly on next boot.
    if let Some(ws_root) = workspaces_root {
        if target.starts_with(ws_root) && target.parent().is_some() {
            if let Some(parent) = target.parent() {
                let trash = parent.join(format!(
                    ".deleting-storage-{}",
                    uuid::Uuid::new_v4().simple()
                ));
                if std::fs::rename(target, &trash).is_ok() {
                    return std::fs::remove_dir_all(&trash);
                }
            }
        }
    }
    std::fs::remove_dir_all(target)
}

impl Services {
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn with_storage_temp_roots(self, roots: Vec<PathBuf>) -> Self {
        self.storage_guard.set_temp_roots_override(Some(roots));
        self
    }

    pub(crate) fn storage_policy(&self) -> StoragePolicy {
        let storage = self
            .settings_registry
            .as_deref()
            .map(|r| r.snapshot().effective.storage.clone())
            .unwrap_or_default();
        StoragePolicy {
            auto_cleanup_enabled: storage.auto_cleanup_enabled,
            low_space_threshold_gb: storage.low_space_threshold_gb,
            target_free_space_gb: storage.target_free_space_gb,
            predict_horizon_hours: storage.predict_horizon_hours,
            idle_artifact_age_hours: storage.idle_artifact_age_hours,
            auto_cleanup_include_archived_workspaces: storage
                .auto_cleanup_include_archived_workspaces,
        }
    }

    pub(crate) fn resolved_workspaces_root(&self) -> Option<PathBuf> {
        if let Some(ref root) = self.workspaces_root {
            return Some(root.clone());
        }
        let (root_pinned, location) = self.settings_registry.as_deref().map_or_else(
            || (false, String::new()),
            |r| {
                let snap = r.snapshot();
                (
                    snap.origin("workspaces.root") == Some(SettingOrigin::Flag),
                    snap.effective
                        .workspace
                        .worktrees_location
                        .clone()
                        .unwrap_or_default(),
                )
            },
        );
        try_workspaces_provisioning_parent(root_pinned, &location)
    }

    pub(crate) fn resolved_runner_work_dir(&self) -> Option<PathBuf> {
        let home = crate::settings_registry::current_home_dir();
        if let Some(registry) = self.settings_registry.as_deref() {
            return crate::try_runner_work_dir(&registry.snapshot(), home.as_deref());
        }
        let env_dir =
            std::env::var_os("INTENTD_EXECUTOR_WORK_DIR").map(|v| v.to_string_lossy().into_owned());
        intent_core::settings_file::resolve_remote_agents_work_dir(
            env_dir.as_deref(),
            None,
            home.as_deref(),
        )
        .ok()
        .flatten()
    }

    fn storage_data_dir(&self) -> &Path {
        &self.script_output_config.data_dir
    }

    /// Collect active workspace IDs (running/active agents or live scripts),
    /// active agent temp dirs, and active agent IDs.
    async fn collect_active_usage_guards(
        &self,
    ) -> (HashSet<String>, HashSet<PathBuf>, HashSet<String>) {
        let mut active_ws = HashSet::new();
        let mut active_tmp = HashSet::new();
        let mut active_agents = HashSet::new();
        let tmp_root = intent_core::agent_tmp::agent_tmp_root(self.storage_data_dir());
        if let Ok(workspaces) = self
            .store
            .list_workspaces(WorkspaceListFilter::WITH_ARCHIVED)
            .await
        {
            for ws in workspaces {
                if self
                    .ports
                    .runtime()
                    .workspace_any_script_running(self, &ws.id)
                {
                    active_ws.insert(ws.id.as_str().to_string());
                }
                if let Ok(agents) = self.store.list_active_agent_session_summaries(&ws.id).await {
                    for agent in agents {
                        if agent.is_active && agent.retired_at.is_none() {
                            active_ws.insert(ws.id.as_str().to_string());
                            active_agents.insert(agent.id.as_str().to_string());
                            let tmp = intent_core::agent_tmp::agent_dir_path(
                                &tmp_root,
                                agent.id.as_str(),
                            );
                            active_tmp.insert(intent_core::canonicalize(&tmp).unwrap_or(tmp));
                        }
                    }
                }
            }
        }
        (active_ws, active_tmp, active_agents)
    }

    async fn workspace_has_active_agent(&self, ws_id: &WorkspaceId) -> bool {
        self.store
            .list_active_agent_session_summaries(ws_id)
            .await
            .is_ok_and(|agents| {
                agents
                    .iter()
                    .any(|agent| agent.is_active && agent.retired_at.is_none())
            })
    }

    fn emit_storage_event(event_type: &str, data: serde_json::Value) -> NewEvent {
        NewEvent {
            workspace_id: WorkspaceId::from_string(String::new()),
            timestamp: now_iso(),
            event_type: event_type.to_string(),
            actor: system_actor(),
            session_id: None,
            correlation_id: None,
            parent_event_id: None,
            metadata: None,
            data,
        }
    }

    /// Trigger a single-flight background scan of Intent-managed storage.
    pub(crate) fn spawn_storage_scan_bg(&self, force: bool) -> StorageScanResponse {
        if !force {
            let stale = {
                let guard = self
                    .storage_guard
                    .state
                    .read()
                    .expect("storage guard poisoned");
                guard
                    .scanned_instant
                    .is_none_or(|t| t.elapsed() >= INVENTORY_STALE_AFTER)
            };
            if !stale {
                return StorageScanResponse {
                    scanning: self.storage_guard.scanning.load(Ordering::Acquire),
                    started: false,
                };
            }
        }
        if self
            .storage_guard
            .scanning
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return StorageScanResponse {
                scanning: true,
                started: false,
            };
        }
        let services = self.clone();
        intent_core::spawn_daemon(async move {
            let _ = services.run_storage_scan_now().await;
        });
        StorageScanResponse {
            scanning: true,
            started: true,
        }
    }

    /// Execute one full storage scan synchronously (used by background task,
    /// `storage.runCleanup`, and tests). Caller should coordinate `scanning`
    /// flag or let this method set/clear it cleanly.
    pub(crate) async fn run_storage_scan_now(&self) -> Result<StorageInventorySnapshot> {
        struct ResetFlag<'a>(&'a AtomicBool);
        impl Drop for ResetFlag<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        self.storage_guard.scanning.store(true, Ordering::Release);
        let _reset = ResetFlag(&self.storage_guard.scanning);

        let workspaces = self
            .store
            .list_workspaces(WorkspaceListFilter::ALL)
            .await
            .unwrap_or_default();
        let (active_workspace_ids, active_agent_tmp_dirs, active_agent_ids) =
            self.collect_active_usage_guards().await;
        let ws_root = self.resolved_workspaces_root();
        let runner_work_dir = self.resolved_runner_work_dir();
        let policy = self.storage_policy();
        let temp_roots = self.storage_guard.resolve_temp_roots();
        let data_dir = self.storage_data_dir().to_path_buf();

        let workspace_ids: Vec<WorkspaceId> = workspaces.iter().map(|w| w.id.clone()).collect();
        let mut agent_id_to_workspace_id = HashMap::new();
        let mut agent_tmp_name_to_workspace_id = HashMap::new();
        if !workspace_ids.is_empty() {
            let tmp_root = intent_core::agent_tmp::agent_tmp_root(&data_dir);
            if let Ok(agents_by_ws) = self
                .store
                .list_agent_session_summaries_by_workspace(&workspace_ids)
                .await
            {
                for (ws_id, agents) in agents_by_ws {
                    let ws_id_str = ws_id.as_str();
                    for agent in agents {
                        let agent_id_str = agent.id.as_str();
                        agent_id_to_workspace_id
                            .insert(agent_id_str.to_string(), ws_id_str.to_string());
                        if let Some(tmp_name) =
                            intent_core::agent_tmp::agent_dir_path(&tmp_root, agent_id_str)
                                .file_name()
                                .and_then(|n| n.to_str())
                        {
                            agent_tmp_name_to_workspace_id
                                .insert(tmp_name.to_string(), ws_id_str.to_string());
                        }
                    }
                }
            }
        }

        let volume = ws_root
            .as_deref()
            .or(Some(data_dir.as_path()))
            .and_then(sample_volume_for_root);

        let (snapshot, all_items, by_id) = tokio::task::spawn_blocking(move || {
            run_blocking_scan(&ScanInputs {
                workspaces_root: ws_root,
                runner_work_dir,
                data_dir,
                temp_roots,
                workspaces,
                active_workspace_ids,
                active_agent_tmp_dirs,
                active_agent_ids,
                agent_id_to_workspace_id,
                agent_tmp_name_to_workspace_id,
                policy,
            })
        })
        .await
        .map_err(|e| Error::Internal(format!("storage scan task failed: {e}")))?;

        {
            let mut guard = self
                .storage_guard
                .state
                .write()
                .expect("storage guard poisoned");
            guard.inventory = snapshot.clone();
            guard.all_items = all_items;
            guard.items_by_id = by_id;
            guard.scanned_instant = Some(Instant::now());
            if volume.is_some() {
                guard.latest_volume.clone_from(&volume);
            }
        }

        publish_event(
            self.event_bus.as_ref(),
            Self::emit_storage_event(
                STORAGE_UPDATED,
                serde_json::json!({
                    "scannedAt": snapshot.scanned_at,
                    "totalReclaimableBytes": snapshot.total_reclaimable_bytes,
                    "availableBytes": volume.as_ref().map(|v| v.available_bytes),
                }),
            ),
        )
        .await;

        Ok(snapshot)
    }

    /// `storage.status` (§5.61).
    pub(crate) async fn storage_status_op(
        &self,
        range_hours: Option<u32>,
        category: Option<String>,
        limit: Option<u32>,
    ) -> Result<StorageStatusResponse> {
        Self::require_administrator("storage.status")?;
        let hours = range_hours.unwrap_or(24);
        if !(1..=720).contains(&hours) {
            return Err(Error::InvalidParams(format!(
                "rangeHours must be between 1 and 720 (got {hours})"
            )));
        }
        let effective_limit = match limit {
            None => MAX_INVENTORY_ITEMS,
            Some(n) if (1..=MAX_INVENTORY_ITEMS).contains(&(n as usize)) => n as usize,
            Some(n) => {
                return Err(Error::InvalidParams(format!(
                    "limit must be between 1 and {MAX_INVENTORY_ITEMS} (got {n})"
                )));
            }
        };
        let normalized_category = category
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "all");

        let cutoff = time::OffsetDateTime::now_utc() - time::Duration::hours(i64::from(hours));
        let since_iso = cutoff
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string());

        let samples = self
            .store
            .list_disk_space_samples_since(&since_iso, 10_000)
            .await?;
        let recent_cleanups = self
            .store
            .list_recent_storage_cleanups(MAX_RECENT_CLEANUPS)
            .await?;

        // Read cached volume/inventory without blocking on filesystem walks.
        let (mut volume, mut inventory, needs_bg_scan) = {
            let guard = self
                .storage_guard
                .state
                .read()
                .expect("storage guard poisoned");
            let stale = guard
                .scanned_instant
                .is_none_or(|t| t.elapsed() >= INVENTORY_STALE_AFTER);
            let mut inv = guard.inventory.clone();
            inv.items = select_wire_items(&guard.all_items, normalized_category, effective_limit);
            (guard.latest_volume.clone(), inv, stale)
        };

        if volume.is_none() {
            if let Some(last) = samples.last() {
                volume = Some(StorageVolumeSnapshot {
                    mount_point: last.mount_point.clone(),
                    available_bytes: last.available_bytes,
                    total_bytes: last.total_bytes,
                    used_bytes: last.total_bytes.saturating_sub(last.available_bytes),
                    sampled_at: last.sampled_at.clone(),
                });
            }
        }

        if needs_bg_scan {
            let scan_res = self.spawn_storage_scan_bg(false);
            inventory.scanning = scan_res.scanning;
        } else {
            inventory.scanning = self.storage_guard.scanning.load(Ordering::Acquire);
        }

        // Reflect current autoCleanupIncludeArchivedWorkspaces policy on Tier 5 items.
        let policy = self.storage_policy();
        for item in &mut inventory.items {
            if item.tier == 5 {
                item.auto_eligible = policy.auto_cleanup_include_archived_workspaces;
            }
        }

        let (rate, history) = compute_rate_and_history(&samples, volume.as_ref());

        Ok(StorageStatusResponse {
            volume,
            rate,
            history,
            inventory,
            recent_cleanups,
        })
    }

    /// `storage.scan` (§5.61).
    pub(crate) fn storage_scan_op(&self, force: bool) -> Result<StorageScanResponse> {
        Self::require_administrator("storage.scan")?;
        Ok(self.spawn_storage_scan_bg(force))
    }

    /// `storage.delete` (§5.61).
    pub(crate) async fn storage_delete_op(
        &self,
        item_ids: Vec<String>,
    ) -> Result<StorageDeleteResponse> {
        Self::require_administrator("storage.delete")?;
        if item_ids.is_empty() || item_ids.len() > MAX_DELETE_BATCH {
            return Err(Error::InvalidParams(format!(
                "itemIds must contain between 1 and {MAX_DELETE_BATCH} items"
            )));
        }
        self.delete_items_with_trigger(&item_ids, "manual", None)
            .await
    }

    async fn delete_items_with_trigger(
        &self,
        item_ids: &[String],
        trigger: &str,
        target_free_bytes: Option<u64>,
    ) -> Result<StorageDeleteResponse> {
        let (items, scan_cutoff): (
            Vec<(String, Option<StorageReclaimableItem>)>,
            Option<time::OffsetDateTime>,
        ) = {
            let guard = self
                .storage_guard
                .state
                .read()
                .expect("storage guard poisoned");
            let cutoff = guard.inventory.scanned_at.as_deref().and_then(|s| {
                time::OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok()
            });
            let list = item_ids
                .iter()
                .map(|id| (id.clone(), guard.items_by_id.get(id).cloned()))
                .collect();
            (list, cutoff)
        };

        let (active_ws, active_tmp, active_agents) = self.collect_active_usage_guards().await;
        let ws_root = self.resolved_workspaces_root();
        let data_dir = self.storage_data_dir().to_path_buf();
        let temp_roots = self.storage_guard.resolve_temp_roots();

        let mut deleted = Vec::new();
        let mut failed = Vec::new();
        let mut deleted_ids = HashSet::new();
        let mut total_bytes_freed: u64 = 0;

        for (id, maybe_item) in items {
            if let Some(target_free) = target_free_bytes {
                let current_avail = ws_root
                    .as_deref()
                    .or(Some(data_dir.as_path()))
                    .and_then(sample_volume_for_root)
                    .map(|v| v.available_bytes);
                if current_avail.is_some_and(|avail| avail >= target_free) {
                    break;
                }
            }

            let Some(item) = maybe_item else {
                failed.push(StorageCleanupFailure {
                    id,
                    path: String::new(),
                    error: "item not found in current inventory; re-scan first".to_string(),
                });
                continue;
            };

            let target = PathBuf::from(&item.path);
            if !target.exists() {
                deleted_ids.insert(id.clone());
                continue;
            }

            if !is_path_within_managed_roots(&target, ws_root.as_deref(), &data_dir, &temp_roots) {
                failed.push(StorageCleanupFailure {
                    id,
                    path: item.path,
                    error: "refused: path is outside Intent-managed directories".to_string(),
                });
                continue;
            }

            let is_per_agent_item =
                matches!(item.category.as_str(), "agent_tmp" | "daemon_agent_logs");
            if !is_per_agent_item {
                if let Some(ref ws_id) = item.workspace_id {
                    if active_ws.contains(ws_id) {
                        failed.push(StorageCleanupFailure {
                            id,
                            path: item.path,
                            error:
                                "refused: workspace currently has active agents or running scripts"
                                    .to_string(),
                        });
                        continue;
                    }
                }
            }
            if item.category == "daemon_agent_logs"
                && target
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|agent_id| active_agents.contains(agent_id))
            {
                failed.push(StorageCleanupFailure {
                    id,
                    path: item.path,
                    error: "refused: log directory belongs to an active agent".to_string(),
                });
                continue;
            }
            if let Ok(canon) = intent_core::canonicalize(&target) {
                if active_tmp.contains(&canon) {
                    failed.push(StorageCleanupFailure {
                        id,
                        path: item.path,
                        error: "refused: temp directory belongs to an active agent".to_string(),
                    });
                    continue;
                }
            }

            // Coordinate with script-start admission for every workspace-scoped
            // deletion (including `archived_workspace`) so a script or agent
            // cannot become active between the check and removal.
            let _script_guard = if is_per_agent_item {
                None
            } else if let Some(ref ws_id_str) = item.workspace_id {
                let ws_id = WorkspaceId::from(ws_id_str.clone());
                let Some(guard) = self
                    .ports
                    .runtime()
                    .try_guard_workspace_no_running_scripts(self, &ws_id)
                    .await
                else {
                    failed.push(StorageCleanupFailure {
                        id,
                        path: item.path,
                        error: "refused: workspace currently has running scripts".to_string(),
                    });
                    continue;
                };
                if self.workspace_has_active_agent(&ws_id).await {
                    failed.push(StorageCleanupFailure {
                        id,
                        path: item.path,
                        error: "refused: workspace currently has active agents".to_string(),
                    });
                    continue;
                }
                Some(guard)
            } else {
                None
            };

            // Re-verify git safety before deleting!
            if item.category == "build_artifact" {
                if let Some(ref root) = ws_root {
                    let t_clone = target.clone();
                    let r_clone = root.clone();
                    let untracked = tokio::task::spawn_blocking(move || {
                        is_artifact_untracked(&t_clone, &r_clone)
                    })
                    .await
                    .unwrap_or(false);
                    if !untracked {
                        failed.push(StorageCleanupFailure {
                            id,
                            path: item.path,
                            error:
                                "refused: directory contains git-tracked files or a git repository"
                                    .to_string(),
                        });
                        continue;
                    }
                }
            } else if matches!(
                item.category.as_str(),
                "archived_workspace" | "orphaned_workspace"
            ) {
                let t_clone = target.clone();
                let clean = tokio::task::spawn_blocking(move || {
                    git_workspace_is_clean(&t_clone).unwrap_or(false)
                })
                .await
                .unwrap_or(false);
                if !clean {
                    failed.push(StorageCleanupFailure {
                        id,
                        path: item.path,
                        error: "refused: workspace now has uncommitted or unpushed work"
                            .to_string(),
                    });
                    continue;
                }
            }

            // Execute removal.
            let removal_res: Result<()> = if item.category == "archived_workspace"
                && item.workspace_id.is_some()
            {
                let ws_id = WorkspaceId::from(item.workspace_id.clone().unwrap());
                let Some(cutoff) = scan_cutoff else {
                    failed.push(StorageCleanupFailure {
                        id,
                        path: item.path,
                        error: "refused: inventory scan timestamp unavailable; re-scan first"
                            .to_string(),
                    });
                    continue;
                };
                // Use the automatic-retire path so archive eligibility is
                // revalidated under `archive_fence` and an unarchived or
                // reopened workspace is never archived or purged.
                match self.auto_retire_attempt(ws_id, cutoff).await {
                    Ok(crate::retire::RetireAttempt::Retired(_)) => Ok(()),
                    Ok(crate::retire::RetireAttempt::NoLongerDue) => Err(Error::InvalidInput(
                        "refused: workspace is no longer archived or has new work".to_string(),
                    )),
                    Ok(crate::retire::RetireAttempt::RemoteAgentsPending) => {
                        Err(Error::InvalidInput(
                            "refused: workspace has active remote agents".to_string(),
                        ))
                    }
                    Err(e) => Err(e),
                }
            } else if item.category == "repo_cache" {
                let Some(cache_root) = ws_root.as_ref().map(|r| r.join(".repo-cache")) else {
                    failed.push(StorageCleanupFailure {
                        id,
                        path: item.path,
                        error: "refused: workspaces root unavailable for repo cache eviction"
                            .to_string(),
                    });
                    continue;
                };
                let slot = target.strip_prefix(&cache_root).ok().and_then(|rel| {
                    let mut comps = rel.components();
                    let owner = comps.next()?.as_os_str().to_str()?.to_string();
                    let repo = comps.next()?.as_os_str().to_str()?.to_string();
                    if comps.next().is_some() {
                        return None;
                    }
                    Some(intent_git::repo_cache::upkeep::CacheSlot {
                        owner,
                        repo,
                        path: target.clone(),
                    })
                });
                let Some(slot) = slot else {
                    failed.push(StorageCleanupFailure {
                        id,
                        path: item.path,
                        error: "refused: invalid repo cache slot path".to_string(),
                    });
                    continue;
                };
                match intent_git::repo_cache::upkeep::evict_cached_repo(
                    &cache_root,
                    &slot,
                    Duration::from_secs(60),
                )
                .await
                {
                    Ok(intent_git::repo_cache::upkeep::EvictOutcome::Evicted) => Ok(()),
                    Ok(intent_git::repo_cache::upkeep::EvictOutcome::Busy) => {
                        Err(Error::InvalidInput(
                            "refused: repo cache slot is currently in use".to_string(),
                        ))
                    }
                    Ok(intent_git::repo_cache::upkeep::EvictOutcome::RecentlyUsed) => {
                        Err(Error::InvalidInput(
                            "refused: repo cache slot was recently used".to_string(),
                        ))
                    }
                    Err(e) => Err(e),
                }
            } else {
                let t_clone = target.clone();
                let ws_root_clone = ws_root.clone();
                tokio::task::spawn_blocking(move || {
                    remove_path_safely(&t_clone, ws_root_clone.as_deref())
                })
                .await
                .map_err(|e| Error::Internal(format!("remove task failed: {e}")))
                .and_then(|r| r.map_err(|e| Error::Internal(format!("failed to remove path: {e}"))))
            };

            match removal_res {
                Ok(()) => {
                    total_bytes_freed = total_bytes_freed.saturating_add(item.bytes);
                    deleted_ids.insert(id.clone());
                    let entry = StorageCleanupLogEntry {
                        id: format!("cln-{}", uuid::Uuid::new_v4().simple()),
                        deleted_at: now_iso(),
                        path: item.path.clone(),
                        category: item.category.clone(),
                        tier: item.tier,
                        bytes_freed: item.bytes,
                        trigger: trigger.to_string(),
                    };
                    let _ = self.store.record_storage_cleanup(&entry).await;
                    deleted.push(StorageCleanupItemResult {
                        id,
                        path: item.path,
                        bytes_freed: item.bytes,
                    });
                }
                Err(e) => {
                    failed.push(StorageCleanupFailure {
                        id,
                        path: item.path,
                        error: e.to_string(),
                    });
                }
            }
        }

        // Update cached inventory & volume snapshot.
        let volume = ws_root
            .as_deref()
            .or(Some(data_dir.as_path()))
            .and_then(sample_volume_for_root);

        if !deleted_ids.is_empty() {
            let total_reclaimable = {
                let mut guard = self
                    .storage_guard
                    .state
                    .write()
                    .expect("storage guard poisoned");
                for id in &deleted_ids {
                    guard.items_by_id.remove(id);
                }
                guard.all_items.retain(|i| !deleted_ids.contains(&i.id));
                guard.inventory.items =
                    select_wire_items(&guard.all_items, None, MAX_INVENTORY_ITEMS);
                guard.inventory.total_reclaimable_bytes =
                    guard.items_by_id.values().map(|i| i.bytes).sum();

                let mut cat_map: BTreeMap<String, (u64, u64)> = BTreeMap::new();
                for item in guard.items_by_id.values() {
                    let e = cat_map.entry(item.category.clone()).or_insert((0, 0));
                    e.0 = e.0.saturating_add(item.bytes);
                    e.1 = e.1.saturating_add(1);
                }
                let mut by_cat: Vec<StorageCategoryTotal> = cat_map
                    .into_iter()
                    .map(|(category, (bytes, count))| StorageCategoryTotal {
                        category,
                        bytes,
                        count,
                    })
                    .collect();
                by_cat.sort_by(|a, b| {
                    b.bytes
                        .cmp(&a.bytes)
                        .then_with(|| a.category.cmp(&b.category))
                });
                guard.inventory.by_category = by_cat;
                if volume.is_some() {
                    guard.latest_volume.clone_from(&volume);
                }
                guard.inventory.total_reclaimable_bytes
            };

            if !deleted.is_empty() {
                publish_event(
                    self.event_bus.as_ref(),
                    Self::emit_storage_event(
                        STORAGE_CLEANUP_COMPLETED,
                        serde_json::json!({
                            "trigger": trigger,
                            "itemsDeleted": deleted.len(),
                            "totalBytesFreed": total_bytes_freed,
                            "availableBytes": volume.as_ref().map(|v| v.available_bytes),
                        }),
                    ),
                )
                .await;
            }
            publish_event(
                self.event_bus.as_ref(),
                Self::emit_storage_event(
                    STORAGE_UPDATED,
                    serde_json::json!({
                        "totalReclaimableBytes": total_reclaimable,
                        "availableBytes": volume.as_ref().map(|v| v.available_bytes),
                    }),
                ),
            )
            .await;
        }

        Ok(StorageDeleteResponse {
            deleted,
            failed,
            total_bytes_freed,
        })
    }

    /// `storage.runCleanup` (§5.61).
    pub(crate) async fn storage_run_cleanup_op(
        &self,
        dry_run: bool,
        include_archived_workspaces: Option<bool>,
    ) -> Result<StorageRunCleanupResponse> {
        Self::require_administrator("storage.runCleanup")?;
        let policy = self.storage_policy();
        let include_archived =
            include_archived_workspaces.unwrap_or(policy.auto_cleanup_include_archived_workspaces);

        // Ensure we have a reasonably fresh inventory before selecting items.
        let needs_scan = {
            let guard = self
                .storage_guard
                .state
                .read()
                .expect("storage guard poisoned");
            guard
                .scanned_instant
                .is_none_or(|t| t.elapsed() >= INVENTORY_STALE_AFTER)
        };
        if needs_scan {
            let _ = self.run_storage_scan_now().await?;
        }

        let candidates: Vec<StorageReclaimableItem> = {
            let guard = self
                .storage_guard
                .state
                .read()
                .expect("storage guard poisoned");
            guard
                .all_items
                .iter()
                .filter(|item| item.tier < 5 || include_archived)
                .cloned()
                .collect()
        };

        let ws_root = self.resolved_workspaces_root();
        let volume = ws_root
            .as_deref()
            .or(Some(self.storage_data_dir()))
            .and_then(sample_volume_for_root);

        let target_free_bytes = u64::from(policy.target_free_space_gb)
            .max(u64::from(policy.low_space_threshold_gb))
            .saturating_mul(GIB);
        let available_bytes = volume.as_ref().map(|v| v.available_bytes);

        // Target already met (or volume space unavailable): nothing to delete.
        let Some(avail) = available_bytes else {
            return Ok(StorageRunCleanupResponse {
                dry_run,
                deleted: Vec::new(),
                total_bytes_freed: 0,
                remaining_available_bytes: None,
            });
        };
        if avail >= target_free_bytes {
            return Ok(StorageRunCleanupResponse {
                dry_run,
                deleted: Vec::new(),
                total_bytes_freed: 0,
                remaining_available_bytes: Some(avail),
            });
        }

        let needed = target_free_bytes.saturating_sub(avail);

        if dry_run {
            let mut planned = Vec::new();
            let mut planned_bytes: u64 = 0;
            for item in candidates.iter().take(MAX_DELETE_BATCH) {
                planned.push(StorageCleanupItemResult {
                    id: item.id.clone(),
                    path: item.path.clone(),
                    bytes_freed: item.bytes,
                });
                planned_bytes = planned_bytes.saturating_add(item.bytes);
                if planned_bytes >= needed {
                    break;
                }
            }
            return Ok(StorageRunCleanupResponse {
                dry_run: true,
                deleted: planned,
                total_bytes_freed: planned_bytes,
                remaining_available_bytes: Some(avail.saturating_add(planned_bytes)),
            });
        }

        let ids: Vec<String> = candidates
            .into_iter()
            .take(MAX_DELETE_BATCH)
            .map(|c| c.id)
            .collect();
        if ids.is_empty() {
            return Ok(StorageRunCleanupResponse {
                dry_run: false,
                deleted: Vec::new(),
                total_bytes_freed: 0,
                remaining_available_bytes: Some(avail),
            });
        }

        let res = self
            .delete_items_with_trigger(&ids, "manual", Some(target_free_bytes))
            .await?;
        let post_volume = ws_root
            .as_deref()
            .or(Some(self.storage_data_dir()))
            .and_then(sample_volume_for_root);
        Ok(StorageRunCleanupResponse {
            dry_run: false,
            deleted: res.deleted,
            total_bytes_freed: res.total_bytes_freed,
            remaining_available_bytes: post_volume.map(|v| v.available_bytes),
        })
    }

    /// Record one volume disk sample, emit `storage:updated` on pressure-state
    /// changes, and evaluate proactive cleanup triggers.
    pub(crate) async fn run_storage_monitor_tick(&self) -> Result<()> {
        let ws_root = self.resolved_workspaces_root();
        let Some(volume) = ws_root
            .as_deref()
            .or(Some(self.storage_data_dir()))
            .and_then(sample_volume_for_root)
        else {
            return Ok(());
        };

        self.store
            .record_disk_space_sample(
                &volume.sampled_at,
                volume.available_bytes,
                volume.total_bytes,
                volume.mount_point.as_deref(),
            )
            .await?;

        // Retention prune (30d samples, 90d cleanup audit).
        let now = time::OffsetDateTime::now_utc();
        if let Ok(sample_cutoff) = (now - time::Duration::days(SAMPLE_RETENTION_DAYS))
            .format(&time::format_description::well_known::Rfc3339)
        {
            let _ = self
                .store
                .prune_disk_space_samples_before(&sample_cutoff)
                .await;
        }
        if let Ok(log_cutoff) = (now - time::Duration::days(CLEANUP_LOG_RETENTION_DAYS))
            .format(&time::format_description::well_known::Rfc3339)
        {
            let _ = self
                .store
                .prune_storage_cleanup_log_before(&log_cutoff)
                .await;
        }

        let policy = self.storage_policy();
        let low_threshold_bytes = u64::from(policy.low_space_threshold_gb).saturating_mul(GIB);
        let target_free_bytes = u64::from(policy.target_free_space_gb)
            .max(u64::from(policy.low_space_threshold_gb))
            .saturating_mul(GIB);
        let horizon_secs = u64::from(policy.predict_horizon_hours).saturating_mul(3600);

        let since = (now - time::Duration::hours(6))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string());
        let recent = self
            .store
            .list_disk_space_samples_since(&since, 256)
            .await
            .unwrap_or_default();
        let (rate, _) = compute_rate_and_history(&recent, Some(&volume));

        let pressure = if volume.available_bytes < low_threshold_bytes {
            StoragePressureState::LowSpace
        } else if rate
            .predicted_time_to_full_secs
            .is_some_and(|secs| secs <= horizon_secs)
        {
            StoragePressureState::PredictedExhaustion
        } else {
            StoragePressureState::Normal
        };

        let (pressure_changed, total_reclaimable_bytes) = {
            let mut guard = self
                .storage_guard
                .state
                .write()
                .expect("storage guard poisoned");
            guard.latest_volume = Some(volume.clone());
            let changed = guard.last_pressure_state != Some(pressure);
            guard.last_pressure_state = Some(pressure);
            (changed, guard.inventory.total_reclaimable_bytes)
        };

        // Emit `storage:updated` whenever disk pressure state changes,
        // independently of whether automatic cleanup is enabled.
        if pressure_changed {
            publish_event(
                self.event_bus.as_ref(),
                Self::emit_storage_event(
                    STORAGE_UPDATED,
                    serde_json::json!({
                        "totalReclaimableBytes": total_reclaimable_bytes,
                        "availableBytes": volume.available_bytes,
                        "consumptionBytesPerSec": rate.consumption_bytes_per_sec,
                    }),
                ),
            )
            .await;
        }

        if !policy.auto_cleanup_enabled {
            return Ok(());
        }

        let trigger = match pressure {
            StoragePressureState::LowSpace => Some("auto_low_space"),
            StoragePressureState::PredictedExhaustion => Some("auto_predicted"),
            StoragePressureState::Normal => None,
        };

        let Some(trigger_name) = trigger else {
            return Ok(());
        };

        tracing::info!(
            trigger = trigger_name,
            available_bytes = volume.available_bytes,
            low_threshold_bytes,
            target_free_bytes,
            "storage guard: proactive cleanup triggered"
        );

        let _ = self.run_storage_scan_now().await?;

        let candidates: Vec<String> = {
            let guard = self
                .storage_guard
                .state
                .read()
                .expect("storage guard poisoned");
            guard
                .all_items
                .iter()
                .filter(|item| item.tier < 5 || policy.auto_cleanup_include_archived_workspaces)
                .take(MAX_DELETE_BATCH)
                .map(|item| item.id.clone())
                .collect()
        };

        let effective_target =
            if trigger_name == "auto_predicted" && volume.available_bytes >= target_free_bytes {
                // Even when above target_free_bytes, predictive trigger frees at
                // least one headroom step (target - low, min 5 GiB) to stay ahead.
                let step = target_free_bytes
                    .saturating_sub(low_threshold_bytes)
                    .max(5 * GIB);
                volume.available_bytes.saturating_add(step)
            } else {
                target_free_bytes
            };

        if !candidates.is_empty() {
            let res = self
                .delete_items_with_trigger(&candidates, trigger_name, Some(effective_target))
                .await?;
            tracing::info!(
                trigger = trigger_name,
                deleted_count = res.deleted.len(),
                bytes_freed = res.total_bytes_freed,
                "storage guard: proactive cleanup completed"
            );
        }

        Ok(())
    }

    /// Spawn the desktop background storage sampler + proactive cleanup loop.
    #[must_use]
    pub fn spawn_storage_monitor_loop(&self) -> tokio::task::JoinHandle<()> {
        let services = self.clone();
        intent_core::spawn_daemon(async move {
            // Record one initial sample shortly after boot.
            if let Err(e) = services.run_storage_monitor_tick().await {
                tracing::debug!(error = %e, "storage monitor initial tick failed");
            }
            let mut tick = tokio::time::interval_at(
                tokio::time::Instant::now() + SAMPLE_INTERVAL,
                SAMPLE_INTERVAL,
            );
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                if let Err(e) = services.run_storage_monitor_tick().await {
                    tracing::warn!(error = %e, "storage monitor tick failed");
                }
            }
        })
    }
}

#[cfg(test)]
mod runner_work_dir_guard_tests {
    use super::*;

    #[test]
    fn storage_guard_skips_overlapping_runner_work_dir_and_marker_dirs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ws_root = dir.path().join("workspaces");
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&data_dir).unwrap();

        // Case 1: runner_work_dir nested directly inside workspaces_root with a
        // large build artifact directory (would otherwise be Tier 3 auto-deleted).
        let nested_runner = ws_root.join("runner-work");
        let nested_art = nested_runner
            .join("deadbeef")
            .join("0123456789ab")
            .join("work")
            .join("target");
        std::fs::create_dir_all(&nested_art).unwrap();
        std::fs::write(nested_art.join("big.bin"), vec![0u8; 2 * 1024 * 1024]).unwrap();

        // Case 2: a leftover 8-hex credential dir directly in workspaces_root
        // with a `.agent` marker (not matching runner_work_dir, caught by heuristic).
        let marker_cred = ws_root.join("cafebabe");
        let marker_agent = marker_cred.join("fedcba987654");
        let marker_art = marker_agent.join("work").join("node_modules");
        std::fs::create_dir_all(&marker_art).unwrap();
        std::fs::write(marker_agent.join(".agent"), "agent-1").unwrap();
        std::fs::write(marker_art.join("pkg.bin"), vec![0u8; 2 * 1024 * 1024]).unwrap();

        // Case 3: a leftover 8-hex credential dir with only `homes/<id>/.home`
        // (caught by the `homes/` branch of `looks_like_runner_dir`).
        let homes_cred = ws_root.join("0123abcd");
        let homes_dir = homes_cred.join("homes").join("home-1");
        let homes_art = homes_dir.join("work").join("dist");
        std::fs::create_dir_all(&homes_art).unwrap();
        std::fs::write(homes_dir.join(".home"), "home-1").unwrap();
        std::fs::write(homes_art.join("bundle.bin"), vec![0u8; 2 * 1024 * 1024]).unwrap();

        // Case 4: runner_work_dir nested inside a KNOWN archived workspace dir
        // must still protect that directory from cleanup.
        let archived_ws_dir = ws_root.join("ws-archived");
        let runner_in_ws = archived_ws_dir.join("runner");
        let ws_art = runner_in_ws.join("target");
        std::fs::create_dir_all(&ws_art).unwrap();
        std::fs::write(ws_art.join("a.bin"), vec![0u8; 2 * 1024 * 1024]).unwrap();

        // Case 5: default `<workspaces_root>/w` runner base with checkouts AND
        // another former nested runner base, both still protected even after
        // `runner_work_dir` has moved away to an unrelated directory.
        let default_w_agent = ws_root.join("w").join("11223344").join("aabbccddeeff");
        let default_w_art = default_w_agent.join("work").join("target");
        std::fs::create_dir_all(&default_w_art).unwrap();
        std::fs::write(default_w_agent.join(".agent"), "agent-w").unwrap();
        std::fs::write(default_w_art.join("w.bin"), vec![0u8; 2 * 1024 * 1024]).unwrap();

        let old_nested_base = ws_root.join("old-runner-base");
        let old_nested_agent = old_nested_base.join("55667788").join("112233445566");
        let old_nested_art = old_nested_agent.join("work").join("target");
        std::fs::create_dir_all(&old_nested_art).unwrap();
        std::fs::write(old_nested_agent.join(".agent"), "agent-old").unwrap();
        std::fs::write(old_nested_art.join("old.bin"), vec![0u8; 2 * 1024 * 1024]).unwrap();
        let archived_ws = Workspace {
            id: WorkspaceId::from("ws-archived"),
            title: "Archived".to_string(),
            status: WorkspaceStatus::Archived,
            archived: true,
            updated_at: "2020-01-01T00:00:00Z".to_string(),
            ..Default::default()
        };

        let (inv, _, _) = run_blocking_scan(&ScanInputs {
            workspaces_root: Some(ws_root.clone()),
            runner_work_dir: Some(nested_runner),
            data_dir: data_dir.clone(),
            temp_roots: vec![],
            workspaces: vec![],
            active_workspace_ids: HashSet::new(),
            active_agent_ids: HashSet::new(),
            active_agent_tmp_dirs: HashSet::new(),
            agent_id_to_workspace_id: HashMap::new(),
            agent_tmp_name_to_workspace_id: HashMap::new(),
            policy: StoragePolicy {
                auto_cleanup_enabled: false,
                low_space_threshold_gb: 20,
                target_free_space_gb: 40,
                predict_horizon_hours: 24,
                idle_artifact_age_hours: 24,
                auto_cleanup_include_archived_workspaces: true,
            },
        });
        // Case 1, 2, 3, 5 must produce zero items (ws-archived is only tested in scan 2).
        for item in &inv.items {
            assert!(
                !item.path.contains("runner-work")
                    && !item.path.contains("cafebabe")
                    && !item.path.contains("0123abcd")
                    && !item.path.contains("11223344")
                    && !item.path.contains("old-runner-base"),
                "runner dir flagged by storage guard: {item:?}"
            );
        }

        let (inv2, _, _) = run_blocking_scan(&ScanInputs {
            workspaces_root: Some(ws_root),
            runner_work_dir: Some(runner_in_ws),
            data_dir,
            temp_roots: vec![],
            workspaces: vec![archived_ws],
            active_workspace_ids: HashSet::new(),
            active_agent_ids: HashSet::new(),
            active_agent_tmp_dirs: HashSet::new(),
            agent_id_to_workspace_id: HashMap::new(),
            agent_tmp_name_to_workspace_id: HashMap::new(),
            policy: StoragePolicy {
                auto_cleanup_enabled: false,
                low_space_threshold_gb: 20,
                target_free_space_gb: 40,
                predict_horizon_hours: 24,
                idle_artifact_age_hours: 24,
                auto_cleanup_include_archived_workspaces: true,
            },
        });
        assert!(
            inv2.items
                .iter()
                .all(|item| !item.path.contains("ws-archived")),
            "known workspace enclosing runner_work_dir must never be cleaned: {:?}",
            inv2.items
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{
        format_git_remote_repository, select_wire_items, sort_reclaimable_items, strip_git_suffix,
        StorageReclaimableItem,
    };

    fn make_item(id: &str, tier: u8, category: &str, bytes: u64) -> StorageReclaimableItem {
        StorageReclaimableItem {
            id: id.to_string(),
            tier,
            category: category.to_string(),
            label: id.to_string(),
            path: format!("/tmp/{category}/{id}"),
            bytes,
            file_count: 1,
            idle_days: 2.0,
            workspace_id: None,
            workspace_title: None,
            repository: None,
            artifact_type: None,
            auto_eligible: true,
            reason: "test".to_string(),
        }
    }

    #[test]
    fn select_wire_items_fairly_allocates_across_categories_when_tier1_saturates() {
        let mut all = Vec::new();
        for i in 0..1_473 {
            all.push(make_item(&format!("os-{i:04}"), 1, "os_temp", 8 * 1024));
        }
        for i in 0..43 {
            all.push(make_item(
                &format!("tmp-{i:02}"),
                1,
                "agent_tmp",
                32 * 1024 * 1024,
            ));
        }
        for i in 0..13 {
            all.push(make_item(
                &format!("rc-{i:02}"),
                2,
                "repo_cache",
                512 * 1024 * 1024,
            ));
        }
        for i in 0u64..147 {
            all.push(make_item(
                &format!("ba-{i:03}"),
                3,
                "build_artifact",
                (i + 1) * 100 * 1024 * 1024,
            ));
        }
        for i in 0..31 {
            all.push(make_item(
                &format!("aw-{i:02}"),
                5,
                "archived_workspace",
                1024 * 1024 * 1024,
            ));
        }
        sort_reclaimable_items(&mut all);

        let wire = select_wire_items(&all, None, 200);
        assert_eq!(wire.len(), 200);

        let count_cat = |cat: &str| wire.iter().filter(|i| i.category == cat).count();
        assert_eq!(count_cat("repo_cache"), 13);
        assert_eq!(count_cat("archived_workspace"), 31);
        assert_eq!(count_cat("agent_tmp"), 43);
        assert_eq!(count_cat("build_artifact"), 57);
        assert_eq!(count_cat("os_temp"), 56);

        // Largest build artifacts are retained and overall ordering stays tier ASC, bytes DESC.
        let largest_ba = wire
            .iter()
            .find(|i| i.category == "build_artifact")
            .expect("build_artifact must be present");
        assert_eq!(largest_ba.id, "ba-146");
        for pair in wire.windows(2) {
            assert!(
                (
                    pair[0].tier,
                    std::cmp::Reverse(pair[0].bytes),
                    &pair[0].path
                ) <= (
                    pair[1].tier,
                    std::cmp::Reverse(pair[1].bytes),
                    &pair[1].path
                )
            );
        }

        // Category-filtered query returns all 147 build artifacts up to limit 200.
        let filtered_ba = select_wire_items(&all, Some("build_artifact"), 200);
        assert_eq!(filtered_ba.len(), 147);
        assert!(filtered_ba.iter().all(|i| i.category == "build_artifact"));
        assert_eq!(filtered_ba[0].id, "ba-146");

        // Limit cap applies to category-filtered queries.
        let capped_os = select_wire_items(&all, Some("os_temp"), 25);
        assert_eq!(capped_os.len(), 25);
        assert!(capped_os.iter().all(|i| i.category == "os_temp"));
    }

    #[test]
    fn strip_git_suffix_handles_unicode_names_without_panicking() {
        assert_eq!(strip_git_suffix("日本語"), "日本語");
        assert_eq!(strip_git_suffix("日本語.git"), "日本語");
        assert_eq!(strip_git_suffix("日本語.GIT"), "日本語");
        assert_eq!(strip_git_suffix("café"), "café");
        assert_eq!(strip_git_suffix("café.git"), "café");
        assert_eq!(strip_git_suffix("🚀✨"), "🚀✨");
        assert_eq!(strip_git_suffix("🚀✨.Git"), "🚀✨");
        assert_eq!(strip_git_suffix(".git"), "");
        assert_eq!(strip_git_suffix("a"), "a");
    }

    #[test]
    fn format_git_remote_repository_handles_unicode_remotes() {
        assert_eq!(
            format_git_remote_repository("https://github.com/acme/日本語.git").as_deref(),
            Some("acme/日本語")
        );
        assert_eq!(
            format_git_remote_repository("https://github.com/acme/日本語").as_deref(),
            Some("acme/日本語")
        );
        assert_eq!(
            format_git_remote_repository("/srv/repos/café").as_deref(),
            Some("café")
        );
        assert_eq!(
            format_git_remote_repository("/srv/repos/café.GIT").as_deref(),
            Some("café")
        );
    }
}
