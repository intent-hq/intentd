//! Background upkeep of the `<owner>/<repo>` cache slots: list them, evict
//! slots nobody uses, and replace a slot with a fresh, warmed clone.
//!
//! A warm replaces a slot in two steps so the slow part never holds the
//! per-repo cache lock: [`stage_fresh_clone`] clones into
//! `<cache_root>/.staging/` (the caller then runs the repository's warm
//! script there), and [`publish_staged_clone`] swaps the staged clone into
//! the slot under the lock. The old slot moves to `<cache_root>/.trash/`
//! and is deleted after the lock is released.
//!
//! The warm state of each slot (when a warm was last tried, and whether the
//! slot holds the output of a successful one) lives outside the slot, at
//! `<cache_root>/.warm-state/<owner>/<repo>`, so copy-on-write checkouts never
//! carry it. A slot that holds warm output keeps git-ignored files on
//! refresh (see [`super::refresh`]), because those are the warm output.
//!
//! An evicted slot leaves its clone URL at `<cache_root>/.evicted/<owner>/<repo>`
//! ([`evicted_origin_url`]), so reviving a purged workspace of that
//! repository can clone the cache again.
//!
//! The dot-prefixed folders cannot collide with a slot: no forge allows an
//! owner that starts with a dot, and [`list_cache_slots`] skips them.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use intent_core::{Error, RepoRef, Result};

use super::{
    cache_fetch_timeout, cache_path_for, clone, default_branch, is_fresh, is_real_dir_entry,
    lock_for, mark_fresh, remove_cache_path, run_git, validate_segment, with_cache_lock_blocking,
};

const STAGING_DIR_NAME: &str = ".staging";
const TRASH_DIR_NAME: &str = ".trash";
const WARM_STATE_DIR_NAME: &str = ".warm-state";
const EVICTED_DIR_NAME: &str = ".evicted";

/// One `<owner>/<repo>` cache slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheSlot {
    pub owner: String,
    pub repo: String,
    pub path: PathBuf,
}

impl CacheSlot {
    /// The case-folded repository identity the slot is keyed by.
    #[must_use]
    pub fn identity(&self) -> RepoRef {
        RepoRef::new(self.owner.as_str(), self.repo.as_str())
    }

    /// The key `ensure_cached_repo` and checkout provisioning lock and mark
    /// fresh: the case-folded slot path, which can differ from the on-disk
    /// path of a slot made before the key was folded (a case-insensitive
    /// filesystem never renames it).
    fn lock_key(&self) -> PathBuf {
        self.path.parent().and_then(Path::parent).map_or_else(
            || self.path.clone(),
            |root| cache_path_for(root, &self.owner, &self.repo),
        )
    }

    /// The URL the slot was cloned from (its `origin` remote).
    #[must_use]
    pub fn origin_url(&self) -> Option<String> {
        crate::remote::origin_url(&self.path).ok().flatten()
    }
}

/// The recorded warm state of a slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WarmState {
    /// When the last warm attempt finished, in seconds since the Unix epoch.
    pub at_unix_secs: u64,
    /// Whether the slot holds the output of a successful warm (a later
    /// failed attempt keeps the earlier output in place).
    pub holds_output: bool,
}

impl WarmState {
    /// Whether this warm is at least `interval` old at `now`.
    #[must_use]
    pub fn is_older_than(&self, interval: Duration, now: SystemTime) -> bool {
        let now = now
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs());
        now.saturating_sub(self.at_unix_secs) >= interval.as_secs()
    }
}

/// Every `<owner>/<repo>` slot under `cache_root`: real directories exactly
/// two levels down, skipping dot-prefixed folders (upkeep state) and the
/// qualified cache. Symlinks are never followed. A missing root lists none.
#[must_use]
pub fn list_cache_slots(cache_root: &Path) -> Vec<CacheSlot> {
    let Ok(owners) = std::fs::read_dir(cache_root) else {
        return Vec::new();
    };
    let mut slots = Vec::new();
    for owner_entry in owners.flatten() {
        let Ok(owner) = owner_entry.file_name().into_string() else {
            continue;
        };
        if owner.starts_with('.')
            || owner == super::qualified::QUALIFIED_DIR_NAME
            || !is_real_dir_entry(&owner_entry)
            || validate_segment("owner", &owner).is_err()
        {
            continue;
        }
        let Ok(repos) = std::fs::read_dir(owner_entry.path()) else {
            continue;
        };
        for repo_entry in repos.flatten() {
            let Ok(repo) = repo_entry.file_name().into_string() else {
                continue;
            };
            if !is_real_dir_entry(&repo_entry) || validate_segment("repo", &repo).is_err() {
                continue;
            }
            slots.push(CacheSlot {
                owner: owner.clone(),
                repo,
                path: repo_entry.path(),
            });
        }
    }
    slots.sort_by(|a, b| a.path.cmp(&b.path));
    slots
}

/// Fetch `slot` from its `origin` and read `rel_path` at the tip of the
/// remote's default branch: the file as the next fresh clone will see it,
/// whatever the cached work tree holds. `None` when the file is absent or
/// not UTF-8. Runs under the per-repo lock; only remote-tracking refs move,
/// the work tree is left for the next refresh.
///
/// # Errors
///
/// `Error::Internal` when the fetch fails or the default branch cannot be
/// resolved.
pub async fn read_default_branch_file(
    slot: &CacheSlot,
    rel_path: &str,
    token: Option<&str>,
) -> Result<Option<String>> {
    read_default_branch_file_with_egress(
        slot,
        rel_path,
        token,
        &intent_core::EgressPolicy::Unrestricted,
    )
    .await
}

/// [`read_default_branch_file`] with an explicit [`intent_core::EgressPolicy`]:
/// when restricted, validates the slot's origin URL and routes `git fetch`
/// through an ephemeral [`crate::egress_proxy::EgressProxy`] with full git
/// config/LFS isolation and redirects disabled.
///
/// # Errors
///
/// As [`read_default_branch_file`], plus egress policy or proxy bind errors.
pub async fn read_default_branch_file_with_egress(
    slot: &CacheSlot,
    rel_path: &str,
    token: Option<&str>,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<Option<String>> {
    let proxy = if egress_policy.is_restricted() {
        let Some(url) = slot.origin_url() else {
            return Err(Error::Internal(
                "cached repository has no origin URL".into(),
            ));
        };
        crate::egress_proxy::validate_https_url_with_dns(&url, egress_policy)
            .await
            .map_err(|e| Error::Internal(format!("egress policy refused upkeep fetch: {e}")))?;
        Some(
            crate::egress_proxy::EgressProxy::start(egress_policy.clone())
                .await
                .map_err(|e| Error::Internal(format!("start git egress proxy: {e}")))?,
        )
    } else {
        None
    };
    let proxy_url = proxy
        .as_ref()
        .map(crate::egress_proxy::EgressProxy::proxy_url);
    let path = slot.path.clone();
    let rel_path = rel_path.to_string();
    let token = token.map(str::to_owned);
    let result = with_cache_lock_blocking(&slot.lock_key(), move || {
        let _proxy_guard = super::EgressProxyUrl::set(proxy_url);
        run_git(
            &path,
            &["fetch", "--prune", "origin"],
            token.as_deref(),
            cache_fetch_timeout(),
        )?;
        run_git(
            &path,
            &["remote", "set-head", "origin", "--auto"],
            token.as_deref(),
            cache_fetch_timeout(),
        )?;
        let repo = git2::Repository::open(&path).map_err(crate::map_git_err)?;
        let branch = default_branch(&repo)?;
        let tree = repo
            .find_reference(&format!("refs/remotes/origin/{branch}"))
            .and_then(|r| r.peel_to_tree())
            .map_err(crate::map_git_err)?;
        let Ok(entry) = tree.get_path(Path::new(&rel_path)) else {
            return Ok(None);
        };
        let Ok(blob) = repo.find_blob(entry.id()) else {
            return Ok(None);
        };
        Ok(std::str::from_utf8(blob.content()).ok().map(str::to_owned))
    })
    .await;
    drop(proxy);
    result
}

/// Delete the staging and trash folders a stopped daemon left behind. Call
/// before the first upkeep pass, never while a warm is running.
pub fn remove_upkeep_leftovers(cache_root: &Path) {
    for name in [STAGING_DIR_NAME, TRASH_DIR_NAME] {
        let dir = cache_root.join(name);
        if std::fs::symlink_metadata(&dir).is_ok() {
            if let Err(e) = remove_cache_path(&dir) {
                tracing::warn!(dir = %dir.display(), error = %e, "repo cache upkeep: leftover folder not removed");
            }
        }
    }
}

/// Why [`evict_cached_repo`] kept a slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictOutcome {
    /// The slot and its warm state are gone.
    Evicted,
    /// Another cache operation holds the slot (a create or warm is copying
    /// from it, or refreshing it).
    Busy,
    /// A cache ensure succeeded within the grace period (a create is likely
    /// about to use it).
    RecentlyUsed,
}

/// Delete `slot` and its warm state unless the slot is in use or an ensure
/// succeeded within `grace`, and record its clone URL (see
/// [`evicted_origin_url`]). The slot moves out of place under the per-repo
/// lock; the files are deleted after the lock is released.
///
/// # Errors
///
/// `Error::Internal` when the slot cannot be moved or the task fails.
pub async fn evict_cached_repo(
    cache_root: &Path,
    slot: &CacheSlot,
    grace: Duration,
) -> Result<EvictOutcome> {
    let key = slot.lock_key();
    let lock = lock_for(&key);
    let Ok(guard) = lock.try_lock_owned() else {
        return Ok(EvictOutcome::Busy);
    };
    if is_fresh(&key, grace) {
        return Ok(EvictOutcome::RecentlyUsed);
    }
    let root = cache_root.to_path_buf();
    let slot = slot.clone();
    tokio::task::spawn_blocking(move || {
        let trashed = {
            let _guard = guard;
            if let Some(url) = slot.origin_url() {
                record_evicted_origin(&root, &slot.owner, &slot.repo, &url);
            }
            let trashed = move_to_trash(&root, &slot.path)?;
            clear_warm_state(&root, &slot.owner, &slot.repo);
            if let Some(owner_dir) = slot.path.parent() {
                let _ = std::fs::remove_dir(owner_dir);
            }
            trashed
        };
        if let Some(trashed) = trashed {
            remove_cache_path(&trashed)?;
        }
        Ok(EvictOutcome::Evicted)
    })
    .await
    .map_err(|e| Error::Internal(format!("repo cache eviction task failed: {e}")))?
}

/// A fresh clone waiting in `<cache_root>/.staging/` to replace a slot.
/// Dropping it without [`publish_staged_clone`] deletes the clone.
#[derive(Debug)]
pub struct StagedClone {
    path: Option<PathBuf>,
    cache_root: PathBuf,
    owner: String,
    repo: String,
}

impl StagedClone {
    /// The staged clone's work tree, where the warm script runs.
    ///
    /// # Panics
    ///
    /// Never: the path is only taken by [`publish_staged_clone`], which
    /// consumes the value.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.path.as_deref().expect("staged clone path")
    }
}

impl Drop for StagedClone {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}

/// Clone `url` (submodules included) into a new folder under
/// `<cache_root>/.staging/`, for the `owner`/`repo` slot. Runs without the
/// per-repo lock: the slot is untouched until [`publish_staged_clone`].
///
/// # Errors
///
/// `Error::InvalidParams` for an unsafe `owner`/`repo`; `Error::Internal` when
/// the clone fails (the partial clone is removed).
pub async fn stage_fresh_clone(
    cache_root: &Path,
    owner: &str,
    repo: &str,
    url: &str,
    token: Option<&str>,
) -> Result<StagedClone> {
    stage_fresh_clone_with_egress(
        cache_root,
        owner,
        repo,
        url,
        token,
        &intent_core::EgressPolicy::Unrestricted,
    )
    .await
}

/// [`stage_fresh_clone`] with an explicit [`intent_core::EgressPolicy`]:
/// when restricted, validates `url` with DNS and routes the clone and submodule
/// hydration through an ephemeral [`crate::egress_proxy::EgressProxy`].
///
/// # Errors
///
/// As [`stage_fresh_clone`], plus egress policy or proxy bind errors.
pub async fn stage_fresh_clone_with_egress(
    cache_root: &Path,
    owner: &str,
    repo: &str,
    url: &str,
    token: Option<&str>,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<StagedClone> {
    validate_segment("owner", owner)?;
    validate_segment("repo", repo)?;
    let proxy = if egress_policy.is_restricted() {
        crate::egress_proxy::validate_https_url_with_dns(url, egress_policy)
            .await
            .map_err(|e| Error::Internal(format!("egress policy refused upkeep clone: {e}")))?;
        Some(
            crate::egress_proxy::EgressProxy::start(egress_policy.clone())
                .await
                .map_err(|e| Error::Internal(format!("start git egress proxy: {e}")))?,
        )
    } else {
        None
    };
    let proxy_url = proxy
        .as_ref()
        .map(crate::egress_proxy::EgressProxy::proxy_url);
    let identity = RepoRef::new(owner, repo);
    let (owner, repo) = identity.identity_parts();
    let path = cache_root
        .join(STAGING_DIR_NAME)
        .join(&owner)
        .join(format!("{repo}-{}", unique_suffix()));
    let staged = StagedClone {
        path: Some(path.clone()),
        cache_root: cache_root.to_path_buf(),
        owner,
        repo,
    };
    let url = url.to_string();
    let token = token.map(str::to_owned);
    let res = tokio::task::spawn_blocking(move || {
        let _proxy_guard = super::EgressProxyUrl::set(proxy_url);
        clone(&url, &path, token.as_deref(), None)
    })
    .await
    .map_err(|e| Error::Internal(format!("repo cache staging task failed: {e}")))?;
    drop(proxy);
    res?;
    Ok(staged)
}

/// Replace the slot with `staged` under the per-repo lock, and record a
/// successful warm. The previous slot (if any) is deleted after the lock is
/// released.
///
/// # Errors
///
/// `Error::Internal` when a move fails or the task fails. The staged clone is
/// deleted on failure, and the previous slot is put back when it was already
/// moved away.
pub async fn publish_staged_clone(mut staged: StagedClone) -> Result<()> {
    let Some(staged_path) = staged.path.take() else {
        return Err(Error::Internal("staged clone already published".into()));
    };
    let root = staged.cache_root.clone();
    let owner = staged.owner.clone();
    let repo = staged.repo.clone();
    let slot = cache_path_for(&root, &owner, &repo);
    let lock_slot = slot.clone();
    let trashed = with_cache_lock_blocking(&lock_slot, move || {
        let result = (|| {
            if let Some(parent) = slot.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Error::Internal(format!("cannot create repo cache owner dir: {e}"))
                })?;
            }
            let trashed = move_to_trash(&root, &slot)?;
            if let Err(e) = std::fs::rename(&staged_path, &slot) {
                if let Some(old) = &trashed {
                    let _ = std::fs::rename(old, &slot);
                }
                return Err(Error::Internal(format!(
                    "cannot move the warmed clone into the repo cache: {e}"
                )));
            }
            write_warm_state(&root, &owner, &repo, true);
            mark_fresh(&slot);
            Ok(trashed)
        })();
        if result.is_err() {
            let _ = std::fs::remove_dir_all(&staged_path);
        }
        result
    })
    .await?;
    // The swap is done: a trash that cannot be deleted now (read-only
    // files, say) is logged and left to [`remove_upkeep_leftovers`].
    if let Some(trashed) = trashed {
        let removed = tokio::task::spawn_blocking(move || remove_cache_path(&trashed)).await;
        if let Err(error) = removed
            .map_err(|e| Error::Internal(format!("repo cache trash task failed: {e}")))
            .and_then(|r| r)
        {
            tracing::warn!(%error, "repo cache upkeep: old slot not deleted after the swap");
        }
    }
    Ok(())
}

/// The warm state of the `owner`/`repo` slot, if one was recorded.
#[must_use]
pub fn read_warm_state(cache_root: &Path, owner: &str, repo: &str) -> Option<WarmState> {
    let path = warm_state_path(cache_root, owner, repo)?;
    let text = std::fs::read_to_string(path).ok()?;
    let mut parts = text.split_whitespace();
    let at_unix_secs = parts.next()?.parse().ok()?;
    let holds_output = match parts.next()? {
        "warm" => true,
        "cold" => false,
        _ => return None,
    };
    Some(WarmState {
        at_unix_secs,
        holds_output,
    })
}

/// Record a warm attempt of the `owner`/`repo` slot that finished now, and
/// whether the slot holds warm output. Best effort: a write failure is
/// logged (the next pass warms again).
pub fn write_warm_state(cache_root: &Path, owner: &str, repo: &str, holds_output: bool) {
    let Some(path) = warm_state_path(cache_root, owner, repo) else {
        return;
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    let text = format!("{now} {}\n", if holds_output { "warm" } else { "cold" });
    let written = path
        .parent()
        .map_or(Ok(()), std::fs::create_dir_all)
        .and_then(|()| std::fs::write(&path, text));
    if let Err(e) = written {
        tracing::warn!(path = %path.display(), error = %e, "repo cache upkeep: warm state not written");
    }
}

/// Forget the warm state of the `owner`/`repo` slot.
pub fn clear_warm_state(cache_root: &Path, owner: &str, repo: &str) {
    if let Some(path) = warm_state_path(cache_root, owner, repo) {
        let _ = std::fs::remove_file(path);
    }
}

/// The clone URL of the `owner`/`repo` slot when upkeep evicted it, so a
/// caller that needs the cache again (reviving a purged workspace) can clone
/// it with [`super::ensure_cached_repo`].
#[must_use]
pub fn evicted_origin_url(cache_root: &Path, owner: &str, repo: &str) -> Option<String> {
    let path = state_path(cache_root, EVICTED_DIR_NAME, owner, repo)?;
    let url = std::fs::read_to_string(path).ok()?;
    let url = url.trim();
    (!url.is_empty()).then(|| url.to_string())
}

fn record_evicted_origin(cache_root: &Path, owner: &str, repo: &str, url: &str) {
    let Some(path) = state_path(cache_root, EVICTED_DIR_NAME, owner, repo) else {
        return;
    };
    let written = path
        .parent()
        .map_or(Ok(()), std::fs::create_dir_all)
        .and_then(|()| std::fs::write(&path, format!("{url}\n")));
    if let Err(e) = written {
        tracing::warn!(path = %path.display(), error = %e, "repo cache upkeep: evicted origin not recorded");
    }
}

/// Whether the slot at `cache_path` holds the output of a successful warm,
/// so a refresh must keep its git-ignored files.
pub(super) fn slot_is_warmed(cache_path: &Path) -> bool {
    slot_parts(cache_path).is_some_and(|(root, owner, repo)| {
        read_warm_state(&root, &owner, &repo).is_some_and(|state| state.holds_output)
    })
}

/// Forget the warm state of the slot at `cache_path` (a re-clone dropped the
/// warm output).
pub(super) fn clear_slot_warm_state(cache_path: &Path) {
    if let Some((root, owner, repo)) = slot_parts(cache_path) {
        clear_warm_state(&root, &owner, &repo);
    }
}

/// `(cache_root, owner, repo)` of a `<cache_root>/<owner>/<repo>` slot path.
fn slot_parts(cache_path: &Path) -> Option<(PathBuf, String, String)> {
    let repo = cache_path.file_name()?.to_str()?.to_string();
    let owner_dir = cache_path.parent()?;
    let owner = owner_dir.file_name()?.to_str()?.to_string();
    let root = owner_dir.parent()?.to_path_buf();
    Some((root, owner, repo))
}

fn warm_state_path(cache_root: &Path, owner: &str, repo: &str) -> Option<PathBuf> {
    state_path(cache_root, WARM_STATE_DIR_NAME, owner, repo)
}

/// `<cache_root>/<dir>/<owner>/<repo>` with the slot's case folding.
fn state_path(cache_root: &Path, dir: &str, owner: &str, repo: &str) -> Option<PathBuf> {
    if validate_segment("owner", owner).is_err() || validate_segment("repo", repo).is_err() {
        return None;
    }
    let (owner, repo) = RepoRef::new(owner, repo).identity_parts();
    Some(cache_root.join(dir).join(owner).join(repo))
}

/// Move `path` into `<cache_root>/.trash/` (same filesystem, so a rename).
/// `None` when nothing was there.
fn move_to_trash(cache_root: &Path, path: &Path) -> Result<Option<PathBuf>> {
    if std::fs::symlink_metadata(path).is_err() {
        return Ok(None);
    }
    let trash = cache_root.join(TRASH_DIR_NAME);
    std::fs::create_dir_all(&trash)
        .map_err(|e| Error::Internal(format!("cannot create repo cache trash dir: {e}")))?;
    let target = trash.join(unique_suffix());
    std::fs::rename(path, &target)
        .map_err(|e| Error::Internal(format!("cannot move a repo cache slot away: {e}")))?;
    Ok(Some(target))
}

/// A name no other staged clone or trashed slot of this process uses.
fn unique_suffix() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    format!(
        "{}-{nanos}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(test)]
mod tests;
