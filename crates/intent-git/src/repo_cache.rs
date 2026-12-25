//! Hidden, daemon-managed cache of read-only GitHub clones.
//!
//! Layout: `<cache_root>/<owner>/<repo>` — a normal clone with the remote's
//! default branch checked out. The `<owner>/<repo>` key is the case-folded
//! [`RepoRef`] identity (ASCII lowercase), so case-variant slugs of one
//! repository (`Intent-HQ/IntentD`, `intent-hq/intentd`) share a single
//! slot even on a case-sensitive filesystem. The caller passes the cache
//! root (e.g. `<workspaces_root>/.repo-cache`, dot-prefixed so it stays
//! invisible to users and recent-repo derivation); this module never reads
//! config.
//!
//! [`ensure_cached_repo`] is the single entry point: it serializes callers on
//! a per-repo async lock, then either clones fresh (cache miss) or refreshes
//! the existing cache (`git fetch --prune origin` + hard reset to the remote
//! default branch). Submodules are part of the cached state: the clone
//! recurses into them and the refresh syncs, force-updates, and cleans them,
//! so hydrated checkouts always copy populated, pristine submodule work
//! trees. A refresh anomaly — diverged history, corrupt object store, an
//! interrupted prior clone, a vanished `origin/HEAD`, a broken submodule —
//! never fails the flow: the cache dir is deleted and re-cloned from scratch.
//! Only a failed *clone* (nothing left to fall back to) surfaces as an error.
//!
//! Network git work shells out to system `git` (same rationale as
//! [`crate::fetch`]): the child inherits OpenSSH config + credential-helper
//! resolution, `GIT_TERMINAL_PROMPT=0` fails fast instead of prompting, and a
//! wall-clock deadline kills a hung child. A caller-resolved GitHub token is
//! offered via the env-backed github.com-scoped credential helper
//! ([`crate::auth::token_helper_config`]) — never argv.

pub mod qualified;
pub mod upkeep;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use git2::{ConfigLevel, Direction, ErrorCode, Repository};
use intent_core::{Error, GitRemoteUrl, RepoRef, Result};
use tokio::sync::Mutex as AsyncMutex;

use crate::auth::{token_helper_config, TOKEN_ENV};
use crate::map_git_err;

/// Default wall-clock bound for the cache clone, matching the service-layer
/// clone budget (`intent-services` `CLONE_TIMEOUT`).
pub const CACHE_CLONE_TIMEOUT_DEFAULT: Duration = Duration::from_secs(300);

/// Env var overriding the clone bound, in whole seconds. Unset, unparseable,
/// or zero falls back to [`CACHE_CLONE_TIMEOUT_DEFAULT`].
const CACHE_CLONE_TIMEOUT_ENV: &str = "INTENTD_CACHE_CLONE_TIMEOUT_SECS";

/// Default wall-clock bound for the refresh fetch, matching
/// [`crate::fetch`]'s `SHELL_FETCH_TIMEOUT`.
pub const CACHE_FETCH_TIMEOUT_DEFAULT: Duration = Duration::from_secs(100);

/// Env var overriding the fetch bound, in whole seconds. Unset, unparseable,
/// or zero falls back to [`CACHE_FETCH_TIMEOUT_DEFAULT`].
const CACHE_FETCH_TIMEOUT_ENV: &str = "INTENTD_CACHE_FETCH_TIMEOUT_SECS";

/// Parse a timeout env value into a wall-clock bound. Pure — the env reads
/// stay in [`cache_clone_timeout`] / [`cache_fetch_timeout`] so tests never
/// mutate process env. Unlike the freshness TTL, zero is rejected (it would
/// kill every git child instantly), keeping the default.
fn parse_timeout_secs(raw: Option<&str>, default: Duration) -> Duration {
    match raw.map(str::trim).and_then(|v| v.parse::<u64>().ok()) {
        Some(0) | None => default,
        Some(secs) => Duration::from_secs(secs),
    }
}

/// The effective clone bound: [`CACHE_CLONE_TIMEOUT_ENV`] when set to a
/// positive whole-second value, else the default. Resolved once per process.
fn cache_clone_timeout() -> Duration {
    static TIMEOUT: OnceLock<Duration> = OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        parse_timeout_secs(
            std::env::var(CACHE_CLONE_TIMEOUT_ENV).ok().as_deref(),
            CACHE_CLONE_TIMEOUT_DEFAULT,
        )
    })
}

/// The effective fetch bound: [`CACHE_FETCH_TIMEOUT_ENV`] when set to a
/// positive whole-second value, else the default. Resolved once per process.
fn cache_fetch_timeout() -> Duration {
    static TIMEOUT: OnceLock<Duration> = OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        parse_timeout_secs(
            std::env::var(CACHE_FETCH_TIMEOUT_ENV).ok().as_deref(),
            CACHE_FETCH_TIMEOUT_DEFAULT,
        )
    })
}

/// Poll interval while waiting for a shelled-out git child to exit.
pub(crate) const GIT_POLL: Duration = Duration::from_millis(50);

/// Raw output chunk callback for a streamed git child: called once per
/// `\r`/`\n`-delimited chunk of the child's stderr (and stdout, where the
/// caller pipes it). Runs on the drain thread — implementations must be cheap
/// and non-blocking (e.g. a channel send).
pub type ProgressChunkFn = Arc<dyn Fn(&str) + Send + Sync>;

/// Progress events surfaced by [`ensure_cached_repo_with_progress`]. Raw git
/// output travels as text chunks — parsing/normalizing them is the caller's
/// concern, keeping this crate free of event-bus/protocol dependencies.
#[derive(Debug, Clone)]
pub enum CacheEnsureEvent {
    /// Output chunk from superproject-shaped `git --progress` work: the cache
    /// clone (`git clone --recurse-submodules --progress`, submodule clones
    /// included) or the refresh fetch.
    CloneChunk(String),
    /// Output chunk from the cache-refresh
    /// `git submodule update --init --recursive --force --progress`.
    SubmoduleChunk(String),
    /// A named refresh step boundary: `fetch`, `reset`, `submodule-sync`,
    /// `submodule-update`, or `clean`. Emitted before the step runs so a
    /// warm-cache refresh shows movement even when the steps stream nothing.
    /// `re-clone` marks the escalation of an existing cache (refresh failure
    /// or origin mismatch) to a wipe + from-scratch clone — the `CloneChunk`s
    /// that follow it belong to that clone, not the refresh fetch. `fresh`
    /// marks a skipped refresh: a successful ensure landed within the
    /// freshness TTL, so the slot is served as-is with no git work at all.
    Step(&'static str),
}

/// Callback receiving [`CacheEnsureEvent`]s during
/// [`ensure_cached_repo_with_progress`]. Called from the blocking pool /
/// drain threads — implementations must be cheap and non-blocking.
pub type CacheEnsureProgress = Arc<dyn Fn(CacheEnsureEvent) + Send + Sync>;

/// Process-global per-repo lock registry, keyed by cache path. Concurrent
/// workspace creates for the same repo serialize their refresh/clone here;
/// different repos never contend.
fn repo_locks() -> &'static Mutex<HashMap<PathBuf, Arc<AsyncMutex<()>>>> {
    static LOCKS: OnceLock<Mutex<HashMap<PathBuf, Arc<AsyncMutex<()>>>>> = OnceLock::new();
    LOCKS.get_or_init(Default::default)
}

/// Resolve (or create) the async lock for `cache_path`.
fn lock_for(cache_path: &Path) -> Arc<AsyncMutex<()>> {
    let mut map = repo_locks().lock().expect("repo cache lock map poisoned");
    map.entry(cache_path.to_path_buf()).or_default().clone()
}

/// Default freshness TTL: a successful ensure marks its slot fresh for this
/// long, so a follow-up ensure (e.g. a `workspace.create` right after a
/// `repo.warmCache` warmed the same repo) skips the refresh entirely.
const CACHE_FRESH_TTL_DEFAULT: Duration = Duration::from_secs(60);

/// Env var overriding the freshness TTL, in whole seconds. `0` disables the
/// skip (every ensure refreshes); unset or unparseable falls back to
/// [`CACHE_FRESH_TTL_DEFAULT`].
const CACHE_FRESH_TTL_ENV: &str = "INTENTD_CACHE_FRESH_TTL_SECS";

/// Parse a [`CACHE_FRESH_TTL_ENV`] value into the freshness TTL. Pure — the
/// env read stays in [`fresh_ttl`] so tests never mutate process env.
fn parse_fresh_ttl(raw: Option<&str>) -> Duration {
    match raw.map(str::trim).and_then(|v| v.parse::<u64>().ok()) {
        Some(secs) => Duration::from_secs(secs),
        None => CACHE_FRESH_TTL_DEFAULT,
    }
}

/// The effective freshness TTL: [`CACHE_FRESH_TTL_ENV`] when set, else the
/// default.
fn fresh_ttl() -> Duration {
    parse_fresh_ttl(std::env::var(CACHE_FRESH_TTL_ENV).ok().as_deref())
}

/// Process-global freshness registry (keyed like [`repo_locks`] by cache
/// path): the `Instant` of the last SUCCESSFUL ensure of each slot. Failed
/// ensures never record here.
fn fresh_marks() -> &'static Mutex<HashMap<PathBuf, Instant>> {
    static MARKS: OnceLock<Mutex<HashMap<PathBuf, Instant>>> = OnceLock::new();
    MARKS.get_or_init(Default::default)
}

/// Record a successful ensure of `cache_path`.
fn mark_fresh(cache_path: &Path) {
    let mut map = fresh_marks().lock().expect("repo cache fresh map poisoned");
    map.insert(cache_path.to_path_buf(), Instant::now());
}

/// Whether the last successful ensure of `cache_path` is younger than `ttl`.
/// A zero TTL disables freshness entirely.
fn is_fresh(cache_path: &Path, ttl: Duration) -> bool {
    if ttl.is_zero() {
        return false;
    }
    fresh_marks()
        .lock()
        .expect("repo cache fresh map poisoned")
        .get(cache_path)
        .is_some_and(|at| at.elapsed() < ttl)
}

/// Drop the freshness record for `cache_path`, so the next ensure runs the
/// real refresh (for tests exercising back-to-back refresh behavior).
#[cfg(test)]
fn forget_fresh(cache_path: &Path) {
    let mut map = fresh_marks().lock().expect("repo cache fresh map poisoned");
    map.remove(cache_path);
}

/// Directory name of the repo cache under the workspaces root. Spell the
/// cache root through [`cache_root_for`], never by joining this literal.
pub const REPO_CACHE_DIR_NAME: &str = ".repo-cache";

/// The canonical repo-cache root: `<workspaces_root>/.repo-cache`. Every
/// production and test site that needs the cache root derives it here so
/// a layout change lands in one place.
#[must_use]
pub fn cache_root_for(workspaces_root: &Path) -> PathBuf {
    workspaces_root.join(REPO_CACHE_DIR_NAME)
}

/// THE cache slot derivation for `owner`/`repo`: `<cache_root>/<owner>/<repo>`
/// with both segments case-folded per [`RepoRef::identity_parts`], so every
/// casing of one slug resolves to (and locks on) the same path. Callers
/// validate the raw segments first. Tests must call this rather than join
/// segments themselves, so a slot-layout change cannot desynchronize their
/// expectations.
#[must_use]
pub fn cache_path_for(cache_root: &Path, owner: &str, repo: &str) -> PathBuf {
    let (owner, repo) = RepoRef::new(owner, repo).identity_parts();
    cache_root.join(owner).join(repo)
}

/// Whether `entry` is a real directory — a symlink (to a directory or
/// anywhere else) is not. `DirEntry::file_type` never follows symlinks.
fn is_real_dir_entry(entry: &std::fs::DirEntry) -> bool {
    entry.file_type().is_ok_and(|t| t.is_dir())
}

/// Adopt a pre-existing case-variant slot into the folded `cache_path`
/// (case-sensitive filesystems only see this: a cache populated before the
/// key was folded may sit at `<Owner>/<Repo>`). Runs only on a miss at the
/// folded path; scans `cache_root` for an `<o>/<r>` directory whose
/// [`RepoRef`] identity matches and renames it into place, then prunes the
/// old owner dir if it emptied. Best effort — any failure leaves the miss
/// in place and the caller clones fresh.
///
/// The scan is confined to real directories exactly two levels under
/// `cache_root`: symlinked owner or repo entries are never followed (so
/// nothing outside the cache can be moved into it), an owner entry is only
/// descended when its name already matches `owner`, and a folded parent
/// that resolves through a symlink is rejected (so the rename never writes
/// outside the cache). The rename itself never clobbers content: the
/// destination is re-checked right before, and `rename(2)` refuses to
/// replace a non-empty directory or a non-directory, so at worst an empty
/// directory that raced into place is replaced.
fn adopt_case_variant_cache(cache_root: &Path, owner: &str, repo: &str, cache_path: &Path) {
    if cache_path.exists() {
        return;
    }
    let wanted = RepoRef::new(owner, repo);
    let Some(parent) = cache_path.parent() else {
        return;
    };
    let Ok(owners) = std::fs::read_dir(cache_root) else {
        return;
    };
    for owner_entry in owners.flatten() {
        let Ok(owner_name) = owner_entry.file_name().into_string() else {
            continue;
        };
        if !is_real_dir_entry(&owner_entry) || RepoRef::new(owner_name.as_str(), repo) != wanted {
            continue;
        }
        let Ok(repos) = std::fs::read_dir(owner_entry.path()) else {
            continue;
        };
        for repo_entry in repos.flatten() {
            let Ok(repo_name) = repo_entry.file_name().into_string() else {
                continue;
            };
            let candidate = repo_entry.path();
            if candidate == cache_path
                || !is_real_dir_entry(&repo_entry)
                || RepoRef::new(owner_name.as_str(), repo_name.as_str()) != wanted
            {
                continue;
            }
            let adopted = (|| {
                if !parent.exists() {
                    std::fs::create_dir_all(parent)?;
                }
                if !std::fs::symlink_metadata(parent)?.is_dir() {
                    return Err(std::io::Error::other(
                        "folded owner path is not a real directory",
                    ));
                }
                if std::fs::symlink_metadata(cache_path).is_ok() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::AlreadyExists,
                        "folded slot appeared during adoption",
                    ));
                }
                std::fs::rename(&candidate, cache_path)
            })();
            if let Err(e) = adopted {
                tracing::warn!(
                    error = %e,
                    from = %candidate.display(),
                    to = %cache_path.display(),
                    "repo cache case-variant slot could not be adopted; cloning fresh"
                );
                return;
            }
            tracing::info!(
                from = %candidate.display(),
                to = %cache_path.display(),
                "adopted case-variant repo cache slot"
            );
            // Prune the vacated owner dir only when it is now empty.
            let _ = std::fs::remove_dir(owner_entry.path());
            return;
        }
    }
}

/// Ensure `<cache_root>/<owner>/<repo>` (case-folded, see
/// [`cache_path_for`]) holds a fresh cached clone of `github_url` and return
/// that path.
///
/// - Cache miss: full clone into the cache path. A pre-existing case-variant
///   slot is adopted by rename first (see [`adopt_case_variant_cache`]).
/// - Cache hit: `git fetch --prune origin` + hard reset of the remote default
///   branch. Any anomaly self-heals by deleting the cache dir and re-cloning —
///   refresh never fails the flow.
///
/// `token` is an optional caller-resolved GitHub token offered to the child
/// git via the environment (see [`crate::auth`]); it never appears in argv.
/// Callers for the same repo serialize on a per-repo async lock; the git work
/// itself runs on the blocking pool.
///
/// # Errors
///
/// Returns `Error::InvalidParams` if `owner`/`repo` is not a safe path segment; `Error::Internal` if the clone or refresh fails.
pub async fn ensure_cached_repo(
    cache_root: &Path,
    github_url: &str,
    owner: &str,
    repo: &str,
    token: Option<&str>,
) -> Result<PathBuf> {
    ensure_cached_repo_with_progress(cache_root, github_url, owner, repo, token, None).await
}

/// [`ensure_cached_repo`] with an optional progress callback: raw git output
/// chunks and refresh step boundaries stream through `progress` as
/// [`CacheEnsureEvent`]s while the ensure runs. The callback is invoked from
/// the blocking pool and drain threads — it must be cheap and non-blocking
/// (e.g. a channel send). `None` behaves exactly like [`ensure_cached_repo`].
///
/// # Errors
///
/// Returns `Error::InvalidParams` if `owner`/`repo` is not a safe path segment; `Error::Internal` if the clone or refresh fails.
pub async fn ensure_cached_repo_with_progress(
    cache_root: &Path,
    github_url: &str,
    owner: &str,
    repo: &str,
    token: Option<&str>,
    progress: Option<CacheEnsureProgress>,
) -> Result<PathBuf> {
    ensure_cached_repo_with_options(cache_root, github_url, owner, repo, token, progress, true)
        .await
}

/// [`ensure_cached_repo_with_options`] with an [`intent_core::EgressPolicy`]:
/// when `egress_policy` is restricted, starts an ephemeral loopback
/// [`crate::egress_proxy::EgressProxy`] for the duration of the ensure and
/// disables HTTP redirects, so every `git` command (clone, fetch, submodule
/// update) is protected against SSRF and DNS rebinding.
///
/// # Errors
///
/// As [`ensure_cached_repo_with_progress`], plus proxy bind errors.
#[expect(
    clippy::too_many_arguments,
    reason = "parallels ensure_cached_repo_with_progress with explicit egress policy"
)]
pub async fn ensure_cached_repo_with_egress(
    cache_root: &Path,
    github_url: &str,
    owner: &str,
    repo: &str,
    token: Option<&str>,
    progress: Option<CacheEnsureProgress>,
    follow_redirects: bool,
    egress_policy: &intent_core::EgressPolicy,
) -> Result<PathBuf> {
    validate_segment("owner", owner)?;
    validate_segment("repo", repo)?;
    let cache_path = cache_path_for(cache_root, owner, repo);

    let proxy = if egress_policy.is_restricted() {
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
    let effective_follow = follow_redirects && !egress_policy.is_restricted();

    let path = cache_path.clone();
    let root = cache_root.to_path_buf();
    let owner = owner.to_string();
    let repo = repo.to_string();
    let url = github_url.to_string();
    let token = token.map(str::to_owned);
    with_cache_lock_blocking(&cache_path, move || {
        let _redirects = FollowRedirects::set(effective_follow);
        let _proxy = EgressProxyUrl::set(proxy_url);
        adopt_case_variant_cache(&root, &owner, &repo, &path);
        ensure_blocking(&path, &url, token.as_deref(), progress.as_ref())
    })
    .await?;
    drop(proxy);
    Ok(cache_path)
}

/// [`ensure_cached_repo_with_progress`] with `follow_redirects`: `false`
/// runs every git command of this ensure with `http.followRedirects=false`,
/// so a server-side clone for an untrusted URL cannot be redirected to
/// another host (cloud tenants, monorepo cloud accounts design §6.8).
///
/// # Errors
///
/// As [`ensure_cached_repo_with_progress`].
pub async fn ensure_cached_repo_with_options(
    cache_root: &Path,
    github_url: &str,
    owner: &str,
    repo: &str,
    token: Option<&str>,
    progress: Option<CacheEnsureProgress>,
    follow_redirects: bool,
) -> Result<PathBuf> {
    validate_segment("owner", owner)?;
    validate_segment("repo", repo)?;
    let cache_path = cache_path_for(cache_root, owner, repo);

    let path = cache_path.clone();
    let root = cache_root.to_path_buf();
    let owner = owner.to_string();
    let repo = repo.to_string();
    let url = github_url.to_string();
    let token = token.map(str::to_owned);
    with_cache_lock_blocking(&cache_path, move || {
        let _redirects = FollowRedirects::set(follow_redirects);
        adopt_case_variant_cache(&root, &owner, &repo, &path);
        ensure_blocking(&path, &url, token.as_deref(), progress.as_ref())
    })
    .await?;
    Ok(cache_path)
}

/// Blocking body of [`ensure_cached_repo`]: refresh when a cache is present,
/// otherwise (or when the refresh reports any anomaly) wipe and re-clone.
fn ensure_blocking(
    cache_path: &Path,
    github_url: &str,
    token: Option<&str>,
    progress: Option<&CacheEnsureProgress>,
) -> Result<()> {
    ensure_blocking_with_ttl(cache_path, github_url, token, progress, fresh_ttl())
}

/// [`ensure_blocking`] with the freshness TTL passed explicitly, so tests
/// control the TTL without touching process env.
fn ensure_blocking_with_ttl(
    cache_path: &Path,
    github_url: &str,
    token: Option<&str>,
    progress: Option<&CacheEnsureProgress>,
    fresh_ttl: Duration,
) -> Result<()> {
    if cache_path.exists() {
        if origin_matches(cache_path, github_url) {
            if is_fresh(cache_path, fresh_ttl) {
                // A successful ensure of this slot landed within the TTL
                // (e.g. an opportunistic warm right before this create): the
                // slot is already pristine, so skip the refresh entirely. An
                // origin mismatch never reaches here — it re-clones below
                // regardless of freshness.
                emit(progress, CacheEnsureEvent::Step("fresh"));
                return Ok(());
            }
            match refresh(cache_path, token, progress) {
                Ok(()) => {
                    mark_fresh(cache_path);
                    return Ok(());
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        path = %cache_path.display(),
                        "repo cache refresh failed; deleting cache and re-cloning"
                    );
                }
            }
        } else {
            // The cache is keyed by the case-folded `<owner>/<repo>` segments
            // only, so two different hosts (or two `file://` sources) carrying
            // the same owner/repo pair must never serve each other's content. A cache
            // whose `origin` names a different source than the requested URL
            // (see [`origin_url_matches`]) is stale, not a hit — wipe and
            // re-clone from the requested URL.
            tracing::warn!(
                path = %cache_path.display(),
                "repo cache origin does not match the requested URL; re-cloning"
            );
        }
        // A cache existed but cannot be reused (refresh failure or origin
        // mismatch): signal the escalation before the wipe + clone so a
        // progress listener can relabel the stream. Not emitted on the plain
        // cache-miss path below.
        emit(progress, CacheEnsureEvent::Step("re-clone"));
    }
    upkeep::clear_slot_warm_state(cache_path);
    remove_cache_path(cache_path)?;
    clone(github_url, cache_path, token, progress)?;
    mark_fresh(cache_path);
    Ok(())
}

/// Whether the cache's `origin` remote names the same source as `github_url`
/// (see [`origin_url_matches`]). Any failure to read it (unopenable repo,
/// missing remote) counts as a mismatch — the caller self-heals by
/// re-cloning.
fn origin_matches(cache_path: &Path, github_url: &str) -> bool {
    let Ok(repo) = Repository::open(cache_path) else {
        return false;
    };
    let Ok(remote) = repo.find_remote("origin") else {
        return false;
    };
    remote
        .url()
        .ok()
        .is_some_and(|origin| origin_url_matches(origin, github_url))
}

/// Whether a cached slot's `origin` URL and a requested URL name the same
/// source. Two GitHub URLs (per [`GitRemoteUrl::github_repo`]) compare by
/// identity — host case-insensitive, owner/repo under [`RepoRef`] equality —
/// because every casing of one slug shares a single folded slot, so a
/// case-variant request must reuse it rather than wipe and re-clone. Anything
/// else (another host, a `file://` or local-path source) compares
/// byte-for-byte, so two sources that merely share an owner/repo pair never
/// serve each other's content.
fn origin_url_matches(origin: &str, requested: &str) -> bool {
    if origin == requested {
        return true;
    }
    matches!(
        (github_repo(origin), github_repo(requested)),
        (Some(cached), Some(wanted)) if cached == wanted
    )
}

/// Whether `url` is a GitHub URL for exactly `owner`/`repo` — the check the
/// GitHub-scoped [`list_cached_branches`] reader uses to confirm a cached
/// slot's `origin`. Owner/repo compare under [`RepoRef`] equality (GitHub
/// slugs are case-insensitive); the accepted URL forms are those of
/// [`GitRemoteUrl::github_repo`].
fn origin_is_github_slot(url: &str, owner: &str, repo: &str) -> bool {
    github_repo(url).is_some_and(|slug| slug == RepoRef::new(owner, repo))
}

/// The GitHub `owner`/`repo` a remote URL names, via the one owned parser in
/// intent-core; `None` for any non-GitHub host or local path.
fn github_repo(url: &str) -> Option<RepoRef> {
    GitRemoteUrl::parse(url).and_then(|u| u.github_repo())
}

/// Refresh an existing cache: fetch + prune, re-resolve the remote's default
/// branch (`git remote set-head origin --auto` — a fetch alone never updates
/// the `origin/HEAD` symref recorded at clone time, so a remote that changed
/// its default branch would otherwise pin the cache to the obsolete one),
/// then hard-reset that branch, sync every submodule work tree to its
/// recorded gitlink, drop untracked files so the work tree exactly
/// mirrors the remote — a diverged, dirty, or polluted cache is clobbered,
/// never merged — and prune module git dirs the current `.gitmodules` no
/// longer names. Every failure here is an anomaly the caller self-heals by
/// re-cloning.
fn refresh(
    cache_path: &Path,
    token: Option<&str>,
    progress: Option<&CacheEnsureProgress>,
) -> Result<()> {
    emit(progress, CacheEnsureEvent::Step("fetch"));
    // `--progress` only when someone is listening: it forces progress output
    // on a non-tty stderr, which would otherwise pollute error tails.
    let fetch_args: &[&str] = if progress.is_some() {
        &["fetch", "--prune", "--progress", "origin"]
    } else {
        &["fetch", "--prune", "origin"]
    };
    run_git_streamed(
        cache_path,
        fetch_args,
        token,
        cache_fetch_timeout(),
        chunk_fn(progress, CacheEnsureEvent::CloneChunk),
    )?;
    run_git(
        cache_path,
        &["remote", "set-head", "origin", "--auto"],
        token,
        cache_fetch_timeout(),
    )?;
    let repo = Repository::open(cache_path).map_err(map_git_err)?;
    let default = default_branch(&repo)?;
    let target = repo
        .find_reference(&format!("refs/remotes/origin/{default}"))
        .map_err(map_git_err)?
        .target()
        .ok_or_else(|| Error::Internal(format!("origin/{default} has no target")))?;
    repo.reference(
        &format!("refs/heads/{default}"),
        target,
        true,
        "repo-cache refresh",
    )
    .map_err(map_git_err)?;
    repo.set_head(&format!("refs/heads/{default}"))
        .map_err(map_git_err)?;
    drop(repo);
    emit(progress, CacheEnsureEvent::Step("reset"));
    crate::reset::reset_hard(cache_path, "HEAD")?;
    // Submodules (checked after the reset so `.gitmodules` reflects the new
    // tip; skipped cheaply when there is none): `sync` re-points recorded
    // URLs at what `.gitmodules` now says, then `update --force` moves every
    // submodule work tree to the recorded gitlink (`--force` subsumes a
    // per-submodule hard reset). Network can occur here — a bumped gitlink
    // needs the new commit — so the token is offered.
    let has_submodules = crate::submodule::has_submodules(cache_path);
    if has_submodules {
        emit(progress, CacheEnsureEvent::Step("submodule-sync"));
        run_git(
            cache_path,
            &["submodule", "sync", "--recursive"],
            token,
            cache_fetch_timeout(),
        )?;
        emit(progress, CacheEnsureEvent::Step("submodule-update"));
        let update_args: &[&str] = if progress.is_some() {
            &[
                "submodule",
                "update",
                "--init",
                "--recursive",
                "--force",
                "--progress",
            ]
        } else {
            &["submodule", "update", "--init", "--recursive", "--force"]
        };
        run_git_streamed(
            cache_path,
            update_args,
            token,
            cache_fetch_timeout(),
            chunk_fn(progress, CacheEnsureEvent::SubmoduleChunk),
        )?;
    }
    // Untracked pollution (e.g. leftovers from a process killed mid-checkout
    // in the cache) survives a hard reset and would be byte-copied into every
    // hydrated checkout; clean it so refresh restores a pristine work tree.
    // Double `-f` so an orphaned submodule checkout — a nested repo left
    // behind when upstream removed the submodule — is removable too. A
    // warmed slot keeps its git-ignored files: they are the warm script's
    // output (deps, build artifacts) that checkouts copy.
    emit(progress, CacheEnsureEvent::Step("clean"));
    let keep_ignored = upkeep::slot_is_warmed(cache_path);
    let (clean_super, clean_sub) = if keep_ignored {
        ("-ffd", "-fd")
    } else {
        ("-ffdx", "-fdx")
    };
    run_git(
        cache_path,
        &["clean", clean_super],
        None,
        cache_fetch_timeout(),
    )?;
    if has_submodules {
        // Untracked pollution inside live submodule work trees is invisible
        // to the superproject clean; drop it per submodule.
        run_git(
            cache_path,
            &[
                "submodule",
                "foreach",
                "--recursive",
                "git",
                "clean",
                clean_sub,
            ],
            None,
            cache_fetch_timeout(),
        )?;
    }
    // Stale module git dirs: when upstream removes (or renames) a submodule,
    // its `.git/modules/<name>` dir — created by an earlier clone/refresh —
    // survives the reset and the cleans (which never enter `.git`) and would
    // be byte-copied into every direct-hydrated checkout. Prune module dirs
    // the current `.gitmodules` no longer names, after the cleans so the
    // orphaned work tree's gitfile never dangles mid-refresh. An error here
    // is a refresh anomaly like any other (the caller wipes and re-clones).
    prune_stale_modules(cache_path)?;
    Ok(())
}

/// Resolve the remote's default branch from the `refs/remotes/origin/HEAD`
/// symref `git clone` records. A cache where the symref vanished or is not
/// symbolic is an anomaly — the caller re-clones (which re-creates it).
fn default_branch(repo: &Repository) -> Result<String> {
    let head = repo
        .find_reference("refs/remotes/origin/HEAD")
        .map_err(map_git_err)?;
    let target = head
        .symbolic_target()
        .map_err(map_git_err)?
        .ok_or_else(|| Error::Internal("origin/HEAD is not a symbolic ref".to_string()))?;
    target
        .strip_prefix("refs/remotes/origin/")
        .map(str::to_owned)
        .ok_or_else(|| Error::Internal(format!("unexpected origin/HEAD target: {target}")))
}

/// Fresh clone of `github_url` into `cache_path` (parent dirs created first).
/// A plain clone with `--recurse-submodules` — the remote's default branch
/// ends up checked out, `origin/HEAD` recorded, and every submodule work tree
/// populated at its recorded gitlink, exactly the state [`refresh`] relies
/// on. [`cache_clone_timeout`] bounds the whole clone, submodules included.
fn clone(
    github_url: &str,
    cache_path: &Path,
    token: Option<&str>,
    progress: Option<&CacheEnsureProgress>,
) -> Result<()> {
    if let Some(parent) = cache_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| Error::Internal(format!("failed to create cache dir: {e}")))?;
    }
    // `git -C <parent> clone <url> <dir-name>` so no argument is ever
    // interpreted relative to this process's cwd.
    let parent = cache_path
        .parent()
        .ok_or_else(|| Error::Internal("cache path has no parent".to_string()))?;
    let dir_name = cache_path
        .file_name()
        .ok_or_else(|| Error::Internal("cache path has no file name".to_string()))?;
    // `--` so a caller-supplied URL starting with `-` can never be parsed as
    // a git option (option injection). `--progress` only when someone is
    // listening: it forces progress output on a non-tty stderr.
    let mut args: Vec<&std::ffi::OsStr> = vec!["clone".as_ref(), "--recurse-submodules".as_ref()];
    if progress.is_some() {
        args.push("--progress".as_ref());
    }
    args.extend(["--".as_ref(), github_url.as_ref(), dir_name]);
    run_git_os_streamed(
        parent,
        &args,
        token,
        cache_clone_timeout(),
        chunk_fn(progress, CacheEnsureEvent::CloneChunk),
    )
    .inspect_err(|_| {
        // A failed clone must not leave a half-written cache behind for the
        // next caller's refresh to trip over.
        let _ = std::fs::remove_dir_all(cache_path);
    })
}

/// Forward one [`CacheEnsureEvent`] to the callback, if any.
fn emit(progress: Option<&CacheEnsureProgress>, event: CacheEnsureEvent) {
    if let Some(cb) = progress {
        cb(event);
    }
}

/// Adapt the ensure-level callback into a per-chunk [`ProgressChunkFn`] that
/// wraps each raw chunk in `variant` (e.g. [`CacheEnsureEvent::CloneChunk`]).
/// `None` when no one is listening, so streamed runs skip the pipe work.
fn chunk_fn(
    progress: Option<&CacheEnsureProgress>,
    variant: fn(String) -> CacheEnsureEvent,
) -> Option<ProgressChunkFn> {
    progress.map(|cb| {
        let cb = cb.clone();
        Arc::new(move |chunk: &str| cb(variant(chunk.to_string()))) as ProgressChunkFn
    })
}

/// Run blocking work under the per-repo cache lock for `cache_path`, so a
/// checkout provisioned FROM the cache never overlaps a concurrent
/// [`ensure_cached_repo`] refresh/re-clone of the same cache (which
/// hard-resets or deletes the directory mid-read). The closure runs on the
/// blocking pool and owns the guard: cancelling the async caller must not let
/// another operation touch the cache while its blocking work is still running.
///
/// # Errors
///
/// Returns `Error::Internal` if the blocking task fails; otherwise propagates the closure result.
pub async fn with_cache_lock_blocking<T, F>(cache_path: &Path, f: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    let lock = lock_for(cache_path);
    let guard = lock.lock_owned().await;
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        f()
    })
    .await
    .map_err(|e| Error::Internal(format!("repo cache task failed: {e}")))?
}

/// Seed a hub through temporary cache alternates, then dissociate before it is
/// exposed. Caller MUST hold `with_cache_lock_blocking` through this operation
/// and publication of the destination. Cache refresh, self-heal and eviction
/// cannot run while the hub borrows objects; afterwards it has no dependency on
/// the cache. A failed initialization remains unpublished and is rebuilt on retry.
pub(crate) fn seed_detached_bare(cache: &Path, bare: &Path) -> Result<()> {
    let source = Repository::open(cache).map_err(map_git_err)?;
    let objects = intent_core::canonicalize(source.path().join("objects"))
        .map_err(|e| Error::Internal(format!("cache object directory: {e}")))?;
    let objects = objects
        .to_str()
        .filter(|p| !p.contains(['\n', '\r']))
        .ok_or_else(|| Error::InvalidParams("cache object path cannot be an alternate".into()))?;
    let alternate = bare.join("objects/info/alternates");
    std::fs::write(&alternate, format!("{objects}\n"))
        .map_err(|e| Error::Internal(format!("write hub alternate: {e}")))?;
    sync_bare_base(cache, bare)?;
    // Unlike -l, -a copies the reachable objects borrowed from alternates.
    run_git(bare, &["repack", "-a", "-d"], None, cache_clone_timeout())?;
    std::fs::remove_file(alternate)
        .map_err(|e| Error::Internal(format!("dissociate hub alternate: {e}")))?;
    run_git(
        bare,
        &["fsck", "--connectivity-only", "--no-dangling"],
        None,
        cache_clone_timeout(),
    )
}

/// Copy only the cache's forge-tracking branch refs into the head-owned base
/// namespace. The caller holds the cache lock. No configured remote, network
/// fetch, agent refs or checkpoint refs are involved. Fetch imports missing
/// objects normally when refreshing an already-dissociated hub.
pub(crate) fn sync_bare_base(cache: &Path, bare: &Path) -> Result<()> {
    let source = Repository::open(cache).map_err(map_git_err)?;
    let destination = Repository::open_bare(bare).map_err(map_git_err)?;
    let mut wanted = BTreeMap::new();
    for reference in source
        .references_glob("refs/remotes/origin/*")
        .map_err(map_git_err)?
    {
        let reference = reference.map_err(map_git_err)?;
        // origin/HEAD is symbolic, not a forge branch.
        if reference.symbolic_target_bytes().is_some() {
            continue;
        }
        let name = reference
            .name()
            .map_err(|e| Error::InvalidParams(format!("non-UTF-8 cache branch: {e}")))?;
        let branch = name
            .strip_prefix("refs/remotes/origin/")
            .expect("glob prefix");
        wanted.insert(format!("refs/heads/{branch}"), name.to_string());
    }
    // Remove obsolete heads before fetching: topic and topic/subtopic cannot
    // coexist as Git refs. Fetching first would fail before reaching the prune
    // on every retry. This loop touches only the head-owned base namespace;
    // checkpoint/agent/publication refs keep their objects pinned throughout.
    for reference in destination
        .references_glob("refs/heads/*")
        .map_err(map_git_err)?
    {
        let mut reference = reference.map_err(map_git_err)?;
        let name = reference
            .name()
            .map_err(|e| Error::InvalidParams(format!("non-UTF-8 hub base branch: {e}")))?;
        if !wanted.contains_key(name) {
            reference.delete().map_err(map_git_err)?;
        }
    }
    if !wanted.is_empty() {
        let specs: Vec<String> = wanted
            .iter()
            .map(|(dst, src)| format!("+{src}:{dst}"))
            .collect();
        let mut args = vec![
            std::ffi::OsStr::new("fetch"),
            std::ffi::OsStr::new("--no-tags"),
            std::ffi::OsStr::new("--no-write-fetch-head"),
            std::ffi::OsStr::new("--"),
            cache.as_os_str(),
        ];
        args.extend(specs.iter().map(std::ffi::OsStr::new));
        run_git_os(bare, &args, None, cache_clone_timeout())?;
    }
    Ok(())
}

/// Branches read from a cached clone by [`list_cached_branches`] — no
/// network I/O involved.
#[derive(Debug)]
pub struct CachedBranches {
    /// Remote-tracking branch names (`refs/remotes/origin/*` with the `HEAD`
    /// symref excluded), sorted.
    pub branches: Vec<String>,
    /// The remote's default branch per the `origin/HEAD` symref recorded at
    /// clone time, when resolvable.
    pub default_branch: Option<String>,
}

/// List branches from the cached clone at `<cache_root>/<owner>/<repo>`
/// (case-folded, see [`cache_path_for`]) without touching the network. A
/// cache miss (missing dir or an unopenable
/// repo) is a graceful `Ok(None)`, never an error. Briefly holds the
/// per-repo cache lock so a concurrent [`ensure_cached_repo`] refresh or
/// re-clone is never observed mid-mutation — but only via `try_lock`: when
/// the lock is contended the write path is actively (re)building the slot,
/// so its refs are not trustworthy anyway and this read reports a miss
/// (`Ok(None)`) immediately instead of stalling behind an entire
/// clone/refresh (submodules included). A [`with_cache_lock_blocking`]
/// holder (checkout provisioning FROM the cache, whose refs are perfectly
/// trustworthy) folds to the same graceful miss — a deliberate trade-off
/// favoring promptness over a hit during that briefer window.
///
/// The cache is keyed by the case-folded `<owner>/<repo>` segments only, while
/// creation accepts GitHub-style URLs from any host and treats same-named origins as
/// distinct (see [`ensure_cached_repo`]'s origin check). This GitHub-scoped
/// reader therefore verifies the slot's `origin` actually points at
/// `github.com/<owner>/<repo>`; a slot occupied by another host's clone (or
/// a local seed) is a miss, never another repo's branch list.
///
/// # Errors
///
/// Returns `Error::InvalidParams` if `owner`/`repo` is not a safe path segment; `Error::Internal` if reading the cached branch list fails.
pub async fn list_cached_branches(
    cache_root: &Path,
    owner: &str,
    repo: &str,
) -> Result<Option<CachedBranches>> {
    validate_segment("owner", owner)?;
    validate_segment("repo", repo)?;
    let cache_path = cache_path_for(cache_root, owner, repo);

    let lock = lock_for(&cache_path);
    let Ok(guard) = lock.try_lock_owned() else {
        return Ok(None);
    };

    let owner = owner.to_string();
    let repo = repo.to_string();
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        list_cached_branches_blocking(&cache_path, &owner, &repo)
    })
    .await
    .map_err(|e| Error::Internal(format!("repo cache task failed: {e}")))?
}

/// Blocking body of [`list_cached_branches`]: read-only ref enumeration of
/// the cached clone. An unopenable repo counts as a cache miss (the write
/// path self-heals it on the next ensure), as does an `origin` that is not
/// `github.com/<owner>/<repo>`.
fn list_cached_branches_blocking(
    cache_path: &Path,
    owner: &str,
    repo_name: &str,
) -> Result<Option<CachedBranches>> {
    let Ok(repo) = Repository::open(cache_path) else {
        return Ok(None);
    };
    let origin_url = repo
        .find_remote("origin")
        .ok()
        .and_then(|r| r.url().ok().map(String::from));
    if !origin_url.is_some_and(|url| origin_is_github_slot(&url, owner, repo_name)) {
        return Ok(None);
    }
    let mut branches = Vec::new();
    let iter = repo
        .branches(Some(git2::BranchType::Remote))
        .map_err(map_git_err)?;
    for entry in iter {
        let (branch, _) = entry.map_err(map_git_err)?;
        let Some(name) = branch.name().map_err(map_git_err)? else {
            continue;
        };
        if let Some(short) = name.strip_prefix("origin/") {
            if short != "HEAD" {
                branches.push(short.to_string());
            }
        }
    }
    branches.sort_unstable();
    // A vanished / non-symbolic `origin/HEAD` is an anomaly the write path
    // self-heals; the read path just omits the default branch.
    let default_branch = default_branch(&repo).ok();
    Ok(Some(CachedBranches {
        branches,
        default_branch,
    }))
}

/// Provision a **standalone** plain-clone checkout from a cached repo (the
/// `direct` fallback of `workspace.create` cache hydration, used when the
/// filesystem cannot CoW-clone the cache into the workspaces root).
///
/// Steps (all local, no network):
/// 1. `git clone <cache_path> <checkout_path>` — a plain local clone
///    (hardlinked objects where the filesystem allows).
/// 2. Copy the cache's remote-tracking refs (`refs/remotes/origin/*`, the
///    GitHub branches) into the clone so `base_ref` resolution sees every
///    upstream branch, not just the cache's default.
/// 3. Create + check out `branch` from `base_ref` (same resolution and
///    branch-reuse semantics as the `CoW` checkout path) and hard-reset to it.
/// 4. Retarget `origin` from the cache path to `origin_url` (the real GitHub
///    URL), so pushes/fetches in the checkout never touch the cache.
/// 5. Populate submodules from the cache's local module git dirs
///    ([`hydrate_submodules_from_cache`]) — best-effort: a submodule anomaly
///    degrades to unpopulated submodules with a warning, never a failed
///    provisioning.
///
/// Returns the SHA the checkout lands on. On failure after the clone, the
/// partially provisioned `checkout_path` is removed best-effort. Blocking —
/// callers run it on the blocking pool.
#[cfg(test)]
pub(crate) fn provision_direct_checkout(
    cache_path: &Path,
    checkout_path: &Path,
    origin_url: &str,
    branch: &str,
    base_ref: Option<&str>,
) -> Result<String> {
    provision_direct_checkout_with_progress(
        cache_path,
        checkout_path,
        origin_url,
        branch,
        base_ref,
        None,
    )
}

/// [`provision_direct_checkout`] with an optional raw-chunk progress
/// callback: the submodule-population `git submodule update … --progress`
/// output streams through `on_submodule_chunk` as it arrives. `None` behaves
/// exactly like [`provision_direct_checkout`].
///
/// # Errors
///
/// Returns [`Error::BaseRefUnresolvable`] if `base_ref` does not resolve; `Error::Internal` for clone, checkout, or submodule-population failures.
pub fn provision_direct_checkout_with_progress(
    cache_path: &Path,
    checkout_path: &Path,
    origin_url: &str,
    branch: &str,
    base_ref: Option<&str>,
    on_submodule_chunk: Option<ProgressChunkFn>,
) -> Result<String> {
    let sha =
        provision_plain_clone_checkout(cache_path, checkout_path, origin_url, branch, base_ref)?;
    if let Err(e) = hydrate_submodules_from_cache(cache_path, checkout_path, on_submodule_chunk) {
        tracing::warn!(
            checkout = %checkout_path.display(),
            cache = %cache_path.display(),
            error = %e,
            "provision_direct_checkout: submodule population failed; checkout provisioned with unpopulated submodules"
        );
    }
    Ok(sha)
}

/// Populate the checkout's submodules using only the cache's local objects.
///
/// A plain local clone carries the superproject alone: gitlink paths are
/// empty directories and `.git/modules` does not exist. Copy the cache's
/// `.git/modules` tree (the submodule git dirs the cache clone/refresh keeps
/// populated) into the checkout, then run `git submodule update --init
/// --recursive --force`: for each submodule git already finds
/// `.git/modules/<name>`, so it reconnects the work tree to it and checks out
/// the recorded gitlink from local objects instead of cloning over the
/// network. Nested submodules sit inside the copied tree at their expected
/// paths, so the recursion stays local too. The update runs strictly offline
/// ([`update_checkout_submodules`]): a gitlink the cache does not hold (or a
/// submodule with no copied git dir) fails the update and degrades to the
/// caller's warning path instead of silently fetching from the network.
///
/// `submodule init` (the `--init` half) records `submodule.<name>.url` from
/// `.gitmodules`, resolved against the checkout's `origin` — already
/// retargeted at the real URL — and the closing `submodule sync --recursive`
/// re-points every submodule's own `remote.origin.url` at the same
/// resolution, so no config value references the cache and deleting the cache
/// never breaks the checkout. Skipped entirely (no subprocess) when the
/// checkout has no `.gitmodules`.
///
/// The copy is filtered to **live** top-level modules only (the same
/// liveness rule as the refresh prune, seeded from the checkout's
/// `.gitmodules`), so a cache still carrying a dead module dir — e.g. one
/// refreshed before pruning existed — never leaks it into the checkout.
/// Nested subtrees copy wholesale: the cache work trees sit at the tip,
/// and a checkout at an older `base_ref` can select a gitlink that still
/// names a nested module the tip dropped, so nested liveness is only
/// decidable after the update populates the checkout's own work trees —
/// the closing [`prune_stale_modules`] then removes the dead nested dirs
/// the copy kept. A liveness/copy/prune failure follows the caller's
/// existing degrade-with-warning path.
fn hydrate_submodules_from_cache(
    cache_path: &Path,
    checkout_path: &Path,
    on_chunk: Option<ProgressChunkFn>,
) -> Result<()> {
    if !crate::submodule::has_submodules(checkout_path) {
        return Ok(());
    }
    let src = cache_path.join(".git").join("modules");
    let dst = checkout_path.join(".git").join("modules");
    if src.is_dir() && !dst.exists() {
        let copied = match collect_module_liveness(checkout_path, false)? {
            Some(live) => copy_modules_subdir(&src, &dst, Path::new(""), &live),
            // A module name/path we cannot map conservatively: copy
            // everything rather than risk dropping a live module.
            None => copy_dir_recursive(&src, &dst),
        };
        copied.map_err(|e| {
            Error::Internal(format!(
                "cannot copy submodule git dirs from the cache: {e}"
            ))
        })?;
    }
    update_checkout_submodules_streamed(checkout_path, on_chunk)?;
    // Only now do the checkout's work trees match its checked-out ref, so
    // nested liveness is decidable: drop the dead nested module dirs the
    // wholesale copy above kept.
    prune_stale_modules(checkout_path)?;
    sync_submodule_urls(checkout_path)
}

/// Re-point recorded submodule URLs (`submodule.<name>.url` in the
/// checkout's config and each submodule's own `remote.origin.url`) at what
/// `.gitmodules` currently says (`git submodule sync --recursive`). The
/// shared closing step of both hydration paths
/// ([`hydrate_submodules_from_cache`] and
/// [`crate::cow_checkout::provision_cow_checkout`]) so no checkout keeps a
/// URL copied from its source. No token: this rewrites local config only.
pub(crate) fn sync_submodule_urls(checkout_path: &Path) -> Result<()> {
    run_git(
        checkout_path,
        &["submodule", "sync", "--recursive"],
        None,
        cache_fetch_timeout(),
    )
}

/// Force-sync every submodule work tree in `checkout_path` to its recorded
/// gitlink (`git submodule update --init --recursive --force`). Strictly
/// offline: `--no-fetch` disables the missing-object fetch fallback and
/// `protocol.allow=never` refuses every transport a `--init` clone could
/// use (both propagate to nested submodules via `GIT_CONFIG_PARAMETERS`),
/// so a gitlink the module git dirs do not hold fails the update — callers
/// degrade with a warning — instead of silently contacting the recorded
/// URL. A `protocol.<name>.allow` set in the environment (tests allow
/// `file`) still overrides the general policy. Shared with
/// [`crate::cow_checkout::provision_cow_checkout`], whose byte copy carries
/// the source's module git dirs but whose hard reset never touches submodule
/// work trees. No token: these paths never touch the network.
pub(crate) fn update_checkout_submodules(checkout_path: &Path) -> Result<()> {
    update_checkout_submodules_streamed(checkout_path, None)
}

/// [`update_checkout_submodules`] with an optional per-chunk stderr callback:
/// when set, `--progress` is added and the update's output streams through
/// `on_chunk` as it arrives (submodule checkout progress for large modules).
fn update_checkout_submodules_streamed(
    checkout_path: &Path,
    on_chunk: Option<ProgressChunkFn>,
) -> Result<()> {
    let base = [
        "-c",
        "protocol.allow=never",
        "submodule",
        "update",
        "--init",
        "--recursive",
        "--force",
        "--no-fetch",
    ];
    let mut args: Vec<&str> = base.to_vec();
    if on_chunk.is_some() {
        args.push("--progress");
    }
    run_git_streamed(checkout_path, &args, None, cache_fetch_timeout(), on_chunk)
}

/// Plain recursive directory copy (dirs, files, symlinks recreated). The
/// submodule git dirs this copies are not CoW-cloneable as a unit here (the
/// destination `.git` already exists), and correctness beats sharing for
/// them.
fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &to)?;
        } else {
            copy_dir_entry(&entry, ty, &to)?;
        }
    }
    Ok(())
}

/// Copy one non-directory dir entry (file or symlink) to `to`.
fn copy_dir_entry(
    entry: &std::fs::DirEntry,
    ty: std::fs::FileType,
    to: &Path,
) -> std::io::Result<()> {
    if ty.is_symlink() {
        #[cfg(unix)]
        std::os::unix::fs::symlink(std::fs::read_link(entry.path())?, to)?;
        #[cfg(not(unix))]
        {
            std::fs::copy(entry.path(), to)?;
        }
    } else {
        std::fs::copy(entry.path(), to)?;
    }
    Ok(())
}

/// Live submodules at one `.git/modules` nesting level: each module's git
/// dir path relative to that level's `modules/` dir (the `.gitmodules`
/// module *name*, one directory component per `/`-separated segment) mapped
/// to the liveness of the module's own nested `modules/` subtree. `None`
/// marks a live module whose nesting is opaque — its work tree could not be
/// read, or nested liveness was deliberately not judged (the hydration
/// copy) — so its subtree is kept (or copied) wholesale rather than guessed
/// at.
#[derive(Default)]
struct ModuleLiveness {
    modules: BTreeMap<PathBuf, Option<ModuleLiveness>>,
}

/// Read the live module set from `root/.gitmodules`, recursing into nested
/// submodules through the work trees under `root` when `recurse_nested` is
/// set — valid only when those work trees sit at the same ref as the
/// `.gitmodules` chain being read (the refresh prune on the cache, the
/// post-update prune on a checkout). With `recurse_nested` unset every
/// module's nesting is opaque: the hydration copy filter uses this because
/// at copy time the only populated work trees are the cache's, which sit at
/// the tip — a checkout at an older `base_ref` can select a gitlink that
/// still names a nested module the tip dropped, so judging nested liveness
/// from the tip could drop a live module's git dir.
///
/// Returns `Ok(None)` when a module name or path cannot be mapped to a
/// module dir safely (non-UTF-8, absolute, `..`, …): the caller must then
/// treat the whole level as opaque and keep every dir — a kept dead dir is
/// harmless, a wrongly-pruned live one is not. A missing `.gitmodules`
/// yields an empty (all-dead) set; an unreadable one is an error.
fn collect_module_liveness(root: &Path, recurse_nested: bool) -> Result<Option<ModuleLiveness>> {
    let gitmodules = root.join(".gitmodules");
    if !gitmodules.exists() {
        return Ok(Some(ModuleLiveness::default()));
    }
    let cfg = git2::Config::open(&gitmodules).map_err(map_git_err)?;
    let mut modules = BTreeMap::new();
    let mut entries = cfg.entries(None).map_err(map_git_err)?;
    while let Some(entry) = entries.next() {
        let entry = entry.map_err(map_git_err)?;
        let Ok(name) = entry.name() else {
            return Ok(None);
        };
        let Some(module) = name
            .strip_prefix("submodule.")
            .and_then(|n| n.strip_suffix(".path"))
        else {
            continue;
        };
        let Ok(worktree_rel) = entry.value() else {
            return Ok(None);
        };
        let (Some(module_dir), Some(worktree_rel)) =
            (safe_rel_path(module), safe_rel_path(worktree_rel))
        else {
            return Ok(None);
        };
        let worktree = root.join(worktree_rel);
        let nested = if recurse_nested && worktree.is_dir() {
            collect_module_liveness(&worktree, true)?
        } else {
            None
        };
        modules.insert(module_dir, nested);
    }
    Ok(Some(ModuleLiveness { modules }))
}

/// `s` as a relative path of plain (`Normal`) components only, or `None`
/// when it is empty or carries anything (`..`, a root, a leading `./`) that
/// could make it name something outside — or alias something inside — the
/// modules dir (or, for [`crate::cow_checkout`]'s orphan cleanup, the
/// checkout work tree).
pub(crate) fn safe_rel_path(s: &str) -> Option<PathBuf> {
    let p = Path::new(s);
    p.components().next()?;
    p.components()
        .all(|c| matches!(c, std::path::Component::Normal(_)))
        .then(|| p.components().collect())
}

/// Prune dead module git dirs from a work tree's `.git/modules` tree: every
/// dir the current `.gitmodules` chain no longer names as a module (or an
/// ancestor component of one) is removed. A liveness set that cannot be
/// mapped safely keeps everything — never guess a live module away. Used on
/// the cache after a refresh and shared with [`crate::cow_checkout`], whose
/// byte copy carries the source's module dirs even when the checked-out ref
/// no longer registers them.
pub(crate) fn prune_stale_modules(cache_path: &Path) -> Result<()> {
    let modules_dir = cache_path.join(".git").join("modules");
    if !modules_dir.is_dir() {
        return Ok(());
    }
    match collect_module_liveness(cache_path, true)? {
        Some(live) => prune_modules_subdir(&modules_dir, Path::new(""), &live),
        None => Ok(()),
    }
}

/// Depth-first prune of one `modules/` level: a dir naming a live module is
/// kept (recursing into its nested `modules/` subtree when its liveness is
/// known), a dir that is an ancestor component of a live multi-segment
/// module name is descended into, and anything else is a dead module's git
/// dir — removed. Non-directory entries are left alone.
fn prune_modules_subdir(fs_dir: &Path, rel: &Path, live: &ModuleLiveness) -> Result<()> {
    let io_err =
        |e: std::io::Error| Error::Internal(format!("cannot prune stale module dirs: {e}"));
    for entry in std::fs::read_dir(fs_dir).map_err(io_err)? {
        let entry = entry.map_err(io_err)?;
        if !entry.file_type().map_err(io_err)?.is_dir() {
            continue;
        }
        let child_rel = rel.join(entry.file_name());
        match live.modules.get(&child_rel) {
            Some(Some(nested)) => {
                let nested_modules = entry.path().join("modules");
                if nested_modules.is_dir() {
                    prune_modules_subdir(&nested_modules, Path::new(""), nested)?;
                }
            }
            // Live but opaque nesting: keep the subtree wholesale.
            Some(None) => {}
            None => {
                if live.modules.keys().any(|m| m.starts_with(&child_rel)) {
                    prune_modules_subdir(&entry.path(), &child_rel, live)?;
                } else {
                    std::fs::remove_dir_all(entry.path()).map_err(io_err)?;
                }
            }
        }
    }
    Ok(())
}

/// Filtered counterpart of [`copy_dir_recursive`] for one `modules/` level:
/// live module dirs are copied (their nested `modules/` subtree filtered in
/// turn when its liveness is known), ancestor components of live
/// multi-segment module names are descended into, dead module dirs are
/// skipped. Non-directory entries copy as-is.
fn copy_modules_subdir(
    src: &Path,
    dst: &Path,
    rel: &Path,
    live: &ModuleLiveness,
) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let to = dst.join(entry.file_name());
        if !ty.is_dir() {
            copy_dir_entry(&entry, ty, &to)?;
            continue;
        }
        let child_rel = rel.join(entry.file_name());
        match live.modules.get(&child_rel) {
            Some(Some(nested)) => copy_module_dir(&entry.path(), &to, nested)?,
            Some(None) => copy_dir_recursive(&entry.path(), &to)?,
            None => {
                if live.modules.keys().any(|m| m.starts_with(&child_rel)) {
                    copy_modules_subdir(&entry.path(), &to, &child_rel, live)?;
                }
            }
        }
    }
    Ok(())
}

/// Copy one live module's git dir, filtering only its nested `modules/`
/// subtree through `nested` — everything else (objects, refs, config, …)
/// copies verbatim.
fn copy_module_dir(src: &Path, dst: &Path, nested: &ModuleLiveness) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let to = dst.join(entry.file_name());
        if ty.is_dir() && entry.file_name() == "modules" {
            copy_modules_subdir(&entry.path(), &to, Path::new(""), nested)?;
        } else if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &to)?;
        } else {
            copy_dir_entry(&entry, ty, &to)?;
        }
    }
    Ok(())
}

/// Remove remote `name` from `repo`, editing only the repository's own
/// (local) config. libgit2's `remote_delete` walks `remote.<name>.*` across
/// every config level but deletes from the repository level, so an entry
/// inherited from the global config — a developer's
/// `remote.origin.prune = true` — fails the whole removal with "could not
/// find key" (intent-hq/intent#5326). This mirrors its effect scoped to the
/// local level, leaving inherited entries untouched: every ref matching the
/// destination of one of the remote's configured fetch refspecs
/// (`remote.<name>.fetch`, as `git_remote_delete` does — falling back to
/// `refs/remotes/<name>/*` only when no fetch refspec is configured), the
/// `branch.*.remote` / `branch.*.merge` pairs naming the remote, then every
/// `remote.<name>.*` key.
pub(crate) fn remove_remote_local_only(repo: &Repository, name: &str) -> Result<()> {
    let remote = match repo.find_remote(name) {
        Ok(remote) => Some(remote),
        Err(e) if e.code() == ErrorCode::NotFound => None,
        Err(e) => return Err(map_git_err(e)),
    };
    // A configured fetch refspec may have no destination (`refs/heads/main`,
    // `refs/heads/main:`, or a negative `^refs/heads/x`): it stores nothing
    // locally, so it matches no ref — and, being configured, it also rules
    // out the `refs/remotes/<name>/*` fallback. `Refspec::dst_bytes` unwraps a
    // NULL destination, so read the destination from the refspec text instead.
    let mut has_fetch_refspec = false;
    let mut dst_patterns: Vec<Vec<u8>> = Vec::new();
    for spec in remote.iter().flat_map(git2::Remote::refspecs) {
        if spec.direction() != Direction::Fetch {
            continue;
        }
        has_fetch_refspec = true;
        if let Some(dst) = fetch_refspec_dst(spec.bytes()) {
            dst_patterns.push(dst.to_vec());
        }
    }
    if !has_fetch_refspec {
        dst_patterns.push(format!("refs/remotes/{name}/*").into_bytes());
    }
    // Match and delete on the raw name bytes: a ref name need not be UTF-8,
    // and a `&str` round-trip would silently skip such a ref.
    let mut doomed: Vec<git2::Reference<'_>> = Vec::new();
    for reference in repo.references().map_err(map_git_err)? {
        let reference = reference.map_err(map_git_err)?;
        if dst_patterns
            .iter()
            .any(|pattern| refspec_pattern_matches(pattern, reference.name_bytes()))
        {
            doomed.push(reference);
        }
    }
    for mut reference in doomed {
        reference.delete().map_err(map_git_err)?;
    }

    let mut local = repo
        .config()
        .map_err(map_git_err)?
        .open_level(ConfigLevel::Local)
        .map_err(map_git_err)?;
    let remote_prefix = format!("remote.{name}.");
    let mut remote_keys: Vec<String> = Vec::new();
    let mut branch_sections: Vec<String> = Vec::new();
    {
        let mut entries = local.entries(None).map_err(map_git_err)?;
        while let Some(entry) = entries.next() {
            let entry = entry.map_err(map_git_err)?;
            let Ok(key) = entry.name() else {
                continue;
            };
            if key.starts_with(&remote_prefix) {
                if !remote_keys.iter().any(|k| k == key) {
                    remote_keys.push(key.to_owned());
                }
            } else if let Some(section) = key
                .strip_prefix("branch.")
                .and_then(|k| k.strip_suffix(".remote"))
            {
                if entry.value().is_ok_and(|v| v == name) {
                    branch_sections.push(section.to_owned());
                }
            }
        }
    }
    for section in branch_sections {
        for key in ["remote", "merge"] {
            if let Err(e) = local.remove(&format!("branch.{section}.{key}")) {
                if e.code() != ErrorCode::NotFound {
                    return Err(map_git_err(e));
                }
            }
        }
    }
    for key in remote_keys {
        local.remove_multivar(&key, ".*").map_err(map_git_err)?;
    }
    Ok(())
}

/// The destination side of a fetch refspec `spec`, or `None` when it has no
/// destination — mirroring `git_refspec__parse` for the fetch direction: an
/// optional leading `+`, the right side is what follows the *last* `:`, and a
/// missing or empty right side leaves the destination unset (a negative
/// `^…` refspec has no right side at all).
fn fetch_refspec_dst(spec: &[u8]) -> Option<&[u8]> {
    let spec = spec.strip_prefix(b"+").unwrap_or(spec);
    let colon = spec.iter().rposition(|&b| b == b':')?;
    let dst = &spec[colon + 1..];
    (!dst.is_empty()).then_some(dst)
}

/// Whether a refspec destination `pattern` matches the reference `name`, on
/// raw bytes. libgit2 accepts a refspec side that is either a literal name or
/// carries exactly one `*`, matched as an unanchored-in-the-middle prefix /
/// suffix pair — the same shapes `git_refspec_dst_matches` answers.
fn refspec_pattern_matches(pattern: &[u8], name: &[u8]) -> bool {
    match pattern.iter().position(|&b| b == b'*') {
        None => pattern == name,
        Some(star) => {
            let (prefix, suffix) = (&pattern[..star], &pattern[star + 1..]);
            name.len() >= prefix.len() + suffix.len()
                && name.starts_with(prefix)
                && name.ends_with(suffix)
        }
    }
}

/// Body of the Direct plain-clone provisioner: local `git clone` of
/// `source_path`, overlay of the source's remote-tracking refs, branch +
/// checkout + hard reset, then `origin` retargeted at `origin_url` (the real
/// upstream) so the clone never keeps a reference to `source_path`. The
/// origin step runs last so `base_ref` resolution still sees the source's
/// remote-tracking refs.
///
/// Returns the SHA the checkout lands on. On failure after the clone, the
/// partially provisioned `checkout_path` is removed best-effort. Blocking —
/// callers run it on the blocking pool.
pub(crate) fn provision_plain_clone_checkout(
    source_path: &Path,
    checkout_path: &Path,
    origin_url: &str,
    branch: &str,
    base_ref: Option<&str>,
) -> Result<String> {
    if let Some(parent) = checkout_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| Error::Internal(format!("cannot create checkout parent dir: {e}")))?;
    }
    let parent = checkout_path
        .parent()
        .ok_or_else(|| Error::Internal("checkout path has no parent".to_string()))?;
    let dir_name = checkout_path
        .file_name()
        .ok_or_else(|| Error::Internal("checkout path has no file name".to_string()))?;
    let args: Vec<&std::ffi::OsStr> = vec![
        "clone".as_ref(),
        "--".as_ref(),
        source_path.as_os_str(),
        dir_name,
    ];
    run_git_os(parent, &args, None, cache_clone_timeout())?;
    (|| {
        // The local clone only maps the source's refs/heads/* into
        // refs/remotes/origin/*; overlay the source's own remote-tracking refs
        // so every upstream branch resolves as a base ref. `--no-prune`
        // because an inherited `remote.origin.prune` / `fetch.prune` would
        // otherwise delete every copied ref the source does not itself carry
        // under refs/remotes/origin/* (intent-hq/intent#5326).
        run_git(
            checkout_path,
            &[
                "fetch",
                "--no-prune",
                "origin",
                "+refs/remotes/origin/*:refs/remotes/origin/*",
            ],
            None,
            cache_fetch_timeout(),
        )?;
        // Match the CoW path's preference for an existing source-local branch.
        // A local clone maps source heads to origin/*; the overlay above can
        // replace that tip with a stale upstream ref (notably after a cached
        // PR branch has advanced). Materialize the source-local branch in the
        // new destination before checkout, without changing either source ref.
        let source = Repository::open(source_path).map_err(map_git_err)?;
        match source.find_branch(branch, git2::BranchType::Local) {
            Ok(source_branch) => {
                let destination = Repository::open(checkout_path).map_err(map_git_err)?;
                match destination.find_branch(branch, git2::BranchType::Local) {
                    Ok(_) => {}
                    Err(error) if error.code() == git2::ErrorCode::NotFound => {
                        let tip = source_branch.get().peel_to_commit().map_err(map_git_err)?;
                        let commit = destination.find_commit(tip.id()).map_err(map_git_err)?;
                        let mut materialized = destination
                            .branch(branch, &commit, false)
                            .map_err(map_git_err)?;
                        // Preserve Direct checkout's best-effort tracking setup.
                        let _ = materialized.set_upstream(Some(&format!("origin/{branch}")));
                    }
                    Err(error) => return Err(map_git_err(error)),
                };
            }
            Err(error) if error.code() == git2::ErrorCode::NotFound => {}
            Err(error) => return Err(map_git_err(error)),
        }
        let sha =
            crate::cow_checkout::checkout_in_clone(checkout_path, branch, base_ref, "origin")?;
        let repo = Repository::open(checkout_path).map_err(map_git_err)?;
        repo.remote_set_url("origin", origin_url)
            .map_err(map_git_err)?;
        Ok(sha)
    })()
    .inspect_err(|_| {
        let _ = std::fs::remove_dir_all(checkout_path);
    })
}

/// Provision an independent standalone `Direct` checkout by cloning another
/// standalone repository (`source_path`) without hardlinks or shared gitdir
/// metadata. Used when isolated `workspace.create` targets another workspace's
/// daemon-owned standalone checkout and `CoW` is unsupported or unavailable.
///
/// Portable remotes from `source_path` are preserved via
/// `cow_checkout::resolve_source_origin`; if `source_path` has no portable
/// `origin`, the clone's local `origin` (which `git clone` pointed at
/// `source_path`) is removed so the new checkout has no dependency on the
/// source workspace folder.
///
/// # Errors
///
/// Returns `Error::Unsupported` when `source_path/.git` is a gitfile (linked
/// worktree); [`Error::BaseRefUnresolvable`] when `base_ref` does not resolve;
/// `Error::Internal` for filesystem or git failures.
pub fn provision_standalone_direct_checkout(
    source_path: &Path,
    checkout_path: &Path,
    branch: &str,
    base_ref: Option<&str>,
    remote: &str,
) -> Result<String> {
    if !std::fs::symlink_metadata(source_path.join(".git")).is_ok_and(|m| m.file_type().is_dir()) {
        return Err(Error::Unsupported(format!(
            "standalone clone requires a standalone git directory, not a linked worktree: {}",
            source_path.display()
        )));
    }
    if let Some(parent) = checkout_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| Error::Internal(format!("cannot create checkout parent dir: {e}")))?;
    }
    let parent = checkout_path
        .parent()
        .ok_or_else(|| Error::Internal("checkout path has no parent".to_string()))?;
    let dir_name = checkout_path
        .file_name()
        .ok_or_else(|| Error::Internal("checkout path has no file name".to_string()))?;
    let args: Vec<&std::ffi::OsStr> = vec![
        "clone".as_ref(),
        "--no-hardlinks".as_ref(),
        "--".as_ref(),
        source_path.as_os_str(),
        dir_name,
    ];
    run_git_os(parent, &args, None, cache_clone_timeout())?;
    let sha = (|| {
        let source = Repository::open(source_path).map_err(map_git_err)?;
        // Overlay remote-tracking refs from the source's remotes so `base_ref`
        // sees upstream branches carried by the source standalone checkout.
        if source.find_remote("origin").is_ok() {
            let _ = run_git(
                checkout_path,
                &[
                    "fetch",
                    "--no-prune",
                    "origin",
                    "+refs/remotes/origin/*:refs/remotes/origin/*",
                ],
                None,
                cache_fetch_timeout(),
            );
        }
        // Materialize an existing source-local branch if requested.
        match source.find_branch(branch, git2::BranchType::Local) {
            Ok(source_branch) => {
                let destination = Repository::open(checkout_path).map_err(map_git_err)?;
                match destination.find_branch(branch, git2::BranchType::Local) {
                    Ok(_) => {}
                    Err(error) if error.code() == git2::ErrorCode::NotFound => {
                        let tip_id = source_branch
                            .get()
                            .peel_to_commit()
                            .map_err(map_git_err)?
                            .id();
                        let commit = destination.find_commit(tip_id).map_err(map_git_err)?;
                        destination
                            .branch(branch, &commit, false)
                            .map_err(map_git_err)?;
                    }
                    Err(error) => return Err(map_git_err(error)),
                };
            }
            Err(error) if error.code() == git2::ErrorCode::NotFound => {}
            Err(error) => return Err(map_git_err(error)),
        }
        let sha = crate::cow_checkout::checkout_in_clone(checkout_path, branch, base_ref, remote)?;
        // Rewrite remotes so the clone never keeps `origin = source_path`.
        let dest = Repository::open(checkout_path).map_err(map_git_err)?;
        let source_origin = source.find_remote("origin").ok();
        let resolved_origin = source_origin
            .as_ref()
            .and_then(|r| r.url().ok())
            .and_then(|u| crate::cow_checkout::resolve_source_origin(source_path, u));
        let resolved_push = source_origin
            .as_ref()
            .and_then(|r| r.pushurl().ok().flatten())
            .and_then(|u| crate::cow_checkout::resolve_source_origin(source_path, u));
        if let Some(url) = resolved_origin {
            dest.remote_set_url("origin", &url).map_err(map_git_err)?;
            if let Some(push) = resolved_push {
                dest.remote_set_pushurl("origin", Some(&push))
                    .map_err(map_git_err)?;
            }
        } else {
            remove_remote_local_only(&dest, "origin")?;
        }
        // Copy any other portable remotes from the source.
        if let Ok(remotes) = source.remotes() {
            for name in remotes.iter().flatten().flatten() {
                if name == "origin" {
                    continue;
                }
                if let Ok(r) = source.find_remote(name) {
                    if let Some(url) = r
                        .url()
                        .ok()
                        .and_then(|u| crate::cow_checkout::resolve_source_origin(source_path, u))
                    {
                        let _ = dest.remote(name, &url);
                        if let Some(push) = r.pushurl().ok().flatten().and_then(|u| {
                            crate::cow_checkout::resolve_source_origin(source_path, u)
                        }) {
                            let _ = dest.remote_set_pushurl(name, Some(&push));
                        }
                    }
                }
            }
        }
        Ok(sha)
    })()
    .inspect_err(|_| {
        let _ = std::fs::remove_dir_all(checkout_path);
    })?;
    if let Err(e) = hydrate_submodules_from_cache(source_path, checkout_path, None) {
        tracing::warn!(
            checkout = %checkout_path.display(),
            source = %source_path.display(),
            error = %e,
            "provision_standalone_direct_checkout: submodule population failed; checkout provisioned with unpopulated submodules"
        );
    }
    Ok(sha)
}

/// Delete the cache dir (self-heal / pre-clone cleanup). Missing path is fine.
fn remove_cache_path(cache_path: &Path) -> Result<()> {
    match std::fs::remove_dir_all(cache_path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::Internal(format!(
            "failed to remove repo cache dir: {e}"
        ))),
    }
}

/// Reject `owner`/`repo` values that would escape the cache root, collapse
/// path segments, or read as a git option (leading `-`) — they come from
/// external input (GitHub URLs / API payloads).
fn validate_segment(what: &str, value: &str) -> Result<()> {
    let bad = value.is_empty()
        || value == "."
        || value == ".."
        || value.starts_with('-')
        || value.contains('/')
        || value.contains('\\')
        || value.contains('\0');
    if bad {
        return Err(Error::InvalidParams(format!(
            "invalid repo cache {what} segment: {value:?}"
        )));
    }
    Ok(())
}

/// Shell out to `git -C <dir> <args…>` with the fail-fast/deadline-kill
/// semantics of [`crate::fetch`]: `GIT_TERMINAL_PROMPT=0`, discarded stdout,
/// piped stderr for the error message, and a poll loop that kills the child
/// at `timeout`. The optional token travels only via [`TOKEN_ENV`].
fn run_git(dir: &Path, args: &[&str], token: Option<&str>, timeout: Duration) -> Result<()> {
    run_git_streamed(dir, args, token, timeout, None)
}

/// [`run_git`] with an optional per-chunk stderr callback (see
/// [`run_git_os_streamed`]).
fn run_git_streamed(
    dir: &Path,
    args: &[&str],
    token: Option<&str>,
    timeout: Duration,
    on_chunk: Option<ProgressChunkFn>,
) -> Result<()> {
    let os_args: Vec<&std::ffi::OsStr> = args.iter().map(std::convert::AsRef::as_ref).collect();
    run_git_os_streamed(dir, &os_args, token, timeout, on_chunk)
}

fn run_git_os(
    dir: &Path,
    args: &[&std::ffi::OsStr],
    token: Option<&str>,
    timeout: Duration,
) -> Result<()> {
    run_git_os_streamed(dir, args, token, timeout, None)
}

thread_local! {
    /// Whether this thread's cache git commands may follow HTTP redirects;
    /// set for one ensure by [`FollowRedirects::set`]. An ensure runs every
    /// git command on its own blocking-pool thread (only output drains use
    /// other threads), so the flag covers exactly that ensure.
    static FOLLOW_REDIRECTS: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    /// Optional ephemeral loopback egress proxy URL for this thread's cache
    /// git commands; set for one ensure by [`EgressProxyUrl::set`].
    static EGRESS_PROXY_URL: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Scope guard for [`FOLLOW_REDIRECTS`]: restores the previous value on drop.
struct FollowRedirects(bool);

impl FollowRedirects {
    fn set(follow: bool) -> Self {
        Self(FOLLOW_REDIRECTS.with(|f| f.replace(follow)))
    }
}

impl Drop for FollowRedirects {
    fn drop(&mut self) {
        FOLLOW_REDIRECTS.with(|f| f.set(self.0));
    }
}

/// Scope guard for [`EGRESS_PROXY_URL`]: restores the previous value on drop.
struct EgressProxyUrl(Option<String>);

impl EgressProxyUrl {
    fn set(url: Option<String>) -> Self {
        Self(EGRESS_PROXY_URL.with(|u| std::mem::replace(&mut *u.borrow_mut(), url)))
    }
}

impl Drop for EgressProxyUrl {
    fn drop(&mut self) {
        EGRESS_PROXY_URL.with(|u| *u.borrow_mut() = self.0.take());
    }
}

/// `git -C <dir>` with the optional token helper. Progress parsing and error
/// attribution read git's English text, so messages are never localized.
fn cache_git_command(dir: &Path, token: Option<&str>) -> Command {
    let mut cmd = crate::git_command();
    cmd.arg("-C").arg(dir).env("LC_ALL", "C");
    if !FOLLOW_REDIRECTS.with(std::cell::Cell::get) {
        cmd.arg("-c").arg("http.followRedirects=false");
    }
    if let Some(proxy_url) = EGRESS_PROXY_URL.with(|u| u.borrow().clone()) {
        for var in crate::egress_proxy::AMBIENT_PROXY_ENV_VARS {
            cmd.env_remove(var);
        }
        cmd.args([
            "-c",
            "protocol.allow=never",
            "-c",
            "protocol.https.allow=always",
            "-c",
            "http.followRedirects=false",
        ])
        .arg("-c")
        .arg(format!("http.proxy={proxy_url}"));
    }
    // Offer the resolved token as an extra github.com-scoped credential
    // helper, appended after any configured helpers (see `crate::auth`). The
    // helper reads the secret from the environment — argv carries no token.
    if let Some(token) = crate::auth::usable_token(token) {
        cmd.arg("-c").arg(token_helper_config());
        cmd.env(TOKEN_ENV, token);
    }
    cmd
}

/// [`run_git_os`] with an optional per-chunk output callback: when set, the
/// child's stdout is piped alongside stderr and both streams invoke
/// `on_chunk` once per `\r`/`\n`-delimited chunk as they arrive (git emits
/// `--progress` updates on stderr but per-item lines like `Submodule path
/// '…': checked out` on stdout), so callers can stream progress live. The
/// full stderr is still accumulated for error attribution either way.
fn run_git_os_streamed(
    dir: &Path,
    args: &[&std::ffi::OsStr],
    token: Option<&str>,
    timeout: Duration,
    on_chunk: Option<ProgressChunkFn>,
) -> Result<()> {
    let mut cmd = cache_git_command(dir, token);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let child = cmd
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .stdout(if on_chunk.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| Error::Internal(format!("failed to spawn git: {e}")))?;

    wait_for_cache_git(child, args, timeout, on_chunk)
}

fn wait_for_cache_git(
    mut child: std::process::Child,
    args: &[&std::ffi::OsStr],
    timeout: Duration,
    on_chunk: Option<ProgressChunkFn>,
) -> Result<()> {
    // Drain stdout (piped only when streaming) on its own thread so the
    // child never blocks on a full pipe; its text feeds the callback only.
    let stdout_drain = child.stdout.take().map(|stdout| {
        let cb = on_chunk.clone();
        std::thread::spawn(move || {
            if let Some(cb) = cb {
                let _ = drain_chunks(stdout, &cb);
            }
        })
    });

    // Drain stderr concurrently: clone/fetch progress and diagnostics can
    // fill the pipe on larger repos, and an undrained pipe blocks the child
    // forever — the poll loop below would then kill a healthy child at the
    // deadline.
    let drain = child.stderr.take().map(|stderr| {
        std::thread::spawn(move || {
            if let Some(cb) = on_chunk {
                drain_chunks(stderr, &cb)
            } else {
                use std::io::Read;
                let mut stderr = stderr;
                let mut buf = String::new();
                let _ = stderr.read_to_string(&mut buf);
                buf
            }
        })
    });
    let join_stdout = |h: Option<std::thread::JoinHandle<()>>| {
        if let Some(h) = h {
            let _ = h.join();
        }
    };
    let read_stderr = |drain: Option<std::thread::JoinHandle<String>>| {
        drain.and_then(|h| h.join().ok()).unwrap_or_default()
    };

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                // An owned helper can retain a pipe after the direct child
                // exits. Reap the group before joining its output callbacks.
                reap_cache_child_group(&mut child);
                join_stdout(stdout_drain);
                if status.success() {
                    let _ = read_stderr(drain);
                    return Ok(());
                }
                // Redact before embedding: git stderr routinely echoes the
                // remote URL, which may carry userinfo credentials; this
                // message travels into logs, events, and JSON-RPC errors.
                let stderr = crate::redact::redact_credentials(&read_stderr(drain));
                return Err(Error::Internal(format!(
                    "git {} failed: {}",
                    subcommand_name(args),
                    stderr.trim()
                )));
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    reap_cache_child_group(&mut child);
                    join_stdout(stdout_drain);
                    let _ = read_stderr(drain);
                    return Err(Error::Internal(format!(
                        "git {} timed out after {}s",
                        subcommand_name(args),
                        timeout.as_secs()
                    )));
                }
                std::thread::sleep(GIT_POLL);
            }
            Err(e) => {
                reap_cache_child_group(&mut child);
                join_stdout(stdout_drain);
                let _ = read_stderr(drain);
                return Err(Error::Internal(format!("git wait failed: {e}")));
            }
        }
    }
}

/// Every cache command starts in its own process group. Helpers must lose
/// their inherited output pipes before the final progress callbacks are joined.
fn reap_cache_child_group(child: &mut std::process::Child) {
    #[cfg(unix)]
    {
        // SAFETY: this PID belongs to our child, started with process_group(0).
        // A negative PID signals only that owned process group.
        unsafe {
            libc::kill(-child.id().cast_signed(), libc::SIGKILL);
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// Drain a child's stderr chunk-by-chunk: invoke `cb` once per
/// `\r`/`\n`-delimited chunk (git uses `\r` for in-place progress updates)
/// and return the full accumulated text for error attribution.
fn drain_chunks(stderr: impl std::io::Read, cb: &ProgressChunkFn) -> String {
    let mut full = String::new();
    let mut pending = String::new();
    let mut bytes: Vec<u8> = Vec::new();
    let mut byte_buf = [0u8; 4096];
    let mut stderr = stderr;
    loop {
        let n = match stderr.read(&mut byte_buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        bytes.extend_from_slice(&byte_buf[..n]);
        let text = take_valid_utf8(&mut bytes);
        full.push_str(&text);
        pending.push_str(&text);
        while let Some(pos) = pending.find(['\r', '\n']) {
            let chunk: String = pending.drain(..=pos).collect();
            let chunk = chunk.trim_end_matches(['\r', '\n']);
            if !chunk.trim().is_empty() {
                cb(chunk);
            }
        }
    }
    if !bytes.is_empty() {
        // A truncated multibyte tail at EOF is genuinely malformed.
        let text = String::from_utf8_lossy(&bytes);
        full.push_str(&text);
        pending.push_str(&text);
    }
    if !pending.trim().is_empty() {
        cb(&pending);
    }
    full
}

/// Decode the longest valid-UTF-8 prefix of `bytes` (lossily replacing any
/// complete invalid sequences), leaving an incomplete trailing multibyte
/// sequence in the buffer for the next read — so a character split across a
/// 4KiB read boundary never becomes U+FFFD.
fn take_valid_utf8(bytes: &mut Vec<u8>) -> String {
    let mut out = String::new();
    let mut input = bytes.as_slice();
    loop {
        match std::str::from_utf8(input) {
            Ok(s) => {
                out.push_str(s);
                input = &[];
                break;
            }
            Err(e) => {
                let (valid, rest) = input.split_at(e.valid_up_to());
                out.push_str(std::str::from_utf8(valid).expect("validated prefix"));
                if let Some(len) = e.error_len() {
                    out.push(char::REPLACEMENT_CHARACTER);
                    input = &rest[len..];
                } else {
                    // Incomplete trailing sequence: keep for the next read.
                    input = rest;
                    break;
                }
            }
        }
    }
    let keep = input.len();
    bytes.drain(..bytes.len() - keep);
    out
}

/// The git subcommand in `args` for error attribution: the first argument
/// past any leading `-c <key>=<value>` pairs.
fn subcommand_name(args: &[&std::ffi::OsStr]) -> String {
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        if arg.to_str() == Some("-c") {
            it.next();
        } else {
            return arg.to_string_lossy().into_owned();
        }
    }
    String::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{
        add_submodule, allow_file_submodules, commit_file, commit_gitlink_bump, commit_super_index,
        init_repo, TempDir,
    };

    fn args_of(cmd: &Command) -> Vec<String> {
        cmd.get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    }

    /// A cloud tenant's ensure runs git with redirects off; the guard
    /// restores the default so later ensures on the same pool thread follow
    /// redirects again.
    #[test]
    fn a_no_redirect_ensure_turns_off_http_redirects_for_its_git_commands() {
        let off = "http.followRedirects=false".to_string();
        assert!(!args_of(&cache_git_command(Path::new("d"), None)).contains(&off));
        {
            let _guard = FollowRedirects::set(false);
            let args = args_of(&cache_git_command(Path::new("d"), None));
            let at = args.iter().position(|a| *a == off).expect("redirects off");
            assert_eq!(args[at - 1], "-c");
        }
        assert!(!args_of(&cache_git_command(Path::new("d"), None)).contains(&off));
    }

    /// Progress and error attribution parse git's English output, so a
    /// localized git (`LANG=fr_FR` …) must not translate it.
    #[test]
    fn cache_git_command_forces_english_messages() {
        let cmd = cache_git_command(Path::new("/tmp/x"), None);
        let lc_all = cmd
            .get_envs()
            .find(|(k, _)| k.to_str() == Some("LC_ALL"))
            .and_then(|(_, v)| v);
        assert_eq!(lc_all, Some(std::ffi::OsStr::new("C")));
    }

    /// Repo-cache clones and refreshes must see helpers such as `git-lfs`
    /// installed in Homebrew or login-shell directories even when `intentd`
    /// inherits a minimal GUI/service `PATH`.
    #[test]
    fn cache_git_command_enriches_path() {
        let cmd = cache_git_command(Path::new("cache-dir"), None);
        let path = cmd
            .get_envs()
            .find(|(k, _)| k.to_str() == Some("PATH"))
            .and_then(|(_, v)| v.map(std::ffi::OsStr::to_os_string));
        assert_eq!(path, crate::enhanced_git_path());
    }

    /// Fixture superproject with one submodule at `sub/` (child committed at
    /// `c.txt` = "sub one"). Returns `(superproject, child)`.
    fn submodule_fixture(tag: &str) -> (TempDir, TempDir) {
        let child = init_repo(&format!("{tag}-child"));
        commit_file(child.path(), "c.txt", "sub one\n");
        let superproject = init_repo(&format!("{tag}-super"));
        commit_file(superproject.path(), "a.txt", "one\n");
        add_submodule(superproject.path(), child.path(), "sub");
        (superproject, child)
    }

    /// Remove the submodule at `sub_rel` from the superproject history
    /// (gitlink + `.gitmodules`) and commit — how an upstream deletes a
    /// submodule, leaving downstream checkouts with an orphaned nested repo.
    fn commit_submodule_removal(super_path: &Path, sub_rel: &str) {
        let repo = Repository::open(super_path).unwrap();
        let mut index = repo.index().unwrap();
        index.remove_path(Path::new(sub_rel)).unwrap();
        index.remove_path(Path::new(".gitmodules")).unwrap();
        index.write().unwrap();
        commit_super_index(super_path, "remove submodule");
    }

    /// Remove ONE submodule at `sub_rel` (gitlink + its `.gitmodules` entry)
    /// and commit, keeping every other submodule registered — how an
    /// upstream deletes one of several submodules.
    fn commit_one_submodule_removal(super_path: &Path, sub_rel: &str) {
        let repo = Repository::open(super_path).unwrap();
        let mut index = repo.index().unwrap();
        index.remove_path(Path::new(sub_rel)).unwrap();
        {
            let mut cfg = git2::Config::open(&super_path.join(".gitmodules")).unwrap();
            cfg.remove(&format!("submodule.{sub_rel}.path")).unwrap();
            cfg.remove(&format!("submodule.{sub_rel}.url")).unwrap();
        }
        index.add_path(Path::new(".gitmodules")).unwrap();
        index.write().unwrap();
        commit_super_index(super_path, "remove one submodule");
    }

    /// Fixture with a nested submodule chain: superproject → `sub` (child)
    /// → `inner` (grandchild). Returns `(superproject, child, grandchild)`.
    fn nested_submodule_fixture(tag: &str) -> (TempDir, TempDir, TempDir) {
        let grandchild = init_repo(&format!("{tag}-grand"));
        commit_file(grandchild.path(), "g.txt", "deep one\n");
        let child = init_repo(&format!("{tag}-child"));
        commit_file(child.path(), "c.txt", "sub one\n");
        add_submodule(child.path(), grandchild.path(), "inner");
        let superproject = init_repo(&format!("{tag}-super"));
        commit_file(superproject.path(), "a.txt", "one\n");
        add_submodule(superproject.path(), child.path(), "sub");
        (superproject, child, grandchild)
    }

    /// Plant a fake (stale) module git dir with a file inside, as a removed
    /// submodule's leftover would look.
    fn plant_dead_module_dir(modules_dir: &Path, rel: &str) -> PathBuf {
        let dir = modules_dir.join(rel);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        dir
    }

    /// Self-cleaning scratch dir for a cache root (testutil's `TempDir` is tied
    /// to `init_repo`; a cache root must start empty and non-git).
    struct CacheRoot(PathBuf);

    impl CacheRoot {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "intent-git-repocache-{tag}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&path).unwrap();
            CacheRoot(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for CacheRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn file_url(path: &Path) -> String {
        format!("file://{}", path.display())
    }

    fn head_sha(path: &Path) -> String {
        Repository::open(path)
            .unwrap()
            .head()
            .unwrap()
            .target()
            .unwrap()
            .to_string()
    }

    /// The pub path helpers are the one spelling of the cache layout:
    /// `cache_root_for` nests `.repo-cache` under the workspaces root and
    /// `cache_path_for` folds mixed-case owner/repo into a single slot.
    #[test]
    fn path_helpers_fold_slugs_under_cache_root() {
        let workspaces_root = Path::new("/srv/workspaces");
        let cache_root = cache_root_for(workspaces_root);
        assert_eq!(cache_root, workspaces_root.join(REPO_CACHE_DIR_NAME));

        let slot = cache_path_for(&cache_root, "Intent-HQ", "IntentD");
        assert_eq!(slot, cache_root.join("intent-hq").join("intentd"));
        assert_eq!(slot, cache_path_for(&cache_root, "intent-hq", "intentd"));
        assert!(slot.starts_with(&cache_root));
    }

    /// Cache miss → a fresh clone lands at `<root>/<owner>/<repo>` with the
    /// origin's default branch checked out and its content on disk.
    #[tokio::test]
    async fn fresh_clone_creates_cache() {
        let origin = init_repo("repocache-origin-fresh");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("fresh");

        let path = ensure_cached_repo(
            root.path(),
            &file_url(origin.path()),
            "acme",
            "widget",
            None,
        )
        .await
        .unwrap();

        assert_eq!(path, root.path().join("acme").join("widget"));
        assert_eq!(
            std::fs::read_to_string(path.join("a.txt")).unwrap(),
            "one\n"
        );
        assert_eq!(head_sha(&path), head_sha(origin.path()));
        // The clone checked out the origin's default branch (not detached).
        let repo = Repository::open(&path).unwrap();
        assert!(repo.head().unwrap().is_branch());
    }

    /// Cache hit → refresh fetches the new origin commit and hard-resets to
    /// it, without re-cloning (a marker planted in `.git` survives).
    #[tokio::test]
    async fn refresh_updates_existing_cache_without_reclone() {
        let origin = init_repo("repocache-origin-refresh");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("refresh");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        commit_file(origin.path(), "a.txt", "two\n");
        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(marker.exists(), "refresh must not re-clone");
        assert_eq!(
            std::fs::read_to_string(path.join("a.txt")).unwrap(),
            "two\n"
        );
        assert_eq!(head_sha(&path), head_sha(origin.path()));
    }

    /// Case-variant slugs of one repository resolve to ONE folded slot: the
    /// second ensure lands on the same path and refreshes (marker survives)
    /// instead of cloning a parallel `<Owner>/<Repo>` copy.
    #[tokio::test]
    async fn case_variant_slugs_share_one_cache_slot() {
        let origin = init_repo("repocache-origin-casefold");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("casefold");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "Intent-HQ", "IntentD", None)
            .await
            .unwrap();
        assert_eq!(path, root.path().join("intent-hq").join("intentd"));
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "intent-hq", "intentd", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(marker.exists(), "case-variant slug must not clone twice");
        // Assert the real entry names: on a case-insensitive filesystem a
        // lookup of `Intent-HQ` would alias `intent-hq`, proving nothing.
        assert_eq!(
            dir_names(root.path()),
            vec!["intent-hq".to_string()],
            "only the folded owner dir may exist"
        );
        assert_eq!(
            dir_names(&root.path().join("intent-hq")),
            vec!["intentd".to_string()],
            "only the folded repo dir may exist"
        );
    }

    /// Sorted entry names directly under `dir`.
    fn dir_names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    /// A slot populated before the key was folded (`<Owner>/<Repo>` on a
    /// case-sensitive filesystem) is adopted by rename on the next ensure —
    /// the clone is reused (marker survives), not re-cloned, and the vacated
    /// owner dir is pruned.
    #[tokio::test]
    async fn preexisting_case_variant_slot_is_adopted_by_rename() {
        let origin = init_repo("repocache-origin-adopt");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("adopt");
        let url = file_url(origin.path());

        let folded = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let marker = folded.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        // Move the slot to a raw-cased location, as a pre-fold cache would sit.
        let legacy_owner = root.path().join("Acme");
        std::fs::rename(root.path().join("acme"), &legacy_owner).unwrap();
        std::fs::rename(legacy_owner.join("widget"), legacy_owner.join("Widget")).unwrap();
        let case_sensitive_fs = !folded.exists();

        forget_fresh(&folded);
        let path = ensure_cached_repo(root.path(), &url, "Acme", "Widget", None)
            .await
            .unwrap();

        assert_eq!(path, folded);
        assert!(
            marker.exists(),
            "adoption must reuse the clone, not re-clone"
        );
        assert_eq!(head_sha(&path), head_sha(origin.path()));
        if case_sensitive_fs {
            assert!(
                !legacy_owner.exists(),
                "vacated raw-cased owner dir must be pruned"
            );
        }
    }

    /// Plant a fake legacy slot `<root>/<owner>/<repo>` holding one file.
    fn plant_slot(root: &Path, owner: &str, repo: &str) -> PathBuf {
        let dir = root.join(owner).join(repo);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("marker"), "keep").unwrap();
        dir
    }

    /// Adoption confines its scan to real `<owner>/<repo>` directories:
    /// unrelated owners and repos are left alone, and an already-populated
    /// folded slot is never clobbered by a case variant sitting next to it.
    #[test]
    fn adoption_ignores_nonmatching_dirs_and_never_clobbers_folded_slot() {
        let root = CacheRoot::new("adopt-nonmatch");
        let folded = root.path().join("acme").join("widget");
        let other_repo = plant_slot(root.path(), "Acme", "other");
        let other_owner = plant_slot(root.path(), "other", "Widget");

        adopt_case_variant_cache(root.path(), "Acme", "Widget", &folded);
        assert!(!folded.exists(), "no matching variant: nothing to adopt");
        assert!(other_repo.join("marker").exists());
        assert!(other_owner.join("marker").exists());

        // A populated folded slot plus a case variant: the variant must stay
        // put and the folded content must survive untouched.
        std::fs::create_dir_all(&folded).unwrap();
        std::fs::write(folded.join("marker"), "folded").unwrap();
        if root
            .path()
            .join("Acme")
            .join("Widget")
            .join("marker")
            .exists()
        {
            return; // case-insensitive filesystem: the two spellings alias
        }
        let variant = plant_slot(root.path(), "Acme", "Widget");
        adopt_case_variant_cache(root.path(), "Acme", "Widget", &folded);
        assert_eq!(
            std::fs::read_to_string(folded.join("marker")).unwrap(),
            "folded"
        );
        assert!(variant.join("marker").exists(), "variant must not move");
    }

    /// A symlinked owner entry is never descended: a directory outside the
    /// cache must not be moved into the folded slot through it.
    #[cfg(target_os = "linux")]
    #[test]
    fn adoption_does_not_follow_owner_symlink() {
        let root = CacheRoot::new("adopt-owner-symlink");
        let outside = CacheRoot::new("adopt-owner-symlink-outside");
        let victim = plant_slot(outside.path(), "x", "Widget");
        std::os::unix::fs::symlink(outside.path().join("x"), root.path().join("Acme")).unwrap();
        let folded = root.path().join("acme").join("widget");

        adopt_case_variant_cache(root.path(), "Acme", "Widget", &folded);

        assert!(!folded.exists(), "must not adopt through an owner symlink");
        assert!(victim.join("marker").exists(), "outside dir must stay put");
        assert!(root
            .path()
            .join("Acme")
            .symlink_metadata()
            .unwrap()
            .is_symlink());
    }

    /// A symlinked repo entry is never adopted, even when its name matches.
    #[cfg(target_os = "linux")]
    #[test]
    fn adoption_does_not_follow_repo_symlink() {
        let root = CacheRoot::new("adopt-repo-symlink");
        let outside = CacheRoot::new("adopt-repo-symlink-outside");
        let victim = plant_slot(outside.path(), "x", "y");
        let legacy_owner = root.path().join("Acme");
        std::fs::create_dir_all(&legacy_owner).unwrap();
        let link = legacy_owner.join("Widget");
        std::os::unix::fs::symlink(&victim, &link).unwrap();
        let folded = root.path().join("acme").join("widget");

        adopt_case_variant_cache(root.path(), "Acme", "Widget", &folded);

        assert!(!folded.exists(), "must not adopt a repo symlink");
        assert!(link.symlink_metadata().unwrap().is_symlink(), "link stays");
        assert!(victim.join("marker").exists(), "outside dir must stay put");
    }

    /// A folded owner path that is itself a symlink is rejected: the rename
    /// must never write outside the cache root. The legacy slot stays put.
    #[cfg(target_os = "linux")]
    #[test]
    fn adoption_rejects_symlinked_folded_owner() {
        let root = CacheRoot::new("adopt-dest-symlink");
        let outside = CacheRoot::new("adopt-dest-symlink-outside");
        let legacy = plant_slot(root.path(), "Acme", "Widget");
        std::os::unix::fs::symlink(outside.path(), root.path().join("acme")).unwrap();
        let folded = root.path().join("acme").join("widget");

        adopt_case_variant_cache(root.path(), "Acme", "Widget", &folded);

        assert!(legacy.join("marker").exists(), "legacy slot must stay put");
        assert!(
            !outside.path().join("widget").exists(),
            "nothing may be written through the folded owner symlink"
        );
        assert!(!folded.exists());
    }

    /// A cache that diverged from origin (local commit) is clobbered back to
    /// the origin tip by the refresh's hard reset — still no re-clone.
    #[tokio::test]
    async fn refresh_clobbers_diverged_cache() {
        let origin = init_repo("repocache-origin-diverge");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("diverge");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        // Diverge the cache with a local commit origin never saw.
        {
            let repo = Repository::open(&path).unwrap();
            let mut cfg = repo.config().unwrap();
            cfg.set_str("user.name", "Test").unwrap();
            cfg.set_str("user.email", "test@example.com").unwrap();
        }
        commit_file(&path, "local.txt", "rogue\n");
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(marker.exists(), "divergence heals via reset, not re-clone");
        assert_eq!(head_sha(&path), head_sha(origin.path()));
        assert!(
            !path.join("local.txt").exists(),
            "hard reset must discard the rogue commit's file"
        );
    }

    /// A corrupt cache (gutted `.git`) self-heals: the dir is deleted and
    /// re-cloned instead of failing the flow.
    #[tokio::test]
    async fn corrupt_cache_self_heals_by_recloning() {
        let origin = init_repo("repocache-origin-corrupt");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("corrupt");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        // Corrupt: replace .git with a garbage file.
        std::fs::remove_dir_all(path.join(".git")).unwrap();
        std::fs::write(path.join(".git"), "not a git dir").unwrap();

        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(!marker.exists(), "self-heal must have re-cloned");
        assert_eq!(
            std::fs::read_to_string(path.join("a.txt")).unwrap(),
            "one\n"
        );
        assert_eq!(head_sha(&path), head_sha(origin.path()));
    }

    /// A cache dir that is not a repository at all (e.g. an interrupted prior
    /// clone left plain files) also self-heals into a fresh clone.
    #[tokio::test]
    async fn non_repo_cache_dir_self_heals() {
        let origin = init_repo("repocache-origin-nonrepo");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("nonrepo");
        let url = file_url(origin.path());

        let path = root.path().join("acme").join("widget");
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("junk.txt"), "leftover").unwrap();

        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(!path.join("junk.txt").exists());
        assert_eq!(
            std::fs::read_to_string(path.join("a.txt")).unwrap(),
            "one\n"
        );
    }

    /// A clone failure (unreachable URL, no prior cache) surfaces as an error
    /// and leaves no half-written cache dir behind.
    #[tokio::test]
    async fn failed_clone_errors_and_leaves_no_cache() {
        let root = CacheRoot::new("clonefail");
        let missing = std::env::temp_dir().join("intent-git-repocache-definitely-missing");
        let err = ensure_cached_repo(root.path(), &file_url(&missing), "acme", "widget", None)
            .await
            .expect_err("clone from a missing path must fail");
        assert!(matches!(err, Error::Internal(_)));
        assert!(!root.path().join("acme").join("widget").exists());
    }

    /// Owner/repo segments that would escape the cache root or read as a git
    /// option are rejected before any filesystem or git work.
    #[tokio::test]
    async fn invalid_segments_are_rejected() {
        let root = CacheRoot::new("badseg");
        for (owner, repo) in [
            ("", "repo"),
            ("owner", ""),
            ("..", "repo"),
            ("owner", ".."),
            (".", "repo"),
            ("a/b", "repo"),
            ("owner", "a\\b"),
            ("-owner", "repo"),
            ("owner", "--upload-pack=x"),
        ] {
            let err = ensure_cached_repo(root.path(), "file:///nowhere", owner, repo, None)
                .await
                .expect_err("invalid segment must be rejected");
            assert!(matches!(err, Error::InvalidParams(_)), "{owner:?}/{repo:?}");
        }
    }

    /// The cache is keyed by owner/repo segments only, so a cached clone
    /// whose `origin` does not match the requested URL (same owner/repo pair
    /// on a different host/source) is wiped and re-cloned from the requested
    /// URL — never served as a hit with the wrong content.
    #[tokio::test]
    async fn origin_mismatch_recloned_from_requested_url() {
        let origin_a = init_repo("repocache-origin-hosta");
        commit_file(origin_a.path(), "a.txt", "host A\n");
        let origin_b = init_repo("repocache-origin-hostb");
        commit_file(origin_b.path(), "b.txt", "host B\n");
        let root = CacheRoot::new("hostkey");

        let path = ensure_cached_repo(
            root.path(),
            &file_url(origin_a.path()),
            "acme",
            "widget",
            None,
        )
        .await
        .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        // Same owner/repo pair, different source URL: must re-clone from B —
        // the fresh mark left by the first ensure never overrides a mismatch.
        let path2 = ensure_cached_repo(
            root.path(),
            &file_url(origin_b.path()),
            "acme",
            "widget",
            None,
        )
        .await
        .unwrap();

        assert_eq!(path, path2);
        assert!(!marker.exists(), "origin mismatch must re-clone");
        assert!(!path.join("a.txt").exists(), "host A content gone");
        assert_eq!(
            std::fs::read_to_string(path.join("b.txt")).unwrap(),
            "host B\n"
        );
        assert_eq!(head_sha(&path), head_sha(origin_b.path()));
    }

    /// Seed a cache slot from a local origin, then point its `origin` remote
    /// at `origin_url` so the write-side origin check sees a URL it never
    /// fetches from. Returns the slot path and a marker planted in `.git`
    /// that only survives when the slot is reused.
    async fn seeded_slot_with_origin(tag: &str, origin_url: &str) -> (CacheRoot, PathBuf, PathBuf) {
        let origin = init_repo(&format!("repocache-origin-{tag}"));
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new(tag);
        let path = ensure_cached_repo(
            root.path(),
            &file_url(origin.path()),
            "acme",
            "widget",
            None,
        )
        .await
        .unwrap();
        Repository::open(&path)
            .unwrap()
            .remote_set_url("origin", origin_url)
            .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();
        (root, path, marker)
    }

    /// All casings of one GitHub slug share the folded slot, so a request
    /// whose URL differs from the slot's `origin` only in case (host or
    /// slug, `.git` optional) is a hit: within the freshness TTL the ensure
    /// takes the `fresh` skip and never escalates to `Step("re-clone")`.
    #[tokio::test]
    async fn case_variant_github_url_reuses_slot_without_reclone() {
        let (_root, path, marker) =
            seeded_slot_with_origin("origincase", "https://github.com/Acme/Widget.git").await;

        for requested in [
            "https://github.com/acme/widget.git",
            "https://GitHub.com/ACME/WIDGET",
        ] {
            let (cb, events) = event_collector();
            ensure_blocking_with_ttl(&path, requested, None, Some(&cb), Duration::from_secs(600))
                .unwrap();
            let steps: Vec<&str> = events
                .lock()
                .unwrap()
                .iter()
                .filter_map(|ev| match ev {
                    CacheEnsureEvent::Step(s) => Some(*s),
                    _ => None,
                })
                .collect();
            assert_eq!(steps, vec!["fresh"], "{requested}: {steps:?}");
            assert!(
                marker.exists(),
                "{requested}: case-variant URL must not re-clone"
            );
        }
    }

    /// The write-side origin check folds only GitHub slug identity: a
    /// foreign host or a different slug on github.com is still a mismatch,
    /// and non-GitHub (`file://`, local path) origins compare byte-for-byte
    /// so a case-variant local source stays isolated.
    #[tokio::test]
    async fn origin_matches_isolates_foreign_and_local_origins() {
        let (_root, path, _marker) =
            seeded_slot_with_origin("originforeign", "https://github.com/Acme/Widget.git").await;
        assert!(origin_matches(&path, "https://github.com/acme/widget"));
        assert!(origin_matches(&path, "git@github.com:acme/widget.git"));
        for requested in [
            "https://gitlab.com/acme/widget.git",
            "https://ghe.example.com/Acme/Widget.git",
            "https://github.com/other/widget.git",
            "https://github.com/acme/other.git",
            "https://github.com/acme/widget/extra",
            "file:///tmp/acme/widget",
            "https://example.invalid/a@github.com/acme/widget.git",
            "/tmp/a@github.com:acme/widget.git",
        ] {
            assert!(!origin_matches(&path, requested), "{requested}");
        }

        let local = "file:///tmp/Acme/Widget";
        Repository::open(&path)
            .unwrap()
            .remote_set_url("origin", local)
            .unwrap();
        assert!(origin_matches(&path, local));
        assert!(
            !origin_matches(&path, "file:///tmp/acme/widget"),
            "local origins never fold case"
        );
        assert!(!origin_matches(&path, "https://github.com/Acme/Widget.git"));
    }

    /// [`origin_url_matches`] is pure: GitHub URLs match by folded slug
    /// across URL forms; everything else requires byte equality.
    #[test]
    fn origin_url_matches_folds_github_slugs_only() {
        assert!(origin_url_matches(
            "https://github.com/Acme/Widget.git",
            "https://github.com/acme/widget.git"
        ));
        assert!(origin_url_matches(
            "https://github.com/acme/widget.git",
            "https://GITHUB.COM/acme/widget"
        ));
        assert!(origin_url_matches(
            "https://gitlab.com/acme/widget.git",
            "https://gitlab.com/acme/widget.git"
        ));
        assert!(!origin_url_matches(
            "https://gitlab.com/Acme/Widget.git",
            "https://gitlab.com/acme/widget.git"
        ));
        assert!(!origin_url_matches(
            "https://github.com/acme/widget.git",
            "https://gitlab.com/acme/widget.git"
        ));
        assert!(!origin_url_matches(
            "https://github.com/acme/widget.git",
            "https://github.com/acme/other.git"
        ));
        assert!(!origin_url_matches("/tmp/Acme/Widget", "/tmp/acme/widget"));
        // An `@` in a path or a local path never folds into the GitHub slot,
        // on either side of the comparison (mirrors the reader-side set in
        // `origin_is_github_slot_recognizes_github_urls`).
        for foreign in [
            "https://example.invalid/a@github.com/acme/widget.git",
            "/tmp/a@github.com:acme/widget.git",
            "https://github.com.evil.example/acme/widget",
            "./a@github.com:acme/widget.git",
            "file:///tmp/a@github.com:acme/widget.git",
        ] {
            assert!(
                !origin_url_matches("https://github.com/acme/widget.git", foreign),
                "{foreign}"
            );
            assert!(
                !origin_url_matches(foreign, "https://github.com/acme/widget.git"),
                "{foreign}"
            );
            assert!(origin_url_matches(foreign, foreign), "{foreign}");
        }
    }

    /// Untracked pollution in the cache work tree (e.g. leftovers from a
    /// process killed mid-checkout) is cleaned by the refresh, so it never
    /// copies into hydrated checkouts.
    #[tokio::test]
    async fn refresh_cleans_untracked_pollution() {
        let origin = init_repo("repocache-origin-clean");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("clean");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        std::fs::write(path.join("pollution.txt"), "untracked leftover").unwrap();
        std::fs::create_dir_all(path.join("junk-dir")).unwrap();
        std::fs::write(path.join("junk-dir").join("x"), "y").unwrap();

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(
            !path.join("pollution.txt").exists(),
            "refresh must clean untracked files"
        );
        assert!(
            !path.join("junk-dir").exists(),
            "refresh must clean untracked directories"
        );
        assert_eq!(
            std::fs::read_to_string(path.join("a.txt")).unwrap(),
            "one\n"
        );
    }

    /// A remote that changed its default branch after the cache was cloned:
    /// the refresh re-resolves `origin/HEAD` (`remote set-head --auto`) and
    /// tracks the new default instead of pinning the obsolete one.
    #[tokio::test]
    async fn refresh_follows_changed_remote_default_branch() {
        let origin = init_repo("repocache-origin-sethead");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("sethead");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        // Flip the remote's default branch to a new branch with new content.
        {
            let repo = Repository::open(origin.path()).unwrap();
            let head = repo.head().unwrap().peel_to_commit().unwrap();
            repo.branch("develop", &head, false).unwrap();
            repo.set_head("refs/heads/develop").unwrap();
        }
        commit_file(origin.path(), "dev.txt", "on develop\n");

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(
            marker.exists(),
            "default-branch change refreshes, no re-clone"
        );
        let repo = Repository::open(&path).unwrap();
        assert_eq!(
            repo.head().unwrap().shorthand().unwrap(),
            "develop",
            "cache tracks the remote's new default branch"
        );
        assert_eq!(
            std::fs::read_to_string(path.join("dev.txt")).unwrap(),
            "on develop\n"
        );
    }

    /// Concurrent callers for the same repo serialize on the per-repo lock:
    /// while the lock is held externally, `ensure_cached_repo` makes no
    /// progress; once released it completes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_ensures_serialize_on_the_repo_lock() {
        let origin = init_repo("repocache-origin-lock");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("lock");
        let url = file_url(origin.path());
        let cache_path = root.path().join("acme").join("widget");

        let lock = lock_for(&cache_path);
        let guard = lock.lock().await;

        let root_path = root.path().to_path_buf();
        let url2 = url.clone();
        let task = tokio::spawn(async move {
            ensure_cached_repo(&root_path, &url2, "acme", "widget", None).await
        });

        // While the lock is held the clone must not have started.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !cache_path.exists(),
            "ensure must block on the per-repo lock"
        );

        drop(guard);
        let path = task.await.unwrap().unwrap();
        assert_eq!(path, cache_path);
        assert!(path.join("a.txt").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cache_timeout_joins_progress_callback_before_returning() {
        use std::{io::BufRead, os::unix::process::CommandExt};

        struct CleanupGroup(u32);
        impl Drop for CleanupGroup {
            fn drop(&mut self) {
                // SAFETY: the PID came from our child spawned in a fresh
                // process group; the negative PID selects only that group.
                unsafe {
                    libc::kill(-self.0.cast_signed(), libc::SIGKILL);
                }
            }
        }
        let mut child = Command::new("sh")
            .args(["-c", "echo progress >&2; echo ready; read line"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let _cleanup = CleanupGroup(child.id());
        let _stdin = child.stdin.take().unwrap();
        let mut ready = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        assert_eq!(ready.trim(), "ready");
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let entered_tx = std::sync::Mutex::new(Some(entered_tx));
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let release_rx = std::sync::Mutex::new(release_rx);
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let finished_tx = std::sync::Mutex::new(Some(finished_tx));
        let callback: ProgressChunkFn = Arc::new(move |_| {
            let entered = entered_tx.lock().unwrap().take();
            if let Some(tx) = entered {
                tx.send(()).unwrap();
                release_rx.lock().unwrap().recv().unwrap();
                finished_tx
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .send(())
                    .unwrap();
            }
        });
        let mut job = tokio::task::spawn_blocking(move || {
            wait_for_cache_git(
                child,
                &[std::ffi::OsStr::new("clone")],
                Duration::ZERO,
                Some(callback),
            )
        });
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            entered_rx,
        )
        .await
        .unwrap()
        .unwrap();
        let returned_while_callback_held = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            &mut job,
        )
        .await
        .is_ok();
        release_tx.send(()).unwrap();
        finished_rx.await.unwrap();
        if !returned_while_callback_held {
            assert!(job.await.unwrap().is_err());
        }
        assert!(
            !returned_while_callback_held,
            "cache timeout returned while a progress callback still owned its persistence channel"
        );
    }

    /// The blocking closure outlives a cancelled async caller. Its guard must
    /// outlive that caller too, or cache cleanup/hub retry can enter mid-copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_cache_work_keeps_lock_until_blocking_closure_finishes() {
        let root = tempfile::tempdir().unwrap();
        let path = cache_path_for(&cache_root_for(root.path()), "acme", "widget");
        let first_path = path.clone();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let first = tokio::spawn(async move {
            with_cache_lock_blocking(&first_path, move || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                finished_tx.send(()).unwrap();
                Ok(())
            })
            .await
        });
        entered_rx.await.unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        // The closure cannot finish before release_tx, and the cancelled task
        // has definitely dropped its async locals. No scheduling delay needed.
        let retained = lock_for(&path).try_lock_owned().is_err();
        release_tx.send(()).unwrap();
        finished_rx.await.unwrap();
        with_cache_lock_blocking(&path, || Ok(())).await.unwrap();
        assert!(
            retained,
            "cancelled caller released the cache lock before its blocking work finished"
        );
    }

    /// `provision_direct_checkout` produces a standalone plain clone of the
    /// cache on the workspace branch, with `origin` retargeted at the real
    /// URL (never the cache path).
    #[tokio::test]
    async fn direct_checkout_is_standalone_on_branch_with_retargeted_origin() {
        let origin = init_repo("repocache-direct-basic");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("direct-basic");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        let checkout_root = CacheRoot::new("direct-basic-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        let sha = provision_direct_checkout(&cache, &checkout, &url, "ws-branch", None).unwrap();

        assert_eq!(sha, head_sha(origin.path()));
        let repo = Repository::open(&checkout).unwrap();
        assert!(!repo.is_worktree(), "direct checkout is a standalone repo");
        let head = repo.head().unwrap();
        assert_eq!(head.shorthand().unwrap(), "ws-branch");
        assert_eq!(
            repo.find_remote("origin").unwrap().url().unwrap(),
            url.as_str(),
            "origin retargeted from the cache to the real URL"
        );
        assert_eq!(
            std::fs::read_to_string(checkout.join("a.txt")).unwrap(),
            "one\n"
        );
    }

    #[test]
    fn standalone_direct_checkout_retargets_origin_removes_local_origin_and_refuses_worktree() {
        let origin = init_repo("repocache-standalone-origin");
        commit_file(origin.path(), "a.txt", "from-origin\n");
        let origin_url = file_url(origin.path());

        // Case 1: standalone source with a portable origin URL.
        let src_with_origin = init_repo("repocache-standalone-src");
        commit_file(src_with_origin.path(), "b.txt", "local-work\n");
        {
            let repo = Repository::open(src_with_origin.path()).unwrap();
            repo.remote("origin", &origin_url).unwrap();
        }
        let dst_root = CacheRoot::new("standalone-dst-1");
        let dst1 = dst_root.path().join("ws-1").join("repo");
        let sha = provision_standalone_direct_checkout(
            src_with_origin.path(),
            &dst1,
            "feature-a",
            None,
            "origin",
        )
        .unwrap();
        assert_eq!(sha, head_sha(src_with_origin.path()));
        let cloned = Repository::open(&dst1).unwrap();
        assert!(
            !cloned.is_worktree(),
            "standalone clone must have its own .git dir"
        );
        assert!(dst1.join(".git").is_dir());
        assert_eq!(cloned.head().unwrap().shorthand().unwrap(), "feature-a");
        assert_eq!(
            cloned.find_remote("origin").unwrap().url().unwrap(),
            origin_url.as_str(),
            "origin must retarget to source's upstream URL, never source_path"
        );

        // Case 2: standalone source with no origin — clone must remove origin rather than
        // keeping `origin = source_path`.
        let src_local_only = init_repo("repocache-standalone-local-only");
        commit_file(src_local_only.path(), "c.txt", "no-remote\n");
        let dst2 = dst_root.path().join("ws-2").join("repo");
        provision_standalone_direct_checkout(
            src_local_only.path(),
            &dst2,
            "feature-b",
            None,
            "origin",
        )
        .unwrap();
        let cloned2 = Repository::open(&dst2).unwrap();
        assert!(
            cloned2.find_remote("origin").is_err(),
            "origin must be removed when source has no origin"
        );

        // Case 3: cloning an existing non-HEAD local branch materializes that
        // branch's exact commit inside `destination` (never passing a
        // `source`-owned `git2::Commit` across repositories).
        let base_head = head_sha(src_local_only.path());
        crate::testutil::create_branch(src_local_only.path(), "topic-existing");
        {
            let repo = Repository::open(src_local_only.path()).unwrap();
            let obj = repo.revparse_single("refs/heads/topic-existing").unwrap();
            repo.checkout_tree(&obj, None).unwrap();
            repo.set_head("refs/heads/topic-existing").unwrap();
        }
        commit_file(src_local_only.path(), "topic.txt", "on-topic\n");
        let topic_sha = head_sha(src_local_only.path());
        assert_ne!(topic_sha, base_head);
        {
            // Switch HEAD back to the default branch so `topic-existing` is non-HEAD.
            let repo = Repository::open(src_local_only.path()).unwrap();
            let default_ref = repo
                .branches(Some(git2::BranchType::Local))
                .unwrap()
                .filter_map(std::result::Result::ok)
                .find_map(|(b, _)| {
                    let name = b.name().ok().flatten()?.to_string();
                    (name != "topic-existing").then_some(name)
                })
                .expect("default branch");
            let obj = repo
                .revparse_single(&format!("refs/heads/{default_ref}"))
                .unwrap();
            repo.checkout_tree(&obj, None).unwrap();
            repo.set_head(&format!("refs/heads/{default_ref}")).unwrap();
        }
        let dst_topic = dst_root.path().join("ws-topic").join("repo");
        let cloned_topic_sha = provision_standalone_direct_checkout(
            src_local_only.path(),
            &dst_topic,
            "topic-existing",
            None,
            "origin",
        )
        .unwrap();
        assert_eq!(cloned_topic_sha, topic_sha);
        assert_eq!(
            std::fs::read_to_string(dst_topic.join("topic.txt")).unwrap(),
            "on-topic\n"
        );

        // Case 4: linked worktree (.git file) must be rejected.
        let wt_root = CacheRoot::new("standalone-wt-src");
        let wt_path = wt_root.path().join("linked-wt");
        crate::worktree::create_worktree(src_local_only.path(), "wt-branch", &wt_path).unwrap();
        let dst3 = dst_root.path().join("ws-3").join("repo");
        let err =
            provision_standalone_direct_checkout(&wt_path, &dst3, "feature-c", None, "origin")
                .unwrap_err();
        assert!(
            err.to_string().contains("linked worktree"),
            "expected linked worktree rejection, got: {err}"
        );
        assert!(!dst3.exists());
    }

    /// A refreshed daemon-owned PR branch must survive a stale cache
    /// remote-tracking overlay in the Direct path, including force pushes.
    #[tokio::test]
    async fn direct_checkout_preserves_refreshed_pr_branch_over_stale_remote() {
        let origin = init_repo("repocache-direct-pr");
        commit_file(origin.path(), "a.txt", "base\n");
        let base = head_sha(origin.path());
        crate::testutil::create_branch(origin.path(), "topic");
        let root = CacheRoot::new("direct-pr");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let cache_head = head_sha(&cache);
        let checkout_root = CacheRoot::new("direct-pr-dst");
        let mut prior_checkouts: Vec<(PathBuf, String)> = Vec::new();
        for label in ["first", "forward", "force"] {
            if label == "force" {
                let repo = Repository::open(origin.path()).unwrap();
                let base = repo.revparse_single(&base).unwrap();
                repo.reset(&base, git2::ResetType::Hard, None).unwrap();
            }
            commit_file(origin.path(), "a.txt", label);
            let expected = head_sha(origin.path());
            let repo = Repository::open(origin.path()).unwrap();
            repo.reference(
                "refs/pull/42/head",
                git2::Oid::from_str(&expected).unwrap(),
                true,
                "move canonical PR head",
            )
            .unwrap();
            crate::fetch::prepare_cached_pr_branch(
                &cache,
                "origin",
                42,
                "topic",
                Some(&expected),
                None,
            )
            .unwrap();
            let checkout = checkout_root.path().join(label);
            let actual = provision_direct_checkout(&cache, &checkout, &url, "topic", None).unwrap();
            assert_eq!(actual, expected);
            let destination = Repository::open(&checkout).unwrap();
            let branch = destination
                .find_branch("topic", git2::BranchType::Local)
                .unwrap();
            assert_eq!(
                branch.upstream().unwrap().get().name().unwrap(),
                "refs/remotes/origin/topic",
                "Direct checkout retains upstream tracking"
            );
            assert_eq!(
                std::fs::read_to_string(checkout.join("a.txt")).unwrap(),
                label
            );
            assert_eq!(head_sha(&cache), cache_head, "cache HEAD stays unchanged");
            assert_eq!(
                crate::refs::rev_parse(&cache, "refs/remotes/origin/topic").unwrap(),
                base,
                "stale upstream ref is preserved, not rewritten"
            );
            for (path, sha) in &prior_checkouts {
                assert_eq!(&head_sha(path), sha, "earlier destination is preserved");
            }
            prior_checkouts.push((checkout, expected));
        }
    }

    /// A `base_ref` naming a non-default origin branch resolves through the
    /// remote-tracking refs copied from the cache.
    #[tokio::test]
    async fn direct_checkout_resolves_non_default_base_ref() {
        let origin = init_repo("repocache-direct-base");
        commit_file(origin.path(), "a.txt", "one\n");
        // Pin `base` at the first commit, then advance the default branch.
        let base_sha = head_sha(origin.path());
        crate::testutil::create_branch(origin.path(), "base");
        commit_file(origin.path(), "a.txt", "two\n");
        let root = CacheRoot::new("direct-base");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        let checkout_root = CacheRoot::new("direct-base-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        let sha =
            provision_direct_checkout(&cache, &checkout, &url, "ws-branch", Some("base")).unwrap();

        assert_eq!(sha, base_sha, "branch starts at the base ref");
        assert_eq!(
            std::fs::read_to_string(checkout.join("a.txt")).unwrap(),
            "one\n",
            "tracked files match the base ref, not the default tip"
        );
    }

    /// An unresolvable `base_ref` surfaces as the typed error and removes the
    /// partially provisioned checkout.
    #[tokio::test]
    async fn direct_checkout_rejects_unresolvable_base_ref_and_cleans_up() {
        let origin = init_repo("repocache-direct-badref");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("direct-badref");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        let checkout_root = CacheRoot::new("direct-badref-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        let err = provision_direct_checkout(&cache, &checkout, &url, "ws-branch", Some("nope"))
            .unwrap_err();
        assert!(
            matches!(err, Error::BaseRefUnresolvable { ref base_ref } if base_ref == "nope"),
            "got: {err:?}"
        );
        assert!(!checkout.exists(), "partial checkout is removed on failure");
    }

    /// Retarget a cache's `origin` remote at a github.com URL, standing in
    /// for a cache cloned from GitHub (tests seed over `file://` to stay
    /// offline; the reader only inspects the recorded URL).
    fn set_github_origin(cache_path: &Path, owner: &str, repo: &str) {
        Repository::open(cache_path)
            .unwrap()
            .remote_set_url("origin", &format!("https://github.com/{owner}/{repo}.git"))
            .unwrap();
    }

    /// A warm cache lists its remote-tracking branches (sorted, `HEAD`
    /// excluded) plus the default branch from `origin/HEAD` — all read-only.
    #[tokio::test]
    async fn list_cached_branches_reads_warm_cache() {
        let origin = init_repo("repocache-listcached-warm");
        commit_file(origin.path(), "a.txt", "one\n");
        crate::testutil::create_branch(origin.path(), "feature-x");
        let root = CacheRoot::new("listcached-warm");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        set_github_origin(&cache, "acme", "widget");
        let default = Repository::open(origin.path())
            .unwrap()
            .head()
            .unwrap()
            .shorthand()
            .unwrap()
            .to_string();

        let cached = list_cached_branches(root.path(), "acme", "widget")
            .await
            .unwrap()
            .expect("warm cache must be a hit");

        let mut expected = vec![default.clone(), "feature-x".to_string()];
        expected.sort_unstable();
        assert_eq!(cached.branches, expected);
        assert_eq!(cached.default_branch, Some(default));
    }

    /// A slot whose `origin` is not `github.com/<owner>/<repo>` — another
    /// host's clone or a local seed occupying the same `<owner>/<repo>` key —
    /// is a miss, never another repo's branch list.
    #[tokio::test]
    async fn list_cached_branches_foreign_origin_is_none() {
        let origin = init_repo("repocache-listcached-foreign");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("listcached-foreign");
        let cache = ensure_cached_repo(
            root.path(),
            &file_url(origin.path()),
            "acme",
            "widget",
            None,
        )
        .await
        .unwrap();

        // The `file://` seed origin itself is not a GitHub slot.
        let miss = list_cached_branches(root.path(), "acme", "widget")
            .await
            .unwrap();
        assert!(miss.is_none(), "file:// origin must be a miss");

        // Neither is the same owner/repo pair on another host.
        Repository::open(&cache)
            .unwrap()
            .remote_set_url("origin", "https://gitlab.example.com/acme/widget.git")
            .unwrap();
        let miss = list_cached_branches(root.path(), "acme", "widget")
            .await
            .unwrap();
        assert!(miss.is_none(), "foreign-host origin must be a miss");

        // A github.com origin for a *different* slug is a miss too.
        Repository::open(&cache)
            .unwrap()
            .remote_set_url("origin", "https://github.com/other/widget.git")
            .unwrap();
        let miss = list_cached_branches(root.path(), "acme", "widget")
            .await
            .unwrap();
        assert!(miss.is_none(), "wrong-slug github origin must be a miss");
    }

    /// [`origin_is_github_slot`] URL-form coverage: HTTPS/SSH/scp-like
    /// github.com origins for the slug match (case-insensitively on both the
    /// URL and the requested owner/repo, `.git` optional); other hosts,
    /// schemes, slugs, and path shapes do not.
    #[test]
    fn origin_is_github_slot_recognizes_github_urls() {
        for url in [
            "https://github.com/acme/widget.git",
            "https://github.com/acme/widget",
            "https://github.com/Acme/Widget.git",
            "https://oauth2:@github.com/acme/widget.git",
            "https://GITHUB.COM/acme/widget/",
            "ssh://git@github.com/acme/widget.git",
            "ssh://git@github.com:22/acme/widget.git",
            "git@github.com:acme/widget.git",
        ] {
            assert!(origin_is_github_slot(url, "acme", "widget"), "{url}");
            assert!(origin_is_github_slot(url, "ACME", "Widget"), "{url}");
        }
        for url in [
            "https://gitlab.com/acme/widget.git",
            "https://ghe.example.com/acme/widget.git",
            "file:///tmp/acme/widget",
            "/tmp/acme/widget",
            "https://github.com/other/widget.git",
            "https://github.com/acme/other.git",
            "https://github.com/acme/widget/extra",
            "https://github.com/widget.git",
            "https://github.com.evil.com/acme/widget.git",
            "git@gitlab.com:acme/widget.git",
            "https://example.invalid/a@github.com/acme/widget.git",
            "/tmp/a@github.com:acme/widget.git",
        ] {
            assert!(!origin_is_github_slot(url, "acme", "widget"), "{url}");
        }
    }

    /// A cold cache (no dir, or a dir that is not a repository) is a graceful
    /// `None`, never an error.
    #[tokio::test]
    async fn list_cached_branches_cold_cache_is_none() {
        let root = CacheRoot::new("listcached-cold");

        // No cache dir at all.
        let miss = list_cached_branches(root.path(), "acme", "widget")
            .await
            .unwrap();
        assert!(miss.is_none());

        // A dir that is not a repository (interrupted prior clone leftovers).
        let path = root.path().join("acme").join("widget");
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("junk.txt"), "leftover").unwrap();
        let miss = list_cached_branches(root.path(), "acme", "widget")
            .await
            .unwrap();
        assert!(miss.is_none());
    }

    /// A contended per-repo lock (an [`ensure_cached_repo`] clone/refresh in
    /// flight) makes the read report a miss promptly — even on a warm cache —
    /// instead of blocking out the entire clone. Uncontended reads still hit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn list_cached_branches_contended_lock_is_prompt_none() {
        let origin = init_repo("repocache-listcached-contended");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("listcached-contended");
        let cache = ensure_cached_repo(
            root.path(),
            &file_url(origin.path()),
            "acme",
            "widget",
            None,
        )
        .await
        .unwrap();
        set_github_origin(&cache, "acme", "widget");

        // Hold the per-repo lock as an in-flight ensure would.
        let lock = lock_for(&cache);
        let guard = lock.lock().await;

        let read = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_millis(500)),
            list_cached_branches(root.path(), "acme", "widget"),
        )
        .await
        .expect("contended read must return promptly, not wait out the lock")
        .unwrap();
        assert!(read.is_none(), "contended read must be a miss");

        // Once the lock is released the warm cache hits again.
        drop(guard);
        let hit = list_cached_branches(root.path(), "acme", "widget")
            .await
            .unwrap();
        assert!(hit.is_some(), "uncontended warm read must hit");
    }

    /// Invalid owner/repo segments are rejected before any filesystem work,
    /// same as the write path.
    #[tokio::test]
    async fn list_cached_branches_rejects_invalid_segments() {
        let root = CacheRoot::new("listcached-badseg");
        for (owner, repo) in [
            ("", "repo"),
            ("owner", ""),
            ("..", "repo"),
            ("owner", ".."),
            ("a/b", "repo"),
            ("-owner", "repo"),
        ] {
            let err = list_cached_branches(root.path(), owner, repo)
                .await
                .expect_err("invalid segment must be rejected");
            assert!(matches!(err, Error::InvalidParams(_)), "{owner:?}/{repo:?}");
        }
    }

    /// Several concurrent ensures for the same repo all succeed and agree on
    /// the final state (the lock serializes the refresh/clone work).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn parallel_ensures_all_succeed() {
        let origin = init_repo("repocache-origin-parallel");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("parallel");
        let url = file_url(origin.path());

        let mut tasks = Vec::new();
        for _ in 0..4 {
            let root_path = root.path().to_path_buf();
            let url = url.clone();
            tasks.push(tokio::spawn(async move {
                ensure_cached_repo(&root_path, &url, "acme", "widget", None).await
            }));
        }
        for task in tasks {
            let path = task.await.unwrap().unwrap();
            assert_eq!(head_sha(&path), head_sha(origin.path()));
        }
    }

    /// Cache miss on a repo with submodules → the recursive clone leaves the
    /// cache with a populated submodule work tree at the recorded gitlink.
    #[tokio::test]
    async fn fresh_clone_populates_submodule_work_trees() {
        allow_file_submodules();
        let (origin, child) = submodule_fixture("repocache-subfresh");
        let root = CacheRoot::new("subfresh");

        let path = ensure_cached_repo(
            root.path(),
            &file_url(origin.path()),
            "acme",
            "widget",
            None,
        )
        .await
        .unwrap();

        assert_eq!(
            std::fs::read_to_string(path.join("sub").join("c.txt")).unwrap(),
            "sub one\n",
            "submodule work tree is populated"
        );
        assert_eq!(
            head_sha(&path.join("sub")),
            head_sha(child.path()),
            "submodule sits at the recorded gitlink"
        );
    }

    /// Upstream bumps a submodule gitlink → the refresh moves the cache's
    /// submodule work tree to the new commit, without re-cloning the cache.
    #[tokio::test]
    async fn refresh_moves_submodule_to_bumped_gitlink() {
        allow_file_submodules();
        let (origin, child) = submodule_fixture("repocache-subbump");
        let root = CacheRoot::new("subbump");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        commit_file(child.path(), "c.txt", "sub two\n");
        let new_sha = head_sha(child.path());
        commit_gitlink_bump(origin.path(), "sub", &new_sha);

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(marker.exists(), "gitlink bump refreshes, no re-clone");
        assert_eq!(
            head_sha(&path.join("sub")),
            new_sha,
            "submodule moved to the new gitlink"
        );
        assert_eq!(
            std::fs::read_to_string(path.join("sub").join("c.txt")).unwrap(),
            "sub two\n"
        );
    }

    /// Untracked pollution inside a live submodule's work tree is invisible
    /// to the superproject clean; the per-submodule clean removes it.
    #[tokio::test]
    async fn refresh_cleans_pollution_inside_submodule() {
        allow_file_submodules();
        let (origin, _child) = submodule_fixture("repocache-subclean");
        let root = CacheRoot::new("subclean");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        std::fs::write(path.join("sub").join("pollution.txt"), "leftover").unwrap();

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(
            !path.join("sub").join("pollution.txt").exists(),
            "refresh must clean inside submodule work trees"
        );
        assert_eq!(
            std::fs::read_to_string(path.join("sub").join("c.txt")).unwrap(),
            "sub one\n",
            "tracked submodule content survives"
        );
    }

    /// Upstream removed the submodule entirely: after the refresh's reset the
    /// old checkout is an orphaned untracked nested repo, which the double-`f`
    /// clean removes — still no re-clone.
    #[tokio::test]
    async fn refresh_removes_orphaned_submodule_checkout() {
        allow_file_submodules();
        let (origin, _child) = submodule_fixture("repocache-suborphan");
        let root = CacheRoot::new("suborphan");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        assert!(path.join("sub").join("c.txt").exists());
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        commit_submodule_removal(origin.path(), "sub");

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(marker.exists(), "submodule removal refreshes, no re-clone");
        assert!(
            !path.join("sub").exists(),
            "orphaned submodule checkout is removed"
        );
        assert!(!path.join(".gitmodules").exists());
    }

    /// A refresh anomaly involving a submodule (here: its gitfile replaced
    /// with garbage) self-heals via wipe + re-clone and never errors out of
    /// `ensure_cached_repo`.
    #[tokio::test]
    async fn refresh_submodule_anomaly_self_heals_by_recloning() {
        allow_file_submodules();
        let (origin, child) = submodule_fixture("repocache-subheal");
        let root = CacheRoot::new("subheal");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        // Break the submodule: its `.git` gitfile becomes garbage, so the
        // refresh's submodule steps fail.
        let gitfile = path.join("sub").join(".git");
        std::fs::remove_file(&gitfile).unwrap();
        std::fs::write(&gitfile, "not a gitfile").unwrap();

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(!marker.exists(), "anomaly must self-heal via re-clone");
        assert_eq!(
            std::fs::read_to_string(path.join("sub").join("c.txt")).unwrap(),
            "sub one\n"
        );
        assert_eq!(head_sha(&path.join("sub")), head_sha(child.path()));
    }

    /// A failed refresh that escalates to wipe + re-clone emits
    /// `Step("re-clone")` after the refresh's step boundaries and before the
    /// re-clone's own `CloneChunk`s, so a progress listener can relabel the
    /// stream.
    #[tokio::test]
    async fn escalated_refresh_emits_reclone_step_before_clone_chunks() {
        allow_file_submodules();
        let (origin, _child) = submodule_fixture("repocache-reclone-step");
        let root = CacheRoot::new("reclonestep");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();
        // Break the submodule so the refresh fails and escalates to re-clone.
        let gitfile = path.join("sub").join(".git");
        std::fs::remove_file(&gitfile).unwrap();
        std::fs::write(&gitfile, "not a gitfile").unwrap();
        forget_fresh(&path);

        let (cb, events) = event_collector();
        ensure_cached_repo_with_progress(root.path(), &url, "acme", "widget", None, Some(cb))
            .await
            .unwrap();
        assert!(!marker.exists(), "the escalation must have re-cloned");

        let events = events.lock().unwrap();
        let reclone_idx = events
            .iter()
            .position(|ev| matches!(ev, CacheEnsureEvent::Step("re-clone")))
            .expect("escalation must emit Step(\"re-clone\")");
        let steps_before: Vec<&str> = events[..reclone_idx]
            .iter()
            .filter_map(|ev| match ev {
                CacheEnsureEvent::Step(s) => Some(*s),
                _ => None,
            })
            .collect();
        assert!(
            steps_before.contains(&"fetch"),
            "the failed refresh ran before the escalation: {steps_before:?}"
        );
        let clone_boundary = events
            .iter()
            .position(|ev| {
                matches!(ev, CacheEnsureEvent::CloneChunk(text) if text.contains("Cloning into"))
            })
            .expect("the re-clone streams CloneChunks");
        assert!(
            reclone_idx < clone_boundary,
            "Step(\"re-clone\") at {reclone_idx} must precede the clone's chunks at {clone_boundary}"
        );
    }

    /// The `re-clone` escalation with no reporter attached behaves exactly as
    /// before — the event is additive and its emission is a no-op when no one
    /// is listening.
    #[tokio::test]
    async fn escalated_refresh_without_reporter_still_self_heals() {
        let origin_a = init_repo("repocache-reclone-noop-a");
        commit_file(origin_a.path(), "a.txt", "host A\n");
        let origin_b = init_repo("repocache-reclone-noop-b");
        commit_file(origin_b.path(), "b.txt", "host B\n");
        let root = CacheRoot::new("reclonenoop");

        let path = ensure_cached_repo(
            root.path(),
            &file_url(origin_a.path()),
            "acme",
            "widget",
            None,
        )
        .await
        .unwrap();
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        // Origin mismatch escalates to re-clone; progress stays None.
        let path2 = ensure_cached_repo_with_progress(
            root.path(),
            &file_url(origin_b.path()),
            "acme",
            "widget",
            None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(path, path2);
        assert!(!marker.exists(), "the escalation must have re-cloned");
        assert_eq!(
            std::fs::read_to_string(path.join("b.txt")).unwrap(),
            "host B\n"
        );
    }

    /// Every value in the given repo config file, so a test can assert no
    /// value still references the cache path.
    fn config_values(config_path: &Path) -> Vec<String> {
        let cfg = git2::Config::open(config_path).unwrap();
        let mut values = Vec::new();
        let mut entries = cfg.entries(None).unwrap();
        while let Some(entry) = entries.next() {
            let entry = entry.unwrap();
            if let Ok(value) = entry.value() {
                values.push(value.to_string());
            }
        }
        values
    }

    /// Direct hydration of a repo with a submodule populates the submodule
    /// work tree from the cache's local module git dirs — no network: the
    /// child repo (the only remote the submodule could fetch from) is deleted
    /// before provisioning.
    #[tokio::test]
    async fn direct_checkout_populates_submodules_from_cache_without_network() {
        allow_file_submodules();
        let (origin, child) = submodule_fixture("repocache-directsub");
        let root = CacheRoot::new("directsub");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let sub_sha = head_sha(child.path());
        let child_url = child.path().to_string_lossy().to_string();
        // Any fetch/clone from the submodule's real URL now fails: population
        // must come from the cache's local module git dirs alone.
        drop(child);

        let checkout_root = CacheRoot::new("directsub-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        provision_direct_checkout(&cache, &checkout, &url, "ws-branch", None).unwrap();

        assert_eq!(
            std::fs::read_to_string(checkout.join("sub").join("c.txt")).unwrap(),
            "sub one\n",
            "submodule work tree is populated"
        );
        assert_eq!(head_sha(&checkout.join("sub")), sub_sha);
        // Final submodule URLs point at the real `.gitmodules` remote, not
        // the cache: the recorded config for the superproject and the module
        // both name the child URL, and no config value names the cache path.
        let repo = Repository::open(&checkout).unwrap();
        let cfg = repo.config().unwrap();
        assert_eq!(cfg.get_string("submodule.sub.url").unwrap(), child_url);
        let cache_str = cache.display().to_string();
        for config in [
            checkout.join(".git").join("config"),
            checkout
                .join(".git")
                .join("modules")
                .join("sub")
                .join("config"),
        ] {
            for value in config_values(&config) {
                assert!(
                    !value.contains(&cache_str),
                    "config value {value:?} still references the cache path"
                );
            }
        }
        // The cache itself is untouched by the hydration.
        assert_eq!(
            std::fs::read_to_string(cache.join("sub").join("c.txt")).unwrap(),
            "sub one\n"
        );
    }

    /// The cache must remain safe to delete: after direct hydration, wiping
    /// the cache leaves a fully functional checkout, submodule included.
    #[tokio::test]
    async fn direct_checkout_survives_cache_deletion() {
        allow_file_submodules();
        let (origin, child) = submodule_fixture("repocache-directrm");
        let root = CacheRoot::new("directrm");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        let checkout_root = CacheRoot::new("directrm-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        provision_direct_checkout(&cache, &checkout, &url, "ws-branch", None).unwrap();

        std::fs::remove_dir_all(&cache).unwrap();

        let repo = Repository::open(&checkout).unwrap();
        assert_eq!(repo.head().unwrap().shorthand().unwrap(), "ws-branch");
        let sub = Repository::open(checkout.join("sub")).unwrap();
        assert_eq!(
            sub.head().unwrap().target().unwrap().to_string(),
            head_sha(child.path())
        );
        // A force-resync still works from the checkout's own objects.
        update_checkout_submodules(&checkout).unwrap();
        assert_eq!(
            std::fs::read_to_string(checkout.join("sub").join("c.txt")).unwrap(),
            "sub one\n"
        );
    }

    /// A gitlink the local module git dirs do not hold is never fetched from
    /// the real remote: the strictly-offline update errors — callers degrade
    /// with a warning — even though the recorded URL is alive and reachable
    /// (the child repo, over the test-allowed `file` protocol).
    #[tokio::test]
    async fn update_checkout_submodules_never_touches_the_network() {
        allow_file_submodules();
        let (origin, child) = submodule_fixture("repocache-nofetch");
        let root = CacheRoot::new("nofetch");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        let checkout_root = CacheRoot::new("nofetch-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        provision_direct_checkout(&cache, &checkout, &url, "ws-branch", None).unwrap();

        // Advance the child AFTER hydration and bump the checkout's gitlink
        // to the new commit: the checkout's module git dir lacks the object,
        // but the live child repo could serve it over a fetch — the update
        // must fail instead of asking.
        commit_file(child.path(), "c.txt", "sub two\n");
        let new_sub_sha = head_sha(child.path());
        commit_gitlink_bump(&checkout, "sub", &new_sub_sha);

        update_checkout_submodules(&checkout)
            .expect_err("update must fail offline instead of fetching the missing gitlink");
        assert_eq!(
            std::fs::read_to_string(checkout.join("sub").join("c.txt")).unwrap(),
            "sub one\n",
            "submodule work tree untouched — nothing was fetched from the network"
        );
    }

    /// A `base_ref` pinned at an older gitlink: the checkout's submodule
    /// lands on that older commit, resolved from the cache's local module
    /// objects (the cache tip has moved past it).
    #[tokio::test]
    async fn direct_checkout_syncs_submodule_to_base_ref_gitlink() {
        allow_file_submodules();
        let (origin, child) = submodule_fixture("repocache-directbase");
        let old_sub_sha = head_sha(child.path());
        // Pin `base` at the old gitlink, then bump the pin on the default tip.
        crate::testutil::create_branch(origin.path(), "base");
        commit_file(child.path(), "c.txt", "sub two\n");
        let new_sub_sha = head_sha(child.path());
        commit_gitlink_bump(origin.path(), "sub", &new_sub_sha);

        let root = CacheRoot::new("directbase");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        assert_eq!(head_sha(&cache.join("sub")), new_sub_sha, "cache at tip");

        let checkout_root = CacheRoot::new("directbase-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        provision_direct_checkout(&cache, &checkout, &url, "ws-branch", Some("base")).unwrap();

        assert_eq!(
            head_sha(&checkout.join("sub")),
            old_sub_sha,
            "submodule sits at the base ref's gitlink, not the cache tip"
        );
        assert_eq!(
            std::fs::read_to_string(checkout.join("sub").join("c.txt")).unwrap(),
            "sub one\n"
        );
    }

    /// A submodule anomaly during direct hydration (no local module git dirs
    /// and an unreachable real URL) degrades to an unpopulated submodule with
    /// a warning — provisioning still succeeds.
    #[tokio::test]
    async fn direct_checkout_submodule_failure_degrades_gracefully() {
        allow_file_submodules();
        let (origin, child) = submodule_fixture("repocache-directdeg");
        let root = CacheRoot::new("directdeg");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        // No local module git dirs to copy AND no reachable real URL: the
        // submodule update has nothing to populate from.
        std::fs::remove_dir_all(cache.join(".git").join("modules")).unwrap();
        drop(child);

        let checkout_root = CacheRoot::new("directdeg-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        let sha = provision_direct_checkout(&cache, &checkout, &url, "ws-branch", None).unwrap();

        assert!(!sha.is_empty(), "provisioning succeeds despite the anomaly");
        let repo = Repository::open(&checkout).unwrap();
        assert_eq!(repo.head().unwrap().shorthand().unwrap(), "ws-branch");
        assert_eq!(
            std::fs::read_to_string(checkout.join("a.txt")).unwrap(),
            "one\n",
            "superproject content is intact"
        );
        assert!(
            !checkout.join("sub").join("c.txt").exists(),
            "submodule is left unpopulated"
        );
    }

    /// Upstream removes one of two submodules: the refresh prunes the dead
    /// module's `.git/modules` dir from the cache while the surviving
    /// module's dir stays intact and functional — no re-clone.
    #[tokio::test]
    async fn refresh_prunes_dead_module_dir_keeps_live_one() {
        allow_file_submodules();
        let (origin, _child) = submodule_fixture("repocache-prune");
        let doomed = init_repo("repocache-prune-doomed");
        commit_file(doomed.path(), "d.txt", "doomed one\n");
        add_submodule(origin.path(), doomed.path(), "doomedsub");
        let root = CacheRoot::new("prune");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let modules = path.join(".git").join("modules");
        assert!(modules.join("sub").is_dir());
        assert!(modules.join("doomedsub").is_dir());
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        commit_one_submodule_removal(origin.path(), "doomedsub");

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(marker.exists(), "prune happens in-place, no re-clone");
        assert!(
            !modules.join("doomedsub").exists(),
            "dead module git dir is pruned"
        );
        assert!(
            modules.join("sub").is_dir(),
            "live module git dir survives the prune"
        );
        assert_eq!(
            std::fs::read_to_string(path.join("sub").join("c.txt")).unwrap(),
            "sub one\n",
            "live submodule work tree still functional"
        );
        // A subsequent refresh with the pruned cache still succeeds in-place.
        forget_fresh(&path);
        let path3 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        assert_eq!(path, path3);
        assert!(marker.exists(), "pruned cache refreshes cleanly");
    }

    /// A live nested submodule's module dir (`.git/modules/sub/modules/inner`)
    /// survives the prune, while a planted dead dir at both nesting levels is
    /// removed.
    #[tokio::test]
    async fn refresh_prune_preserves_live_nested_module() {
        allow_file_submodules();
        let (origin, _child, grandchild) = nested_submodule_fixture("repocache-prunenest");
        let root = CacheRoot::new("prunenest");
        let url = file_url(origin.path());

        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let modules = path.join(".git").join("modules");
        let inner_module = modules.join("sub").join("modules").join("inner");
        assert!(inner_module.is_dir(), "nested module dir exists");
        let dead_top = plant_dead_module_dir(&modules, "deadtop");
        let dead_nested = plant_dead_module_dir(&modules.join("sub").join("modules"), "deadinner");
        let marker = path.join(".git").join("intent-cache-marker");
        std::fs::write(&marker, "keep").unwrap();

        forget_fresh(&path);
        let path2 = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        assert_eq!(path, path2);
        assert!(marker.exists(), "prune happens in-place, no re-clone");
        assert!(!dead_top.exists(), "dead top-level module dir is pruned");
        assert!(!dead_nested.exists(), "dead nested module dir is pruned");
        assert!(inner_module.is_dir(), "live nested module dir survives");
        assert_eq!(
            std::fs::read_to_string(path.join("sub").join("inner").join("g.txt")).unwrap(),
            "deep one\n",
            "nested submodule work tree still functional"
        );
        assert_eq!(
            head_sha(&path.join("sub").join("inner")),
            head_sha(grandchild.path())
        );
    }

    /// Direct hydration from a cache still carrying dead module dirs (a cache
    /// refreshed before pruning existed): the checkout's `.git/modules` gets
    /// only the live modules, at both nesting levels, and the live ones stay
    /// functional.
    #[tokio::test]
    async fn direct_checkout_filters_dead_module_dirs() {
        allow_file_submodules();
        let (origin, _child, grandchild) = nested_submodule_fixture("repocache-hydratefilter");
        let root = CacheRoot::new("hydratefilter");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let cache_modules = cache.join(".git").join("modules");
        plant_dead_module_dir(&cache_modules, "deadtop");
        plant_dead_module_dir(&cache_modules.join("sub").join("modules"), "deadinner");

        let checkout_root = CacheRoot::new("hydratefilter-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        provision_direct_checkout(&cache, &checkout, &url, "ws-branch", None).unwrap();

        let modules = checkout.join(".git").join("modules");
        assert!(
            !modules.join("deadtop").exists(),
            "dead top-level module dir is not copied into the checkout"
        );
        assert!(
            !modules
                .join("sub")
                .join("modules")
                .join("deadinner")
                .exists(),
            "dead nested module dir is not copied into the checkout"
        );
        assert!(modules.join("sub").is_dir(), "live module dir is copied");
        assert!(
            modules.join("sub").join("modules").join("inner").is_dir(),
            "live nested module dir is copied"
        );
        assert_eq!(
            std::fs::read_to_string(checkout.join("sub").join("c.txt")).unwrap(),
            "sub one\n",
            "live submodule work tree is populated"
        );
        assert_eq!(
            std::fs::read_to_string(checkout.join("sub").join("inner").join("g.txt")).unwrap(),
            "deep one\n",
            "live nested submodule work tree is populated"
        );
        assert_eq!(
            head_sha(&checkout.join("sub").join("inner")),
            head_sha(grandchild.path())
        );
        // The cache keeps its dead dirs — hydration filters, never mutates
        // the cache.
        assert!(cache_modules.join("deadtop").is_dir());
    }

    /// A `base_ref` older than the cache tip can select a `sub` gitlink
    /// whose own `.gitmodules` still names a nested module the tip dropped.
    /// The hydration copy must not judge nested liveness from the tip's
    /// work trees: a nested module gitdir the cache still carries is copied
    /// wholesale and the offline update populates it (regression: the
    /// nested filter read the tip's `.gitmodules`, dropping the
    /// live-at-base gitdir and leaving the nested submodule unpopulated).
    #[tokio::test]
    async fn direct_checkout_populates_nested_submodule_dropped_at_tip() {
        allow_file_submodules();
        let (origin, child, grandchild) = nested_submodule_fixture("repocache-nestedbase");
        let root = CacheRoot::new("nestedbase");
        let url = file_url(origin.path());
        // Pin `base` while the nested chain is fully live, and seed the
        // cache there so it holds the nested module gitdir.
        crate::testutil::create_branch(origin.path(), "base");
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let inner_gitdir = cache
            .join(".git")
            .join("modules")
            .join("sub")
            .join("modules")
            .join("inner");
        assert!(
            inner_gitdir.is_dir(),
            "seeded cache holds the nested gitdir"
        );

        // Upstream drops the nested module and the superproject follows:
        // the tip no longer names `inner` anywhere.
        commit_one_submodule_removal(child.path(), "inner");
        let new_sub_sha = head_sha(child.path());
        commit_gitlink_bump(origin.path(), "sub", &new_sub_sha);

        // Refresh the cache to the new tip, restoring the nested gitdir the
        // refresh prune drops — the shape of a cache refreshed before
        // pruning existed, still carrying a history-only module.
        let saved = CacheRoot::new("nestedbase-saved");
        let saved_inner = saved.path().join("inner");
        copy_dir_recursive(&inner_gitdir, &saved_inner).unwrap();
        forget_fresh(&cache);
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        assert!(
            !inner_gitdir.exists(),
            "refresh prunes the tip-dead nested gitdir"
        );
        copy_dir_recursive(&saved_inner, &inner_gitdir).unwrap();

        let inner_sha = head_sha(grandchild.path());
        // No network: the nested module's only remote goes away, so its
        // population must come from the copied gitdir alone.
        drop(grandchild);
        drop(child);

        let checkout_root = CacheRoot::new("nestedbase-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        provision_direct_checkout(&cache, &checkout, &url, "ws-branch", Some("base")).unwrap();

        assert_eq!(
            std::fs::read_to_string(checkout.join("sub").join("inner").join("g.txt")).unwrap(),
            "deep one\n",
            "nested submodule work tree is populated at the base ref"
        );
        assert_eq!(head_sha(&checkout.join("sub").join("inner")), inner_sha);
        assert!(
            checkout
                .join(".git")
                .join("modules")
                .join("sub")
                .join("modules")
                .join("inner")
                .is_dir(),
            "nested module gitdir is copied despite being dead at the tip"
        );
    }

    /// Collector for [`CacheEnsureEvent`]s: the callback pushes into a shared
    /// vec the test inspects after the ensure returns.
    fn event_collector() -> (CacheEnsureProgress, Arc<Mutex<Vec<CacheEnsureEvent>>>) {
        let events: Arc<Mutex<Vec<CacheEnsureEvent>>> = Arc::default();
        let sink = events.clone();
        let cb: CacheEnsureProgress = Arc::new(move |ev| {
            sink.lock().unwrap().push(ev);
        });
        (cb, events)
    }

    /// A cold ensure (fresh clone) streams raw `CloneChunk`s from the
    /// `git clone --recurse-submodules --progress` child, including the
    /// "Cloning into" boundary and per-submodule output.
    #[tokio::test]
    async fn ensure_with_progress_streams_clone_chunks() {
        allow_file_submodules();
        let (origin, _child) = submodule_fixture("repocache-progclone");
        let root = CacheRoot::new("progclone");
        let url = file_url(origin.path());
        let (cb, events) = event_collector();

        ensure_cached_repo_with_progress(root.path(), &url, "acme", "widget", None, Some(cb))
            .await
            .unwrap();

        let events = events.lock().unwrap();
        let clone_chunks: Vec<&String> = events
            .iter()
            .filter_map(|ev| match ev {
                CacheEnsureEvent::CloneChunk(text) => Some(text),
                _ => None,
            })
            .collect();
        assert!(
            clone_chunks.iter().any(|c| c.contains("Cloning into")),
            "clone boundary streamed: {clone_chunks:?}"
        );
        assert!(
            clone_chunks
                .iter()
                .any(|c| c.contains("registered for path")),
            "submodule registration streamed: {clone_chunks:?}"
        );
        assert!(
            !events
                .iter()
                .any(|ev| matches!(ev, CacheEnsureEvent::Step(_))),
            "a cold ensure runs no refresh steps"
        );
    }

    /// A warm ensure (refresh) emits the named step boundaries — fetch,
    /// reset, submodule-sync, submodule-update, clean — in order, plus
    /// `SubmoduleChunk`s from the `--progress` submodule update.
    #[tokio::test]
    async fn ensure_with_progress_emits_refresh_steps() {
        allow_file_submodules();
        let (origin, _child) = submodule_fixture("repocache-progrefresh");
        let root = CacheRoot::new("progrefresh");
        let url = file_url(origin.path());
        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        forget_fresh(&path);

        let (cb, events) = event_collector();
        ensure_cached_repo_with_progress(root.path(), &url, "acme", "widget", None, Some(cb))
            .await
            .unwrap();

        let events = events.lock().unwrap();
        let steps: Vec<&str> = events
            .iter()
            .filter_map(|ev| match ev {
                CacheEnsureEvent::Step(s) => Some(*s),
                _ => None,
            })
            .collect();
        assert_eq!(
            steps,
            vec![
                "fetch",
                "reset",
                "submodule-sync",
                "submodule-update",
                "clean"
            ],
            "refresh step boundaries in order"
        );
        assert!(
            events
                .iter()
                .any(|ev| matches!(ev, CacheEnsureEvent::SubmoduleChunk(_))),
            "submodule update streams chunks"
        );
    }

    /// A warm ensure without submodules skips the submodule steps but still
    /// frames fetch/reset/clean, so the refresh visibly moves.
    #[tokio::test]
    async fn ensure_with_progress_refresh_without_submodules() {
        let origin = init_repo("repocache-prognosub");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("prognosub");
        let url = file_url(origin.path());
        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        forget_fresh(&path);

        let (cb, events) = event_collector();
        ensure_cached_repo_with_progress(root.path(), &url, "acme", "widget", None, Some(cb))
            .await
            .unwrap();

        let events = events.lock().unwrap();
        let steps: Vec<&str> = events
            .iter()
            .filter_map(|ev| match ev {
                CacheEnsureEvent::Step(s) => Some(*s),
                _ => None,
            })
            .collect();
        assert_eq!(steps, vec!["fetch", "reset", "clean"]);
    }

    /// Back-to-back ensures within the freshness TTL: the second ensure
    /// skips the refresh entirely — only `Step("fresh")` is emitted, no
    /// fetch boundary and no streamed git output — and the slot is served
    /// as-is (a new upstream commit is deliberately not picked up).
    #[tokio::test]
    async fn fresh_ensure_skips_refresh_and_emits_fresh_step() {
        let origin = init_repo("repocache-fresh-skip");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("freshskip");
        let url = file_url(origin.path());
        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        let sha = head_sha(&path);

        // A real refresh would fetch this; the fresh skip must not.
        commit_file(origin.path(), "a.txt", "two\n");

        let (cb, events) = event_collector();
        let path2 =
            ensure_cached_repo_with_progress(root.path(), &url, "acme", "widget", None, Some(cb))
                .await
                .unwrap();

        assert_eq!(path, path2);
        assert_eq!(head_sha(&path), sha, "a fresh skip runs no git work");
        let events = events.lock().unwrap();
        let steps: Vec<&str> = events
            .iter()
            .filter_map(|ev| match ev {
                CacheEnsureEvent::Step(s) => Some(*s),
                _ => None,
            })
            .collect();
        assert_eq!(steps, vec!["fresh"], "only the fresh boundary is emitted");
        assert!(
            !events.iter().any(|ev| matches!(
                ev,
                CacheEnsureEvent::CloneChunk(_) | CacheEnsureEvent::SubmoduleChunk(_)
            )),
            "no git output streams during a fresh skip"
        );
    }

    /// A zero TTL disables the skip: an ensure right after a successful one
    /// still runs the full refresh, fetch included.
    #[tokio::test]
    async fn zero_ttl_disables_the_fresh_skip() {
        let origin = init_repo("repocache-fresh-zero");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("freshzero");
        let url = file_url(origin.path());
        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        commit_file(origin.path(), "a.txt", "two\n");

        let (cb, events) = event_collector();
        ensure_blocking_with_ttl(&path, &url, None, Some(&cb), Duration::ZERO).unwrap();

        assert_eq!(
            std::fs::read_to_string(path.join("a.txt")).unwrap(),
            "two\n",
            "the zero-TTL ensure ran the real refresh"
        );
        let events = events.lock().unwrap();
        let steps: Vec<&str> = events
            .iter()
            .filter_map(|ev| match ev {
                CacheEnsureEvent::Step(s) => Some(*s),
                _ => None,
            })
            .collect();
        assert!(steps.contains(&"fetch"), "refresh ran: {steps:?}");
        assert!(!steps.contains(&"fresh"), "no fresh skip: {steps:?}");
    }

    /// A fresh mark older than the TTL no longer skips: the next ensure runs
    /// the real refresh again and picks up new upstream commits.
    #[tokio::test]
    async fn elapsed_ttl_runs_the_refresh_again() {
        let origin = init_repo("repocache-fresh-elapsed");
        commit_file(origin.path(), "a.txt", "one\n");
        let root = CacheRoot::new("freshelapsed");
        let url = file_url(origin.path());
        let path = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();
        commit_file(origin.path(), "a.txt", "two\n");

        tokio::time::sleep(Duration::from_millis(30)).await;
        let (cb, events) = event_collector();
        ensure_blocking_with_ttl(&path, &url, None, Some(&cb), Duration::from_millis(10)).unwrap();

        assert_eq!(
            std::fs::read_to_string(path.join("a.txt")).unwrap(),
            "two\n",
            "the elapsed-TTL ensure fetched the new commit"
        );
        let events = events.lock().unwrap();
        let steps: Vec<&str> = events
            .iter()
            .filter_map(|ev| match ev {
                CacheEnsureEvent::Step(s) => Some(*s),
                _ => None,
            })
            .collect();
        assert!(steps.contains(&"fetch"), "refresh ran: {steps:?}");
        assert!(!steps.contains(&"fresh"), "no fresh skip: {steps:?}");
    }

    /// A failed ensure (clone failure, nothing to fall back to) records no
    /// freshness — the slot stays unmarked, so nothing ever fresh-skips onto
    /// a failure.
    #[tokio::test]
    async fn failed_ensure_records_no_freshness() {
        let root = CacheRoot::new("freshfail");
        let missing = std::env::temp_dir().join("intent-git-repocache-fresh-missing");
        ensure_cached_repo(root.path(), &file_url(&missing), "acme", "widget", None)
            .await
            .expect_err("clone from a missing path must fail");
        let cache_path = root.path().join("acme").join("widget");
        assert!(
            !is_fresh(&cache_path, CACHE_FRESH_TTL_DEFAULT),
            "a failed ensure must not mark the slot fresh"
        );
    }

    /// [`remove_remote_local_only`] deletes the refs matching the remote's
    /// configured fetch-refspec destinations, as `git_remote_delete` does —
    /// not a fixed `refs/remotes/<name>/*` glob. With
    /// `+refs/heads/*:refs/remotes/upstream/*`, the refs under `upstream/`
    /// go, while a ref under another remote's namespace and a stale one under
    /// `refs/remotes/origin/` (outside the configured destination) both stay.
    #[test]
    fn remove_remote_local_only_follows_fetch_refspec_destinations() {
        let repo_dir = init_repo("rmremote-refspec");
        commit_file(repo_dir.path(), "a.txt", "one\n");
        let repo = Repository::open(repo_dir.path()).unwrap();
        let head = repo.head().unwrap().target().unwrap();
        repo.remote_with_fetch(
            "origin",
            "https://example.invalid/acme/widget.git",
            "+refs/heads/*:refs/remotes/upstream/*",
        )
        .unwrap();
        for name in [
            "refs/remotes/upstream/main",
            "refs/remotes/upstream/feature",
            "refs/remotes/other/main",
            "refs/remotes/origin/stale",
        ] {
            repo.reference(name, head, false, "test").unwrap();
        }
        {
            let mut config = repo.config().unwrap();
            config.set_str("branch.main.remote", "origin").unwrap();
            config
                .set_str("branch.main.merge", "refs/heads/main")
                .unwrap();
        }

        remove_remote_local_only(&repo, "origin").unwrap();

        assert!(repo.find_reference("refs/remotes/upstream/main").is_err());
        assert!(repo
            .find_reference("refs/remotes/upstream/feature")
            .is_err());
        assert!(
            repo.find_reference("refs/remotes/other/main").is_ok(),
            "a ref outside the remote's fetch destination must survive"
        );
        assert!(
            repo.find_reference("refs/remotes/origin/stale").is_ok(),
            "only refs matching a configured fetch destination are deleted"
        );
        assert!(repo.find_remote("origin").is_err());
        let local = git2::Config::open(&repo_dir.path().join(".git").join("config")).unwrap();
        for key in [
            "remote.origin.url",
            "remote.origin.fetch",
            "branch.main.remote",
            "branch.main.merge",
        ] {
            assert!(
                local.get_string(key).is_err(),
                "{key} must be removed from the local config"
            );
        }
    }

    /// [`remove_remote_local_only`] falls back to `refs/remotes/<name>/*` only
    /// when the remote has no fetch refspec configured (a bare
    /// `remote.<name>.url`), still leaving other remotes' refs intact.
    #[test]
    fn remove_remote_local_only_falls_back_to_remote_namespace_without_refspec() {
        let repo_dir = init_repo("rmremote-norefspec");
        commit_file(repo_dir.path(), "a.txt", "one\n");
        let repo = Repository::open(repo_dir.path()).unwrap();
        let head = repo.head().unwrap().target().unwrap();
        repo.config()
            .unwrap()
            .set_str(
                "remote.origin.url",
                "https://example.invalid/acme/widget.git",
            )
            .unwrap();
        assert_eq!(
            repo.find_remote("origin").unwrap().refspecs().count(),
            0,
            "fixture must configure origin without a fetch refspec"
        );
        for name in [
            "refs/remotes/origin/main",
            "refs/remotes/origin/feature",
            "refs/remotes/other/main",
        ] {
            repo.reference(name, head, false, "test").unwrap();
        }

        remove_remote_local_only(&repo, "origin").unwrap();

        assert!(repo.find_reference("refs/remotes/origin/main").is_err());
        assert!(repo.find_reference("refs/remotes/origin/feature").is_err());
        assert!(
            repo.find_reference("refs/remotes/other/main").is_ok(),
            "another remote's ref must survive the fallback"
        );
        assert!(repo.find_remote("origin").is_err());
        let local = git2::Config::open(&repo_dir.path().join(".git").join("config")).unwrap();
        assert!(local.get_string("remote.origin.url").is_err());
    }

    /// [`refspec_pattern_matches`] answers the two refspec-side shapes on raw
    /// bytes: a literal name matches only itself; a single `*` matches any
    /// (possibly empty, possibly non-UTF-8, `/`-containing) middle.
    #[test]
    fn refspec_pattern_matches_literal_and_single_glob_on_bytes() {
        assert!(refspec_pattern_matches(
            b"refs/heads/main",
            b"refs/heads/main"
        ));
        assert!(!refspec_pattern_matches(
            b"refs/heads/main",
            b"refs/heads/main2"
        ));
        assert!(!refspec_pattern_matches(
            b"refs/heads/main",
            b"refs/heads/mai"
        ));

        let glob = b"refs/remotes/upstream/*";
        assert!(refspec_pattern_matches(glob, b"refs/remotes/upstream/main"));
        assert!(refspec_pattern_matches(glob, b"refs/remotes/upstream/a/b"));
        assert!(refspec_pattern_matches(glob, b"refs/remotes/upstream/"));
        assert!(refspec_pattern_matches(
            glob,
            b"refs/remotes/upstream/latin-\xff"
        ));
        assert!(!refspec_pattern_matches(glob, b"refs/remotes/upstream"));
        assert!(!refspec_pattern_matches(glob, b"refs/remotes/other/main"));

        let infix = b"refs/remotes/up*-mirror";
        assert!(refspec_pattern_matches(
            infix,
            b"refs/remotes/upstream-mirror"
        ));
        assert!(refspec_pattern_matches(infix, b"refs/remotes/up-mirror"));
        assert!(!refspec_pattern_matches(infix, b"refs/remotes/upstream"));
        assert!(!refspec_pattern_matches(infix, b"refs/remotes/u-mirror"));
    }

    /// [`fetch_refspec_dst`] follows libgit2's fetch-direction parse: the
    /// destination is what follows the last `:` after an optional `+`, and a
    /// missing or empty right side means no destination (as does a negative
    /// `^…` refspec, which has no right side).
    #[test]
    fn fetch_refspec_dst_follows_libgit2_fetch_parse() {
        assert_eq!(
            fetch_refspec_dst(b"+refs/heads/*:refs/remotes/origin/*"),
            Some(&b"refs/remotes/origin/*"[..])
        );
        assert_eq!(
            fetch_refspec_dst(b"refs/heads/main:refs/remotes/origin/main"),
            Some(&b"refs/remotes/origin/main"[..])
        );
        assert_eq!(
            fetch_refspec_dst(b"refs/heads/a:b:refs/remotes/origin/c"),
            Some(&b"refs/remotes/origin/c"[..])
        );
        assert_eq!(fetch_refspec_dst(b"refs/heads/main"), None);
        assert_eq!(fetch_refspec_dst(b"+refs/heads/main"), None);
        assert_eq!(fetch_refspec_dst(b"refs/heads/main:"), None);
        assert_eq!(fetch_refspec_dst(b"^refs/heads/main"), None);
        assert_eq!(fetch_refspec_dst(b"^refs/heads/*"), None);
    }

    /// A configured fetch refspec without a destination (source-only, empty
    /// destination, or negative) stores nothing locally, so it must match no
    /// ref — and, being configured, must not trigger the
    /// `refs/remotes/<name>/*` fallback either. `Refspec::dst_bytes` panics on
    /// such a refspec; [`remove_remote_local_only`] must still succeed, leave
    /// every ref intact, and drop the local `remote.<name>.*` config.
    #[test]
    fn remove_remote_local_only_tolerates_fetch_refspecs_without_destination() {
        for (label, fetch_specs) in [
            ("source-only", &["refs/heads/main"][..]),
            ("empty-destination", &["refs/heads/main:"][..]),
            ("negative-only", &["^refs/heads/main"][..]),
            (
                "mixed-with-negative-glob",
                &["refs/heads/main", "^refs/heads/*", "refs/heads/topic:"][..],
            ),
        ] {
            let repo_dir = init_repo("rmremote-nodst");
            commit_file(repo_dir.path(), "a.txt", "one\n");
            let repo = Repository::open(repo_dir.path()).unwrap();
            let head = repo.head().unwrap().target().unwrap();
            let (first, rest) = fetch_specs.split_first().unwrap();
            repo.remote_with_fetch("origin", "https://example.invalid/acme/widget.git", first)
                .unwrap();
            for spec in rest {
                repo.remote_add_fetch("origin", spec).unwrap();
            }
            assert_eq!(
                repo.find_remote("origin").unwrap().refspecs().count(),
                fetch_specs.len(),
                "{label}: fixture must configure every fetch refspec"
            );
            for name in ["refs/remotes/origin/main", "refs/remotes/other/main"] {
                repo.reference(name, head, false, "test").unwrap();
            }

            remove_remote_local_only(&repo, "origin")
                .unwrap_or_else(|e| panic!("{label}: removal must succeed: {e}"));

            assert!(
                repo.find_reference("refs/remotes/origin/main").is_ok(),
                "{label}: a configured destination-less refspec must not trigger the namespace fallback"
            );
            assert!(
                repo.find_reference("refs/remotes/other/main").is_ok(),
                "{label}: an unrelated ref must survive"
            );
            assert!(
                repo.find_remote("origin").is_err(),
                "{label}: remote must be gone"
            );
            let local = git2::Config::open(&repo_dir.path().join(".git").join("config")).unwrap();
            assert!(local.get_string("remote.origin.url").is_err(), "{label}");
            assert!(local.get_string("remote.origin.fetch").is_err(), "{label}");
        }
    }

    /// [`remove_remote_local_only`] must not skip a remote-tracking ref whose
    /// name is not valid UTF-8 (`git check-ref-format` accepts such names, and
    /// `git_remote_delete` removes them): it matches and deletes on the raw
    /// name bytes, still leaving an unrelated ref intact.
    ///
    /// Linux-only (intent-hq/intent#5585): the fixture writes the ref as a
    /// loose file whose name carries the raw `\xff` byte, and macOS's APFS
    /// enforces UTF-8 file names, so `git update-ref` fails there with
    /// `Illegal byte sequence` before any production code runs. The raw-name
    /// behaviour under test is filesystem-independent; Linux keeps the
    /// coverage.
    #[cfg(target_os = "linux")]
    #[test]
    fn remove_remote_local_only_deletes_non_utf8_ref_names() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let repo_dir = init_repo("rmremote-nonutf8");
        commit_file(repo_dir.path(), "a.txt", "one\n");
        let repo = Repository::open(repo_dir.path()).unwrap();
        let head = repo.head().unwrap().target().unwrap();
        repo.remote_with_fetch(
            "origin",
            "https://example.invalid/acme/widget.git",
            "+refs/heads/*:refs/remotes/upstream/*",
        )
        .unwrap();
        repo.reference("refs/remotes/other/main", head, false, "test")
            .unwrap();
        let raw_name: &[u8] = b"refs/remotes/upstream/latin-\xff";
        let status = Command::new("git")
            .arg("-C")
            .arg(repo_dir.path())
            .arg("update-ref")
            .arg(OsStr::from_bytes(raw_name))
            .arg(head.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(
            status.success(),
            "fixture: git update-ref must accept the raw name"
        );
        let has_ref = |repo: &Repository, name: &[u8]| {
            repo.references()
                .unwrap()
                .filter_map(std::result::Result::ok)
                .any(|r| r.name_bytes() == name)
        };
        assert!(
            has_ref(&repo, raw_name),
            "fixture must create the non-UTF-8 ref"
        );

        remove_remote_local_only(&repo, "origin").unwrap();

        assert!(
            !has_ref(&repo, raw_name),
            "the non-UTF-8 ref under the fetch destination must be deleted"
        );
        assert!(
            has_ref(&repo, b"refs/remotes/other/main"),
            "an unrelated ref must survive"
        );
        assert!(repo.find_remote("origin").is_err());
    }

    /// [`parse_fresh_ttl`] handles the env shapes: unset/garbage fall back to
    /// the default, `0` disables, whole seconds (whitespace-tolerant) parse.
    #[test]
    fn parse_fresh_ttl_handles_env_shapes() {
        assert_eq!(parse_fresh_ttl(None), CACHE_FRESH_TTL_DEFAULT);
        assert_eq!(parse_fresh_ttl(Some("0")), Duration::ZERO);
        assert_eq!(parse_fresh_ttl(Some("120")), Duration::from_secs(120));
        assert_eq!(parse_fresh_ttl(Some(" 30 ")), Duration::from_secs(30));
        assert_eq!(parse_fresh_ttl(Some("")), CACHE_FRESH_TTL_DEFAULT);
        assert_eq!(parse_fresh_ttl(Some("nope")), CACHE_FRESH_TTL_DEFAULT);
        assert_eq!(parse_fresh_ttl(Some("-5")), CACHE_FRESH_TTL_DEFAULT);
        assert_eq!(parse_fresh_ttl(Some("1.5")), CACHE_FRESH_TTL_DEFAULT);
    }

    /// [`parse_timeout_secs`] handles the env shapes: unset/garbage/zero fall
    /// back to the default (a zero bound would kill every git child
    /// instantly), whole seconds (whitespace-tolerant) parse.
    #[test]
    fn parse_timeout_secs_handles_env_shapes() {
        let fetch = CACHE_FETCH_TIMEOUT_DEFAULT;
        let clone = CACHE_CLONE_TIMEOUT_DEFAULT;
        assert_eq!(parse_timeout_secs(None, fetch), Duration::from_secs(100));
        assert_eq!(parse_timeout_secs(None, clone), Duration::from_secs(300));
        assert_eq!(
            parse_timeout_secs(Some("240"), fetch),
            Duration::from_secs(240)
        );
        assert_eq!(
            parse_timeout_secs(Some(" 600 "), clone),
            Duration::from_secs(600)
        );
        assert_eq!(parse_timeout_secs(Some("0"), fetch), fetch);
        assert_eq!(parse_timeout_secs(Some(" 0 "), clone), clone);
        assert_eq!(parse_timeout_secs(Some(""), fetch), fetch);
        assert_eq!(parse_timeout_secs(Some("nope"), fetch), fetch);
        assert_eq!(parse_timeout_secs(Some("-5"), fetch), fetch);
        assert_eq!(parse_timeout_secs(Some("1.5"), clone), clone);
    }

    /// Direct hydration with a chunk callback streams the submodule
    /// population's `--progress` output ("Cloning into" per module gitdir
    /// reconnect + the "checked out" completions).
    #[tokio::test]
    async fn direct_checkout_with_progress_streams_submodule_chunks() {
        allow_file_submodules();
        let (origin, _child) = submodule_fixture("repocache-progdirect");
        let root = CacheRoot::new("progdirect");
        let url = file_url(origin.path());
        let cache = ensure_cached_repo(root.path(), &url, "acme", "widget", None)
            .await
            .unwrap();

        let chunks: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = chunks.clone();
        let cb: ProgressChunkFn = Arc::new(move |chunk: &str| {
            sink.lock().unwrap().push(chunk.to_string());
        });
        let checkout_root = CacheRoot::new("progdirect-dst");
        let checkout = checkout_root.path().join("ws").join("widget");
        provision_direct_checkout_with_progress(
            &cache,
            &checkout,
            &url,
            "ws-branch",
            None,
            Some(cb),
        )
        .unwrap();

        assert_eq!(
            std::fs::read_to_string(checkout.join("sub").join("c.txt")).unwrap(),
            "sub one\n",
            "submodule work tree is populated"
        );
        let chunks = chunks.lock().unwrap();
        assert!(
            chunks.iter().any(|c| c.contains("checked out")),
            "submodule update output streamed: {chunks:?}"
        );
    }

    /// A reader that yields its bytes in fixed-size slices, so a multibyte
    /// character can be split across `read` calls — as a pipe read at the
    /// 4KiB buffer boundary would.
    struct ChoppedReader {
        data: Vec<u8>,
        pos: usize,
        step: usize,
    }

    impl std::io::Read for ChoppedReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.step.min(buf.len()).min(self.data.len() - self.pos);
            buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    /// A multibyte character split across read boundaries must survive
    /// intact — in the streamed chunks and in the accumulated text used for
    /// error attribution — instead of becoming U+FFFD.
    #[test]
    fn drain_chunks_reassembles_split_utf8() {
        let text = "fatal: pathspec 'süb/böse' did not match\n";
        for step in 1..=4 {
            let reader = ChoppedReader {
                data: text.as_bytes().to_vec(),
                pos: 0,
                step,
            };
            let chunks: Arc<Mutex<Vec<String>>> = Arc::default();
            let sink = chunks.clone();
            let cb: ProgressChunkFn = Arc::new(move |chunk: &str| {
                sink.lock().unwrap().push(chunk.to_string());
            });
            let full = drain_chunks(reader, &cb);
            assert_eq!(full, text, "step {step}: accumulated text intact");
            let chunks = chunks.lock().unwrap();
            assert_eq!(chunks.len(), 1, "step {step}");
            assert_eq!(chunks[0], text.trim_end(), "step {step}: chunk intact");
        }
    }

    /// A genuinely invalid byte still decodes lossily (U+FFFD) rather than
    /// stalling the pending buffer forever.
    #[test]
    fn drain_chunks_replaces_invalid_bytes() {
        let reader = ChoppedReader {
            data: b"bad \xff byte\n".to_vec(),
            pos: 0,
            step: 3,
        };
        let chunks: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = chunks.clone();
        let cb: ProgressChunkFn = Arc::new(move |chunk: &str| {
            sink.lock().unwrap().push(chunk.to_string());
        });
        let full = drain_chunks(reader, &cb);
        assert_eq!(full, "bad \u{FFFD} byte\n");
    }
}
