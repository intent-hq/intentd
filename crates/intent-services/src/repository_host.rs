//! The `RepositoryHost` port: every hub-repository and mirror-worktree entry
//! point (A3d design §12) goes through this trait so a cloud tenant's server
//! can later swap in the central repository service (`intentd-repos`) without
//! changing callers.
//!
//! [`LocalRepositoryHost`] is the default implementation wired by
//! [`crate::Services::new`]; it wraps today's local disk, `git2`, and
//! `intent_git` code with no behaviour change.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use intent_core::{BoxFuture, Error, Result};
use intent_git::node_git::{
    self, forge, AgentRemote, GitService, GitServiceSession, ReceiveRefPolicy,
};
use intent_git::push::PushOutcome;
use intent_git::ref_storage::{GitStorage, LocalGitStorage};
use intent_git::repo_cache::{CacheEnsureProgress, ProgressChunkFn};
use intent_git::{RefName, RemoteUrl};
use tokio::time::Instant;

/// Parameters for registering or reusing a cloud repository in `intentd-repos`
/// (`POST /v1/tenants/{t}/repos:ensure`, A3d design §3.1).
#[derive(Debug, Clone)]
pub struct CloudEnsureRequest {
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: RemoteUrl,
    pub reported_size_bytes: Option<u64>,
    pub token: Option<zeroize::Zeroizing<String>>,
}

/// Result of registering or reusing a cloud repository in `intentd-repos`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudEnsureResponse {
    pub repo_id: String,
    pub default_branch: Option<String>,
    pub bytes: i64,
    pub created: bool,
}

/// Parameters for importing a transfer git bundle directly into the central
/// repository service (`POST /v1/tenants/{t}/repos:importBundle`), without
/// spawning pod-local `git` or writing a server checkout.
#[derive(Debug, Clone)]
pub struct CloudImportBundleRequest {
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: Option<RemoteUrl>,
    pub default_branch: Option<RefName>,
    pub workspace_id: String,
    pub workspace_branch: RefName,
    pub workspace_head_sha: String,
    pub workspace_wip_commit_sha: Option<String>,
    pub base_ref: Option<RefName>,
    pub base_sha: Option<String>,
    pub tracking_refs: Vec<(RefName, String)>,
    pub bundle_path: PathBuf,
}

/// Result of importing a transfer git bundle into the central repository service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudImportBundleResponse {
    pub repo_id: String,
    pub default_branch: Option<String>,
    pub bytes: i64,
    pub created: bool,
    pub refs_updated: usize,
    pub head_sha: String,
}

/// The directory name prefix of a local home-push sink: an empty bare
/// repository in the temp folder that takes a discarded home push and is
/// removed after it.
pub const HOME_PUSH_SINK_PREFIX: &str = "intentd-home-sink-";

/// How long a successful forge refresh serves later forge sessions.
const FORGE_REFRESH_REUSE: Duration = Duration::from_secs(5);

#[derive(Default)]
struct ForgeRefreshState {
    succeeded: Option<Instant>,
    ended: Option<(Instant, bool)>,
}

type ForgeRefreshSlot = Arc<tokio::sync::Mutex<ForgeRefreshState>>;

static FORGE_REFRESHES: LazyLock<Mutex<HashMap<PathBuf, ForgeRefreshSlot>>> =
    LazyLock::new(Mutex::default);

async fn coalesced_forge_refresh<F>(slot: &ForgeRefreshSlot, fetch: impl FnOnce() -> F) -> bool
where
    F: std::future::Future<Output = bool>,
{
    let arrived = Instant::now();
    let mut state = slot.lock().await;
    if let Some((ended, ok)) = state.ended {
        if ended > arrived {
            return ok;
        }
    }
    if state
        .succeeded
        .is_some_and(|done| arrived.duration_since(done) <= FORGE_REFRESH_REUSE)
    {
        return true;
    }
    let ok = fetch().await;
    let now = Instant::now();
    state.ended = Some((now, ok));
    if ok {
        state.succeeded = Some(now);
    }
    ok
}

/// Port covering every hub-repository and mirror-worktree entry point
/// (A3d design §12).
///
/// Feature-port style (`Send + Sync + 'static`, `BoxFuture` for async methods)
/// with no `Services` handle held inside the implementation (no `Arc` cycle).
pub trait RepositoryHost: Send + Sync + 'static {
    /// Whether this host keeps a local mirror worktree on the server disk.
    ///
    /// `true` for [`LocalRepositoryHost`]; a cloud repository-service host
    /// returns `false` so mirror-only shortcuts (attachment short-circuit,
    /// git-root maintenance, metadata watcher) skip local disk operations.
    fn holds_local_mirror(&self) -> bool;

    /// Ref storage (reads and CAS writes) for remote agents and homes.
    fn git_storage(&self) -> Arc<dyn GitStorage>;

    /// Ensure a cloud-managed repository in the central repository service
    /// (`intentd-repos`), without cloning to or creating a mirror on the
    /// server's disk.
    ///
    /// Returns `Ok(None)` for [`LocalRepositoryHost`], `Ok(Some(_))` when a
    /// cloud repository service handled registration, or
    /// `Err(Error::CloudManaged(..))` when a cloud tenant has no repository
    /// service configured.
    fn ensure_cloud_repository<'a>(
        &'a self,
        req: &'a CloudEnsureRequest,
    ) -> BoxFuture<'a, Result<Option<CloudEnsureResponse>>> {
        let _ = req;
        Box::pin(async { Ok(None) })
    }

    /// Import a transfer `git/repo.bundle` directly into the repository service
    /// without materializing a local checkout on the server.
    ///
    /// Returns `Ok(None)` for [`LocalRepositoryHost`], `Ok(Some(_))` when the
    /// repository service ingested the bundle, or an error when a repository
    /// service is required but unconfigured.
    fn import_cloud_bundle<'a>(
        &'a self,
        req: &'a CloudImportBundleRequest,
    ) -> BoxFuture<'a, Result<Option<CloudImportBundleResponse>>> {
        let _ = req;
        Box::pin(async { Ok(None) })
    }

    /// Ensure the cached hub repository for `(owner, name)` at `url` exists
    /// and is up to date, enforcing `egress_policy` when restricted.
    #[expect(clippy::too_many_arguments)]
    fn ensure_cached_repo_with_egress<'a>(
        &'a self,
        cache_root: &'a Path,
        url: &'a str,
        owner: &'a str,
        name: &'a str,
        token: Option<&'a str>,
        progress: Option<CacheEnsureProgress>,
        follow_redirects: bool,
        egress_policy: &'a intent_core::EgressPolicy,
    ) -> BoxFuture<'a, Result<PathBuf>> {
        let _ = egress_policy;
        self.ensure_cached_repo(
            cache_root,
            url,
            owner,
            name,
            token,
            progress,
            follow_redirects,
        )
    }

    /// Ensure the cached hub repository for `(owner, name)` at `url` exists
    /// and is up to date.
    #[expect(clippy::too_many_arguments)]
    fn ensure_cached_repo<'a>(
        &'a self,
        cache_root: &'a Path,
        url: &'a str,
        owner: &'a str,
        name: &'a str,
        token: Option<&'a str>,
        progress: Option<CacheEnsureProgress>,
        follow_redirects: bool,
    ) -> BoxFuture<'a, Result<PathBuf>>;

    /// Provision a linked worktree from `repo_path`.
    ///
    /// # Errors
    ///
    /// When the worktree cannot be created.
    fn provision_worktree(
        &self,
        repo_path: &Path,
        worktree_name: &str,
        worktree_path: &Path,
        branch: &str,
        base_ref: Option<&str>,
        remote: &str,
    ) -> Result<String>;

    /// Provision a copy-on-write checkout from `source_repo`.
    ///
    /// # Errors
    ///
    /// When the checkout cannot be created (including `Error::Unsupported` when
    /// copy-on-write cloning is not supported on the filesystem).
    fn provision_cow_checkout(
        &self,
        source_repo: &Path,
        checkout_path: &Path,
        branch: &str,
        base_ref: Option<&str>,
        remote: &str,
    ) -> Result<String>;

    /// Provision a direct clone checkout from the local cache.
    ///
    /// # Errors
    ///
    /// When the direct checkout cannot be provisioned.
    fn provision_direct_checkout(
        &self,
        cache_path: &Path,
        checkout_path: &Path,
        origin_url: &str,
        branch: &str,
        base_ref: Option<&str>,
        submodule_progress: Option<ProgressChunkFn>,
    ) -> Result<String>;

    /// Provision a standalone direct checkout from a local source repository.
    ///
    /// # Errors
    ///
    /// When the standalone checkout cannot be provisioned.
    fn provision_standalone_direct_checkout(
        &self,
        source_repo: &Path,
        checkout_path: &Path,
        branch: &str,
        base_ref: Option<&str>,
        remote: &str,
    ) -> Result<String>;

    /// Build a `git upload-pack` session command for `remote` against
    /// `repository`.
    ///
    /// # Errors
    ///
    /// When the session command cannot be prepared.
    fn upload_pack_session(
        &self,
        repository: &Path,
        remote: &AgentRemote,
    ) -> Result<tokio::process::Command>;

    /// Build a `git receive-pack` session command for `remote` against
    /// `repository`, governed by the typed `policy`.
    ///
    /// # Errors
    ///
    /// When the session command cannot be prepared (for example receive hooks
    /// are not configured).
    fn receive_pack_session(
        &self,
        repository: &Path,
        remote: &AgentRemote,
        policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command>;

    /// Build a `git upload-pack` session command serving a forge session from
    /// `repository`.
    fn forge_upload_pack_session(&self, repository: &Path) -> tokio::process::Command;

    /// Open a `git upload-pack` session (local command or remote stream) for
    /// `remote` against `repository`.
    fn open_upload_pack_session<'a>(
        &'a self,
        repository: &'a Path,
        remote: &'a AgentRemote,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let res = self
            .upload_pack_session(repository, remote)
            .map(GitServiceSession::Command);
        Box::pin(async move { res })
    }

    /// Open a `git receive-pack` session (local command or remote stream) for
    /// `remote` against `repository`, governed by `policy`.
    fn open_receive_pack_session<'a>(
        &'a self,
        repository: &'a Path,
        remote: &'a AgentRemote,
        policy: &'a ReceiveRefPolicy,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let res = self
            .receive_pack_session(repository, remote, policy)
            .map(GitServiceSession::Command);
        Box::pin(async move { res })
    }

    /// Open a `git upload-pack` session serving a forge session from
    /// `repository`.
    fn open_forge_upload_pack_session<'a>(
        &'a self,
        repository: &'a Path,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        let cmd = self.forge_upload_pack_session(repository);
        Box::pin(async move { Ok(GitServiceSession::Command(cmd)) })
    }

    /// Whether `repository` currently holds any fetched forge refs.
    fn forge_has_refs<'a>(&'a self, repository: &'a Path) -> BoxFuture<'a, bool> {
        Box::pin(async move { forge::has_refs(repository).await })
    }

    /// Refresh `repository`'s forge namespace from `url` (coalesced). Returns
    /// `true` when the refresh succeeded (or a recent refresh was reused).
    fn forge_fetch<'a>(
        &'a self,
        repository: &'a Path,
        url: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, bool>;

    /// Refresh `repository`'s forge namespace from `url` (coalesced), enforcing
    /// `egress_policy` when restricted.
    fn forge_fetch_with_egress<'a>(
        &'a self,
        repository: &'a Path,
        url: &'a str,
        token: Option<&'a str>,
        egress_policy: &'a intent_core::EgressPolicy,
    ) -> BoxFuture<'a, bool> {
        let _ = egress_policy;
        self.forge_fetch(repository, url, token)
    }

    /// Move the server's read-only mirror worktree at `checkout` to `head`
    /// after a home push.
    ///
    /// # Errors
    ///
    /// When the mirror cannot be opened or reset.
    fn follow_mirror(&self, checkout: &Path, head: git2::Oid) -> Result<()>;

    /// Push `branch` to `remote` on the forge.
    ///
    /// # Errors
    ///
    /// When the push fails.
    fn push_to_forge(
        &self,
        worktree: &Path,
        remote: &str,
        branch: &str,
        force: bool,
        token: Option<&str>,
    ) -> Result<PushOutcome>;

    /// Push `local_ref` to `remote_branch` on `remote` (e.g. `undo-push`).
    ///
    /// # Errors
    ///
    /// When the push fails.
    fn push_refspec_to_forge(
        &self,
        worktree: &Path,
        remote: &str,
        local_ref: &str,
        remote_branch: &str,
        force: bool,
        token: Option<&str>,
    ) -> Result<String>;

    /// Read the `.git/config` contents for `worktree` (resolving linked
    /// worktrees and walking parent directories up to 5 levels).
    fn read_git_config<'a>(&'a self, worktree: &'a Path) -> BoxFuture<'a, Result<String>>;

    /// Read the URL of `remote_name` in `repo_path`.
    ///
    /// # Errors
    ///
    /// When the repository cannot be opened or the remote read fails.
    fn remote_url(&self, repo_path: &Path, remote_name: &str) -> Result<Option<String>>;

    /// Remove a stale `index.lock` file in `worktree`.
    ///
    /// # Errors
    ///
    /// When the lock removal fails.
    fn remove_lock_file(&self, worktree: &Path) -> Result<bool>;

    /// Delete every `refs/intent/ws/<workspace_id>/*` ref in `repository` and
    /// its submodules.
    ///
    /// # Errors
    ///
    /// When `workspace_id` is invalid or ref deletion fails.
    fn delete_workspace_refs(&self, repository: &Path, workspace_id: &str) -> Result<usize>;

    /// Create a disposable bare repository sink for a discarded home push.
    ///
    /// # Errors
    ///
    /// When the sink cannot be created.
    fn create_home_push_sink(&self) -> Result<PathBuf>;
}

/// Default local-disk implementation of [`RepositoryHost`], wrapping today's
/// hub, worktree, `git2`, and `intent_git` code with no behaviour change.
#[derive(Debug, Default)]
pub struct LocalRepositoryHost;

impl RepositoryHost for LocalRepositoryHost {
    fn holds_local_mirror(&self) -> bool {
        true
    }

    fn git_storage(&self) -> Arc<dyn GitStorage> {
        Arc::new(LocalGitStorage)
    }

    fn ensure_cached_repo_with_egress<'a>(
        &'a self,
        cache_root: &'a Path,
        url: &'a str,
        owner: &'a str,
        name: &'a str,
        token: Option<&'a str>,
        progress: Option<CacheEnsureProgress>,
        follow_redirects: bool,
        egress_policy: &'a intent_core::EgressPolicy,
    ) -> BoxFuture<'a, Result<PathBuf>> {
        Box::pin(async move {
            intent_git::repo_cache::ensure_cached_repo_with_egress(
                cache_root,
                url,
                owner,
                name,
                token,
                progress,
                follow_redirects,
                egress_policy,
            )
            .await
        })
    }

    fn ensure_cached_repo<'a>(
        &'a self,
        cache_root: &'a Path,
        url: &'a str,
        owner: &'a str,
        name: &'a str,
        token: Option<&'a str>,
        progress: Option<CacheEnsureProgress>,
        follow_redirects: bool,
    ) -> BoxFuture<'a, Result<PathBuf>> {
        Box::pin(async move {
            intent_git::repo_cache::ensure_cached_repo_with_options(
                cache_root,
                url,
                owner,
                name,
                token,
                progress,
                follow_redirects,
            )
            .await
        })
    }

    fn provision_worktree(
        &self,
        repo_path: &Path,
        worktree_name: &str,
        worktree_path: &Path,
        branch: &str,
        base_ref: Option<&str>,
        remote: &str,
    ) -> Result<String> {
        intent_git::worktree::provision_worktree(
            repo_path,
            worktree_name,
            worktree_path,
            branch,
            base_ref,
            remote,
        )
    }

    fn provision_cow_checkout(
        &self,
        source_repo: &Path,
        checkout_path: &Path,
        branch: &str,
        base_ref: Option<&str>,
        remote: &str,
    ) -> Result<String> {
        intent_git::cow_checkout::provision_cow_checkout(
            source_repo,
            checkout_path,
            branch,
            base_ref,
            remote,
        )
    }

    fn provision_direct_checkout(
        &self,
        cache_path: &Path,
        checkout_path: &Path,
        origin_url: &str,
        branch: &str,
        base_ref: Option<&str>,
        submodule_progress: Option<ProgressChunkFn>,
    ) -> Result<String> {
        intent_git::repo_cache::provision_direct_checkout_with_progress(
            cache_path,
            checkout_path,
            origin_url,
            branch,
            base_ref,
            submodule_progress,
        )
    }

    fn provision_standalone_direct_checkout(
        &self,
        source_repo: &Path,
        checkout_path: &Path,
        branch: &str,
        base_ref: Option<&str>,
        remote: &str,
    ) -> Result<String> {
        intent_git::repo_cache::provision_standalone_direct_checkout(
            source_repo,
            checkout_path,
            branch,
            base_ref,
            remote,
        )
    }

    fn upload_pack_session(
        &self,
        repository: &Path,
        remote: &AgentRemote,
    ) -> Result<tokio::process::Command> {
        node_git::service_command(GitService::UploadPack, repository, remote)
    }

    fn receive_pack_session(
        &self,
        repository: &Path,
        remote: &AgentRemote,
        policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command> {
        // Local implementation enforces the same rules via UPDATE_HOOK;
        // `policy` is verified to match `remote` and carried for the
        // repository-service implementation.
        debug_assert_eq!(policy.prefix, remote.ref_prefix());
        node_git::service_command(GitService::ReceivePack, repository, remote)
    }

    fn forge_upload_pack_session(&self, repository: &Path) -> tokio::process::Command {
        forge::upload_pack_command(repository)
    }

    fn forge_fetch<'a>(
        &'a self,
        repository: &'a Path,
        url: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, bool> {
        self.forge_fetch_with_egress(
            repository,
            url,
            token,
            &intent_core::EgressPolicy::Unrestricted,
        )
    }

    fn forge_fetch_with_egress<'a>(
        &'a self,
        repository: &'a Path,
        url: &'a str,
        token: Option<&'a str>,
        egress_policy: &'a intent_core::EgressPolicy,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let key = forge::common_dir(repository)
                .await
                .unwrap_or_else(|| repository.to_path_buf());
            let slot = FORGE_REFRESHES
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(key)
                .or_default()
                .clone();
            coalesced_forge_refresh(&slot, || async {
                match forge::refresh_with_egress(repository, url, token, egress_policy).await {
                    Ok(()) => true,
                    Err(error) => {
                        tracing::warn!(%error, "forge refresh from GitHub failed; serving the last fetched refs");
                        if !forge::has_refs(repository).await {
                            if let Err(error) = forge::seed_from_origin(repository).await {
                                tracing::warn!(%error, "could not copy the origin refs for the forge fallback");
                            }
                        }
                        false
                    }
                }
            })
            .await
        })
    }

    fn follow_mirror(&self, checkout: &Path, head: git2::Oid) -> Result<()> {
        let repo = git2::Repository::open(checkout)
            .map_err(|e| Error::Internal(format!("open the workspace repository: {e}")))?;
        let at = repo.head().ok().and_then(|h| h.target());
        if at != Some(head) {
            let commit = repo
                .find_object(head, Some(git2::ObjectType::Commit))
                .map_err(|e| Error::Internal(format!("read the home's head: {e}")))?;
            repo.reset(&commit, git2::ResetType::Hard, None)
                .map_err(|e| Error::Internal(format!("move the mirror to the home's head: {e}")))?;
        }
        Ok(())
    }

    fn push_to_forge(
        &self,
        worktree: &Path,
        remote: &str,
        branch: &str,
        force: bool,
        token: Option<&str>,
    ) -> Result<PushOutcome> {
        intent_git::push::push(worktree, remote, branch, force, token)
    }

    fn push_refspec_to_forge(
        &self,
        worktree: &Path,
        remote: &str,
        local_ref: &str,
        remote_branch: &str,
        force: bool,
        token: Option<&str>,
    ) -> Result<String> {
        intent_git::push::push_refspec(worktree, remote, local_ref, remote_branch, force, token)
    }

    fn read_git_config<'a>(&'a self, worktree: &'a Path) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            let git_path = worktree.join(".git");
            let config_path = if git_path.is_file() {
                match tokio::fs::read_to_string(&git_path).await {
                    Ok(content) => {
                        let trimmed = content.trim();
                        let gitdir =
                            trimmed
                                .strip_prefix("gitdir:")
                                .map(str::trim)
                                .map_or(trimmed, |s| {
                                    if s.starts_with('"') && s.ends_with('"') && s.len() > 1 {
                                        &s[1..s.len() - 1]
                                    } else {
                                        s
                                    }
                                });
                        let gitdir_path = if Path::new(gitdir).is_relative() {
                            worktree.join(gitdir)
                        } else {
                            PathBuf::from(gitdir)
                        };
                        let commondir_path = gitdir_path.join("commondir");
                        if let Ok(commondir_content) =
                            tokio::fs::read_to_string(&commondir_path).await
                        {
                            let commondir = commondir_content.trim();
                            gitdir_path.join(commondir).join("config")
                        } else {
                            gitdir_path.join("config")
                        }
                    }
                    Err(_) => git_path.join("config"),
                }
            } else {
                git_path.join("config")
            };
            if let Ok(content) = tokio::fs::read_to_string(&config_path).await {
                Ok(content)
            } else {
                const MAX_PARENT_LEVELS: usize = 5;
                let mut current = worktree;
                for _ in 0..MAX_PARENT_LEVELS {
                    if let Some(parent) = current.parent() {
                        let parent_git_config = parent.join(".git").join("config");
                        if let Ok(content) = tokio::fs::read_to_string(&parent_git_config).await {
                            return Ok(content);
                        }
                        current = parent;
                    } else {
                        break;
                    }
                }
                Ok(String::new())
            }
        })
    }

    fn remote_url(&self, repo_path: &Path, remote_name: &str) -> Result<Option<String>> {
        intent_git::remote::remote_url(repo_path, remote_name)
    }

    fn remove_lock_file(&self, worktree: &Path) -> Result<bool> {
        intent_git::worktree::remove_index_lock(worktree)
    }

    fn delete_workspace_refs(&self, repository: &Path, workspace_id: &str) -> Result<usize> {
        node_git::delete_workspace_refs(repository, workspace_id)
    }

    fn create_home_push_sink(&self) -> Result<PathBuf> {
        let dir =
            std::env::temp_dir().join(format!("{HOME_PUSH_SINK_PREFIX}{}", uuid::Uuid::new_v4()));
        git2::Repository::init_bare(&dir).map_err(|e| {
            Error::Internal(format!("node-git-unavailable: could not make a sink: {e}"))
        })?;
        Ok(dir)
    }
}

/// Fail-closed [`RepositoryHost`] installed for a `TenantKind::Cloud` tenant
/// when `INTENTD_REPOS_URL` is not configured (A3d design §11): every
/// repository operation is refused with `cloud-managed` and never falls back
/// to the server's local disk.
#[derive(Debug, Default)]
pub struct UnconfiguredCloudRepositoryHost;

impl UnconfiguredCloudRepositoryHost {
    fn refused() -> Error {
        Error::CloudManaged(
            "repository workspaces require the central repository service (INTENTD_REPOS_URL is not configured)".into(),
        )
    }
}

struct UnconfiguredGitStorage;

impl GitStorage for UnconfiguredGitStorage {
    fn open(
        &self,
        _repository: &Path,
    ) -> std::result::Result<Box<dyn intent_git::ref_storage::RefRepository>, git2::Error> {
        Err(git2::Error::new(
            git2::ErrorCode::GenericError,
            git2::ErrorClass::Repository,
            "cloud-managed: repository service is not configured",
        ))
    }
}

impl RepositoryHost for UnconfiguredCloudRepositoryHost {
    fn holds_local_mirror(&self) -> bool {
        false
    }

    fn git_storage(&self) -> Arc<dyn GitStorage> {
        Arc::new(UnconfiguredGitStorage)
    }

    fn ensure_cloud_repository<'a>(
        &'a self,
        _req: &'a CloudEnsureRequest,
    ) -> BoxFuture<'a, Result<Option<CloudEnsureResponse>>> {
        Box::pin(async { Err(Self::refused()) })
    }

    fn import_cloud_bundle<'a>(
        &'a self,
        _req: &'a CloudImportBundleRequest,
    ) -> BoxFuture<'a, Result<Option<CloudImportBundleResponse>>> {
        Box::pin(async { Err(Self::refused()) })
    }

    fn ensure_cached_repo<'a>(
        &'a self,
        _cache_root: &'a Path,
        _url: &'a str,
        _owner: &'a str,
        _name: &'a str,
        _token: Option<&'a str>,
        _progress: Option<CacheEnsureProgress>,
        _follow_redirects: bool,
    ) -> BoxFuture<'a, Result<PathBuf>> {
        Box::pin(async { Err(Self::refused()) })
    }

    fn provision_worktree(
        &self,
        _repo_path: &Path,
        _worktree_name: &str,
        _worktree_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Self::refused())
    }

    fn provision_cow_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Self::refused())
    }

    fn provision_direct_checkout(
        &self,
        _cache_path: &Path,
        _checkout_path: &Path,
        _origin_url: &str,
        _branch: &str,
        _base_ref: Option<&str>,
        _submodule_progress: Option<ProgressChunkFn>,
    ) -> Result<String> {
        Err(Self::refused())
    }

    fn provision_standalone_direct_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Self::refused())
    }

    fn upload_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
    ) -> Result<tokio::process::Command> {
        Err(Self::refused())
    }

    fn receive_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
        _policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command> {
        Err(Self::refused())
    }

    fn forge_upload_pack_session(&self, repository: &Path) -> tokio::process::Command {
        forge::upload_pack_command(repository)
    }

    fn open_forge_upload_pack_session<'a>(
        &'a self,
        _repository: &'a Path,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        Box::pin(async { Err(Self::refused()) })
    }

    fn forge_fetch<'a>(
        &'a self,
        _repository: &'a Path,
        _url: &'a str,
        _token: Option<&'a str>,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async { false })
    }

    fn forge_has_refs<'a>(&'a self, _repository: &'a Path) -> BoxFuture<'a, bool> {
        Box::pin(async { false })
    }

    fn follow_mirror(&self, _checkout: &Path, _head: git2::Oid) -> Result<()> {
        Ok(())
    }

    fn push_to_forge(
        &self,
        _worktree: &Path,
        _remote: &str,
        _branch: &str,
        _force: bool,
        _token: Option<&str>,
    ) -> Result<PushOutcome> {
        Err(Self::refused())
    }

    fn push_refspec_to_forge(
        &self,
        _worktree: &Path,
        _remote: &str,
        _local_ref: &str,
        _remote_branch: &str,
        _force: bool,
        _token: Option<&str>,
    ) -> Result<String> {
        Err(Self::refused())
    }

    fn read_git_config<'a>(&'a self, _worktree: &'a Path) -> BoxFuture<'a, Result<String>> {
        Box::pin(async { Err(Self::refused()) })
    }

    fn remote_url(&self, _repo_path: &Path, _remote_name: &str) -> Result<Option<String>> {
        Err(Self::refused())
    }

    fn remove_lock_file(&self, _worktree: &Path) -> Result<bool> {
        Ok(false)
    }

    fn delete_workspace_refs(&self, _repository: &Path, _workspace_id: &str) -> Result<usize> {
        Ok(0)
    }

    fn create_home_push_sink(&self) -> Result<PathBuf> {
        Err(Self::refused())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use intent_core::{WorkspaceApi, WorkspaceId};

    use super::*;
    use crate::Services;

    struct CustomHost {
        local_mirror: bool,
        read_config_called: AtomicBool,
    }

    impl RepositoryHost for CustomHost {
        fn holds_local_mirror(&self) -> bool {
            self.local_mirror
        }

        fn git_storage(&self) -> Arc<dyn GitStorage> {
            Arc::new(LocalGitStorage)
        }

        fn ensure_cached_repo<'a>(
            &'a self,
            _cache_root: &'a Path,
            _url: &'a str,
            _owner: &'a str,
            _name: &'a str,
            _token: Option<&'a str>,
            _progress: Option<CacheEnsureProgress>,
            _follow_redirects: bool,
        ) -> BoxFuture<'a, Result<PathBuf>> {
            Box::pin(async { Err(Error::Internal("stub".into())) })
        }

        fn provision_worktree(
            &self,
            _repo_path: &Path,
            _worktree_name: &str,
            _worktree_path: &Path,
            _branch: &str,
            _base_ref: Option<&str>,
            _remote: &str,
        ) -> Result<String> {
            Err(Error::Internal("stub".into()))
        }

        fn provision_cow_checkout(
            &self,
            _source_repo: &Path,
            _checkout_path: &Path,
            _branch: &str,
            _base_ref: Option<&str>,
            _remote: &str,
        ) -> Result<String> {
            Err(Error::Internal("stub".into()))
        }

        fn provision_direct_checkout(
            &self,
            _cache_path: &Path,
            _checkout_path: &Path,
            _origin_url: &str,
            _branch: &str,
            _base_ref: Option<&str>,
            _submodule_progress: Option<ProgressChunkFn>,
        ) -> Result<String> {
            Err(Error::Internal("stub".into()))
        }

        fn provision_standalone_direct_checkout(
            &self,
            _source_repo: &Path,
            _checkout_path: &Path,
            _branch: &str,
            _base_ref: Option<&str>,
            _remote: &str,
        ) -> Result<String> {
            Err(Error::Internal("stub".into()))
        }

        fn upload_pack_session(
            &self,
            _repository: &Path,
            _remote: &AgentRemote,
        ) -> Result<tokio::process::Command> {
            Err(Error::Internal("stub".into()))
        }

        fn receive_pack_session(
            &self,
            _repository: &Path,
            _remote: &AgentRemote,
            _policy: &ReceiveRefPolicy,
        ) -> Result<tokio::process::Command> {
            Err(Error::Internal("stub".into()))
        }

        fn forge_upload_pack_session(&self, repository: &Path) -> tokio::process::Command {
            forge::upload_pack_command(repository)
        }

        fn forge_fetch<'a>(
            &'a self,
            _repository: &'a Path,
            _url: &'a str,
            _token: Option<&'a str>,
        ) -> BoxFuture<'a, bool> {
            Box::pin(async { false })
        }

        fn follow_mirror(&self, _checkout: &Path, _head: git2::Oid) -> Result<()> {
            Ok(())
        }

        fn push_to_forge(
            &self,
            _worktree: &Path,
            _remote: &str,
            _branch: &str,
            _force: bool,
            _token: Option<&str>,
        ) -> Result<PushOutcome> {
            Err(Error::Internal("stub".into()))
        }

        fn push_refspec_to_forge(
            &self,
            _worktree: &Path,
            _remote: &str,
            _local_ref: &str,
            _remote_branch: &str,
            _force: bool,
            _token: Option<&str>,
        ) -> Result<String> {
            Err(Error::Internal("stub".into()))
        }

        fn read_git_config<'a>(&'a self, _worktree: &'a Path) -> BoxFuture<'a, Result<String>> {
            self.read_config_called.store(true, Ordering::SeqCst);
            Box::pin(async { Ok("[core]\n\trepositoryformatversion = 0\n".to_owned()) })
        }

        fn remote_url(&self, _repo_path: &Path, _remote_name: &str) -> Result<Option<String>> {
            Ok(Some("https://github.com/intent-hq/example.git".to_owned()))
        }

        fn remove_lock_file(&self, _worktree: &Path) -> Result<bool> {
            Ok(false)
        }

        fn delete_workspace_refs(&self, _repository: &Path, _workspace_id: &str) -> Result<usize> {
            Ok(0)
        }

        fn create_home_push_sink(&self) -> Result<PathBuf> {
            Err(Error::Internal("stub".into()))
        }
    }

    #[tokio::test]
    async fn services_defaults_to_local_repository_host_and_honors_swapped_port() {
        let dir = crate::test_support::test_tempdir("repo-host-port");
        let store = intent_store::Store::open(&dir.path().join("db.sqlite"))
            .await
            .expect("open store");
        let svc = Services::new(store);
        assert!(svc.repository_host().holds_local_mirror());
        assert!(svc.watches_checkout_here(WorkspaceId::new()).await);

        let custom = Arc::new(CustomHost {
            local_mirror: false,
            read_config_called: AtomicBool::new(false),
        });
        let swapped = svc.with_repository_host(Arc::clone(&custom) as Arc<dyn RepositoryHost>);
        assert!(!swapped.repository_host().holds_local_mirror());
        assert!(!swapped.watches_checkout_here(WorkspaceId::new()).await);

        let cfg = swapped
            .repository_host()
            .read_git_config(dir.path())
            .await
            .expect("read config");
        assert!(custom.read_config_called.load(Ordering::SeqCst));
        assert!(cfg.contains("repositoryformatversion"));
    }
}
