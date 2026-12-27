//! Central repository service git engine (`ensure`, `upload_pack`,
//! `receive_pack`, `fetch`, `push_to_forge`).

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_git::egress_proxy::{validate_https_url_with_dns, EgressPolicy, EgressProxy};
use intent_git::node_git::ReceiveRefPolicy;
use intent_git::RefName;
use intent_object_store::packs::put_pack;
use intent_object_store::{PutBody, TenantId, TenantStore};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};
use tokio::time::Instant;
use zeroize::Zeroizing;

use crate::cache::RepoCache;
use crate::error::{EngineError, QuotaKind, Result};
use crate::git_exec::{
    ensure_empty_hooks_dir, forge_git, run_git_output, run_git_with_timeout, sanitized_git,
};
use crate::pre_receive::{
    PreReceiveRequest, PreReceiveResponse, PreReceiveServer, ENDPOINT_ENV, TOKEN_ENV,
};
use crate::ref_store::{
    CommitPushOutcome, CreateRepoWithStateOutcome, EnsureRepository, NewRepositoryPack,
    RefExpectation, RefStore, RefUpdate,
};
use crate::remote_url::{ImportRemoteUrl, ValidatedRemoteUrl};
use crate::scratch::{collect_packs, CollectedPack, ScratchRepo};

/// Default clone timeout (10 minutes, A3d design §8).
pub const DEFAULT_CLONE_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Default forge fetch/push timeout (5 minutes, A3d design §8).
pub const DEFAULT_FORGE_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// Default forge fetch coalescing window (5 seconds, A3d design §3.3).
pub const DEFAULT_FETCH_COALESCE_WINDOW: Duration = Duration::from_secs(5);

/// Default maximum repositories per tenant (A3d design §8).
pub const DEFAULT_MAX_REPOS_PER_TENANT: u64 = 100;

/// Default maximum stored pack bytes per tenant (20 GiB, A3d design §8).
pub const DEFAULT_MAX_BYTES_PER_TENANT: u64 = 20 * 1024 * 1024 * 1024;

/// Optional async resolver mapping a tenant id to its effective [`EgressPolicy`].
///
/// Multi-tenant services (`intentd-repos`, `intentd-server`) install a
/// Postgres-backed resolver so cloud tenants (`TenantKind::Cloud`) always
/// receive an empty allow-list even when `INTENTD_EGRESS_ALLOWLIST` is
/// configured for self-hosted tenants.
pub type TenantEgressPolicyResolver = Arc<
    dyn Fn(&TenantId) -> std::pin::Pin<Box<dyn std::future::Future<Output = EgressPolicy> + Send>>
        + Send
        + Sync,
>;

/// Configuration for [`RepoEngine`].
#[derive(Clone)]
pub struct EngineConfig {
    pub cache_root: PathBuf,
    pub cache_budget_bytes: u64,
    pub pre_receive_bin: PathBuf,
    pub clone_timeout: Duration,
    pub forge_timeout: Duration,
    pub fetch_coalesce_window: Duration,
    pub max_repos_per_tenant: Option<u64>,
    pub max_bytes_per_tenant: Option<u64>,
    /// Allow `file://` / local bare paths in `ensure`, `fetch`, and `push_to_forge`.
    /// Must remain `false` in production (where only `https://` is permitted).
    pub allow_file_protocol_for_tests: bool,
    /// Outbound SSRF egress policy enforced on forge `clone`, `fetch`, and
    /// `push` operations (defaults to blocking private, loopback, link-local,
    /// and cloud metadata addresses).
    pub egress_policy: EgressPolicy,
    /// Optional per-tenant egress policy override (takes precedence over
    /// `egress_policy` when set, e.g. to enforce Cloud empty-allowlist isolation).
    pub tenant_egress_policy: Option<TenantEgressPolicyResolver>,
}

impl std::fmt::Debug for EngineConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineConfig")
            .field("cache_root", &self.cache_root)
            .field("cache_budget_bytes", &self.cache_budget_bytes)
            .field("pre_receive_bin", &self.pre_receive_bin)
            .field("clone_timeout", &self.clone_timeout)
            .field("forge_timeout", &self.forge_timeout)
            .field("fetch_coalesce_window", &self.fetch_coalesce_window)
            .field("max_repos_per_tenant", &self.max_repos_per_tenant)
            .field("max_bytes_per_tenant", &self.max_bytes_per_tenant)
            .field(
                "allow_file_protocol_for_tests",
                &self.allow_file_protocol_for_tests,
            )
            .field("egress_policy", &self.egress_policy)
            .field("tenant_egress_policy", &self.tenant_egress_policy.is_some())
            .finish()
    }
}

impl EngineConfig {
    #[must_use]
    pub fn new(cache_root: PathBuf, pre_receive_bin: PathBuf) -> Self {
        Self {
            cache_root,
            cache_budget_bytes: 50 * 1024 * 1024 * 1024,
            pre_receive_bin,
            clone_timeout: DEFAULT_CLONE_TIMEOUT,
            forge_timeout: DEFAULT_FORGE_TIMEOUT,
            fetch_coalesce_window: DEFAULT_FETCH_COALESCE_WINDOW,
            max_repos_per_tenant: Some(DEFAULT_MAX_REPOS_PER_TENANT),
            max_bytes_per_tenant: Some(DEFAULT_MAX_BYTES_PER_TENANT),
            allow_file_protocol_for_tests: false,
            egress_policy: EgressPolicy::restricted_default(),
            tenant_egress_policy: None,
        }
    }
}

/// Input to [`RepoEngine::ensure`].
#[derive(Debug, Clone)]
pub struct EnsureRequest {
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: ValidatedRemoteUrl,
    pub tenant_lease_epoch: i64,
}

/// Output of [`RepoEngine::ensure`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnsureResponse {
    pub repo_id: String,
    pub default_branch: Option<String>,
    pub bytes: i64,
    pub created: bool,
}

/// Input to [`RepoEngine::import_bundle`].
#[derive(Debug, Clone)]
pub struct ImportBundleRequest {
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: ImportRemoteUrl,
    pub default_branch: Option<RefName>,
    pub workspace_id: String,
    pub workspace_branch: RefName,
    pub workspace_head_sha: String,
    pub workspace_wip_commit_sha: Option<String>,
    pub base_ref: Option<RefName>,
    pub base_sha: Option<String>,
    pub tracking_refs: Vec<(RefName, String)>,
    pub tenant_lease_epoch: i64,
    pub max_pack_bytes: u64,
}

/// Output of [`RepoEngine::import_bundle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportBundleResponse {
    pub repo_id: String,
    pub default_branch: Option<String>,
    pub bytes: i64,
    pub created: bool,
    pub refs_updated: usize,
    /// Clean workspace branch head commit SHA (with any WIP snapshot unwound to its parent).
    pub head_sha: String,
}

/// Input to [`RepoEngine::upload_pack`].
#[derive(Debug, Clone)]
pub struct UploadPackRequest {
    pub repo_id: String,
    /// Ref prefixes whose refs are visible to this session (e.g. `refs/intent/ws/w1/agents/a1/`).
    pub visible_prefixes: Vec<String>,
    /// Optional explicit ref names visible to this session in addition to `visible_prefixes`.
    pub visible_refs: Vec<String>,
}

/// Input to [`RepoEngine::receive_pack`].
#[derive(Debug, Clone)]
pub struct ReceivePackRequest {
    pub repo_id: String,
    pub tenant_lease_epoch: i64,
    pub policy: ReceiveRefPolicy,
}

/// Outcome summary of [`RepoEngine::receive_pack`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceivePackResult {
    pub exit_success: bool,
    pub pack_sha: Option<String>,
    pub updated_refs: Vec<String>,
}

/// Input to [`RepoEngine::fetch`].
#[derive(Debug, Clone)]
pub struct FetchRequest {
    pub repo_id: String,
    pub remote_url: ValidatedRemoteUrl,
    /// Refspecs to fetch (empty defaults to `+refs/heads/*:refs/remotes/origin/*` and tags).
    pub refspecs: Vec<String>,
    pub tenant_lease_epoch: i64,
    /// If `true`, bypass the 5 s coalescing window and force a fresh fetch.
    pub force: bool,
}

/// Outcome of [`RepoEngine::fetch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResult {
    /// Whether this call reused a recent/in-flight fetch instead of spawning `git fetch`.
    pub coalesced: bool,
    pub pack_sha: Option<String>,
    pub refs_updated: usize,
}

/// Expected remote head precondition for [`RepoEngine::push_to_forge`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedRemoteHead {
    /// Remote branch must not exist yet (create-only).
    Absent,
    /// Remote branch must currently point to this exact commit OID.
    Exact(String),
    /// Do not enforce a remote-head lease precondition.
    Any,
}

/// Input to [`RepoEngine::push_to_forge`].
#[derive(Debug, Clone)]
pub struct PushToForgeRequest {
    pub repo_id: String,
    pub remote_url: ValidatedRemoteUrl,
    /// Target branch on the forge (`refs/heads/<branch>`).
    pub branch: RefName,
    /// Source ref name in `RefStore` (e.g. `refs/intent/ws/w1/home/head`) or a raw commit OID.
    pub from_ref_or_commit: String,
    pub expected_remote_head: ExpectedRemoteHead,
}

/// Output of [`RepoEngine::push_to_forge`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushToForgeResult {
    pub commit_oid: String,
    pub branch: String,
}

#[derive(Default)]
struct FetchCoalesceState {
    succeeded: Option<Instant>,
    ended: Option<(Instant, bool)>,
}

type FetchSlot = Arc<tokio::sync::Mutex<FetchCoalesceState>>;

fn is_valid_sha1_hex(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn check_remote_url_for_engine(url: &ValidatedRemoteUrl, allow_file_protocol: bool) -> Result<()> {
    if url.is_file_for_tests() && !allow_file_protocol {
        return Err(EngineError::InvalidInput(format!(
            "disallowed remote URL scheme: {:?}",
            url.as_str()
        )));
    }
    Ok(())
}

fn validate_import_bundle_request(
    req: &ImportBundleRequest,
    allow_file_protocol: bool,
) -> Result<()> {
    if req.provider.trim().is_empty()
        || req.host.trim().is_empty()
        || req.owner.trim().is_empty()
        || req.name.trim().is_empty()
        || req.hub_key.trim().is_empty()
    {
        return Err(EngineError::InvalidInput(
            "import_bundle requires non-empty provider, host, owner, name, and hub_key".into(),
        ));
    }
    if let Some(remote) = req.remote_url.remote() {
        check_remote_url_for_engine(remote, allow_file_protocol)?;
    }
    if req.workspace_id.contains('/')
        || RefName::under("refs/intent/ws/", &req.workspace_id).is_err()
    {
        return Err(EngineError::InvalidInput(format!(
            "invalid workspace_id for bundle import: {:?}",
            req.workspace_id
        )));
    }
    if req.workspace_branch.branch_name().is_none() {
        return Err(EngineError::InvalidInput(format!(
            "workspace_branch must be under refs/heads/: {:?}",
            req.workspace_branch.as_str()
        )));
    }
    if !is_valid_sha1_hex(&req.workspace_head_sha) {
        return Err(EngineError::InvalidInput(format!(
            "invalid workspace_head_sha: {:?}",
            req.workspace_head_sha
        )));
    }
    if let Some(wip) = req.workspace_wip_commit_sha.as_deref() {
        if !is_valid_sha1_hex(wip) {
            return Err(EngineError::InvalidInput(format!(
                "invalid workspace_wip_commit_sha: {wip:?}"
            )));
        }
    }
    if let Some(base_ref) = &req.base_ref {
        if base_ref.branch_name().is_none() {
            return Err(EngineError::InvalidInput(format!(
                "base_ref must be under refs/heads/: {:?}",
                base_ref.as_str()
            )));
        }
    }
    if let Some(base_sha) = req.base_sha.as_deref() {
        if !is_valid_sha1_hex(base_sha) {
            return Err(EngineError::InvalidInput(format!(
                "invalid base_sha: {base_sha:?}"
            )));
        }
    }
    if let Some(default_branch) = &req.default_branch {
        if default_branch.branch_name().is_none() {
            return Err(EngineError::InvalidInput(format!(
                "default_branch must be under refs/heads/: {:?}",
                default_branch.as_str()
            )));
        }
    }
    for (ref_name, sha) in &req.tracking_refs {
        if ref_name
            .strip_prefix("refs/remotes/origin/")
            .is_none_or(|suffix| suffix.is_empty() || suffix.starts_with('-'))
            || !is_valid_sha1_hex(sha)
        {
            return Err(EngineError::InvalidInput(format!(
                "invalid tracking ref entry: {:?} -> {sha:?}",
                ref_name.as_str()
            )));
        }
    }
    Ok(())
}

fn is_zero_oid(oid: &str) -> bool {
    !oid.is_empty() && oid.bytes().all(|b| b == b'0')
}

fn is_hex_oid(s: &str) -> bool {
    matches!(s.len(), 40 | 64)
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn install_pre_receive_hook(hooks_dir: &Path, pre_receive_bin: &Path) -> Result<()> {
    std::fs::create_dir_all(hooks_dir)?;
    let dest = hooks_dir.join("pre-receive");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(pre_receive_bin, &dest)?;
    }
    #[cfg(not(unix))]
    {
        std::fs::copy(pre_receive_bin, &dest)?;
    }
    Ok(())
}

async fn list_scratch_refs(
    repo_dir: &Path,
    empty_hooks_dir: &Path,
) -> Result<Vec<(String, String)>> {
    let mut cmd = sanitized_git(empty_hooks_dir);
    cmd.arg("-C")
        .arg(repo_dir)
        .args(["for-each-ref", "--format=%(objectname) %(refname)"]);
    let out = run_git_output(cmd, None).await?;
    let mut refs = Vec::new();
    for line in out.lines() {
        let Some((oid, name)) = line.split_once(' ') else {
            continue;
        };
        refs.push((name.to_owned(), oid.to_owned()));
    }
    Ok(refs)
}

async fn upload_and_cache_packs(
    tenant: &TenantStore,
    cache: &RepoCache,
    repo_id: &str,
    packs: &[CollectedPack],
) -> Result<()> {
    for pack in packs {
        put_pack(
            tenant,
            repo_id,
            &pack.pack_sha,
            PutBody::from_file(&pack.pack_path),
            PutBody::from_file(&pack.idx_path),
        )
        .await?;
        cache
            .install_local_pack(
                tenant.tenant().key_segment(),
                repo_id,
                &pack.pack_sha,
                &pack.pack_path,
                &pack.idx_path,
            )
            .await?;
    }
    Ok(())
}

async fn pump_git_process<S>(mut child: tokio::process::Child, stream: S) -> Result<bool>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut child_stdin = child
        .stdin
        .take()
        .ok_or_else(|| EngineError::Internal("missing git child stdin".into()))?;
    let mut child_stdout = child
        .stdout
        .take()
        .ok_or_else(|| EngineError::Internal("missing git child stdout".into()))?;

    let (mut reader, mut writer) = tokio::io::split(stream);

    let in_fut = async move {
        let _ = tokio::io::copy(&mut reader, &mut child_stdin).await;
        let _ = child_stdin.shutdown().await;
    };
    let out_fut = async move {
        let _ = tokio::io::copy(&mut child_stdout, &mut writer).await;
        let _ = writer.shutdown().await;
    };

    tokio::pin!(in_fut);
    tokio::pin!(out_fut);

    let mut out_done = false;
    let mut in_done = false;
    while !out_done {
        tokio::select! {
            () = &mut out_fut => {
                out_done = true;
            }
            () = &mut in_fut, if !in_done => {
                in_done = true;
            }
        }
    }

    let status = child.wait().await?;
    Ok(status.success())
}

fn is_valid_session_prefix(prefix: &str) -> bool {
    prefix
        .strip_prefix("refs/intent/ws/")
        .is_some_and(|rest| !rest.is_empty() && rest.ends_with('/'))
}

fn is_allowed_fetch_ref(name: &str) -> bool {
    name.starts_with("refs/remotes/origin/") || name.starts_with("refs/tags/")
}

fn validate_fetch_refspec(spec: &str) -> Result<()> {
    if spec.is_empty()
        || spec.starts_with('-')
        || spec.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(EngineError::InvalidInput(format!(
            "invalid fetch refspec: {spec:?}"
        )));
    }
    let body = spec.strip_prefix('+').unwrap_or(spec);
    let Some((_src, dst)) = body.split_once(':') else {
        return Err(EngineError::InvalidInput(format!(
            "fetch refspec must specify a destination under refs/remotes/origin/ or refs/tags/: {spec:?}"
        )));
    };
    if !is_allowed_fetch_ref(dst) {
        return Err(EngineError::InvalidInput(format!(
            "fetch refspec destination must be under refs/remotes/origin/ or refs/tags/: {spec:?}"
        )));
    }
    Ok(())
}

type EnsureSlot = Arc<tokio::sync::Mutex<()>>;

/// Central repository service git engine.
pub struct RepoEngine<R: RefStore> {
    ref_store: Arc<R>,
    cache: Arc<RepoCache>,
    empty_hooks_dir: PathBuf,
    config: EngineConfig,
    ensure_slots: Mutex<HashMap<(String, String), EnsureSlot>>,
    fetch_slots: Mutex<HashMap<(String, String), FetchSlot>>,
}

impl<R: RefStore + 'static> RepoEngine<R> {
    /// Construct a new [`RepoEngine`].
    ///
    /// # Errors
    /// Returns [`EngineError::Io`] if engine working directories cannot be initialized.
    pub fn new(ref_store: Arc<R>, config: EngineConfig) -> Result<Self> {
        let empty_hooks_dir = ensure_empty_hooks_dir(&config.cache_root)?;
        let cache = Arc::new(RepoCache::new(
            config.cache_root.clone(),
            config.cache_budget_bytes,
        ));
        Ok(Self {
            ref_store,
            cache,
            empty_hooks_dir,
            config,
            ensure_slots: Mutex::new(HashMap::new()),
            fetch_slots: Mutex::new(HashMap::new()),
        })
    }

    #[must_use]
    pub fn cache(&self) -> &Arc<RepoCache> {
        &self.cache
    }

    #[must_use]
    pub fn ref_store(&self) -> &Arc<R> {
        &self.ref_store
    }

    #[must_use]
    pub const fn allows_file_protocol_for_tests(&self) -> bool {
        self.config.allow_file_protocol_for_tests
    }

    /// Resolve the effective [`EgressPolicy`] for `tenant`.
    pub async fn egress_policy_for(&self, tenant: &TenantId) -> EgressPolicy {
        match &self.config.tenant_egress_policy {
            Some(resolver) => resolver(tenant).await,
            None => self.config.egress_policy.clone(),
        }
    }

    #[must_use]
    pub(crate) fn empty_hooks_dir(&self) -> &Path {
        &self.empty_hooks_dir
    }

    fn ensure_slot(&self, tenant: &str, hub_key: &str) -> EnsureSlot {
        let mut guard = self
            .ensure_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .entry((tenant.to_owned(), hub_key.to_owned()))
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    fn fetch_slot(&self, tenant: &str, repo_id: &str) -> FetchSlot {
        let mut guard = self
            .fetch_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .entry((tenant.to_owned(), repo_id.to_owned()))
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(FetchCoalesceState::default())))
            .clone()
    }

    /// Register a repository for `tenant` (reusing an existing `(tenant, hub_key)`
    /// copy without cloning). On first registration, runs `git clone --mirror`
    /// under `clone_timeout`, uploads packs to `tenant`, caches them locally,
    /// and records the repository, packs, and initial refs in [`RefStore`].
    ///
    /// # Errors
    /// Returns [`EngineError::CloneTimeout`], [`EngineError::QuotaExceeded`],
    /// [`EngineError::Fenced`], or underlying git/store errors.
    pub async fn ensure(
        &self,
        tenant: &TenantStore,
        req: EnsureRequest,
        token: Option<Zeroizing<String>>,
    ) -> Result<EnsureResponse> {
        let ensure_lock = self.ensure_slot(tenant.tenant().as_str(), &req.hub_key);
        let _ensure_guard = ensure_lock.lock().await;

        if let Some(existing) = self
            .ref_store
            .get_repository_by_hub_key(tenant.tenant(), &req.hub_key)
            .await?
        {
            return Ok(EnsureResponse {
                repo_id: existing.repo_id,
                default_branch: existing.default_branch,
                bytes: existing.bytes_stored,
                created: false,
            });
        }

        // Verify the tenant-lease fence before cloning or creating any row so a
        // stale holder never leaves behind a broken Ready repository.
        self.ref_store
            .verify_lease(tenant.tenant(), req.tenant_lease_epoch)
            .await?;
        check_remote_url_for_engine(&req.remote_url, self.config.allow_file_protocol_for_tests)?;
        let egress_proxy = self
            .prepare_egress(tenant.tenant(), &req.remote_url)
            .await?;

        let scratch = ScratchRepo::new_temp()?;
        let mirror_dir = scratch.path().join("mirror.git");

        let mut clone_cmd = forge_git(
            &self.empty_hooks_dir,
            self.config.allow_file_protocol_for_tests,
            token.as_ref(),
        );
        if let Some(proxy) = &egress_proxy {
            proxy.configure_tokio_command(&mut clone_cmd);
        }
        clone_cmd
            .args(["clone", "--mirror", "--quiet", "--"])
            .arg(req.remote_url.as_str())
            .arg(&mirror_dir);

        run_git_with_timeout(clone_cmd, self.config.clone_timeout, token.as_ref(), || {
            EngineError::CloneTimeout(format!(
                "clone timed out after {:?}",
                self.config.clone_timeout
            ))
        })
        .await?;
        drop(egress_proxy);

        // Detect default branch from HEAD symref.
        let mut head_cmd = sanitized_git(&self.empty_hooks_dir);
        head_cmd
            .arg("-C")
            .arg(&mirror_dir)
            .args(["symbolic-ref", "--short", "HEAD"]);
        let default_branch = run_git_output(head_cmd, None)
            .await
            .ok()
            .filter(|s| !s.is_empty());

        let initial_refs = list_scratch_refs(&mirror_dir, &self.empty_hooks_dir).await?;
        let packs = collect_packs(
            &mirror_dir,
            &mirror_dir.join("objects"),
            &self.empty_hooks_dir,
            None,
        )
        .await?;

        let repo_id = uuid::Uuid::new_v4().to_string();
        // Upload packs before publishing the repository so a Ready row is never
        // visible without durable packs and refs.
        upload_and_cache_packs(tenant, &self.cache, &repo_id, &packs).await?;

        let pack_rows: Vec<NewRepositoryPack> = packs
            .iter()
            .map(|p| NewRepositoryPack {
                pack_sha: p.pack_sha.clone(),
                bytes: p.bytes,
                objects: p.objects,
                generation: 0,
            })
            .collect();

        match self
            .ref_store
            .create_repository_with_initial_state(
                tenant.tenant(),
                &EnsureRepository {
                    repo_id,
                    provider: req.provider,
                    host: req.host,
                    owner: req.owner,
                    name: req.name,
                    hub_key: req.hub_key,
                    remote_url: req.remote_url.into_string(),
                    default_branch: default_branch.clone(),
                },
                self.config.max_repos_per_tenant,
                req.tenant_lease_epoch,
                &pack_rows,
                self.config.max_bytes_per_tenant,
                &initial_refs,
            )
            .await?
        {
            CreateRepoWithStateOutcome::Existing(existing) => Ok(EnsureResponse {
                repo_id: existing.repo_id,
                default_branch: existing.default_branch,
                bytes: existing.bytes_stored,
                created: false,
            }),
            CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos } => {
                Err(EngineError::QuotaExceeded {
                    kind: QuotaKind::Count,
                    current: active_repos,
                })
            }
            CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes } => {
                Err(EngineError::QuotaExceeded {
                    kind: QuotaKind::Bytes,
                    current: used_bytes,
                })
            }
            CreateRepoWithStateOutcome::Created(record) => Ok(EnsureResponse {
                repo_id: record.repo_id,
                default_branch: record.default_branch,
                bytes: record.bytes_stored,
                created: true,
            }),
        }
    }

    /// Ingest a self-contained Git transfer bundle (`git/repo.bundle`) directly
    /// into object storage and [`RefStore`], creating the repository if absent
    /// or appending the bundle's pack and workspace/missing shared refs if a
    /// repository with the same `(tenant, hub_key)` already exists.
    ///
    /// Runs pack indexing and commit/WIP inspection 100% in-process via
    /// [`intent_git::bundle`] (no `git` subprocess is spawned).
    ///
    /// # Errors
    /// Returns [`EngineError::InvalidInput`], [`EngineError::Fenced`],
    /// [`EngineError::QuotaExceeded`], or underlying store/object-store errors.
    pub async fn import_bundle(
        &self,
        tenant: &TenantStore,
        req: ImportBundleRequest,
        bundle_path: &Path,
    ) -> Result<ImportBundleResponse> {
        validate_import_bundle_request(&req, self.config.allow_file_protocol_for_tests)?;
        self.ref_store
            .verify_lease(tenant.tenant(), req.tenant_lease_epoch)
            .await?;

        let workspace_head_sha = req.workspace_head_sha.to_ascii_lowercase();
        let workspace_wip_sha = req
            .workspace_wip_commit_sha
            .as_deref()
            .map(str::to_ascii_lowercase);
        let base_sha = req.base_sha.as_deref().map(str::to_ascii_lowercase);
        let tracking_refs: Vec<(String, String)> = req
            .tracking_refs
            .iter()
            .map(|(name, sha)| (name.as_str().to_owned(), sha.to_ascii_lowercase()))
            .collect();

        // Index the bundle packfile and verify every referenced commit 100% in-process.
        let scratch = ScratchRepo::new_temp()?;
        let objects_dir = scratch.path().join("objects");
        let bundle_path_owned = bundle_path.to_path_buf();
        let max_pack_bytes = req.max_pack_bytes;
        let verify_head = workspace_head_sha.clone();
        let verify_wip = workspace_wip_sha.clone();
        let verify_base = base_sha.clone();
        let verify_tracking = tracking_refs.clone();
        let (collected_pack, resolved_head_sha) = tokio::task::spawn_blocking(move || {
            let indexed = intent_git::bundle::index_bundle_to_pack(
                &bundle_path_owned,
                &objects_dir,
                max_pack_bytes,
            )
            .map_err(|e| EngineError::InvalidInput(e.to_string()))?;

            let mut commit_shas: Vec<&str> = Vec::with_capacity(verify_tracking.len() + 3);
            commit_shas.push(verify_head.as_str());
            if let Some(wip) = verify_wip.as_deref() {
                commit_shas.push(wip);
            }
            if let Some(base) = verify_base.as_deref() {
                commit_shas.push(base);
            }
            for (_, sha) in &verify_tracking {
                commit_shas.push(sha.as_str());
            }
            intent_git::bundle::verify_commits_in_objects_dir(&objects_dir, &commit_shas)
                .map_err(|e| EngineError::InvalidInput(e.to_string()))?;

            let clean_head = if let Some(wip) = verify_wip.as_deref() {
                intent_git::bundle::inspect_wip_commit_parent(&objects_dir, wip)
                    .map_err(|e| EngineError::InvalidInput(e.to_string()))?
                    .unwrap_or_else(|| wip.to_owned())
            } else {
                verify_head
            };

            let collected = CollectedPack {
                pack_sha: indexed.pack_sha,
                pack_path: indexed.pack_path,
                idx_path: indexed.idx_path,
                bytes: indexed.bytes,
                objects: indexed.objects,
            };
            Ok::<_, EngineError>((collected, clean_head))
        })
        .await
        .map_err(|e| EngineError::Internal(format!("bundle index task failed: {e}")))??;

        // Workspace-scoped refs uniquely belong to this imported workspace.
        let mut ws_refs: Vec<(String, String)> = vec![(
            format!("refs/intent/ws/{}/home/head", req.workspace_id),
            resolved_head_sha.clone(),
        )];
        if let Some(wip) = workspace_wip_sha.as_ref() {
            ws_refs.push((
                format!("refs/intent/ws/{}/home/wip", req.workspace_id),
                wip.clone(),
            ));
        }

        let workspace_branch = req.workspace_branch.branch_name().ok_or_else(|| {
            EngineError::InvalidInput(format!(
                "workspace_branch must be under refs/heads/: {:?}",
                req.workspace_branch.as_str()
            ))
        })?;
        // Shared branch & tracking refs plus guaranteed non-dangling default_branch.
        let (default_branch, shared_refs) = resolve_import_shared_refs_and_default_branch(
            workspace_branch,
            &resolved_head_sha,
            req.base_ref.as_ref().and_then(RefName::branch_name),
            base_sha.as_deref(),
            req.default_branch.as_ref().and_then(RefName::branch_name),
            tracking_refs,
        );

        let pack_row = NewRepositoryPack {
            pack_sha: collected_pack.pack_sha.clone(),
            bytes: collected_pack.bytes,
            objects: collected_pack.objects,
            generation: 0,
        };
        let packs = [collected_pack];
        let pack_rows = [pack_row];

        let ensure_lock = self.ensure_slot(tenant.tenant().as_str(), &req.hub_key);
        let _ensure_guard = ensure_lock.lock().await;

        let existing = self
            .ref_store
            .get_repository_by_hub_key(tenant.tenant(), &req.hub_key)
            .await?;

        let existing = if let Some(record) = existing {
            record
        } else {
            let repo_id = uuid::Uuid::new_v4().to_string();
            upload_and_cache_packs(tenant, &self.cache, &repo_id, &packs).await?;
            let mut initial_refs = Vec::with_capacity(1 + shared_refs.len() + ws_refs.len());
            initial_refs.push((
                "HEAD".to_owned(),
                format!("ref: refs/heads/{default_branch}"),
            ));
            initial_refs.extend(shared_refs.iter().cloned());
            initial_refs.extend(ws_refs.iter().cloned());
            let refs_count = initial_refs.len();
            match self
                .ref_store
                .create_repository_with_initial_state(
                    tenant.tenant(),
                    &EnsureRepository {
                        repo_id,
                        provider: req.provider.clone(),
                        host: req.host.clone(),
                        owner: req.owner.clone(),
                        name: req.name.clone(),
                        hub_key: req.hub_key.clone(),
                        remote_url: req.remote_url.as_str().to_owned(),
                        default_branch: Some(default_branch.clone()),
                    },
                    self.config.max_repos_per_tenant,
                    req.tenant_lease_epoch,
                    &pack_rows,
                    self.config.max_bytes_per_tenant,
                    &initial_refs,
                )
                .await?
            {
                CreateRepoWithStateOutcome::Created(record) => {
                    return Ok(ImportBundleResponse {
                        repo_id: record.repo_id,
                        default_branch: record.default_branch,
                        bytes: record.bytes_stored,
                        created: true,
                        refs_updated: refs_count,
                        head_sha: resolved_head_sha,
                    });
                }
                CreateRepoWithStateOutcome::Existing(record) => record,
                CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos } => {
                    return Err(EngineError::QuotaExceeded {
                        kind: QuotaKind::Count,
                        current: active_repos,
                    });
                }
                CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes } => {
                    return Err(EngineError::QuotaExceeded {
                        kind: QuotaKind::Bytes,
                        current: used_bytes,
                    });
                }
            }
        };

        upload_and_cache_packs(tenant, &self.cache, &existing.repo_id, &packs).await?;

        let current_refs = self
            .ref_store
            .list_refs_by_prefix(tenant.tenant(), &existing.repo_id, "")
            .await?;
        let mut updates: Vec<RefUpdate> = ws_refs
            .iter()
            .map(|(name, target)| RefUpdate {
                name: name.clone(),
                expected: RefExpectation::Any,
                new_target: Some(target.clone()),
            })
            .collect();
        for (name, target) in &shared_refs {
            if !current_refs.iter().any(|r| r.name == *name) {
                updates.push(RefUpdate {
                    name: name.clone(),
                    expected: RefExpectation::Absent,
                    new_target: Some(target.clone()),
                });
            }
        }

        let commit = self
            .ref_store
            .commit_push(
                tenant.tenant(),
                &existing.repo_id,
                req.tenant_lease_epoch,
                &pack_rows,
                self.config.max_bytes_per_tenant,
                &updates,
            )
            .await?;

        let final_updates_count = match commit {
            CommitPushOutcome::Applied => updates.len(),
            CommitPushOutcome::Conflict(_) => {
                // Another writer concurrently created one of the shared refs;
                // commit the pack and workspace-scoped refs without clobbering it.
                let ws_only: Vec<RefUpdate> = ws_refs
                    .iter()
                    .map(|(name, target)| RefUpdate {
                        name: name.clone(),
                        expected: RefExpectation::Any,
                        new_target: Some(target.clone()),
                    })
                    .collect();
                match self
                    .ref_store
                    .commit_push(
                        tenant.tenant(),
                        &existing.repo_id,
                        req.tenant_lease_epoch,
                        &pack_rows,
                        self.config.max_bytes_per_tenant,
                        &ws_only,
                    )
                    .await?
                {
                    CommitPushOutcome::Applied => ws_only.len(),
                    CommitPushOutcome::Conflict(c) => return Err(EngineError::RefConflict(c)),
                    CommitPushOutcome::QuotaExceeded { used_bytes } => {
                        return Err(EngineError::QuotaExceeded {
                            kind: QuotaKind::Bytes,
                            current: used_bytes,
                        });
                    }
                }
            }
            CommitPushOutcome::QuotaExceeded { used_bytes } => {
                return Err(EngineError::QuotaExceeded {
                    kind: QuotaKind::Bytes,
                    current: used_bytes,
                });
            }
        };

        let bytes = self
            .ref_store
            .get_repository(tenant.tenant(), &existing.repo_id)
            .await?
            .map_or(existing.bytes_stored, |r| r.bytes_stored);

        Ok(ImportBundleResponse {
            repo_id: existing.repo_id,
            default_branch: existing.default_branch,
            bytes,
            created: false,
            refs_updated: final_updates_count,
            head_sha: resolved_head_sha,
        })
    }

    /// Serve `git upload-pack` from a per-session scratch repository backed by
    /// the replica cache and containing ONLY the session's visible refs.
    ///
    /// # Errors
    /// Returns [`EngineError`] if hydration, scratch setup, or git execution fails.
    pub async fn upload_pack<S>(
        &self,
        tenant: &TenantStore,
        req: UploadPackRequest,
        stream: S,
    ) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        if self
            .ref_store
            .get_repository(tenant.tenant(), &req.repo_id)
            .await?
            .is_none()
        {
            return Err(EngineError::NotFound(format!(
                "repository {} not found",
                req.repo_id
            )));
        }

        let live_packs = self
            .ref_store
            .list_live_packs(tenant.tenant(), &req.repo_id)
            .await?;
        let lease = self
            .cache
            .hydrate(tenant, &req.repo_id, &live_packs)
            .await?;
        let scratch = ScratchRepo::with_cache(&self.empty_hooks_dir, lease).await?;

        let mut visible: BTreeMap<String, String> = BTreeMap::new();
        for prefix in &req.visible_prefixes {
            let refs = self
                .ref_store
                .list_refs_by_prefix(tenant.tenant(), &req.repo_id, prefix)
                .await?;
            for r in refs {
                visible.insert(r.name, r.target);
            }
        }
        for name in &req.visible_refs {
            let refs = self
                .ref_store
                .list_refs_by_prefix(tenant.tenant(), &req.repo_id, name)
                .await?;
            for r in refs {
                if r.name == *name {
                    visible.insert(r.name, r.target);
                }
            }
        }

        let ref_pairs: Vec<(String, String)> = visible.into_iter().collect();
        scratch
            .populate_refs(&self.empty_hooks_dir, &ref_pairs)
            .await?;

        let mut cmd = sanitized_git(&self.empty_hooks_dir);
        cmd.args([
            "-c",
            "uploadpack.allowTipSHA1InWant=false",
            "-c",
            "uploadpack.allowReachableSHA1InWant=false",
            "-c",
            "uploadpack.allowAnySHA1InWant=false",
            "upload-pack",
        ])
        .arg(scratch.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

        let child = cmd.spawn()?;
        let _ok = pump_git_process(child, stream).await?;
        Ok(())
    }

    /// Serve `git receive-pack` in a per-session scratch repository with
    /// `objects/info/alternates` on the replica cache and a Rust `pre-receive`
    /// step that validates `req.policy`, packs quarantined objects, uploads
    /// them to `tenant`, and commits refs + pack (plus `home/rewritten/<sha>`
    /// for a superproject home rewrite) in one fenced transaction.
    ///
    /// # Errors
    /// Returns [`EngineError`] if hydration, scratch setup, or git spawn fails.
    pub async fn receive_pack<S>(
        &self,
        tenant: &TenantStore,
        req: ReceivePackRequest,
        stream: S,
    ) -> Result<ReceivePackResult>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
    {
        if !is_valid_session_prefix(&req.policy.prefix) {
            return Err(EngineError::InvalidInput(format!(
                "invalid receive policy prefix: {:?}",
                req.policy.prefix
            )));
        }

        if self
            .ref_store
            .get_repository(tenant.tenant(), &req.repo_id)
            .await?
            .is_none()
        {
            return Err(EngineError::NotFound(format!(
                "repository {} not found",
                req.repo_id
            )));
        }

        let live_packs = self
            .ref_store
            .list_live_packs(tenant.tenant(), &req.repo_id)
            .await?;
        let lease = self
            .cache
            .hydrate(tenant, &req.repo_id, &live_packs)
            .await?;
        let scratch = ScratchRepo::with_cache(&self.empty_hooks_dir, lease).await?;

        // Populate ONLY the session's prefix refs (hidden refs absent by construction).
        let session_refs = self
            .ref_store
            .list_refs_by_prefix(tenant.tenant(), &req.repo_id, &req.policy.prefix)
            .await?;
        let ref_pairs: Vec<(String, String)> = session_refs
            .into_iter()
            .map(|r| (r.name, r.target))
            .collect();
        scratch
            .populate_refs(&self.empty_hooks_dir, &ref_pairs)
            .await?;

        let hooks_dir = scratch.path().join("intent-hooks");
        install_pre_receive_hook(&hooks_dir, &self.config.pre_receive_bin)?;
        let pre_receive_server = PreReceiveServer::bind(scratch.path()).await?;

        let mut cmd = sanitized_git(&self.empty_hooks_dir);
        cmd.arg("-c")
            .arg(format!("core.hooksPath={}", hooks_dir.display()))
            .args([
                "-c",
                "transfer.fsckObjects=true",
                "-c",
                "receive.fsckObjects=true",
                "-c",
                "transfer.unpackLimit=1",
                "-c",
                "receive.unpackLimit=1",
                "-c",
                "receive.autogc=false",
                "-c",
                "receive.advertisePushOptions=false",
                "-c",
                "receive.denyNonFastForwards=false",
                "-c",
                "receive.denyDeletes=false",
            ])
            .arg("-c")
            .arg(format!(
                "receive.maxInputSize={}",
                req.policy.max_receive_bytes
            ))
            .env(ENDPOINT_ENV, pre_receive_server.endpoint())
            .env(TOKEN_ENV, pre_receive_server.token())
            .arg("receive-pack")
            .arg(scratch.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());

        let child = cmd.spawn()?;

        let committed_pack: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let committed_refs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

        let handler_ref_store = Arc::clone(&self.ref_store);
        let handler_cache = Arc::clone(&self.cache);
        let handler_tenant = tenant.clone();
        let handler_repo_id = req.repo_id.clone();
        let handler_epoch = req.tenant_lease_epoch;
        let handler_policy = req.policy.clone();
        let handler_max_bytes = self.config.max_bytes_per_tenant;
        let handler_empty_hooks = self.empty_hooks_dir.clone();
        let handler_scratch_path = scratch.path().to_path_buf();
        let handler_pack_out = Arc::clone(&committed_pack);
        let handler_refs_out = Arc::clone(&committed_refs);

        let pre_receive_task = tokio::spawn(async move {
            pre_receive_server
                .serve_one(|pre_req| async move {
                    handle_pre_receive(
                        handler_ref_store.as_ref(),
                        &handler_cache,
                        &handler_tenant,
                        &handler_repo_id,
                        handler_epoch,
                        &handler_policy,
                        handler_max_bytes,
                        &handler_empty_hooks,
                        &handler_scratch_path,
                        pre_req,
                        &handler_pack_out,
                        &handler_refs_out,
                    )
                    .await
                })
                .await
        });

        let exit_success = pump_git_process(child, stream).await?;
        // If receive-pack finished without invoking pre-receive (e.g. up-to-date
        // push or fsck failure), cancel the listener cleanly.
        pre_receive_task.abort();
        let _ = pre_receive_task.await;

        let pack_sha = committed_pack
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let updated_refs = committed_refs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        Ok(ReceivePackResult {
            exit_success,
            pack_sha,
            updated_refs,
        })
    }

    /// Fetch from the forge into a scratch repository with 5 s per-repository
    /// coalescing (`forge_refresh` semantics), upload new packs, and commit
    /// updated refs in [`RefStore`].
    ///
    /// # Errors
    /// Returns [`EngineError::ForgeTimeout`], [`EngineError::Fenced`],
    /// [`EngineError::NotFound`], or git/store errors.
    pub async fn fetch(
        &self,
        tenant: &TenantStore,
        req: FetchRequest,
        token: Option<Zeroizing<String>>,
    ) -> Result<FetchResult> {
        for spec in &req.refspecs {
            validate_fetch_refspec(spec)?;
        }

        if self
            .ref_store
            .get_repository(tenant.tenant(), &req.repo_id)
            .await?
            .is_none()
        {
            return Err(EngineError::NotFound(format!(
                "repository {} not found",
                req.repo_id
            )));
        }

        let use_coalesce = !req.force && req.refspecs.is_empty();
        let slot = self.fetch_slot(tenant.tenant().as_str(), &req.repo_id);
        let arrived = Instant::now();
        let mut state = slot.lock().await;

        if use_coalesce {
            if let Some((ended, ok)) = state.ended {
                if ended > arrived && ok {
                    return Ok(FetchResult {
                        coalesced: true,
                        pack_sha: None,
                        refs_updated: 0,
                    });
                }
            }
            if state.succeeded.is_some_and(|done| {
                arrived.duration_since(done) <= self.config.fetch_coalesce_window
            }) {
                return Ok(FetchResult {
                    coalesced: true,
                    pack_sha: None,
                    refs_updated: 0,
                });
            }
        }

        let outcome = self.fetch_uncached(tenant, &req, token.as_ref()).await;
        if req.refspecs.is_empty() {
            let now = Instant::now();
            match &outcome {
                Ok(_) => {
                    state.ended = Some((now, true));
                    state.succeeded = Some(now);
                }
                Err(_) => {
                    state.ended = Some((now, false));
                }
            }
        }
        outcome
    }

    async fn fetch_uncached(
        &self,
        tenant: &TenantStore,
        req: &FetchRequest,
        token: Option<&Zeroizing<String>>,
    ) -> Result<FetchResult> {
        check_remote_url_for_engine(&req.remote_url, self.config.allow_file_protocol_for_tests)?;
        let egress_proxy = self
            .prepare_egress(tenant.tenant(), &req.remote_url)
            .await?;

        let live_packs = self
            .ref_store
            .list_live_packs(tenant.tenant(), &req.repo_id)
            .await?;
        let lease = self
            .cache
            .hydrate(tenant, &req.repo_id, &live_packs)
            .await?;
        let scratch = ScratchRepo::with_cache(&self.empty_hooks_dir, lease).await?;

        let existing_origin = self
            .ref_store
            .list_refs_by_prefix(tenant.tenant(), &req.repo_id, "refs/remotes/origin/")
            .await?;
        let existing_tags = self
            .ref_store
            .list_refs_by_prefix(tenant.tenant(), &req.repo_id, "refs/tags/")
            .await?;
        // Also seed refs/heads/* into scratch as read-only `have` tips so the
        // first fetch after `ensure` avoids re-downloading history.
        let existing_heads = self
            .ref_store
            .list_refs_by_prefix(tenant.tenant(), &req.repo_id, "refs/heads/")
            .await?;

        let mut before_map: BTreeMap<String, String> = BTreeMap::new();
        for r in existing_origin.into_iter().chain(existing_tags) {
            before_map.insert(r.name, r.target);
        }
        let mut seed_pairs: Vec<(String, String)> = before_map
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for r in existing_heads {
            seed_pairs.push((r.name, r.target));
        }
        scratch
            .populate_refs(&self.empty_hooks_dir, &seed_pairs)
            .await?;

        let mut cmd = forge_git(
            &self.empty_hooks_dir,
            self.config.allow_file_protocol_for_tests,
            token,
        );
        if let Some(proxy) = &egress_proxy {
            proxy.configure_tokio_command(&mut cmd);
        }
        cmd.arg("-C").arg(scratch.path()).args([
            "fetch",
            "--quiet",
            "--prune",
            "--no-tags",
            "--no-write-fetch-head",
            "--no-recurse-submodules",
            "--no-auto-gc",
            "--",
        ]);
        cmd.arg(req.remote_url.as_str());
        if req.refspecs.is_empty() {
            cmd.arg("+refs/heads/*:refs/remotes/origin/*")
                .arg("+refs/tags/*:refs/tags/*");
        } else {
            for spec in &req.refspecs {
                cmd.arg(spec);
            }
        }

        run_git_with_timeout(cmd, self.config.forge_timeout, token, || {
            EngineError::ForgeTimeout(format!(
                "fetch timed out after {:?}",
                self.config.forge_timeout
            ))
        })
        .await?;
        drop(egress_proxy);

        let packs = collect_packs(
            scratch.path(),
            &scratch.path().join("objects"),
            &self.empty_hooks_dir,
            None,
        )
        .await?;
        upload_and_cache_packs(tenant, &self.cache, &req.repo_id, &packs).await?;

        let after_refs = list_scratch_refs(scratch.path(), &self.empty_hooks_dir).await?;
        let after_map: BTreeMap<String, String> = after_refs
            .into_iter()
            .filter(|(name, _)| is_allowed_fetch_ref(name))
            .collect();

        let mut updates = Vec::new();
        for (name, new_target) in &after_map {
            if before_map.get(name) != Some(new_target) {
                updates.push(RefUpdate {
                    name: name.clone(),
                    expected: RefExpectation::Any,
                    new_target: Some(new_target.clone()),
                });
            }
        }
        for name in before_map.keys() {
            if !after_map.contains_key(name) {
                updates.push(RefUpdate {
                    name: name.clone(),
                    expected: RefExpectation::Any,
                    new_target: None,
                });
            }
        }

        let pack_rows: Vec<NewRepositoryPack> = packs
            .iter()
            .map(|p| NewRepositoryPack {
                pack_sha: p.pack_sha.clone(),
                bytes: p.bytes,
                objects: p.objects,
                generation: 0,
            })
            .collect();
        let pack_sha = pack_rows.first().map(|p| p.pack_sha.clone());
        let refs_updated = updates.len();

        if !pack_rows.is_empty() || !updates.is_empty() {
            match self
                .ref_store
                .commit_push(
                    tenant.tenant(),
                    &req.repo_id,
                    req.tenant_lease_epoch,
                    &pack_rows,
                    self.config.max_bytes_per_tenant,
                    &updates,
                )
                .await?
            {
                CommitPushOutcome::Applied => {}
                CommitPushOutcome::Conflict(c) => return Err(EngineError::RefConflict(c)),
                CommitPushOutcome::QuotaExceeded { used_bytes } => {
                    return Err(EngineError::QuotaExceeded {
                        kind: QuotaKind::Bytes,
                        current: used_bytes,
                    });
                }
            }
        }

        Ok(FetchResult {
            coalesced: false,
            pack_sha,
            refs_updated,
        })
    }

    /// Push a commit (resolved from a ref in [`RefStore`] or a raw OID) to
    /// `refs/heads/<branch>` on the forge, enforcing `expected_remote_head`
    /// via `--force-with-lease`. Preserves exact commit SHAs.
    ///
    /// # Errors
    /// Returns [`EngineError::ForgeTimeout`], [`EngineError::NotFound`],
    /// [`EngineError::InvalidInput`], or [`EngineError::GitFailed`].
    pub async fn push_to_forge(
        &self,
        tenant: &TenantStore,
        req: PushToForgeRequest,
        token: Option<Zeroizing<String>>,
    ) -> Result<PushToForgeResult> {
        check_remote_url_for_engine(&req.remote_url, self.config.allow_file_protocol_for_tests)?;
        let egress_proxy = self
            .prepare_egress(tenant.tenant(), &req.remote_url)
            .await?;
        let short_branch = req
            .branch
            .branch_name()
            .ok_or_else(|| {
                EngineError::InvalidInput(format!(
                    "target ref must be under refs/heads/: {:?}",
                    req.branch.as_str()
                ))
            })?
            .to_owned();
        if let ExpectedRemoteHead::Exact(expected) = &req.expected_remote_head {
            if !is_hex_oid(expected) {
                return Err(EngineError::InvalidInput(format!(
                    "invalid expected_remote_head OID: {expected:?}"
                )));
            }
        }

        if self
            .ref_store
            .get_repository(tenant.tenant(), &req.repo_id)
            .await?
            .is_none()
        {
            return Err(EngineError::NotFound(format!(
                "repository {} not found",
                req.repo_id
            )));
        }

        let commit_oid = if req.from_ref_or_commit.starts_with("refs/") {
            let refs = self
                .ref_store
                .list_refs_by_prefix(tenant.tenant(), &req.repo_id, &req.from_ref_or_commit)
                .await?;
            refs.into_iter()
                .find(|r| r.name == req.from_ref_or_commit)
                .map(|r| r.target)
                .ok_or_else(|| {
                    EngineError::NotFound(format!("ref {} not found", req.from_ref_or_commit))
                })?
        } else if is_hex_oid(&req.from_ref_or_commit) {
            req.from_ref_or_commit.clone()
        } else {
            return Err(EngineError::InvalidInput(format!(
                "invalid source ref or commit: {:?}",
                req.from_ref_or_commit
            )));
        };

        let live_packs = self
            .ref_store
            .list_live_packs(tenant.tenant(), &req.repo_id)
            .await?;
        let lease = self
            .cache
            .hydrate(tenant, &req.repo_id, &live_packs)
            .await?;
        let scratch = ScratchRepo::with_cache(&self.empty_hooks_dir, lease).await?;

        let target_ref = req.branch.as_str();
        let mut cmd = forge_git(
            &self.empty_hooks_dir,
            self.config.allow_file_protocol_for_tests,
            token.as_ref(),
        );
        if let Some(proxy) = &egress_proxy {
            proxy.configure_tokio_command(&mut cmd);
        }
        cmd.arg("-C").arg(scratch.path()).arg("push").arg("--quiet");
        match &req.expected_remote_head {
            ExpectedRemoteHead::Absent => {
                cmd.arg(format!("--force-with-lease={target_ref}:"));
            }
            ExpectedRemoteHead::Exact(expected) => {
                cmd.arg(format!("--force-with-lease={target_ref}:{expected}"));
            }
            ExpectedRemoteHead::Any => {}
        }
        cmd.arg("--")
            .arg(req.remote_url.as_str())
            .arg(format!("{commit_oid}:{target_ref}"));

        run_git_with_timeout(cmd, self.config.forge_timeout, token.as_ref(), || {
            EngineError::ForgeTimeout(format!(
                "push_to_forge timed out after {:?}",
                self.config.forge_timeout
            ))
        })
        .await?;
        drop(egress_proxy);

        Ok(PushToForgeResult {
            commit_oid,
            branch: short_branch,
        })
    }

    async fn prepare_egress(
        &self,
        tenant: &TenantId,
        remote_url: &ValidatedRemoteUrl,
    ) -> Result<Option<EgressProxy>> {
        if self.config.allow_file_protocol_for_tests {
            return Ok(None);
        }
        let policy = self.egress_policy_for(tenant).await;
        if !policy.is_restricted() {
            return Ok(None);
        }
        validate_https_url_with_dns(remote_url.as_str(), &policy)
            .await
            .map_err(|e| EngineError::InvalidInput(format!("remote URL egress refused: {e}")))?;
        let proxy = EgressProxy::start(policy).await?;
        Ok(Some(proxy))
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "pre-receive callback needs engine handles and session context"
)]
async fn handle_pre_receive<R: RefStore>(
    ref_store: &R,
    cache: &RepoCache,
    tenant: &TenantStore,
    repo_id: &str,
    tenant_lease_epoch: i64,
    policy: &ReceiveRefPolicy,
    max_bytes: Option<u64>,
    empty_hooks_dir: &Path,
    scratch_path: &Path,
    pre_req: PreReceiveRequest,
    committed_pack_out: &Mutex<Option<String>>,
    committed_refs_out: &Mutex<Vec<String>>,
) -> PreReceiveResponse {
    // 1. Validate every ref update against the typed ReceiveRefPolicy.
    for u in &pre_req.updates {
        if let Err(reason) = policy.check_update(&u.ref_name, &u.old_oid, &u.new_oid) {
            return PreReceiveResponse::reject(format!("intent: {}: {reason}", u.ref_name));
        }
    }

    // 2. Collect quarantined packs (if any new objects arrived) and upload to object store.
    let mut collected_packs = Vec::new();
    if let Some(obj_dir) = pre_req.git_object_directory.as_deref() {
        match collect_packs(
            scratch_path,
            Path::new(obj_dir),
            empty_hooks_dir,
            pre_req.git_alternate_object_directories.as_deref(),
        )
        .await
        {
            Ok(packs) => collected_packs = packs,
            Err(e) => {
                return PreReceiveResponse::reject(format!(
                    "intent: failed to pack quarantined objects: {e}"
                ));
            }
        }
    }

    for pack in &collected_packs {
        if let Err(e) = put_pack(
            tenant,
            repo_id,
            &pack.pack_sha,
            PutBody::from_file(&pack.pack_path),
            PutBody::from_file(&pack.idx_path),
        )
        .await
        {
            return PreReceiveResponse::reject(format!("intent: pack upload failed: {e}"));
        }
    }

    // 3. Build atomic CAS ref updates (+ home/rewritten/<old> if superproject home head was rewritten).
    let mut updates = Vec::with_capacity(pre_req.updates.len() + 1);
    let head_ref_name = format!("{}head", policy.prefix);
    let mut maybe_rewritten_old: Option<String> = None;

    for u in &pre_req.updates {
        let expected = if is_zero_oid(&u.old_oid) {
            RefExpectation::Absent
        } else {
            RefExpectation::Exact(u.old_oid.clone())
        };
        let new_target = if is_zero_oid(&u.new_oid) {
            None
        } else {
            Some(u.new_oid.clone())
        };

        if policy.pin_rewritten
            && u.ref_name == head_ref_name
            && !is_zero_oid(&u.old_oid)
            && u.old_oid != u.new_oid
        {
            let is_fast_forward = if is_zero_oid(&u.new_oid) {
                false
            } else {
                is_ancestor(
                    scratch_path,
                    empty_hooks_dir,
                    pre_req.git_object_directory.as_deref(),
                    pre_req.git_alternate_object_directories.as_deref(),
                    &u.old_oid,
                    &u.new_oid,
                )
                .await
            };
            if !is_fast_forward {
                maybe_rewritten_old = Some(u.old_oid.clone());
            }
        }

        updates.push(RefUpdate {
            name: u.ref_name.clone(),
            expected,
            new_target,
        });
    }

    if let Some(old_sha) = maybe_rewritten_old {
        let pin_name = format!("{}rewritten/{old_sha}", policy.prefix);
        let already_pinned = ref_store
            .list_refs_by_prefix(tenant.tenant(), repo_id, &pin_name)
            .await
            .is_ok_and(|list| list.iter().any(|r| r.name == pin_name));
        if !already_pinned {
            updates.push(RefUpdate {
                name: pin_name,
                expected: RefExpectation::Absent,
                new_target: Some(old_sha),
            });
        }
    }

    // 4. Commit all pack(s) + refs in one fenced CAS transaction.
    let pack_rows: Vec<NewRepositoryPack> = collected_packs
        .iter()
        .map(|p| NewRepositoryPack {
            pack_sha: p.pack_sha.clone(),
            bytes: p.bytes,
            objects: p.objects,
            generation: 0,
        })
        .collect();
    let first_pack_sha = pack_rows.first().map(|p| p.pack_sha.clone());

    match ref_store
        .commit_push(
            tenant.tenant(),
            repo_id,
            tenant_lease_epoch,
            &pack_rows,
            max_bytes,
            &updates,
        )
        .await
    {
        Ok(CommitPushOutcome::Applied) => {
            // 5. Move/install new pack(s) into local replica cache for immediate hits.
            for pack in &collected_packs {
                let _ = cache
                    .install_local_pack(
                        tenant.tenant().key_segment(),
                        repo_id,
                        &pack.pack_sha,
                        &pack.pack_path,
                        &pack.idx_path,
                    )
                    .await;
            }
            if let Some(sha) = first_pack_sha {
                *committed_pack_out
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(sha);
            }
            *committed_refs_out
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                updates.into_iter().map(|u| u.name).collect();
            PreReceiveResponse::accept()
        }
        Ok(CommitPushOutcome::Conflict(c)) => {
            PreReceiveResponse::reject(format!("intent: ref conflict on {}", c.name))
        }
        Ok(CommitPushOutcome::QuotaExceeded { .. }) => {
            PreReceiveResponse::reject("intent: repository quota exceeded")
        }
        Err(EngineError::Fenced(msg)) => {
            PreReceiveResponse::reject(format!("intent: fenced: {msg}"))
        }
        Err(e) => PreReceiveResponse::reject(format!("intent: {e}")),
    }
}

async fn is_ancestor(
    scratch_path: &Path,
    empty_hooks_dir: &Path,
    object_dir: Option<&str>,
    alternate_dirs: Option<&str>,
    ancestor: &str,
    descendant: &str,
) -> bool {
    let mut cmd = sanitized_git(empty_hooks_dir);
    cmd.arg("--git-dir").arg(scratch_path);
    if let Some(dir) = object_dir {
        cmd.env("GIT_OBJECT_DIRECTORY", dir);
    }
    if let Some(alts) = alternate_dirs {
        cmd.env("GIT_ALTERNATE_OBJECT_DIRECTORIES", alts);
    }
    cmd.args(["merge-base", "--is-ancestor", ancestor, descendant]);
    cmd.output().await.is_ok_and(|out| out.status.success())
}

/// Build the shared branch/tracking ref set for an imported bundle and choose
/// a `default_branch` whose `refs/heads/<default_branch>` is guaranteed to
/// exist in the returned `shared_refs` (preventing a dangling `HEAD` symref).
fn resolve_import_shared_refs_and_default_branch(
    workspace_branch: &str,
    resolved_head_sha: &str,
    base_ref: Option<&str>,
    base_sha: Option<&str>,
    requested_default_branch: Option<&str>,
    tracking_refs: Vec<(String, String)>,
) -> (String, Vec<(String, String)>) {
    let mut shared_refs: Vec<(String, String)> = Vec::new();
    let ws_branch_ref = format!("refs/heads/{workspace_branch}");
    shared_refs.push((ws_branch_ref.clone(), resolved_head_sha.to_owned()));
    if let (Some(base_ref), Some(base_oid)) = (base_ref, base_sha) {
        let base_branch_ref = format!("refs/heads/{base_ref}");
        if base_branch_ref != ws_branch_ref {
            shared_refs.push((base_branch_ref, base_oid.to_owned()));
        }
    }
    for (name, sha) in tracking_refs {
        if !shared_refs.iter().any(|(existing, _)| existing == &name) {
            shared_refs.push((name, sha));
        }
    }

    let candidate = requested_default_branch
        .filter(|b| !b.is_empty())
        .or_else(|| base_ref.filter(|b| !b.is_empty()))
        .unwrap_or(workspace_branch);
    let candidate_head_ref = format!("refs/heads/{candidate}");

    let default_branch = if shared_refs.iter().any(|(r, _)| r == &candidate_head_ref) {
        candidate.to_owned()
    } else {
        let origin_ref = format!("refs/remotes/origin/{candidate}");
        if let Some(sha) = shared_refs
            .iter()
            .find(|(r, _)| r == &origin_ref)
            .map(|(_, sha)| sha.clone())
        {
            shared_refs.push((candidate_head_ref, sha));
            candidate.to_owned()
        } else {
            workspace_branch.to_owned()
        }
    };

    (default_branch, shared_refs)
}

#[cfg(test)]
mod import_bundle_validation_tests {
    use super::*;

    fn valid_req() -> ImportBundleRequest {
        let hosts = vec!["github.com".to_owned()];
        ImportBundleRequest {
            provider: "github".into(),
            host: "github.com".into(),
            owner: "acme".into(),
            name: "widget".into(),
            hub_key: "github.com/acme/widget".into(),
            remote_url: ImportRemoteUrl::parse(
                "https://github.com/acme/widget.git",
                &hosts,
                &EgressPolicy::restricted_default(),
            )
            .unwrap(),
            workspace_id: "ws-123".into(),
            workspace_branch: RefName::branch("feat/demo").unwrap(),
            workspace_head_sha: "a".repeat(40),
            workspace_wip_commit_sha: None,
            base_ref: Some(RefName::branch("main").unwrap()),
            base_sha: Some("b".repeat(40)),
            default_branch: Some(RefName::branch("main").unwrap()),
            tracking_refs: vec![(
                RefName::parse_under("refs/remotes/origin/main", "refs/remotes/origin/").unwrap(),
                "b".repeat(40),
            )],
            tenant_lease_epoch: 1,
            max_pack_bytes: 1024 * 1024,
        }
    }

    #[test]
    fn git_ref_suffix_validation_matches_check_ref_format_rules() {
        for good in ["main", "feat/demo", "release/v1.2.3", "ws_1-a.b", "a/b/c"] {
            assert!(RefName::branch(good).is_ok(), "should accept {good:?}");
        }
        for bad in [
            "",
            "@",
            "-leading",
            "/leading",
            "trailing/",
            "a//b",
            "a..b",
            "a@{b}",
            "foo.lock",
            "foo.lock/bar",
            "foo.LOCK/bar",
            "a/bar.lock",
            ".hidden",
            "a/.hidden",
            "trailing.",
            "a./b",
            "a b",
            "a~1",
            "a^1",
            "a:b",
            "a?b",
            "a*b",
            "a[b",
            "a\\b",
            "a\x00b",
            "a\x7fb",
        ] {
            assert!(RefName::branch(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn validate_import_bundle_request_rejects_bad_urls_and_workspace_ids() {
        validate_import_bundle_request(&valid_req(), false).unwrap();

        let mut local_only = valid_req();
        local_only.remote_url = ImportRemoteUrl::LocalOnly;
        validate_import_bundle_request(&local_only, false).unwrap();

        let hosts = vec!["github.com".to_owned()];
        let policy = EgressPolicy::restricted_default();
        for bad_url in [
            "https://user:secret@github.com/acme/widget.git",
            "https://token@github.com/acme/widget.git",
            "http://github.com/acme/widget.git",
            "ssh://git@github.com/acme/widget.git",
            "git@github.com:acme/widget.git",
            "file:///tmp/repo",
            "-oProxyCommand=evil",
            "https://evil.example/acme/widget.git",
        ] {
            assert!(
                ImportRemoteUrl::parse(bad_url, &hosts, &policy).is_err(),
                "expected rejection for remote_url={bad_url:?}"
            );
        }

        let mut file_req = valid_req();
        file_req.remote_url = ImportRemoteUrl::parse_file_for_tests("file:///tmp/repo").unwrap();
        assert!(
            validate_import_bundle_request(&file_req, false).is_err(),
            "production engine config must refuse test-only file:// URL"
        );
        validate_import_bundle_request(&file_req, true).unwrap();

        let mut non_branch_req = valid_req();
        non_branch_req.workspace_branch = RefName::parse("refs/tags/v1").unwrap();
        assert!(validate_import_bundle_request(&non_branch_req, false).is_err());

        assert!(RefName::parse("refs/remotes/origin/-flag").is_err());
        assert!(RefName::parse_under("refs/remotes/origin/-flag", "refs/remotes/origin/").is_err());
        let mut wrong_remote_req = valid_req();
        wrong_remote_req.tracking_refs = vec![(
            RefName::parse("refs/remotes/other/main").unwrap(),
            "b".repeat(40),
        )];
        assert!(validate_import_bundle_request(&wrong_remote_req, false).is_err());

        for bad_ws in [
            "", "a/b", "@", "-ws", ".ws", "ws.", "ws.lock", "ws..1", "ws@{1}", "ws~1", "ws:1",
            "ws\x7f",
        ] {
            let mut req = valid_req();
            req.workspace_id = bad_ws.into();
            assert!(
                validate_import_bundle_request(&req, false).is_err(),
                "expected rejection for workspace_id={bad_ws:?}"
            );
        }
    }

    #[test]
    fn resolve_default_branch_never_leaves_dangling_head() {
        let head = "1".repeat(40);
        let origin_main = "2".repeat(40);

        // Case 1: base_ref=Some("main"), base_sha=None, but origin/main tracking ref exists ->
        // seeds refs/heads/main from origin/main so HEAD -> refs/heads/main is valid.
        let (default_branch, shared) = resolve_import_shared_refs_and_default_branch(
            "feat/x",
            &head,
            Some("main"),
            None,
            None,
            vec![("refs/remotes/origin/main".into(), origin_main.clone())],
        );
        assert_eq!(default_branch, "main");
        assert!(
            shared
                .iter()
                .any(|(r, s)| r == "refs/heads/main" && s == &origin_main),
            "expected refs/heads/main seeded from origin/main, got {shared:?}"
        );

        // Case 2: base_ref=Some("main"), base_sha=None, no origin/main tracking ref ->
        // falls back to workspace_branch so HEAD points at an existing branch.
        let (default_branch2, shared2) = resolve_import_shared_refs_and_default_branch(
            "feat/x",
            &head,
            Some("main"),
            None,
            None,
            Vec::new(),
        );
        assert_eq!(default_branch2, "feat/x");
        assert!(
            shared2
                .iter()
                .any(|(r, s)| r == "refs/heads/feat/x" && s == &head),
            "expected refs/heads/feat/x present, got {shared2:?}"
        );
        assert!(
            !shared2.iter().any(|(r, _)| r == "refs/heads/main"),
            "unexpected dangling refs/heads/main: {shared2:?}"
        );
    }
}
