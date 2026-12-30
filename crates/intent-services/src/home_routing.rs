//! Files and git on the home, orchestrator side (monorepo
//! `docs/protocol/node-link.md`, "Files and git on the home", nodeProtocol
//! 19): a client's file, git, file-tracking and search call for a workspace
//! whose home is on a machine runs there as a `homeCall`, and its result
//! comes back unchanged. Hub operations (`git.push`, `git.clone`,
//! `git.getConfig`, `git.getRemoteUrl`, `git.removeLockFile`) stay here;
//! `git.push` first has the home push its commits to the hub. Attachments
//! are kept here while they upload and placed on the home in pieces of at
//! most [`HOME_PIECE_BYTES`]. `host.exec` runs on the home as a home call
//! too, and `host.execStream` as an exec-mode `ptyOpen` there.
//! The home's file and git events come back as `homeEvents` and are
//! published here for the workspace ([`Services::publish_home_events`]).

use std::collections::{HashMap, HashSet};
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use intent_core::node_link::{
    HomeCallError, HomeCallFailure, HomeEvents, GIT_ROOT_PATH_PARAM, HOME_EVENT_TYPES,
    HOME_METHODS, HOME_ROOT_OUTSIDE_CHECKOUT, HOME_ROOT_UNSUPPORTED, MAX_HOME_EVENTS,
};
use intent_core::{Error, HomeId, Result, WorkspaceHome, WorkspaceId};
use serde_json::{json, Map, Value};
use sha2::Digest as _;

use crate::Services;

/// The most attachment bytes one home call carries.
pub(crate) const HOME_PIECE_BYTES: usize = 4 * 1024 * 1024;

/// Params that name one checkout path.
const PATH_PARAMS: &[&str] = &["path", "oldPath", "newPath", "filePath", "cwd"];

/// Params that name a list of checkout paths: an array, or one
/// comma-separated string.
const PATH_LIST_PARAMS: &[&str] = &["paths", "files"];

/// The path-based methods: `repoPath` names the repository, and
/// `workspaceId` only routes them.
const REPO_PATH_METHODS: &[&str] = &["git.pull", "git.getBranches", "git.branchStatus"];

/// Home methods that do not go to the home from here: uploads are kept
/// here, and the placement then sends them on through
/// [`Services::place_on_home`].
const NOT_ROUTED: &[&str] = &[
    "accept-changes.execute",
    "accept-changes.getStatus",
    "accept-changes.prepare",
    "file.attachmentUpload.abort",
    "file.attachmentUpload.begin",
    "file.attachmentUpload.chunk",
    "file.attachmentUpload.commit",
    "file.placeAttachment",
];

/// The streaming exec, which runs on the home as an exec-mode `ptyOpen`
/// rather than a home call.
const EXEC_STREAM: &str = "host.execStream";

/// The margin a routed `host.exec` leaves past its own `timeoutMs`, so the
/// home's timed-out result arrives before the call's deadline.
const EXEC_REPLY_MARGIN: Duration = Duration::from_secs(10);

/// The longest a routed `host.exec` without a `timeoutMs` may run: the
/// machine's bound on any home call.
const EXEC_UNBOUNDED: Duration = Duration::from_secs(60 * 60);

/// Routed methods that change the checkout or its history: like local
/// writes, they are refused while the workspace is being deleted.
const HOME_WRITES: &[&str] = &[
    "file-tracking.stage",
    "file-tracking.unstage",
    "file.delete",
    "file.mkdir",
    "file.rename",
    "file.write",
    "git.agentCommit",
    "git.checkoutBranch",
    "git.createBranch",
    "git.discard",
    "git.fetch",
    "git.pull",
    "git.push",
    "git.renameBranch",
    "git.stage",
    "git.stageHunk",
    "git.unstage",
    "git.unstageHunk",
];

tokio::task_local! {
    /// On a machine, the home call this task runs: a search it starts ends
    /// with it ([`Services::run_home_call`]).
    static HOME_CALL: intent_search::CancelToken;
}

/// The cancel of the home call this task runs, if any.
pub(crate) fn home_call_cancel() -> Option<intent_search::CancelToken> {
    HOME_CALL.try_with(Clone::clone).ok()
}

/// Routed searches: `search.cancel` ends them on the home too.
const HOME_SEARCHES: &[&str] = &["search.inFiles", "search.fileNames", "search.codebase"];

/// What a home search `search.cancel` ended before the home answered
/// returns: no results, as a local search cancelled before its first match.
fn cancelled_search(method: &str, request_id: &str) -> Value {
    match method {
        "search.fileNames" => json!({ "requestId": request_id, "files": [], "truncated": false }),
        "search.inFiles" => json!({ "requestId": request_id, "matches": [], "truncated": false }),
        _ => json!({ "requestId": request_id, "matches": [] }),
    }
}

/// How long a routed call may run on the home.
pub(crate) fn call_timeout(method: &str, params: &Map<String, Value>) -> Duration {
    match method {
        "host.exec" => {
            params
                .get("timeoutMs")
                .and_then(Value::as_u64)
                .map_or(EXEC_UNBOUNDED, |ms| {
                    Duration::from_millis(ms.min(crate::host_exec::MAX_TIMEOUT_MS))
                        + EXEC_REPLY_MARGIN
                })
        }
        // Below the app's own 150 s bound for a pull, so the home's answer
        // arrives first.
        "git.pull" => Duration::from_secs(130),
        "git.fetch" | "git.agentCommit" | "git.checkoutBranch" => Duration::from_secs(120),
        _ => Duration::from_secs(60),
    }
}

/// Whether `method` runs on the workspace's home when it has one.
pub(crate) fn routed(method: &str) -> bool {
    HOME_METHODS.contains(&method) && !NOT_ROUTED.contains(&method)
}

/// `path` as a path relative to the home checkout: a relative path as
/// given (the machine checks it), an absolute one under `worktree` (as
/// given or with links resolved) stripped of it. `None` for an absolute
/// path anywhere else.
pub(crate) fn checkout_relative(worktree: &Path, path: &str) -> Option<String> {
    let given = Path::new(path);
    if !given.is_absolute() {
        return Some(path.to_owned());
    }
    let mut roots = vec![worktree.to_path_buf()];
    if let Ok(canonical) = intent_core::canonicalize(worktree) {
        roots.push(canonical);
    }
    let mut candidates = vec![given.to_path_buf()];
    if let Some(resolved) = resolve_existing(given) {
        candidates.push(resolved);
    }
    for candidate in &candidates {
        for root in &roots {
            if let Ok(rest) = candidate.strip_prefix(root) {
                if rest
                    .components()
                    .all(|part| matches!(part, Component::Normal(_)))
                {
                    return Some(rest.to_string_lossy().into_owned());
                }
            }
        }
    }
    None
}

/// `path` with links resolved in its deepest existing part; the rest
/// (a file a write makes) follows it.
fn resolve_existing(path: &Path) -> Option<PathBuf> {
    let mut existing = path;
    let mut rest = Vec::new();
    loop {
        if let Ok(canonical) = intent_core::canonicalize(existing) {
            let mut resolved = canonical;
            for part in rest.iter().rev() {
                resolved.push(part);
            }
            return Some(resolved);
        }
        rest.push(existing.file_name()?.to_owned());
        existing = existing.parent()?;
    }
}

/// A `host.execStream` `cwd` relative to the home checkout (`None` for
/// its root), mapped as [`checkout_relative`] maps a path; a relative one
/// that leaves the checkout is refused here, as a local stream refuses it
/// before it starts.
fn exec_cwd(worktree: &Path, cwd: &str) -> Result<Option<String>> {
    let cwd = cwd.trim();
    let rel = checkout_relative(worktree, cwd).ok_or_else(|| outside("cwd", cwd))?;
    if !Path::new(&rel)
        .components()
        .all(|part| matches!(part, Component::Normal(_) | Component::CurDir))
    {
        return Err(outside("cwd", cwd));
    }
    Ok((!rel.is_empty() && rel != ".").then_some(rel))
}

fn outside(param: &str, path: &str) -> Error {
    Error::InvalidParams(format!(
        "{param} {path:?} is outside the workspace's checkout"
    ))
}

/// The call's params with every absolute path under the orchestrator's
/// `worktree` made relative to the home checkout.
///
/// # Errors
///
/// `InvalidParams` for an absolute path outside `worktree`.
pub(crate) fn home_params(
    worktree: &Path,
    mut params: Map<String, Value>,
) -> Result<Map<String, Value>> {
    for param in PATH_PARAMS.iter().chain(std::iter::once(&"repoPath")) {
        if let Some(Value::String(path)) = params.get(*param) {
            let rel =
                checkout_relative(worktree, path.trim()).ok_or_else(|| outside(param, path))?;
            params.insert((*param).to_owned(), Value::String(rel));
        }
    }
    for param in PATH_LIST_PARAMS {
        match params.get(*param) {
            Some(Value::Array(paths)) => {
                let mapped = paths
                    .iter()
                    .map(|path| match path {
                        Value::String(path) => checkout_relative(worktree, path.trim())
                            .map(Value::String)
                            .ok_or_else(|| outside(param, path)),
                        other => Ok(other.clone()),
                    })
                    .collect::<Result<Vec<_>>>()?;
                params.insert((*param).to_owned(), Value::Array(mapped));
            }
            Some(Value::String(paths)) => {
                let mapped = paths
                    .split(',')
                    .map(|path| {
                        let path = path.trim();
                        if path.is_empty() {
                            return Ok(String::new());
                        }
                        checkout_relative(worktree, path).ok_or_else(|| outside(param, path))
                    })
                    .collect::<Result<Vec<_>>>()?;
                params.insert((*param).to_owned(), Value::String(mapped.join(",")));
            }
            _ => {}
        }
    }
    Ok(params)
}

/// A home's refusal of a call's git root: a machine that does not read
/// `gitRootPath` runs the method with the backend's `gitRootId`, which its
/// own record does not know.
fn older_machine_root(error: HomeCallError, root_named: bool) -> HomeCallError {
    if !root_named || error.code != -32602 || !error.message.contains("Unknown git root") {
        return error;
    }
    HomeCallError {
        code: error.code,
        message: format!(
            "{HOME_ROOT_UNSUPPORTED}: the workspace home's machine needs an intentd update for git roots"
        ),
        data: Some(json!({ "code": HOME_ROOT_UNSUPPORTED })),
    }
}

/// Whether a path-based call's `repoPath` names the workspace's checkout
/// (or a folder in it); a call for another repository runs here.
fn names_checkout(worktree: &Path, params: &Map<String, Value>) -> bool {
    match params.get("repoPath") {
        Some(Value::String(path)) => checkout_relative(worktree, path.trim())
            .is_some_and(|_| Path::new(path.trim()).is_absolute()),
        _ => true,
    }
}

fn has_git_root_id(params: &Map<String, Value>) -> bool {
    params
        .get("gitRootId")
        .and_then(Value::as_str)
        .is_some_and(|id| !id.trim().is_empty())
}

#[derive(Default)]
struct AttachedAttachmentState {
    /// The `node_id` that last reconciled or verified this home's attachments.
    node_id: Option<String>,
    /// True once the attached runner has sent an attachment reconciliation
    /// snapshot or verified attachment event for this `(workspace, home)`.
    reconciled: bool,
    /// Normalized `.intent/attachments/<name>` paths verified to match the
    /// attached home. Default-empty (fail closed until reconciled/verified).
    fresh_paths: HashSet<String>,
}

/// Per-`(workspace, home)` freshness state for attached-home attachment
/// short-circuiting. Default-closed so restarts, link drops, and runners that
/// do not emit attachment inventory reconciliation never serve stale mirrors.
#[derive(Clone, Default)]
pub(crate) struct AttachedAttachmentInvalidations {
    inner: Arc<Mutex<HashMap<(WorkspaceId, HomeId), AttachedAttachmentState>>>,
    mirror_locks: Arc<Mutex<HashMap<WorkspaceId, std::sync::Weak<tokio::sync::Mutex<()>>>>>,
}

impl AttachedAttachmentInvalidations {
    /// Serialize local-disk attachment mirror writes and evictions per
    /// workspace so concurrent `keep_home_copy`, `publish_home_events`, and
    /// post-mutation eviction never race or TOCTOU-delete a freshly written
    /// mirror file. Never held across network RPCs or object-backed uploads.
    pub(crate) async fn lock_local_mirror(
        &self,
        workspace_id: &WorkspaceId,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut map = self
                .mirror_locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.retain(|_, weak| weak.strong_count() > 0);
            if let Some(existing) = map.get(workspace_id).and_then(std::sync::Weak::upgrade) {
                existing
            } else {
                let fresh = Arc::new(tokio::sync::Mutex::new(()));
                map.insert(workspace_id.clone(), Arc::downgrade(&fresh));
                fresh
            }
        };
        lock.lock_owned().await
    }

    fn is_fresh(
        &self,
        workspace_id: &WorkspaceId,
        home_id: &HomeId,
        node_id: &str,
        norm_rel: &str,
    ) -> bool {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .get(&(workspace_id.clone(), home_id.clone()))
            .is_some_and(|state| {
                state.reconciled
                    && state.node_id.as_deref() == Some(node_id)
                    && state.fresh_paths.contains(norm_rel)
            })
    }

    fn set_reconciled(
        &self,
        workspace_id: &WorkspaceId,
        home_id: &HomeId,
        node_id: &str,
        fresh_paths: HashSet<String>,
    ) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(
            (workspace_id.clone(), home_id.clone()),
            AttachedAttachmentState {
                node_id: Some(node_id.to_owned()),
                reconciled: true,
                fresh_paths,
            },
        );
    }

    fn mark_verified_from_home(
        &self,
        workspace_id: &WorkspaceId,
        home_id: &HomeId,
        node_id: &str,
        norm_rel: &str,
    ) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard
            .entry((workspace_id.clone(), home_id.clone()))
            .or_default();
        if entry.node_id.as_deref() != Some(node_id) {
            entry.node_id = Some(node_id.to_owned());
            entry.fresh_paths.clear();
        }
        entry.reconciled = true;
        entry.fresh_paths.insert(norm_rel.to_owned());
    }

    fn mark_fresh_if_reconciled(
        &self,
        workspace_id: &WorkspaceId,
        home_id: &HomeId,
        node_id: &str,
        norm_rel: &str,
    ) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.get_mut(&(workspace_id.clone(), home_id.clone())) {
            if entry.reconciled && entry.node_id.as_deref() == Some(node_id) {
                entry.fresh_paths.insert(norm_rel.to_owned());
            }
        }
    }

    pub(crate) fn clear_fresh(&self, workspace_id: &WorkspaceId, home_id: &HomeId) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.get_mut(&(workspace_id.clone(), home_id.clone())) {
            entry.fresh_paths.clear();
        }
    }

    pub(crate) fn reset_home(&self, workspace_id: &WorkspaceId, home_id: &HomeId) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(&(workspace_id.clone(), home_id.clone()));
    }

    pub(crate) fn reset_node(&self, node_id: &str) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.retain(|_, state| state.node_id.as_deref() != Some(node_id));
    }

    fn invalidate_path(&self, workspace_id: &WorkspaceId, home_id: &HomeId, norm_rel: &str) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.get_mut(&(workspace_id.clone(), home_id.clone())) {
            entry.fresh_paths.remove(norm_rel);
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum LocalAttachmentTarget {
    /// A direct child file inside `.intent/attachments/` (normalized with `/`).
    File(String),
    /// `.intent` or `.intent/attachments` itself.
    Directory,
}

/// Normalize `raw` relative to `worktree`, stripping `Component::CurDir` (`.`)
/// and rejecting `ParentDir`, `RootDir`, or `Prefix`, then classify whether it
/// targets a direct attachment file or the `.intent` / `.intent/attachments`
/// directory.
fn classify_local_attachment_target(worktree: &Path, raw: &str) -> Option<LocalAttachmentTarget> {
    let rel = checkout_relative(worktree, raw.trim())?;
    let mut parts = Vec::new();
    for part in Path::new(&rel).components() {
        match part {
            Component::CurDir => {}
            Component::Normal(seg) => parts.push(seg.to_str()?),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    match parts.as_slice() {
        [".intent"] | [".intent", "attachments"] => Some(LocalAttachmentTarget::Directory),
        [".intent", "attachments", name] if !name.is_empty() => Some(LocalAttachmentTarget::File(
            format!("{}/{name}", crate::file_ops::ATTACHMENTS_DIR),
        )),
        _ => None,
    }
}

/// Verify that both `.intent` and `.intent/attachments` inside `worktree` are
/// real directories (never symlinks) and confined within `worktree`.
async fn verify_unlinked_attachments_dir(worktree: &Path) -> Option<PathBuf> {
    let dot_intent = worktree.join(".intent");
    if !tokio::fs::symlink_metadata(&dot_intent)
        .await
        .is_ok_and(|meta| meta.is_dir())
    {
        return None;
    }
    let att_dir = dot_intent.join("attachments");
    if !tokio::fs::symlink_metadata(&att_dir)
        .await
        .is_ok_and(|meta| meta.is_dir())
    {
        return None;
    }
    let root = worktree.to_string_lossy();
    crate::file_ops::resolve_within(&root, crate::file_ops::ATTACHMENTS_DIR).ok()
}

/// Resolve a normalized `.intent/attachments/<name>` path to a symlink-free
/// regular file inside `worktree`.
async fn resolve_verified_local_attachment_file(
    worktree: &Path,
    norm_rel: &str,
) -> Option<PathBuf> {
    verify_unlinked_attachments_dir(worktree).await?;
    let root = worktree.to_string_lossy();
    let target = crate::file_ops::resolve_within(&root, norm_rel).ok()?;
    tokio::fs::symlink_metadata(&target)
        .await
        .is_ok_and(|meta| meta.is_file())
        .then_some(target)
}

/// Return the normalized `.intent/attachments/<name>` path when `raw` resolves
/// to a real, symlink-free regular file mirrored on the orchestrator.
async fn verified_local_attachment_path(worktree: &Path, raw: &str) -> Option<String> {
    let LocalAttachmentTarget::File(norm_rel) = classify_local_attachment_target(worktree, raw)?
    else {
        return None;
    };
    resolve_verified_local_attachment_file(worktree, &norm_rel)
        .await
        .map(|_| norm_rel)
}

async fn local_attachment_sha256(worktree: &Path, norm_rel: &str) -> Option<String> {
    let target = resolve_verified_local_attachment_file(worktree, norm_rel).await?;
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&target).ok()?;
        let mut hasher = sha2::Sha256::new();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = file.read(&mut buf).ok()?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Some(
            hasher
                .finalize()
                .iter()
                .fold(String::with_capacity(64), |mut hex, byte| {
                    use std::fmt::Write as _;
                    let _ = write!(hex, "{byte:02x}");
                    hex
                }),
        )
    })
    .await
    .ok()
    .flatten()
}

async fn evict_local_attachment_file(worktree: &Path, norm_rel: &str) {
    if verify_unlinked_attachments_dir(worktree).await.is_none() {
        return;
    }
    let root = worktree.to_string_lossy();
    if let Ok(target) = crate::file_ops::resolve_within(&root, norm_rel) {
        let _ = tokio::fs::remove_file(&target).await;
    }
}

async fn evict_local_attachments_dir(worktree: &Path) {
    if let Some(att_dir) = verify_unlinked_attachments_dir(worktree).await {
        let _ = tokio::fs::remove_dir_all(&att_dir).await;
    }
}

/// Reconcile the orchestrator's local `.intent/attachments` mirror against a
/// runner's authoritative `attachmentSnapshot` inventory (`name -> sha256`),
/// evicting any local copy that was deleted or modified while disconnected and
/// returning the normalized relative paths whose bytes match the runner.
async fn reconcile_local_attachments_dir(
    worktree: &Path,
    remote_files: &Map<String, Value>,
) -> HashSet<String> {
    let mut verified = HashSet::new();
    let Some(att_dir) = verify_unlinked_attachments_dir(worktree).await else {
        return verified;
    };
    let Ok(mut entries) = tokio::fs::read_dir(&att_dir).await else {
        return verified;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if name == ".gitignore" {
            continue;
        }
        let norm_rel = format!("{}/{name}", crate::file_ops::ATTACHMENTS_DIR);
        let matches_remote = remote_files
            .get(&name)
            .and_then(Value::as_str)
            .is_some_and(|expected| !expected.is_empty());
        if matches_remote {
            let expected = remote_files.get(&name).and_then(Value::as_str);
            if local_attachment_sha256(worktree, &norm_rel)
                .await
                .as_deref()
                == expected
            {
                verified.insert(norm_rel);
                continue;
            }
        }
        evict_local_attachment_file(worktree, &norm_rel).await;
    }
    verified
}

#[derive(Default)]
struct LocalAttachmentEvictionPlan {
    evict_dir: bool,
    files: Vec<String>,
}

/// Collect any orchestrator-mirrored attachment copies (or the entire confined
/// `.intent/attachments` directory) targeted by a home mutation so they can be
/// removed once the home mutation succeeds.
fn local_attachment_eviction_plan(
    worktree: &Path,
    method: &str,
    params: &Map<String, Value>,
) -> LocalAttachmentEvictionPlan {
    let keys: &[&str] = match method {
        "file.delete" | "file.write" => &["path"],
        "file.rename" => &["oldPath", "newPath"],
        _ => return LocalAttachmentEvictionPlan::default(),
    };
    let mut plan = LocalAttachmentEvictionPlan::default();
    for key in keys {
        let Some(raw) = params
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|p| !p.is_empty())
        else {
            continue;
        };
        match classify_local_attachment_target(worktree, raw) {
            Some(LocalAttachmentTarget::Directory) => plan.evict_dir = true,
            Some(LocalAttachmentTarget::File(norm_rel)) => plan.files.push(norm_rel),
            None => {}
        }
    }
    plan
}

impl Services {
    /// On a machine, run the home call `call` until it ends, or until
    /// `stop` turns `true` (the backend sent `homeCallCancel`): a search the
    /// call runs then stops at its next file and answers with what it found.
    pub async fn run_home_call<F: std::future::Future>(
        mut stop: tokio::sync::watch::Receiver<bool>,
        call: F,
    ) -> F::Output {
        let cancel = intent_search::CancelToken::new();
        if *stop.borrow() {
            cancel.cancel();
        }
        let running = HOME_CALL.scope(cancel.clone(), call);
        tokio::pin!(running);
        // `false` when the call's end can no longer be observed.
        let stopped = async move { stop.wait_for(|stop| *stop).await.is_ok() };
        tokio::select! {
            biased;
            output = &mut running => output,
            true = stopped => {
                cancel.cancel();
                running.await
            }
        }
    }

    /// Drop verified attached-home attachment mirror state for one
    /// `(workspace_id, home_id)` (e.g. when a home opens or reopens), failing
    /// closed until the runner reconciles its current inventory.
    pub fn invalidate_attached_attachments(&self, workspace_id: &WorkspaceId, home_id: &HomeId) {
        self.attached_attachment_invalidations
            .reset_home(workspace_id, home_id);
    }

    /// Drop verified attached-home attachment mirror state for every home on
    /// `node_id` (e.g. when the machine link drops), failing closed until the
    /// runner reconnects and reconciles.
    pub fn invalidate_attached_attachments_for_node(&self, node_id: &str) {
        self.attached_attachment_invalidations.reset_node(node_id);
    }

    /// Publish a machine's `homeEvents` for the workspace they name, as the
    /// client events of their types (node-link.md "File and git events of a
    /// home"). Dropped whole when (`workspaceId`, `homeId`) is not the
    /// workspace's current home on `node_id`; an event of a type a home
    /// does not relay, or without object data, is dropped alone.
    pub async fn publish_home_events(&self, node_id: &str, frame: HomeEvents) {
        let workspace_id = frame.workspace_id.clone();
        let Ok(Some(current)) = self.machine_home(&workspace_id).await else {
            tracing::debug!(workspace = %workspace_id, "home events for a workspace without a home on a machine; dropped");
            return;
        };
        if current.node_id.as_deref() != Some(node_id) || current.home_id != frame.home_id {
            tracing::debug!(workspace = %workspace_id, home = %frame.home_id, "home events of a home that is not the workspace's current one; dropped");
            return;
        }
        let mut row = None;
        for event in frame.events.into_iter().take(MAX_HOME_EVENTS) {
            if !HOME_EVENT_TYPES.contains(&event.event_type.as_str()) {
                continue;
            }
            let Value::Object(mut data) = event.data else {
                continue;
            };
            if event.event_type.starts_with("file:") {
                if data.get("burst").and_then(Value::as_bool) == Some(true) {
                    self.attached_attachment_invalidations
                        .clear_fresh(&workspace_id, &frame.home_id);
                } else if data.get("attachmentSnapshot").and_then(Value::as_bool) == Some(true) {
                    if data.get("truncated").and_then(Value::as_bool) == Some(true) {
                        self.attached_attachment_invalidations
                            .reset_home(&workspace_id, &frame.home_id);
                    } else if let Some(Value::Object(remote_files)) = data.get("files") {
                        if row.is_none() {
                            row = self.store.get_workspace(&workspace_id).await.ok();
                        }
                        if let Some(worktree) = row.as_ref().and_then(crate::git_ops::worktree_path)
                        {
                            let _mirror_guard = self
                                .attached_attachment_invalidations
                                .lock_local_mirror(&workspace_id)
                                .await;
                            let verified =
                                reconcile_local_attachments_dir(&worktree, remote_files).await;
                            self.attached_attachment_invalidations.set_reconciled(
                                &workspace_id,
                                &frame.home_id,
                                node_id,
                                verified,
                            );
                        }
                    }
                    // Keep internal `.intent/attachments` reconciliation snapshots
                    // off the client-visible `file:*` stream.
                    continue;
                } else if let Some(raw) = data
                    .get("path")
                    .or_else(|| data.get("relativePath"))
                    .and_then(Value::as_str)
                {
                    if row.is_none() {
                        row = self.store.get_workspace(&workspace_id).await.ok();
                    }
                    if let Some(worktree) = row.as_ref().and_then(crate::git_ops::worktree_path) {
                        match classify_local_attachment_target(&worktree, raw) {
                            Some(LocalAttachmentTarget::Directory) => {
                                let _mirror_guard = self
                                    .attached_attachment_invalidations
                                    .lock_local_mirror(&workspace_id)
                                    .await;
                                evict_local_attachments_dir(&worktree).await;
                                self.attached_attachment_invalidations
                                    .clear_fresh(&workspace_id, &frame.home_id);
                                continue;
                            }
                            Some(LocalAttachmentTarget::File(norm_rel)) => {
                                let _mirror_guard = self
                                    .attached_attachment_invalidations
                                    .lock_local_mirror(&workspace_id)
                                    .await;
                                if event.event_type == "file:deleted" {
                                    evict_local_attachment_file(&worktree, &norm_rel).await;
                                    self.attached_attachment_invalidations.invalidate_path(
                                        &workspace_id,
                                        &frame.home_id,
                                        &norm_rel,
                                    );
                                } else {
                                    let local_sha =
                                        local_attachment_sha256(&worktree, &norm_rel).await;
                                    let expected = data
                                        .get("sha256")
                                        .and_then(Value::as_str)
                                        .filter(|s| !s.is_empty());
                                    match (local_sha.as_deref(), expected) {
                                        (Some(local), Some(expected)) if local == expected => {
                                            self.attached_attachment_invalidations
                                                .mark_verified_from_home(
                                                    &workspace_id,
                                                    &frame.home_id,
                                                    node_id,
                                                    &norm_rel,
                                                );
                                        }
                                        (Some(_), _) => {
                                            evict_local_attachment_file(&worktree, &norm_rel).await;
                                            self.attached_attachment_invalidations.invalidate_path(
                                                &workspace_id,
                                                &frame.home_id,
                                                &norm_rel,
                                            );
                                        }
                                        (None, _) => {
                                            // No local mirror copy exists yet (e.g. `file:created`
                                            // arrived before `keep_home_copy`): never issue a blind
                                            // delete that could race a concurrent write.
                                            self.attached_attachment_invalidations.invalidate_path(
                                                &workspace_id,
                                                &frame.home_id,
                                                &norm_rel,
                                            );
                                        }
                                    }
                                }
                                // Keep internal `.intent/attachments` invalidation
                                // signals off the client-visible `file:*` stream.
                                continue;
                            }
                            None => {}
                        }
                    }
                }
            } else {
                data.insert("workspaceId".into(), json!(workspace_id.as_str()));
            }
            if event.event_type == intent_core::events::CHANGES_GIT_STATUS {
                // The home holds no PR record: the workspace's is this
                // backend's.
                if row.is_none() {
                    row = self.store.get_workspace(&workspace_id).await.ok();
                }
                if let (Some(workspace), Some(Value::Object(status))) =
                    (row.as_ref(), data.get_mut("status"))
                {
                    status.insert(
                        "existingPR".into(),
                        crate::accept_changes::existing_pr_value(workspace).unwrap_or(Value::Null),
                    );
                }
            }
            crate::publish_event(
                self.event_bus.as_ref(),
                intent_store::NewEvent {
                    workspace_id: workspace_id.clone(),
                    timestamp: intent_core::now_iso(),
                    event_type: event.event_type,
                    actor: crate::system_actor(),
                    session_id: None,
                    correlation_id: None,
                    parent_event_id: None,
                    metadata: None,
                    data: Value::Object(data),
                },
            )
            .await;
        }
    }

    /// The workspace's home when it is on a machine, or is a cloud home
    /// (started for the call when it runs nowhere), and homes are on.
    pub(crate) async fn machine_home(
        &self,
        workspace_id: &WorkspaceId,
    ) -> Result<Option<WorkspaceHome>> {
        if !self.workspace_homes() || workspace_id.is_home_record() {
            return Ok(None);
        }
        Ok(self
            .store
            .get_workspace_home(workspace_id)
            .await?
            .filter(|home| home.node_id.is_some() || home.cloud_machine_id.is_some()))
    }

    /// See [`intent_core::WorkspaceApi::home_route`].
    pub(crate) async fn home_route(
        &self,
        method: &str,
        params: &Map<String, Value>,
    ) -> Option<std::result::Result<Value, HomeCallFailure>> {
        if method != "git.push" && method != EXEC_STREAM && !routed(method) {
            return None;
        }
        let workspace_id = WorkspaceId::from(params.get("workspaceId")?.as_str()?);
        let home = match self.machine_home(&workspace_id).await {
            Ok(home) => home?,
            Err(error) => return Some(Err(error.into())),
        };
        match self
            .route_to_home(&workspace_id, &home, method, params)
            .await
        {
            Ok(Some(result)) => Some(result),
            Ok(None) => None,
            Err(error) => Some(Err(error.into())),
        }
    }

    async fn route_to_home(
        &self,
        workspace_id: &WorkspaceId,
        home: &WorkspaceHome,
        method: &str,
        params: &Map<String, Value>,
    ) -> Result<Option<std::result::Result<Value, HomeCallFailure>>> {
        self.require_member(workspace_id).await?;
        // Cloud tenants with object-backed attachment storage (A7 §3.1):
        // - `file.getAttachmentInfo` always answers from S3 (`exists` reports
        //   the stored object, not the home's copy).
        // - `file.read`/`readChunk`/`exists`/`stat` of `.intent/attachments/<name>`
        //   go to the home while it is attached (`home.node_id.is_some()`), and
        //   to S3 when the home is detached (`home.node_id.is_none()`).
        if self.attachment_blobs().is_object_backed() {
            if method == "file.getAttachmentInfo" {
                return Ok(None);
            }
            if home.node_id.is_none()
                && matches!(
                    method,
                    "file.read" | "file.readChunk" | "file.exists" | "file.stat"
                )
                && !has_git_root_id(params)
                && params
                    .get("path")
                    .and_then(Value::as_str)
                    .is_some_and(crate::file_ops::is_safe_attachment_rel_path)
            {
                return Ok(None);
            }
        }
        // Held for the whole call, as a local write holds it.
        let _mutation = if HOME_WRITES.contains(&method) {
            Some(self.workspace_mutations.enter(workspace_id)?)
        } else {
            None
        };
        let port = self.feature_remote_launch_port();
        if method == "git.push" {
            // The hub pushes what the home has committed: have the home
            // push first, then push from here. Cloud `git_push` synchronizes
            // the home itself so direct callers get the same guarantee without
            // pushing twice.
            if self.repository_host().holds_local_mirror() {
                port.push_home(self, home, workspace_id).await?;
            }
            return Ok(None);
        }
        let workspace = self.store.get_workspace(workspace_id).await?;
        let has_local_mirror = self.repository_host().holds_local_mirror();
        let worktree = match crate::git_ops::worktree_path(&workspace) {
            Some(wt) => Some(wt),
            None if !has_local_mirror
                && workspace
                    .repo_id
                    .as_deref()
                    .is_some_and(|id| !id.is_empty()) =>
            {
                None
            }
            None => {
                return Err(Error::InvalidParams(
                    "the workspace has no checkout".to_owned(),
                ));
            }
        };
        let path_base = worktree.as_deref().unwrap_or_else(|| Path::new(""));
        let strip_cloud_repo_path = if REPO_PATH_METHODS.contains(&method) {
            if let Some(wt) = worktree.as_deref() {
                if !names_checkout(wt, params) {
                    return Ok(None);
                }
                false
            } else {
                // Cloud workspace with no local mirror: accept absent/relative
                // `repoPath` or the workspace's own virtual `intent-repo://<id>`,
                // and strip it so the home defaults to its own checkout.
                match params
                    .get("repoPath")
                    .and_then(Value::as_str)
                    .map(str::trim)
                {
                    None | Some("" | ".") => true,
                    Some(rp)
                        if workspace.repo_id.as_deref().is_some_and(|id| {
                            intent_git::node_git::parse_cloud_repo_id(Path::new(rp)) == Some(id)
                        }) =>
                    {
                        true
                    }
                    Some(_) => return Ok(None),
                }
            }
        } else {
            false
        };
        // Attachments placed through the orchestrator (creation-time or via
        // `place_on_home`) are mirrored locally on the orchestrator. Serve
        // read-only attachment lookups directly from the orchestrator without
        // round-tripping to the runner or booting a stopped cloud home, unless
        // invalidated by runner-side activity on the attached home.
        if let Some(wt) = worktree.as_deref() {
            if self
                .orchestrator_holds_attachment_for_call(workspace_id, home, wt, method, params)
                .await
            {
                return Ok(None);
            }
        }
        if method == EXEC_STREAM {
            return self
                .home_exec_stream(workspace_id, &home.home_id, path_base, params)
                .await
                .map(|request_id| Some(Ok(json!({ "requestId": request_id }))));
        }
        if method == "host.exec" {
            // Refused here as a local exec refuses it (`secretEnv`, a
            // missing command), before the home is asked.
            crate::host_exec::parse_args(params).map_err(crate::host_exec::domain_err)?;
            // Any shell command on the runner may modify or delete
            // `.intent/attachments/*`; clear verified attached-home entries
            // immediately so reads never race the home watcher.
            self.attached_attachment_invalidations
                .clear_fresh(workspace_id, &home.home_id);
        }
        // `file.delete` / `file.write` / `file.rename` always act on the
        // primary checkout on the home (ignoring `gitRootId`), so compute
        // eviction targets from the caller's original params unconditionally.
        let evict_plan = worktree
            .as_deref()
            .map(|wt| local_attachment_eviction_plan(wt, method, params))
            .unwrap_or_default();
        let root_path = match worktree.as_deref() {
            Some(wt) => self.home_root_path(&workspace, wt, params).await?,
            None => None,
        };
        let root_named = root_path.is_some();
        if method == "git.agentCommit" {
            self.check_home_commit(workspace_id, params).await?;
        }
        let timeout = call_timeout(method, params);
        // With a root, the method reads its paths in the root: an absolute
        // one maps against it, as a local call's does.
        let mut params = params.clone();
        params.remove(GIT_ROOT_PATH_PARAM);
        if strip_cloud_repo_path {
            params.remove("repoPath");
        }
        let base = root_path
            .as_ref()
            .map_or(path_base, |(root, _)| root.as_path());
        let mut params = home_params(base, params)?;
        if let Some((_, rel)) = root_path {
            params.insert(GIT_ROOT_PATH_PARAM.into(), Value::String(rel));
        }
        if method == "git.agentCommit" {
            if let Some(checkout) = worktree.clone() {
                // The home commits as a remote agent's launch would: with the
                // identity this backend's git config gives the workspace.
                let identity = tokio::task::spawn_blocking(move || {
                    intent_git::identity::commit_identity(&checkout)
                })
                .await
                .ok()
                .flatten();
                if let Some((name, email)) = identity {
                    params.insert(
                        "gitIdentity".into(),
                        json!({ "name": name, "email": email }),
                    );
                }
            }
        }
        // A search runs on the home under the id the client cancels it by
        // (one minted here when it gave none, as a local search mints one).
        let search_id = HOME_SEARCHES.contains(&method).then(|| {
            if let Some(Value::String(id)) = params.get("requestId") {
                return id.clone();
            }
            let id = intent_search::mint_request_id();
            params.insert("requestId".into(), Value::String(id.clone()));
            id
        });
        let call = port.home_call(self, home, workspace_id, method, params, timeout);
        let result = match search_id {
            Some(request_id) => {
                let token = self
                    .search_cancels
                    .register_as(&request_id, crate::capability::search_owner()?);
                // Cancelled: the call is dropped, which sends the machine
                // `homeCallCancel`, and its late answer is never shown.
                let answered = tokio::select! {
                    biased;
                    answered = call => Some(answered),
                    () = token.cancelled() => None,
                };
                self.search_cancels.unregister(&request_id);
                match answered {
                    Some(answered) => answered?,
                    None => return Ok(Some(Ok(cancelled_search(method, &request_id)))),
                }
            }
            None => call.await?,
        };
        if result.is_ok() {
            if let Some(wt) = worktree.as_deref() {
                if evict_plan.evict_dir || !evict_plan.files.is_empty() {
                    let _mirror_guard = self
                        .attached_attachment_invalidations
                        .lock_local_mirror(workspace_id)
                        .await;
                    if evict_plan.evict_dir {
                        evict_local_attachments_dir(wt).await;
                        self.attached_attachment_invalidations
                            .clear_fresh(workspace_id, &home.home_id);
                    } else {
                        for norm_rel in evict_plan.files {
                            evict_local_attachment_file(wt, &norm_rel).await;
                            self.attached_attachment_invalidations.invalidate_path(
                                workspace_id,
                                &home.home_id,
                                &norm_rel,
                            );
                        }
                    }
                }
            }
        }
        let result = match result {
            Ok(found) if method == "search.codebase" => {
                Ok(self.restream_search(workspace_id, found)?)
            }
            other => other,
        };
        Ok(Some(result.map_err(|error| {
            HomeCallFailure::Home(older_machine_root(error, root_named))
        })))
    }

    /// True when `method` reads an attachment that the orchestrator already
    /// holds locally for `workspace_id` (creation-time attachments or mirrored
    /// copies from `keep_home_placement`). Both registry metadata and the
    /// underlying symlink-free regular file on local disk must be present;
    /// reads scoped to a secondary `gitRootId` are never short-circuited, and
    /// attached homes (`node_id.is_some()`) require verified reconciliation
    /// with the runner before preferring the local mirror.
    pub(crate) async fn orchestrator_holds_attachment_for_call(
        &self,
        workspace_id: &WorkspaceId,
        home: &WorkspaceHome,
        worktree: &Path,
        method: &str,
        params: &Map<String, Value>,
    ) -> bool {
        if !self.repository_host().holds_local_mirror() {
            return false;
        }
        if method == "file.getAttachmentInfo" {
            let Some(id) = params
                .get("attachmentId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
            else {
                return false;
            };
            let Ok(rec) = self.store.get_attachment(id).await else {
                return false;
            };
            if rec.workspace_id != *workspace_id {
                return false;
            }
            let Some(norm_rel) = verified_local_attachment_path(worktree, &rec.stored_path).await
            else {
                return false;
            };
            return home.node_id.as_deref().is_none_or(|node_id| {
                self.attached_attachment_invalidations.is_fresh(
                    workspace_id,
                    &home.home_id,
                    node_id,
                    &norm_rel,
                )
            });
        }
        if matches!(
            method,
            "file.read" | "file.readChunk" | "file.exists" | "file.stat"
        ) {
            if has_git_root_id(params) {
                return false;
            }
            let Some(raw) = params
                .get("path")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|p| !p.is_empty())
            else {
                return false;
            };
            let Some(norm_rel) = verified_local_attachment_path(worktree, raw).await else {
                return false;
            };
            return home.node_id.as_deref().is_none_or(|node_id| {
                self.attached_attachment_invalidations.is_fresh(
                    workspace_id,
                    &home.home_id,
                    node_id,
                    &norm_rel,
                )
            });
        }
        false
    }

    /// The registered root a call's `gitRootId` names, resolved as a local
    /// call resolves it, and its path in the checkout; `None` without one.
    ///
    /// # Errors
    ///
    /// `InvalidParams` for an unknown or foreign id, or
    /// `home-root-outside-checkout` for a root the home does not have.
    pub(crate) async fn home_root_path(
        &self,
        workspace: &intent_core::Workspace,
        worktree: &Path,
        params: &Map<String, Value>,
    ) -> Result<Option<(PathBuf, String)>> {
        let Some(id) = params
            .get("gitRootId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
        else {
            return Ok(None);
        };
        let id = intent_core::WorkspaceGitRootId::from(id);
        let Some(root) = self.resolve_git_read_root(workspace, Some(&id)).await? else {
            return Ok(None);
        };
        let shown = root.to_string_lossy().into_owned();
        checkout_relative(worktree, &shown)
            .filter(|rel| !rel.is_empty())
            .map(|rel| Some((root, rel)))
            .ok_or_else(|| {
                Error::InvalidParams(format!(
                    "{HOME_ROOT_OUTSIDE_CHECKOUT}: the git root {shown} is outside the workspace's checkout, so its home does not have it"
                ))
            })
    }

    /// `host.execStream` on the home: the stream's `requestId`.
    async fn home_exec_stream(
        &self,
        workspace_id: &WorkspaceId,
        home_id: &HomeId,
        worktree: &Path,
        params: &Map<String, Value>,
    ) -> Result<String> {
        let args =
            crate::host_exec_stream::parse_args(params).map_err(crate::host_exec::domain_err)?;
        let cwd = args
            .common
            .cwd
            .as_deref()
            .map(|cwd| exec_cwd(worktree, cwd))
            .transpose()?
            .flatten();
        let bus = self
            .event_bus
            .clone()
            .ok_or_else(|| Error::Internal("host.execStream requires an event bus".into()))?;
        self.attached_attachment_invalidations
            .clear_fresh(workspace_id, home_id);
        crate::host_exec_stream::start_home_stream(self, bus, workspace_id, args, cwd).await
    }

    /// The home answers a code search inline; more matches than a client
    /// takes inline stream from here as `search:result` and `search:done`,
    /// as a local search's do.
    fn restream_search(&self, workspace_id: &WorkspaceId, mut found: Value) -> Result<Value> {
        let many = found
            .get("matches")
            .and_then(Value::as_array)
            .is_some_and(|matches| matches.len() > crate::search_ops::INLINE_THRESHOLD);
        let request_id = found
            .get("requestId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let (true, Some(request_id)) = (many, request_id) else {
            return Ok(found);
        };
        let Some(Value::Array(matches)) = found.get_mut("matches").map(Value::take) else {
            return Ok(found);
        };
        let token = self
            .search_cancels
            .register_as(&request_id, crate::capability::search_owner()?);
        Ok(self.deliver_search(&request_id, Some(workspace_id), matches, token))
    }

    /// The workspace's commit policy, applied before a commit goes to the
    /// home (the machine commits as asked): an agent-initiated commit needs
    /// auto-commit on and, from a client, an explicit `files` list.
    async fn check_home_commit(
        &self,
        workspace_id: &WorkspaceId,
        params: &Map<String, Value>,
    ) -> Result<()> {
        let user_requested = match params.get("userRequested") {
            Some(Value::Bool(flag)) => *flag,
            Some(Value::String(flag)) => flag == "true",
            _ => false,
        };
        if user_requested {
            return Ok(());
        }
        let auto_commit = self.effective_auto_commit(workspace_id).await;
        crate::git_ops::assert_agent_commit_allowed(auto_commit, false)?;
        let files = params
            .get("files")
            .and_then(Value::as_array)
            .is_some_and(|files| !files.is_empty());
        if !files {
            return Err(Error::Internal(
                "Agent-initiated commit without an agentId cannot be attributed: \
                 pass an explicit `files` list"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    /// Place an attachment on the workspace's home instead of here, in
    /// pieces of at most [`HOME_PIECE_BYTES`]: one `file.placeAttachment`
    /// when it fits one piece, else the home's upload session
    /// (`file.attachmentUpload.begin`, `.chunk` per piece, `.commit`).
    /// `None` when the workspace has no home on a machine. The home's
    /// result is the answer, as its registry now holds the attachment.
    pub(crate) async fn place_on_home(
        &self,
        workspace_id: &WorkspaceId,
        file_name: &str,
        source: &crate::file_ops::AttachmentSource<'_>,
        mime_type: Option<&str>,
        idempotency_key: Option<&str>,
    ) -> Option<Result<Value>> {
        let home = match self.machine_home(workspace_id).await {
            Ok(home) => home?,
            Err(error) => return Some(Err(error)),
        };
        let placed = self
            .place_pieces(
                &home,
                workspace_id,
                file_name,
                source,
                mime_type,
                idempotency_key,
            )
            .await;
        if let Ok(placed) = &placed {
            if let Err(error) = self
                .keep_home_placement(
                    workspace_id,
                    &home.home_id,
                    home.node_id.as_deref(),
                    placed,
                    source,
                    mime_type,
                    idempotency_key,
                )
                .await
            {
                return Some(Err(error));
            }
        }
        Some(placed)
    }

    /// Keep a copy of an attachment the home placed, with a registry row of
    /// the same id: chat images and `ws.file.getAttachment` resolve
    /// attachments here. For local storage a failure only loses the local
    /// copy; for cloud object storage (A7 §3.1) the S3 copy is required and
    /// failures propagate so the client can retry with the same idempotency key.
    #[expect(clippy::too_many_arguments)]
    async fn keep_home_placement(
        &self,
        workspace_id: &WorkspaceId,
        home_id: &HomeId,
        node_id: Option<&str>,
        placed: &Value,
        source: &crate::file_ops::AttachmentSource<'_>,
        mime_type: Option<&str>,
        idempotency_key: Option<&str>,
    ) -> Result<()> {
        let object_backed = self.attachment_blobs().is_object_backed();
        if !object_backed && !self.repository_host().holds_local_mirror() {
            return Ok(());
        }
        match self
            .keep_home_placement_inner(
                workspace_id,
                home_id,
                node_id,
                placed,
                source,
                mime_type,
                idempotency_key,
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(error) if object_backed => Err(error),
            Err(error) => {
                tracing::warn!(workspace = %workspace_id, %error, "could not keep a copy of an attachment placed on the home");
                Ok(())
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    async fn keep_home_placement_inner(
        &self,
        workspace_id: &WorkspaceId,
        home_id: &HomeId,
        node_id: Option<&str>,
        placed: &Value,
        source: &crate::file_ops::AttachmentSource<'_>,
        mime_type: Option<&str>,
        idempotency_key: Option<&str>,
    ) -> Result<()> {
        let text = |key: &str| placed.get(key).and_then(Value::as_str).map(str::to_owned);
        let (Some(id), Some(path)) = (text("attachmentId"), text("path")) else {
            return Ok(());
        };
        if self.store.get_attachment(&id).await.is_ok() {
            return Ok(());
        }
        let inside = Path::new(&path)
            .strip_prefix(crate::file_ops::ATTACHMENTS_DIR)
            .is_ok_and(|rest| {
                rest.components().count() == 1
                    && rest
                        .components()
                        .all(|part| matches!(part, Component::Normal(_)))
            });
        if !inside {
            return Err(Error::Internal(format!(
                "the home placed the attachment outside the attachments folder: {path}"
            )));
        }
        let root = crate::file_ops::resolve_root(
            &self.store,
            workspace_id,
            None,
            self.chief_cwd_root.as_deref(),
        )
        .await;
        let root_opt = (!root.is_empty()).then_some(root.as_str());
        let blobs = self.attachment_blobs();
        let object_backed = blobs.is_object_backed();
        let _mirror_guard = if object_backed {
            None
        } else {
            Some(
                self.attached_attachment_invalidations
                    .lock_local_mirror(workspace_id)
                    .await,
            )
        };
        let kept = blobs
            .keep_home_copy(workspace_id, &id, root_opt, &path, source)
            .await?;
        if !kept.kept {
            return Ok(());
        }
        let size = i64::try_from(kept.size).unwrap_or(i64::MAX);
        let file_name = text("fileName").unwrap_or_default();
        let record = intent_store::AttachmentRecord {
            id,
            workspace_id: workspace_id.clone(),
            file_name: file_name.clone(),
            mime_type: mime_type
                .filter(|mime| !mime.trim().is_empty())
                .map(str::to_owned),
            size,
            uploaded_at: text("uploadedAt").unwrap_or_else(intent_core::now_iso),
            stored_path: path.clone(),
            object_key: kept.object_key,
            sha256: kept.sha256,
        };
        let inserted = if let Some(key) = idempotency_key.filter(|k| !k.trim().is_empty()) {
            let cutoff = crate::attachment_upload::idempotency_retention_cutoff();
            let fingerprint = format!(
                "{}|{}|{}",
                file_name,
                kept.size,
                record.sha256.as_deref().unwrap_or_default()
            );
            self.store
                .insert_attachment_with_idempotency_key(&record, key, &fingerprint, &cutoff)
                .await
        } else {
            self.store.insert_attachment(&record).await
        };
        if let Err(err) = inserted {
            // Concurrent retry for the same home-placed attachmentId: if the
            // row is already committed by a winning request, treat as
            // idempotent success and never delete the committed S3 object.
            if self.store.get_attachment(&record.id).await.is_ok() {
                return Ok(());
            }
            if !object_backed || kept.created_object {
                blobs
                    .delete_placed(
                        workspace_id,
                        root_opt,
                        &record.stored_path,
                        record.object_key.as_deref(),
                        kept.size,
                    )
                    .await;
            }
            return Err(err);
        }
        if let (Some(node_id), Some(LocalAttachmentTarget::File(norm_rel))) = (
            node_id,
            classify_local_attachment_target(Path::new(&root), &path),
        ) {
            self.attached_attachment_invalidations
                .mark_fresh_if_reconciled(workspace_id, home_id, node_id, &norm_rel);
        }
        Ok(())
    }

    async fn place_pieces(
        &self,
        home: &WorkspaceHome,
        workspace_id: &WorkspaceId,
        file_name: &str,
        source: &crate::file_ops::AttachmentSource<'_>,
        mime_type: Option<&str>,
        idempotency_key: Option<&str>,
    ) -> Result<Value> {
        let payload = Payload::open(source).await?;
        let mut header = Map::new();
        header.insert("fileName".into(), json!(file_name));
        if let Some(mime) = mime_type {
            header.insert("mimeType".into(), json!(mime));
        }
        if let Some(key) = idempotency_key {
            header.insert("idempotencyKey".into(), json!(key));
        }
        if payload.size <= HOME_PIECE_BYTES as u64 {
            let bytes = payload.piece(0).await?;
            let mut params = header;
            params.insert(
                "data".into(),
                json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
            );
            return self
                .attachment_call(home, workspace_id, "file.placeAttachment", params)
                .await;
        }
        let mut begin = header;
        begin.insert("sizeBytes".into(), json!(payload.size));
        begin.insert("sha256".into(), json!(payload.sha256().await?));
        let opened = match self
            .attachment_call(home, workspace_id, "file.attachmentUpload.begin", begin)
            .await
        {
            Err(Error::InvalidParams(message))
                if idempotency_key.is_some() && message.contains("already committed") =>
            {
                // A retry of a placement that landed: replay it, as a
                // keyed placement here does.
                return self
                    .replay_home_placement(home, workspace_id, idempotency_key.unwrap_or_default())
                    .await;
            }
            opened => opened?,
        };
        let upload_id = opened
            .get("uploadId")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::Internal("the home opened no upload".to_owned()))?
            .to_owned();
        // Ends the home's session unless it is committed, also when this
        // call is dropped midway.
        let mut session = OpenUpload {
            services: self.clone(),
            home: home.clone(),
            workspace_id: workspace_id.clone(),
            upload_id: upload_id.clone(),
            settled: false,
        };
        self.send_pieces(home, workspace_id, &upload_id, &payload)
            .await?;
        let mut commit = Map::new();
        commit.insert("uploadId".into(), json!(upload_id));
        let committed = self
            .attachment_call(home, workspace_id, "file.attachmentUpload.commit", commit)
            .await;
        session.settled = committed.is_ok();
        committed
    }

    /// The original result of the home's placement bound to `key`, marked
    /// `replayed`.
    async fn replay_home_placement(
        &self,
        home: &WorkspaceHome,
        workspace_id: &WorkspaceId,
        key: &str,
    ) -> Result<Value> {
        let mut lookup = Map::new();
        lookup.insert("idempotencyKey".into(), json!(key));
        let info = self
            .attachment_call(home, workspace_id, "file.getAttachmentInfo", lookup)
            .await?;
        let mut result = json!({
            "ok": true,
            "path": info.get("path").cloned().unwrap_or(Value::Null),
            "fileName": info.get("fileName").cloned().unwrap_or(Value::Null),
            "size": info.get("size").cloned().unwrap_or(Value::Null),
            "attachmentId": info.get("attachmentId").cloned().unwrap_or(Value::Null),
            "uploadedAt": info.get("uploadedAt").cloned().unwrap_or(Value::Null),
            "replayed": true,
        });
        if let Some(mime) = info.get("mimeType").filter(|mime| !mime.is_null()) {
            result["mimeType"] = mime.clone();
        }
        Ok(result)
    }

    async fn send_pieces(
        &self,
        home: &WorkspaceHome,
        workspace_id: &WorkspaceId,
        upload_id: &str,
        payload: &Payload<'_>,
    ) -> Result<()> {
        let pieces = payload.size.div_ceil(HOME_PIECE_BYTES as u64);
        for seq in 0..pieces {
            let bytes = payload.piece(seq).await?;
            let mut chunk = Map::new();
            chunk.insert("uploadId".into(), json!(upload_id));
            chunk.insert("seq".into(), json!(seq));
            chunk.insert(
                "data".into(),
                json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
            );
            self.attachment_call(home, workspace_id, "file.attachmentUpload.chunk", chunk)
                .await?;
        }
        Ok(())
    }

    /// One attachment call on the home; its error as this daemon's.
    async fn attachment_call(
        &self,
        home: &WorkspaceHome,
        workspace_id: &WorkspaceId,
        method: &str,
        mut params: Map<String, Value>,
    ) -> Result<Value> {
        params.insert("workspaceId".into(), json!(workspace_id.as_str()));
        self.feature_remote_launch_port()
            .home_call(
                self,
                home,
                workspace_id,
                method,
                params,
                Duration::from_secs(120),
            )
            .await?
            .map_err(|error| home_error(&error))
    }

    /// Read a workspace attachment's bytes directly from its `machine_home` via
    /// `file.readChunk` in pieces of at most [`HOME_PIECE_BYTES`]. Used as a
    /// fallback when the orchestrator's local mirror copy is missing or evicted.
    pub(crate) async fn read_attachment_from_home(
        &self,
        home: &WorkspaceHome,
        workspace_id: &WorkspaceId,
        stored_path: &str,
        max_bytes: u64,
        range: Option<(u64, u64)>,
        include_sha256: bool,
    ) -> Result<HomeAttachmentRead> {
        let rel = crate::file_ops::normalize_attachment_rel_path(stored_path)
            .ok_or_else(|| Error::InvalidParams(format!("stored path is unsafe: {stored_path}")))?;
        let fetch_chunk = |offset: u64, length: u64| {
            let rel = rel.clone();
            async move {
                let mut params = Map::new();
                params.insert("path".into(), json!(rel));
                params.insert("offset".into(), json!(offset));
                params.insert("length".into(), json!(length));
                let reply = self
                    .attachment_call(home, workspace_id, "file.readChunk", params)
                    .await?;
                let total_size = reply
                    .get("size")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| Error::Internal("home file.readChunk missing size".into()))?;
                let encoded = reply
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Internal("home file.readChunk missing content".into()))?;
                let decoded = base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|e| {
                        Error::Internal(format!("home file.readChunk invalid base64: {e}"))
                    })?;
                Ok::<(Vec<u8>, u64), Error>((decoded, total_size))
            }
        };

        let piece_cap = HOME_PIECE_BYTES as u64;
        let premature_eof = |cur: u64, expected: u64, observed_size: Option<u64>| {
            let detail = match observed_size {
                Some(obs) if obs != expected => format!(
                    "home attachment changed during read ({rel}: expected {expected} bytes, now {obs} bytes at offset {cur})"
                ),
                _ => format!(
                    "home attachment ended early during read ({rel}: expected {expected} bytes, got EOF at offset {cur})"
                ),
            };
            Error::Internal(detail)
        };
        if let Some((offset, length)) = range {
            let want_total = length.min(max_bytes);
            let first_len = piece_cap.min(want_total.max(1));
            let (first_bytes, total_size) = fetch_chunk(offset, first_len).await?;
            crate::file_ops::check_attachment_size(total_size)?;
            if offset > total_size {
                return Err(Error::InvalidParams(format!(
                    "attachment-range-invalid: offset {offset} is past the end ({total_size} bytes)"
                )));
            }
            let target = want_total.min(total_size.saturating_sub(offset));
            if target > 0 && first_bytes.is_empty() {
                return Err(premature_eof(offset, total_size, Some(total_size)));
            }
            let mut bytes = Vec::with_capacity(usize::try_from(target).unwrap_or(0));
            if want_total > 0 && !first_bytes.is_empty() {
                let take = usize::try_from(target)
                    .unwrap_or(usize::MAX)
                    .min(first_bytes.len());
                bytes.extend_from_slice(&first_bytes[..take]);
            }
            while (bytes.len() as u64) < target {
                let remaining = target - bytes.len() as u64;
                let cur = offset.saturating_add(bytes.len() as u64);
                let (chunk, chunk_size) = fetch_chunk(cur, piece_cap.min(remaining)).await?;
                if chunk_size != total_size || chunk.is_empty() {
                    return Err(premature_eof(cur, total_size, Some(chunk_size)));
                }
                let take = usize::try_from(remaining)
                    .unwrap_or(usize::MAX)
                    .min(chunk.len());
                bytes.extend_from_slice(&chunk[..take]);
            }
            let sha256 = if include_sha256 {
                let mut hasher = sha2::Sha256::new();
                let mut hashed_offset = 0u64;
                if offset == 0 {
                    hasher.update(&bytes);
                    hashed_offset = bytes.len() as u64;
                }
                while hashed_offset < total_size {
                    let remaining = total_size - hashed_offset;
                    let (chunk, chunk_size) =
                        fetch_chunk(hashed_offset, piece_cap.min(remaining)).await?;
                    if chunk_size != total_size || chunk.is_empty() {
                        return Err(premature_eof(hashed_offset, total_size, Some(chunk_size)));
                    }
                    let take = usize::try_from(remaining)
                        .unwrap_or(usize::MAX)
                        .min(chunk.len());
                    hasher.update(&chunk[..take]);
                    hashed_offset = hashed_offset.saturating_add(take as u64);
                }
                Some(format_sha256_hex(hasher.finalize().as_slice()))
            } else {
                None
            };
            Ok(HomeAttachmentRead {
                bytes,
                total_size,
                sha256,
            })
        } else {
            let first_len = piece_cap.min(max_bytes.max(1));
            let (first_bytes, total_size) = fetch_chunk(0, first_len).await?;
            crate::file_ops::check_attachment_size(total_size)?;
            if total_size > max_bytes {
                return Err(Error::InvalidParams(format!(
                    "attachment-too-large-for-link: {total_size} bytes exceeds limit {max_bytes} bytes"
                )));
            }
            if total_size > 0 && first_bytes.is_empty() {
                return Err(premature_eof(0, total_size, Some(total_size)));
            }
            let mut bytes = Vec::with_capacity(usize::try_from(total_size).unwrap_or(0));
            bytes.extend_from_slice(&first_bytes);
            if bytes.len() as u64 > max_bytes {
                return Err(Error::InvalidParams(format!(
                    "attachment-too-large-for-link: {} bytes exceeds limit {max_bytes} bytes",
                    bytes.len()
                )));
            }
            while (bytes.len() as u64) < total_size {
                let offset = bytes.len() as u64;
                let remaining = total_size - offset;
                let (chunk, chunk_size) = fetch_chunk(offset, piece_cap.min(remaining)).await?;
                if chunk_size != total_size || chunk.is_empty() {
                    return Err(premature_eof(offset, total_size, Some(chunk_size)));
                }
                if (bytes.len() as u64).saturating_add(chunk.len() as u64) > max_bytes {
                    return Err(Error::InvalidParams(format!(
                        "attachment-too-large-for-link: attachment exceeds limit {max_bytes} bytes"
                    )));
                }
                bytes.extend_from_slice(&chunk);
            }
            if bytes.len() as u64 != total_size {
                return Err(premature_eof(
                    bytes.len() as u64,
                    total_size,
                    Some(bytes.len() as u64),
                ));
            }
            let sha256 = include_sha256.then(|| {
                let digest = sha2::Sha256::digest(&bytes);
                format_sha256_hex(digest.as_slice())
            });
            Ok(HomeAttachmentRead {
                bytes,
                total_size,
                sha256,
            })
        }
    }
}

pub(crate) struct HomeAttachmentRead {
    pub(crate) bytes: Vec<u8>,
    pub(crate) total_size: u64,
    pub(crate) sha256: Option<String>,
}

fn format_sha256_hex(digest: &[u8]) -> String {
    digest
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// The home's upload session of one placement: aborted when dropped
/// before its commit landed.
struct OpenUpload {
    services: Services,
    home: WorkspaceHome,
    workspace_id: WorkspaceId,
    upload_id: String,
    settled: bool,
}

impl Drop for OpenUpload {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let services = self.services.clone();
        let home = self.home.clone();
        let workspace_id = self.workspace_id.clone();
        let mut abort = Map::new();
        abort.insert("uploadId".into(), json!(self.upload_id));
        // caller-binding: allow — best-effort end of an abandoned upload on the home
        intent_core::spawn_detached(async move {
            let _ = services
                .attachment_call(&home, &workspace_id, "file.attachmentUpload.abort", abort)
                .await;
        });
    }
}

/// The home's error for an attachment call, as a domain error: its
/// message, `-32602` as invalid params, anything else internal (surfacing a
/// string `data` detail when the RPC envelope used the generic `"Internal
/// error"` message, as `router::domain_to_rpc` does for `Error::PathNotFound`).
pub(crate) fn home_error(error: &intent_core::node_link::HomeCallError) -> Error {
    if error.code == -32602 {
        Error::InvalidParams(error.message.clone())
    } else {
        let detail = error
            .data
            .as_ref()
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let message = match detail {
            Some(detail) if error.message.eq_ignore_ascii_case("internal error") => {
                detail.to_owned()
            }
            _ => error.message.clone(),
        };
        Error::Internal(message)
    }
}

/// The home's error as this daemon's, keeping its `data` (`data.code`,
/// such as `node-home-unknown`) when it carries one.
pub(crate) fn home_error_with_data(error: intent_core::node_link::HomeCallError) -> Error {
    match error.data {
        Some(data) if data.get("code").is_some_and(Value::is_string) => {
            Error::remote_machine(error.code != -32602, error.message, data)
        }
        _ => home_error(&error),
    }
}

/// An attachment's bytes, read a piece at a time.
struct Payload<'a> {
    source: &'a crate::file_ops::AttachmentSource<'a>,
    size: u64,
}

impl<'a> Payload<'a> {
    /// The payload of `source`, refusing a `sourcePath` that is not a
    /// readable regular file as a local placement does.
    async fn open(source: &'a crate::file_ops::AttachmentSource<'a>) -> Result<Self> {
        let size = match source {
            crate::file_ops::AttachmentSource::Bytes(bytes) => bytes.len() as u64,
            crate::file_ops::AttachmentSource::CopyFrom(path) => {
                crate::file_ops::check_attachment_source(path)?;
                tokio::fs::metadata(path)
                    .await
                    .map_err(|e| Error::Internal(format!("read the attachment: {e}")))?
                    .len()
            }
        };
        Ok(Self { source, size })
    }

    /// Piece `seq` (of [`HOME_PIECE_BYTES`] each).
    async fn piece(&self, seq: u64) -> Result<Vec<u8>> {
        let start = seq.saturating_mul(HOME_PIECE_BYTES as u64);
        match self.source {
            crate::file_ops::AttachmentSource::Bytes(bytes) => {
                let start = usize::try_from(start)
                    .unwrap_or(usize::MAX)
                    .min(bytes.len());
                let end = start.saturating_add(HOME_PIECE_BYTES).min(bytes.len());
                Ok(bytes[start..end].to_vec())
            }
            crate::file_ops::AttachmentSource::CopyFrom(path) => {
                use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
                let mut file = tokio::fs::File::open(path)
                    .await
                    .map_err(|e| Error::Internal(format!("read the attachment: {e}")))?;
                file.seek(std::io::SeekFrom::Start(start))
                    .await
                    .map_err(|e| Error::Internal(format!("read the attachment: {e}")))?;
                let mut piece = Vec::with_capacity(HOME_PIECE_BYTES);
                file.take(HOME_PIECE_BYTES as u64)
                    .read_to_end(&mut piece)
                    .await
                    .map_err(|e| Error::Internal(format!("read the attachment: {e}")))?;
                Ok(piece)
            }
        }
    }

    /// The lowercase-hex SHA-256 of the whole payload.
    async fn sha256(&self) -> Result<String> {
        let mut hasher = sha2::Sha256::new();
        let pieces = self.size.div_ceil(HOME_PIECE_BYTES as u64);
        for seq in 0..pieces {
            hasher.update(self.piece(seq).await?);
        }
        Ok(hasher
            .finalize()
            .iter()
            .fold(String::with_capacity(64), |mut hex, byte| {
                use std::fmt::Write as _;
                let _ = write!(hex, "{byte:02x}");
                hex
            }))
    }
}

#[cfg(test)]
#[path = "home_routing/tests.rs"]
mod tests;
