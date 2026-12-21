//! Shared checkout ownership, reference protection, and lifecycle serialization
//! (`intent-hq/intent#6229`).
//!
//! Three invariants enforced here:
//! 1. **Destructive sweeps fail closed on any other workspace's reference.**
//!    [`CheckoutReferenceGuard`] loads every other workspace's `path`,
//!    `worktree_path`, `repository_path` (active, archived, and retired),
//!    `workspace_git_root.path`, `plain_folder_paths` (including tombstones),
//!    and live in-flight [`CheckoutReservationGuard`]s. Any candidate directory
//!    or descendant overlapped by one of those references — or any lookup /
//!    path-resolution failure — skips detachment and removal.
//! 2. **Admission and detachment serialize cleanly without holding locks across
//!    slow I/O.** [`CheckoutLifecycleGate`] holds a fast async mutex (always
//!    acquired *after* `WorktreeLocks` if both are taken) protecting O(1)
//!    ownership validation + RAII reservation registration on the admission
//!    side and O(1) reference verification + atomic rename-to-trash on the
//!    destructive side.
//! 3. **Daemon-owned checkouts cannot be accidentally reused directly**, while
//!    user-owned local repositories (including `isNewRepo` Direct repos and
//!    `skipIsolation` repos outside managed workspace roots) remain shareable.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use intent_core::{CheckoutMode, Error, Result, WorkspaceCreate, WorkspaceId};
use intent_store::{Store, WorkspaceCheckoutReference, WorkspaceCheckoutReferences};

use crate::{plain_folder, Services};

/// Monotonic nonce for atomic workspace-directory trash renames so two
/// concurrent or repeated sweeps never collide on a `.deleting-*` sibling.
static DIR_TRASH_COUNTER: AtomicU64 = AtomicU64::new(0);

/// An in-flight admission's active path reservation inside
/// [`CheckoutLifecycleGate`].
#[derive(Debug, Clone)]
pub(crate) struct ActiveReservation {
    pub workspace_id: WorkspaceId,
    /// Paths this operation is reading/referencing (e.g. a source repository or
    /// caller-supplied path that must not be deleted while admission runs).
    pub referenced_paths: Vec<PathBuf>,
    /// Daemon-owned directories this operation is provisioning (e.g.
    /// `<workspaces_root>/<new_ws_id>`).
    pub owned_paths: Vec<PathBuf>,
}

/// RAII handle holding an [`ActiveReservation`] in [`CheckoutLifecycleGate`].
/// Dropping the guard unregisters the reservation immediately.
pub struct CheckoutReservationGuard {
    id: u64,
    reservations: Arc<Mutex<HashMap<u64, ActiveReservation>>>,
}

impl std::fmt::Debug for CheckoutReservationGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckoutReservationGuard")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Drop for CheckoutReservationGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = self.reservations.lock() {
            map.remove(&self.id);
        }
    }
}

/// Process-local serialization gate shared across `workspace.create`,
/// `workspace.update`, `transfer.import`, `workspace.delete`,
/// `workspace.cleanup`, and `workspace.retire`.
///
/// Lock-ordering invariant: if a caller also holds `WorktreeLocks`, it must
/// acquire `WorktreeLocks` *before* [`CheckoutLifecycleGate::lock`]. Never
/// hold [`CheckoutLifecycleGate::lock`] across network I/O or recursive
/// directory deletion.
#[derive(Default)]
pub(crate) struct CheckoutLifecycleGate {
    mutex: tokio::sync::Mutex<()>,
    next_id: AtomicU64,
    reservations: Arc<Mutex<HashMap<u64, ActiveReservation>>>,
    #[cfg(any(test, feature = "test-hooks"))]
    force_standalone_direct_clone: std::sync::atomic::AtomicBool,
}

impl CheckoutLifecycleGate {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Acquire the O(1) lifecycle serialization mutex.
    pub(crate) async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.mutex.lock().await
    }

    /// Register an RAII reservation while holding [`Self::lock`].
    pub(crate) fn reserve_locked(
        &self,
        _guard: &tokio::sync::MutexGuard<'_, ()>,
        workspace_id: WorkspaceId,
        referenced_paths: Vec<PathBuf>,
        owned_paths: Vec<PathBuf>,
    ) -> CheckoutReservationGuard {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut map = self
            .reservations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.insert(
            id,
            ActiveReservation {
                workspace_id,
                referenced_paths,
                owned_paths,
            },
        );
        CheckoutReservationGuard {
            id,
            reservations: Arc::clone(&self.reservations),
        }
    }

    /// Acquire [`Self::lock`] briefly and register an RAII reservation.
    pub(crate) async fn reserve(
        &self,
        workspace_id: WorkspaceId,
        referenced_paths: Vec<PathBuf>,
        owned_paths: Vec<PathBuf>,
    ) -> CheckoutReservationGuard {
        let guard = self.lock().await;
        self.reserve_locked(&guard, workspace_id, referenced_paths, owned_paths)
    }

    /// Snapshot live reservations, optionally excluding one workspace id.
    pub(crate) fn snapshot_reservations(
        &self,
        excluding_id: Option<&WorkspaceId>,
    ) -> Vec<ActiveReservation> {
        let map = self
            .reservations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.values()
            .filter(|res| excluding_id.is_none_or(|id| &res.workspace_id != id))
            .cloned()
            .collect()
    }
}

/// Outcome of atomically detaching a workspace directory candidate under
/// [`CheckoutLifecycleGate`].
#[derive(Debug)]
pub(crate) enum DetachDirOutcome {
    /// Directory was unreferenced and atomically renamed to this trash path
    /// for unlocked recursive deletion.
    Detached(PathBuf),
    /// Directory is protected by another workspace's reference, a plain folder,
    /// or an active reservation.
    Protected,
    /// Store lookup failed; directory left untouched (fail closed, completion unknown).
    LookupFailed,
    /// Directory did not exist when checked.
    NotFound,
    /// Atomic rename failed; directory left untouched (fail safe).
    Failed,
}

/// Sibling `.deleting-<name>-<pid>-<seq>` path in `dir.parent()` for an atomic
/// O(1) directory detach under [`CheckoutLifecycleGate`].
pub(crate) fn detached_dir_trash_path(dir: &Path) -> Option<PathBuf> {
    let parent = dir.parent()?;
    let name = dir.file_name()?.to_string_lossy();
    let seq = DIR_TRASH_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    Some(parent.join(format!(".deleting-{name}-{pid}-{seq}")))
}

/// Under [`CheckoutLifecycleGate::lock`], verify `dir` is unreferenced across
/// the store and all live reservations, then atomically rename it to a hidden
/// `.deleting-*` sibling so recursive removal can proceed completely unlocked
/// without racing a concurrent create/update/import.
pub(crate) async fn try_detach_dir_locked(
    gate: &CheckoutLifecycleGate,
    store: &Store,
    excluding_id: Option<&WorkspaceId>,
    extra_plain_folder: Option<&Path>,
    dir: &Path,
    sweep: &'static str,
) -> DetachDirOutcome {
    let _guard = gate.lock().await;
    let ref_guard =
        CheckoutReferenceGuard::load(store, gate, excluding_id, extra_plain_folder).await;
    let lookup_ok = ref_guard.is_ok();
    if !CheckoutReferenceGuard::removable(&ref_guard, dir, sweep) {
        return if lookup_ok {
            DetachDirOutcome::Protected
        } else {
            DetachDirOutcome::LookupFailed
        };
    }
    match std::fs::symlink_metadata(dir) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => {
            tracing::warn!(
                sweep,
                dir = %dir.display(),
                "candidate workspace path is not a directory; leaving it in place"
            );
            return DetachDirOutcome::Failed;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return DetachDirOutcome::NotFound,
        Err(e) => {
            tracing::warn!(
                sweep,
                dir = %dir.display(),
                error = %e,
                "cannot stat candidate workspace directory; leaving it in place"
            );
            return DetachDirOutcome::Failed;
        }
    }
    let Some(trash) = detached_dir_trash_path(dir) else {
        tracing::warn!(
            sweep,
            dir = %dir.display(),
            "cannot derive trash path for candidate workspace directory; leaving it in place"
        );
        return DetachDirOutcome::Failed;
    };
    match std::fs::rename(dir, &trash) {
        Ok(()) => DetachDirOutcome::Detached(trash),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => DetachDirOutcome::NotFound,
        Err(e) => {
            tracing::warn!(
                sweep,
                dir = %dir.display(),
                trash = %trash.display(),
                error = %e,
                "failed to detach candidate workspace directory; leaving it in place"
            );
            DetachDirOutcome::Failed
        }
    }
}

/// Unified fail-closed reference guard protecting directories referenced by any
/// other workspace (active, archived, or retired), secondary git root, plain
/// folder (including deleted tombstones), or in-flight admission reservation.
#[derive(Debug, Default)]
pub(crate) struct CheckoutReferenceGuard {
    /// Any directory `D` equal to or an ancestor of a path here (`r.starts_with(D)`)
    /// is protected. Includes `path`, `worktree_path`, `repository_path`,
    /// `workspace_git_root.path`, plain folders, and live reservations.
    referenced_paths: Vec<PathBuf>,
    /// Any directory `D` lying inside one of these roots (`D.starts_with(c)`) is
    /// also protected. Includes plain folders, other workspaces' `path` /
    /// `worktree_path` / standalone owned `repository_path` / git roots /
    /// live owned reservations.
    containment_roots: Vec<PathBuf>,
    /// True when any absolute referenced path or plain-folder path failed
    /// canonical/longest-ancestor resolution (fail closed).
    unresolved: bool,
}

impl CheckoutReferenceGuard {
    /// Load from `store` and live reservations in `gate`.
    ///
    /// # Errors
    ///
    /// Propagates store lookup errors; callers fail closed via [`Self::removable`]
    /// and [`Self::checkout_removable`].
    pub(crate) async fn load(
        store: &Store,
        gate: &CheckoutLifecycleGate,
        excluding_id: Option<&WorkspaceId>,
        extra_plain_folder: Option<&Path>,
    ) -> Result<Self> {
        let refs = store
            .list_workspace_checkout_references(excluding_id)
            .await?;
        let reservations = gate.snapshot_reservations(excluding_id);
        Ok(Self::from_parts(&refs, &reservations, extra_plain_folder))
    }

    pub(crate) fn from_parts(
        refs: &WorkspaceCheckoutReferences,
        reservations: &[ActiveReservation],
        extra_plain_folder: Option<&Path>,
    ) -> Self {
        let mut guard = Self::default();

        for path in &refs.plain_folder_paths {
            guard.record_strict(Path::new(path), true);
        }
        if let Some(extra) = extra_plain_folder {
            guard.record_strict(extra, true);
        }

        for ws in &refs.workspaces {
            if let Some(p) = ws.path.as_deref().filter(|s| !s.is_empty()) {
                guard.record_optional_abs(Path::new(p), true);
            }
            if let Some(wt) = ws.worktree_path.as_deref().filter(|s| !s.is_empty()) {
                guard.record_optional_abs(Path::new(wt), true);
            }
            if let Some(repo) = ws.repository_path.as_deref().filter(|s| !s.is_empty()) {
                let repo_is_containment = ws.plain_folder
                    || matches!(
                        ws.checkout_mode,
                        Some(CheckoutMode::Cow | CheckoutMode::Direct)
                    ) && crate::checkout_parent_is_workspace_dir(repo, &ws.workspace_id);
                guard.record_optional_abs(Path::new(repo), repo_is_containment);
            }
        }

        for (_, root_path) in &refs.git_root_paths {
            if !root_path.is_empty() {
                guard.record_optional_abs(Path::new(root_path), true);
            }
        }

        for res in reservations {
            for p in &res.referenced_paths {
                guard.record_optional_abs(p, false);
            }
            for p in &res.owned_paths {
                guard.record_optional_abs(p, true);
            }
        }

        guard
    }

    /// Strict recording for plain folders (must be absolute and resolvable;
    /// matches `PlainFolderGuard::from_paths`).
    fn record_strict(&mut self, path: &Path, also_containment: bool) {
        if path.as_os_str().is_empty() {
            return;
        }
        if let Some(resolved) = plain_folder::resolved(path) {
            self.referenced_paths.push(resolved.clone());
            if also_containment {
                self.containment_roots.push(resolved);
            }
        } else {
            tracing::warn!(
                path = %path.display(),
                "plain-folder reference cannot be resolved; path-based cleanup paused"
            );
            self.unresolved = true;
        }
    }

    /// Record a workspace path reference. Non-absolute legacy/placeholder strings
    /// cannot alias an absolute filesystem directory and are ignored; any
    /// absolute path that cannot be resolved fails closed (`unresolved = true`).
    fn record_optional_abs(&mut self, path: &Path, also_containment: bool) {
        if path.as_os_str().is_empty() || !path.is_absolute() {
            return;
        }
        if let Some(resolved) = plain_folder::resolved(path) {
            self.referenced_paths.push(resolved.clone());
            if also_containment {
                self.containment_roots.push(resolved);
            }
        } else {
            tracing::warn!(
                path = %path.display(),
                "workspace reference path cannot be resolved; path-based cleanup paused"
            );
            self.unresolved = true;
        }
    }

    /// Whether `dir` is protected by any other workspace reference, plain
    /// folder, live reservation, or unresolved-path condition.
    pub(crate) fn protects_dir(&self, dir: &Path) -> bool {
        if self.unresolved {
            return true;
        }
        let Some(resolved_dir) = plain_folder::resolved(dir) else {
            return true;
        };
        if self
            .referenced_paths
            .iter()
            .any(|r| r.starts_with(&resolved_dir))
        {
            return true;
        }
        self.containment_roots
            .iter()
            .any(|c| resolved_dir.starts_with(c))
    }

    /// Whether `dir` lies inside any containment root (plain folder, another
    /// workspace's worktree/path, etc.).
    pub(crate) fn is_inside_containment(&self, dir: &Path) -> bool {
        if self.unresolved {
            return true;
        }
        let Some(resolved_dir) = plain_folder::resolved(dir) else {
            return true;
        };
        self.containment_roots
            .iter()
            .any(|c| resolved_dir.starts_with(c))
    }

    /// Fail-closed check for removing `dir`.
    pub(crate) fn removable(guard: &Result<Self>, dir: &Path, sweep: &'static str) -> bool {
        match guard {
            Ok(guard) if !guard.protects_dir(dir) => true,
            Ok(_) => {
                tracing::info!(
                    sweep,
                    dir = %dir.display(),
                    "keeping a directory referenced by another workspace or plain folder"
                );
                false
            }
            Err(e) => {
                tracing::warn!(
                    sweep,
                    dir = %dir.display(),
                    error = %e,
                    "workspace reference lookup failed; keeping the directory"
                );
                false
            }
        }
    }

    /// Fail-closed check for detaching `checkout` (and touching its parent's
    /// sibling `.workspace` metadata / trash path).
    pub(crate) fn checkout_removable(
        guard: &Result<Self>,
        checkout: &Path,
        sweep: &'static str,
    ) -> bool {
        let Ok(loaded) = guard else {
            return Self::removable(guard, checkout, sweep);
        };
        let Some(parent) = checkout.parent() else {
            return false;
        };
        if loaded.is_inside_containment(parent) {
            tracing::info!(
                sweep,
                dir = %parent.display(),
                "keeping a checkout whose parent lies inside a protected workspace directory"
            );
            return false;
        }
        Self::removable(guard, checkout, sweep)
            && Self::removable(guard, &parent.join(".workspace"), sweep)
    }
}

/// Classification of a path that belongs to another workspace's daemon-owned
/// checkout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OwnedCheckoutMatch {
    /// Exact match on another workspace's daemon-owned standalone checkout
    /// (`Cow` or `Direct`, including legacy imported rows with `worktree_path = None`).
    Standalone {
        owner: WorkspaceId,
        checkout_dir: PathBuf,
    },
    /// Overlaps another workspace's daemon-owned linked worktree.
    Worktree {
        owner: WorkspaceId,
        checkout_dir: PathBuf,
    },
    /// Overlaps another workspace's managed directory, nested subdirectory, or
    /// in-flight reservation.
    ManagedWorkspaceDir { owner: WorkspaceId, dir: PathBuf },
}

impl OwnedCheckoutMatch {
    pub(crate) fn owner(&self) -> &WorkspaceId {
        match self {
            Self::Standalone { owner, .. }
            | Self::Worktree { owner, .. }
            | Self::ManagedWorkspaceDir { owner, .. } => owner,
        }
    }
}

/// Whether `raw_path` (resolved to `resolved_path`) is a daemon-owned checkout
/// belonging to `ws_id`: either its parent folder is named after `ws_id`
/// (`<root>/<wsId>/<slug>`, covering default and historical custom roots) or it
/// lies under `<managed_root>/<wsId>`.
fn is_path_owned_by_workspace(
    raw_path: &str,
    resolved_path: &Path,
    ws_id: &WorkspaceId,
    resolved_managed_roots: &[PathBuf],
) -> bool {
    if crate::checkout_parent_is_workspace_dir(raw_path, ws_id)
        || crate::checkout_parent_is_workspace_dir(&resolved_path.to_string_lossy(), ws_id)
    {
        return true;
    }
    resolved_managed_roots
        .iter()
        .any(|root| resolved_path.starts_with(root.join(ws_id.as_str())))
}

/// True when `ws` has a daemon-owned standalone checkout (`Cow` or `Direct`
/// under its own `<root>/<wsId>/<slug>` folder, including legacy imported rows
/// where `worktree_path` is `None`). User-owned `isNewRepo` Direct folders and
/// `skip_worktree` / `plain_folder` rows return `None`.
fn daemon_owned_standalone_path(
    ws: &WorkspaceCheckoutReference,
    resolved_managed_roots: &[PathBuf],
) -> Option<PathBuf> {
    if ws.plain_folder || ws.skip_worktree {
        return None;
    }
    if !matches!(
        ws.checkout_mode,
        Some(CheckoutMode::Cow | CheckoutMode::Direct)
    ) {
        return None;
    }
    for raw in [ws.worktree_path.as_deref(), ws.repository_path.as_deref()]
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
    {
        let p = Path::new(raw);
        if !p.is_absolute() {
            continue;
        }
        if let Some(resolved) = plain_folder::resolved(p) {
            if is_path_owned_by_workspace(raw, &resolved, &ws.workspace_id, resolved_managed_roots)
            {
                return Some(resolved);
            }
        }
    }
    None
}

/// True when `ws` has a daemon-owned linked worktree (`worktree_path` set on a
/// non-standalone, non-plain, non-`skip_worktree` workspace whose worktree was
/// provisioned by the daemon).
fn daemon_owned_worktree_path(
    ws: &WorkspaceCheckoutReference,
    resolved_managed_roots: &[PathBuf],
) -> Option<PathBuf> {
    if ws.plain_folder || ws.skip_worktree {
        return None;
    }
    let wt = ws.worktree_path.as_deref().filter(|s| !s.is_empty())?;
    let p = Path::new(wt);
    if !p.is_absolute() {
        return None;
    }
    let resolved = plain_folder::resolved(p)?;
    if ws.checkout_mode == Some(CheckoutMode::Worktree)
        || is_path_owned_by_workspace(wt, &resolved, &ws.workspace_id, resolved_managed_roots)
    {
        Some(resolved)
    } else {
        None
    }
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// Classify whether `candidate` points at or overlaps another workspace's
/// daemon-owned checkout (excluding `excluding_id`).
///
/// User-owned local repositories (outside managed workspace dirs, including
/// `isNewRepo` Direct folders and `skipIsolation` repos) return `Ok(None)`.
///
/// # Errors
///
/// Returns `Error::InvalidParams` if an absolute `candidate` path cannot be
/// resolved safely (e.g. dangling symlink or unresolvable `..` tail).
pub(crate) fn classify_owned_checkout(
    refs: &WorkspaceCheckoutReferences,
    reservations: &[ActiveReservation],
    managed_roots: &[PathBuf],
    candidate: &Path,
    excluding_id: Option<&WorkspaceId>,
) -> Result<Option<OwnedCheckoutMatch>> {
    if candidate.as_os_str().is_empty() || !candidate.is_absolute() {
        return Ok(None);
    }
    let resolved_candidate = plain_folder::resolved(candidate).ok_or_else(|| {
        Error::InvalidParams(format!(
            "cannot safely resolve path {}",
            candidate.display()
        ))
    })?;

    let resolved_roots: Vec<PathBuf> = managed_roots
        .iter()
        .map(|r| plain_folder::resolved(r).unwrap_or_else(|| plain_folder::comparable(r)))
        .collect();

    for ws in &refs.workspaces {
        if excluding_id.is_some_and(|id| id == &ws.workspace_id) {
            continue;
        }
        if let Some(standalone) = daemon_owned_standalone_path(ws, &resolved_roots) {
            if resolved_candidate == standalone {
                return Ok(Some(OwnedCheckoutMatch::Standalone {
                    owner: ws.workspace_id.clone(),
                    checkout_dir: standalone,
                }));
            }
            let ws_parent = standalone
                .parent()
                .filter(|p| {
                    p.file_name()
                        .is_some_and(|n| n == std::ffi::OsStr::new(ws.workspace_id.as_str()))
                })
                .map(Path::to_path_buf);
            if paths_overlap(&resolved_candidate, &standalone)
                || ws_parent
                    .as_deref()
                    .is_some_and(|p| paths_overlap(&resolved_candidate, p))
            {
                return Ok(Some(OwnedCheckoutMatch::ManagedWorkspaceDir {
                    owner: ws.workspace_id.clone(),
                    dir: ws_parent.unwrap_or(standalone),
                }));
            }
            continue;
        }

        if let Some(worktree) = daemon_owned_worktree_path(ws, &resolved_roots) {
            let ws_parent = worktree
                .parent()
                .filter(|p| {
                    p.file_name()
                        .is_some_and(|n| n == std::ffi::OsStr::new(ws.workspace_id.as_str()))
                })
                .map(Path::to_path_buf);
            if paths_overlap(&resolved_candidate, &worktree) {
                return Ok(Some(OwnedCheckoutMatch::Worktree {
                    owner: ws.workspace_id.clone(),
                    checkout_dir: worktree,
                }));
            }
            if let Some(parent) = ws_parent {
                if paths_overlap(&resolved_candidate, &parent) {
                    return Ok(Some(OwnedCheckoutMatch::ManagedWorkspaceDir {
                        owner: ws.workspace_id.clone(),
                        dir: parent,
                    }));
                }
            }
            continue;
        }

        // Legacy/mode-less rows whose folder lives under `<managed_root>/<ws.id>`.
        if !ws.plain_folder && !ws.skip_worktree {
            for root in &resolved_roots {
                let ws_dir = root.join(ws.workspace_id.as_str());
                if paths_overlap(&resolved_candidate, &ws_dir) {
                    let has_path_under_ws_dir = [
                        ws.path.as_deref(),
                        ws.worktree_path.as_deref(),
                        ws.repository_path.as_deref(),
                    ]
                    .into_iter()
                    .flatten()
                    .filter(|s| !s.is_empty())
                    .filter_map(|s| plain_folder::resolved(Path::new(s)))
                    .any(|p| p.starts_with(&ws_dir));
                    if has_path_under_ws_dir {
                        return Ok(Some(OwnedCheckoutMatch::ManagedWorkspaceDir {
                            owner: ws.workspace_id.clone(),
                            dir: ws_dir,
                        }));
                    }
                }
            }
        }
    }

    for res in reservations {
        if excluding_id.is_some_and(|id| id == &res.workspace_id) {
            continue;
        }
        for owned in &res.owned_paths {
            if !owned.is_absolute() {
                continue;
            }
            if let Some(resolved_owned) = plain_folder::resolved(owned) {
                if paths_overlap(&resolved_candidate, &resolved_owned) {
                    return Ok(Some(OwnedCheckoutMatch::ManagedWorkspaceDir {
                        owner: res.workspace_id.clone(),
                        dir: resolved_owned,
                    }));
                }
            }
        }
    }

    Ok(None)
}

impl Services {
    /// Test hook: force standalone source cloning to use the unsupported-`CoW`
    /// `Direct` local-clone fallback regardless of host filesystem `CoW` support.
    #[cfg(any(test, feature = "test-hooks"))]
    #[must_use]
    pub fn with_force_standalone_direct_clone(self, force: bool) -> Self {
        self.checkout_lifecycle
            .force_standalone_direct_clone
            .store(force, Ordering::Relaxed);
        self
    }

    /// All daemon-managed workspaces roots currently known to this daemon
    /// (boot root, configured `workspace.worktreesLocation`, and an optional
    /// per-call resolved root).
    pub(crate) fn managed_workspaces_roots(&self, extra_root: Option<&Path>) -> Vec<PathBuf> {
        let mut roots = vec![self
            .workspaces_root
            .clone()
            .unwrap_or_else(crate::default_workspaces_root)];
        if let Some(loc) = self.configured_worktrees_location() {
            if !roots.contains(&loc) {
                roots.push(loc);
            }
        }
        if let Some(extra) = extra_root {
            let extra_buf = extra.to_path_buf();
            if !roots.contains(&extra_buf) {
                roots.push(extra_buf);
            }
        }
        roots
    }

    /// Reject `path` before any disk write when it points inside another
    /// workspace's daemon-owned checkout. Used by pre-create hooks such as
    /// `pullSourceBranch`.
    pub(crate) async fn reject_if_other_owned_checkout(
        &self,
        candidate: &Path,
        extra_root: Option<&Path>,
    ) -> Result<()> {
        let _lock = self.checkout_lifecycle.lock().await;
        let refs = self.store.list_workspace_checkout_references(None).await?;
        let reservations = self.checkout_lifecycle.snapshot_reservations(None);
        let managed_roots = self.managed_workspaces_roots(extra_root);
        if let Some(matched) =
            classify_owned_checkout(&refs, &reservations, &managed_roots, candidate, None)?
        {
            return Err(Error::InvalidParams(format!(
                "cannot directly reuse checkout owned by workspace {}",
                matched.owner()
            )));
        }
        Ok(())
    }

    /// Validate ownership rules for `workspace.create` under
    /// [`CheckoutLifecycleGate`] and register an RAII [`CheckoutReservationGuard`]
    /// that protects both referenced source paths and `<workspaces_root>/<ws_id>`
    /// until after the workspace row is inserted (or dropped on error).
    ///
    /// Returns `(reservation_guard, standalone_source_clone)` where
    /// `standalone_source_clone == true` instructs ordinary isolated creation to
    /// produce an independent `CoW` / `Direct` clone rather than a linked
    /// worktree rooted in another workspace's standalone checkout.
    pub(crate) async fn admit_create_checkout(
        &self,
        ws_id: &WorkspaceId,
        input: &WorkspaceCreate,
        workspaces_root: &Path,
    ) -> Result<(CheckoutReservationGuard, bool)> {
        let lock = self.checkout_lifecycle.lock().await;
        let refs = self
            .store
            .list_workspace_checkout_references(Some(ws_id))
            .await?;
        let reservations = self.checkout_lifecycle.snapshot_reservations(Some(ws_id));
        let managed_roots = self.managed_workspaces_roots(Some(workspaces_root));

        if let Some(wt) = input.worktree_path.as_deref().filter(|s| !s.is_empty()) {
            if let Some(matched) = classify_owned_checkout(
                &refs,
                &reservations,
                &managed_roots,
                Path::new(wt),
                Some(ws_id),
            )? {
                return Err(Error::InvalidParams(format!(
                    "worktreePath cannot reuse checkout owned by workspace {}",
                    matched.owner()
                )));
            }
        }

        if let Some(p) = input.path.as_deref().filter(|s| !s.is_empty()) {
            if let Some(matched) = classify_owned_checkout(
                &refs,
                &reservations,
                &managed_roots,
                Path::new(p),
                Some(ws_id),
            )? {
                return Err(Error::InvalidParams(format!(
                    "path cannot reuse checkout owned by workspace {}",
                    matched.owner()
                )));
            }
        }

        let mut standalone_source_clone = false;
        if let Some(repo) = input.repository_path.as_deref().filter(|s| !s.is_empty()) {
            let repo_path = Path::new(repo);
            if let Some(matched) = classify_owned_checkout(
                &refs,
                &reservations,
                &managed_roots,
                repo_path,
                Some(ws_id),
            )? {
                let direct_reuse = input.skip_isolation.unwrap_or(false)
                    || input.is_new_repo.unwrap_or(false)
                    || input.plain_folder == Some(true)
                    || input
                        .worktree_path
                        .as_deref()
                        .is_some_and(|s| !s.is_empty());
                if direct_reuse {
                    return Err(Error::InvalidParams(format!(
                        "cannot directly reuse checkout owned by workspace {}",
                        matched.owner()
                    )));
                }
                let isolated_local =
                    !input.is_remote.unwrap_or(false) && input.plain_folder != Some(true);
                if isolated_local {
                    match &matched {
                        OwnedCheckoutMatch::Standalone { checkout_dir, .. }
                            if std::fs::symlink_metadata(checkout_dir.join(".git"))
                                .is_ok_and(|m| m.file_type().is_dir()) =>
                        {
                            standalone_source_clone = true;
                        }
                        _ => {
                            return Err(Error::InvalidParams(format!(
                                "cannot create a workspace from checkout owned by workspace {}",
                                matched.owner()
                            )));
                        }
                    }
                }
            }
        }

        let mut referenced_paths = Vec::new();
        for raw in [
            input.repository_path.as_deref(),
            input.worktree_path.as_deref(),
            input.path.as_deref(),
        ]
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
        {
            referenced_paths.push(PathBuf::from(raw));
        }
        let owned_paths = vec![workspaces_root.join(ws_id.as_str())];
        let guard = self.checkout_lifecycle.reserve_locked(
            &lock,
            ws_id.clone(),
            referenced_paths,
            owned_paths,
        );
        Ok((guard, standalone_source_clone))
    }

    /// Validate path updates in `workspace.update` while holding
    /// [`CheckoutLifecycleGate::lock`]. Rejects pointing `path`,
    /// `worktreePath`, or `repositoryPath` into another workspace's
    /// daemon-owned checkout.
    pub(crate) async fn validate_update_checkout_paths_locked(
        &self,
        _lock: &tokio::sync::MutexGuard<'_, ()>,
        ws_id: &WorkspaceId,
        path: Option<&str>,
        worktree_path: Option<&str>,
        repository_path: Option<&str>,
    ) -> Result<()> {
        let refs = self
            .store
            .list_workspace_checkout_references(Some(ws_id))
            .await?;
        let reservations = self.checkout_lifecycle.snapshot_reservations(Some(ws_id));
        let managed_roots = self.managed_workspaces_roots(None);

        for (field, raw) in [
            ("path", path),
            ("worktreePath", worktree_path),
            ("repositoryPath", repository_path),
        ] {
            let Some(raw) = raw.filter(|s| !s.is_empty()) else {
                continue;
            };
            if let Some(matched) = classify_owned_checkout(
                &refs,
                &reservations,
                &managed_roots,
                Path::new(raw),
                Some(ws_id),
            )? {
                return Err(Error::InvalidParams(format!(
                    "workspace.update: {field} cannot reference checkout owned by workspace {}",
                    matched.owner()
                )));
            }
        }
        Ok(())
    }

    /// Provision an independent standalone checkout (`CoW` when supported,
    /// falling back to a plain non-hardlinked `Direct` local clone) from
    /// another workspace's daemon-owned standalone checkout.
    pub(crate) async fn provision_independent_standalone_checkout(
        &self,
        source_repo: PathBuf,
        ws_dir: PathBuf,
        checkout_path: PathBuf,
        branch: String,
        base_ref: Option<String>,
        remote: String,
    ) -> Result<(String, CheckoutMode)> {
        std::fs::create_dir_all(&ws_dir).map_err(|e| {
            Error::Internal(format!(
                "cannot create workspace dir for standalone clone: {e}"
            ))
        })?;

        #[cfg(any(test, feature = "test-hooks"))]
        let force_direct = self
            .checkout_lifecycle
            .force_standalone_direct_clone
            .load(Ordering::Relaxed);
        #[cfg(not(any(test, feature = "test-hooks")))]
        let force_direct = false;

        let initial_mode = if force_direct {
            CheckoutMode::Direct
        } else {
            let probe_src = source_repo.clone();
            let probe_dst = ws_dir.clone();
            let support =
                tokio::task::spawn_blocking(move || intent_git::cow_probe(&probe_src, &probe_dst))
                    .await
                    .map_err(|e| Error::Internal(format!("CoW probe task failed: {e}")))?;
            match support {
                Ok(intent_git::CowSupport::Supported) => CheckoutMode::Cow,
                Ok(intent_git::CowSupport::Unsupported) => CheckoutMode::Direct,
                Err(e) => {
                    tracing::warn!(
                        source = %source_repo.display(),
                        error = %e,
                        "workspace.create: CoW probe failed for standalone source; falling back to local clone (direct)"
                    );
                    CheckoutMode::Direct
                }
            }
        };

        let locks = (*self.worktree_locks).clone();
        let lock_key = source_repo.clone();
        let repo_host = self.repository_host();
        let result = locks
            .with_lock(&lock_key, move || async move {
                tokio::task::spawn_blocking(move || {
                    if initial_mode == CheckoutMode::Cow {
                        match repo_host.provision_cow_checkout(
                            &source_repo,
                            &checkout_path,
                            &branch,
                            base_ref.as_deref(),
                            &remote,
                        ) {
                            Ok(sha) => return Ok((sha, CheckoutMode::Cow)),
                            Err(Error::Unsupported(reason)) => {
                                tracing::warn!(
                                    source = %source_repo.display(),
                                    reason = %reason,
                                    "workspace.create: CoW clone unsupported for standalone source; falling back to local clone (direct)"
                                );
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    let sha = repo_host.provision_standalone_direct_checkout(
                        &source_repo,
                        &checkout_path,
                        &branch,
                        base_ref.as_deref(),
                        &remote,
                    )?;
                    Ok((sha, CheckoutMode::Direct))
                })
                .await
                .map_err(|e| Error::Internal(format!("standalone clone task failed: {e}")))?
            })
            .await;

        if result.is_err() {
            crate::remove_workspace_dir_if_empty(&ws_dir);
        }
        result
    }
}
