//! Temporary, removable one-off legacy storage migration on tenant start-up
//! (R22, R23, R25).
//!
//! Runs inside `serve::try_serve_tenant_with` for `TenantKind::SelfHosted`
//! tenants opening in `object` mode, immediately after acquiring the tenant's
//! exclusive Postgres owner lease (`lease_epoch` + `TenantFence`) and before
//! mounting client listeners or starting tenant work.
//!
//! Design properties:
//! - **O(1) fast path:** checks `settings["storage.objectMigrationVersion"] == "1"`
//!   and empty/absent legacy directories before scanning Postgres tables.
//! - **`/ready` reporting:** increments [`MIGRATING_TENANTS`] via an RAII guard
//!   while migration is actively running so `/ready` returns `503 {"status":"migrating"}`
//!   when no tenants are mounted yet and `200 {"status":"ready","migratingTenants":N}`
//!   when other tenants are already mounted.
//! - **Crash-safe & idempotent:** uploads objects before committing pointers
//!   (`PutCondition::IfNoneMatchAny`, verifying matching size + SHA-256 on
//!   `PreconditionFailed`); migrates attachments *before* clearing workspace
//!   `repository_path`/`worktree_path` so a crash mid-run never loses attachment
//!   source paths; commits repository state in two fenced transactions
//!   (`PostgresRefStore` under `lease_epoch`, then `Store::begin_write()` under
//!   `tenant_writer`); reconciles exact `tenant_object_usage` from committed
//!   pointer tables; cleans legacy directories under `<tenant_dir>` only after
//!   all rows verify migrated; stamps `storage.objectMigrationVersion = "1"`.
//! - **Fail-closed safety (`maxSurge: 1`):** if unmigrated Postgres rows exist
//!   whose legacy source files are missing on this host's disk, or if legacy
//!   directories contain unrecognized stray files or cannot be inspected, fails
//!   closed so `or_give_back!` releases the tenant lease cleanly.
//! - **Easy post-rollout removal:** all migration logic lives in this single
//!   module with one call site in `serve::try_serve_tenant_with`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use futures_util::StreamExt as _;
use intent_core::tenant_fence::TenantFence;
use intent_core::{Error, GitRemoteUrl, RepoRef, Result, Workspace, WorkspaceId, WorkspaceStatus};
use intent_object_store::packs::{pack_key, PackKind};
use intent_object_store::{
    ObjectKey, ObjectKind, ObjectStoreError, PutBody, PutOptions, TenantId as ObjTenantId,
    TenantStore,
};
use intent_repo_engine::git_exec::{ensure_empty_hooks_dir, run_git_output, sanitized_git};
use intent_repo_engine::scratch::read_pack_object_count;
use intent_repo_engine::{
    CommitPushOutcome, CreateRepoWithStateOutcome, EnsureRepository, NewRepositoryPack,
    PostgresRefStore, RefExpectation, RefStore as _, RefUpdate,
};
use intent_store::postgres::{
    NoteAssetRecord, PgPool, RepositoryStore, ScriptOutputSnapshotRecord, SnapshotPointerMove,
    TenantObjectStore,
};
use intent_store::{AttachmentRecord, Store};
use sha2::Digest as _;

use crate::object_storage::{
    encode_s3_segment, hex_sha256, ObjectStorageBackend, ORCHESTRATOR_STORAGE_MODE_ENV,
};

/// Tenant `settings` key recording that all legacy on-disk repos and A7 files
/// have been migrated into the object store.
pub const MIGRATION_VERSION_SETTING_KEY: &str = "storage.objectMigrationVersion";

/// Current durable migration version stamped into `settings` upon completion.
pub const MIGRATION_VERSION_CURRENT: &str = "1";

static MIGRATING_TENANTS: AtomicUsize = AtomicUsize::new(0);

/// Number of tenants on this process currently running one-off start-up
/// storage migration (read by `GET /ready`).
#[must_use]
pub fn migrating_tenants_count() -> usize {
    MIGRATING_TENANTS.load(Ordering::Acquire)
}

/// RAII counter guard ensuring [`MIGRATING_TENANTS`] is decremented on every
/// exit path (completion, error, fence, or panic).
struct MigratingTenantGuard;

impl MigratingTenantGuard {
    fn enter() -> Self {
        MIGRATING_TENANTS.fetch_add(1, Ordering::AcqRel);
        Self
    }
}

impl Drop for MigratingTenantGuard {
    fn drop(&mut self) {
        MIGRATING_TENANTS.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Outcome returned by [`migrate_tenant_on_startup`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MigrationReport {
    pub fast_path: bool,
    pub attachments_migrated: usize,
    pub note_assets_migrated: usize,
    pub apps_migrated: usize,
    pub script_outputs_migrated: usize,
    pub workspaces_migrated: usize,
    pub reconciled_usage_bytes: Option<u64>,
}

/// Parameters for [`migrate_tenant_on_startup`].
pub struct MigrationParams<'a> {
    pub pool: &'a PgPool,
    pub store: &'a Store,
    pub dir: &'a Path,
    pub scratch: &'a Path,
    pub tenant: &'a str,
    pub lease_epoch: i64,
    pub fence: &'a TenantFence,
    pub migrate_repos: bool,
    pub migrate_a7: bool,
    pub object_storage: Option<&'a Arc<ObjectStorageBackend>>,
}

/// Check whether `path` is a non-empty directory. Treats only `NotFound` as
/// empty; fails closed on permission, `NotADirectory`, or I/O errors.
pub(crate) async fn dir_is_non_empty(path: &Path) -> Result<bool> {
    let mut entries = match tokio::fs::read_dir(path).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            return Err(Error::Internal(format!(
                "inspect legacy storage directory {}: {err}",
                path.display()
            )));
        }
    };
    match entries.next_entry().await {
        Ok(Some(_)) => Ok(true),
        Ok(None) => Ok(false),
        Err(err) => Err(Error::Internal(format!(
            "read legacy storage directory {}: {err}",
            path.display()
        ))),
    }
}

pub(crate) fn app_record_missing_bundle_files(record_json: &str) -> bool {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(record_json) else {
        return true;
    };
    val.get("bundleFiles")
        .and_then(serde_json::Value::as_object)
        .is_none_or(serde_json::Map::is_empty)
}

fn chief_attachments_dir(dir: &Path) -> PathBuf {
    dir.join("chief-cwd").join(".intent").join("attachments")
}

pub(crate) fn workspace_has_legacy_paths(ws: &Workspace) -> bool {
    let non_empty = |opt: Option<&str>| opt.map(str::trim).is_some_and(|p| !p.is_empty());
    ws.status != WorkspaceStatus::Deleted
        && !ws.plain_folder
        && ws.repo_id.is_none()
        && (non_empty(ws.repository_path.as_deref()) || non_empty(ws.worktree_path.as_deref()))
}

fn check_fenced(tenant: &str, fence: &TenantFence) -> Result<()> {
    if fence.is_fenced() {
        return Err(Error::NotOwner(format!(
            "tenant {tenant}: lost lease during start-up storage migration"
        )));
    }
    Ok(())
}

/// Stream-hash an on-disk file in `spawn_blocking` using a fixed 64 KiB buffer
/// so large attachments, bundles, and Git packfiles never load whole payloads
/// into RAM or block Tokio worker threads.
async fn hash_file_streaming(path: PathBuf) -> Result<(u64, [u8; 32], String)> {
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&path)
            .map_err(|e| Error::Internal(format!("open {} for hashing: {e}", path.display())))?;
        let mut hasher = sha2::Sha256::new();
        let mut buf = vec![0u8; 64 * 1024];
        let mut total: u64 = 0;
        loop {
            let n = file.read(&mut buf).map_err(|e| {
                Error::Internal(format!("read {} for hashing: {e}", path.display()))
            })?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            total = total.saturating_add(n as u64);
        }
        let digest: [u8; 32] = hasher.finalize().into();
        let hex = hex_sha256(digest);
        Ok((total, digest, hex))
    })
    .await
    .map_err(|e| Error::Internal(format!("stream-hash worker join error: {e}")))?
}

async fn canonicalize_best_effort(path: PathBuf) -> Option<PathBuf> {
    tokio::task::spawn_blocking(move || intent_core::canonicalize(&path).ok())
        .await
        .ok()
        .flatten()
}

fn validate_single_segment(seg: &str, label: &str) -> Result<()> {
    if seg.is_empty()
        || seg == "."
        || seg == ".."
        || seg.contains('/')
        || seg.contains('\\')
        || seg.contains('\0')
    {
        return Err(Error::Internal(format!(
            "unsafe {label} segment in legacy storage: {seg:?}"
        )));
    }
    Ok(())
}

/// Run the one-off start-up migration for `TenantKind::SelfHosted` tenants in
/// `object` mode.
///
/// # Errors
/// Fails closed if unmigrated Postgres rows lack local legacy files on this
/// host, if legacy directories contain unrecognized files or cannot be
/// inspected, if no `ObjectStorageBackend` is configured when legacy data
/// exists, if the tenant fence fires mid-run, or on storage/database failure.
pub async fn migrate_tenant_on_startup(params: MigrationParams<'_>) -> Result<MigrationReport> {
    let tenant = params.tenant;
    check_fenced(tenant, params.fence)?;

    let workspaces_dir = params.dir.join("workspaces");
    let assets_dir = params.dir.join("assets");
    let apps_dir = params.dir.join("apps");
    let script_output_dir = params.dir.join("script-output");
    let chief_att_dir = chief_attachments_dir(params.dir);

    let ws_dir_non_empty = if params.migrate_repos {
        dir_is_non_empty(&workspaces_dir).await?
    } else {
        false
    };
    let a7_dirs_non_empty = if params.migrate_a7 {
        [
            dir_is_non_empty(&assets_dir).await?,
            dir_is_non_empty(&apps_dir).await?,
            dir_is_non_empty(&script_output_dir).await?,
            dir_is_non_empty(&chief_att_dir).await?,
        ]
    } else {
        [false; 4]
    };
    let any_enabled_dir_non_empty =
        ws_dir_non_empty || a7_dirs_non_empty.iter().any(|&non_empty| non_empty);

    // Step 0: O(1) fast path when the durable completion marker is already
    // stamped and no enabled legacy directory has reappeared on disk.
    let marker = params
        .store
        .get_setting(MIGRATION_VERSION_SETTING_KEY)
        .await?;
    if marker.as_deref() == Some(MIGRATION_VERSION_CURRENT) && !any_enabled_dir_non_empty {
        return Ok(MigrationReport {
            fast_path: true,
            ..MigrationReport::default()
        });
    }

    // Step 1: Discover unmigrated rows in Postgres.
    let obj_store = TenantObjectStore::new(params.store)?;
    let all_workspaces = params
        .store
        .list_workspaces(intent_core::WorkspaceListFilter {
            include_archived: true,
            include_retired: true,
        })
        .await?;
    let unmigrated_workspaces: Vec<Workspace> = if params.migrate_repos {
        all_workspaces
            .iter()
            .filter(|ws| workspace_has_legacy_paths(ws))
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    let unmigrated_attachments = if params.migrate_a7 {
        obj_store.list_unmigrated_attachments().await?
    } else {
        Vec::new()
    };
    let app_records = if params.migrate_a7 {
        params.store.list_app_records().await?
    } else {
        Vec::new()
    };
    let unmigrated_app_count = app_records
        .iter()
        .filter(|json| app_record_missing_bundle_files(json))
        .count();

    let has_legacy_work = any_enabled_dir_non_empty
        || !unmigrated_workspaces.is_empty()
        || !unmigrated_attachments.is_empty()
        || unmigrated_app_count > 0;

    if !has_legacy_work {
        // Fresh or already-clean tenant: stamp the completion marker only if
        // both repos and A7 are clean so partial-mode callers never mask the
        // other domain.
        maybe_stamp_marker_if_fully_clean(params.store, &obj_store, params.dir, &all_workspaces)
            .await?;
        return Ok(MigrationReport::default());
    }

    // Legacy work exists — require a configured object storage backend.
    let Some(backend) = params.object_storage else {
        return Err(missing_backend_error(
            tenant,
            &workspaces_dir,
            ws_dir_non_empty,
            &unmigrated_workspaces,
            &[&assets_dir, &apps_dir, &script_output_dir, &chief_att_dir],
            a7_dirs_non_empty,
            &unmigrated_attachments,
            unmigrated_app_count,
        ));
    };

    let _guard = MigratingTenantGuard::enter();
    let obj_tenant = ObjTenantId::from_postgres_tenant(tenant)
        .map_err(|e| Error::Internal(format!("tenant {tenant}: invalid object-store id: {e}")))?;
    let tenant_store = TenantStore::new(backend.object_store(), obj_tenant);

    let mut report = MigrationReport::default();
    let mut app_object_sizes: HashMap<(String, String, String), u64> = HashMap::new();

    // Pre-pass (before Stage 1 writes any A7 objects or pointers): validate
    // workspace directories and confirm every live legacy git checkout exists
    // and is clean of uncommitted, untracked, ignored, or stray attachment
    // files so a dirty checkout fails closed with zero partial writes.
    let prepared_repos = if params.migrate_repos {
        verify_no_stray_workspace_dirs(tenant, &workspaces_dir, &all_workspaces).await?;
        Some(
            prepare_hub_repo_migration(
                tenant,
                params.store,
                params.dir,
                params.scratch,
                params.fence,
                &unmigrated_workspaces,
            )
            .await?,
        )
    } else {
        None
    };

    // Stage 1: Attachments (must run BEFORE hub repos clear `worktree_path` /
    // `repository_path` so crash-retry always retains workspace attachment roots).
    if params.migrate_a7 {
        report.attachments_migrated = migrate_attachments(
            tenant,
            params.dir,
            params.fence,
            &tenant_store,
            &obj_store,
            &all_workspaces,
            &unmigrated_attachments,
        )
        .await?;
        verify_no_stray_chief_attachments(tenant, params.store, params.dir, &chief_att_dir).await?;

        // Stage 2: Note assets, workspace status images, and published files.
        report.note_assets_migrated =
            migrate_note_assets(tenant, &assets_dir, params.fence, &tenant_store, &obj_store)
                .await?;

        // Stage 3: App library bundles.
        report.apps_migrated = migrate_app_bundles(
            tenant,
            &apps_dir,
            params.fence,
            params.store,
            &tenant_store,
            &app_records,
            &mut app_object_sizes,
        )
        .await?;

        // Stage 4: Script output logs.
        report.script_outputs_migrated = migrate_script_outputs(
            tenant,
            &script_output_dir,
            params.fence,
            &tenant_store,
            &obj_store,
        )
        .await?;
    }

    // Stage 5: Legacy hub repositories (`workspace.repo_id IS NULL`).
    if let Some(prepared) = prepared_repos {
        report.workspaces_migrated = execute_hub_repo_migration(
            tenant,
            params.pool,
            params.lease_epoch,
            params.fence,
            &tenant_store,
            &obj_store,
            prepared,
        )
        .await?;
    }

    // Stage 6: Reconcile exact `tenant_object_usage` from committed pointer tables.
    if params.migrate_a7 {
        check_fenced(tenant, params.fence)?;
        let refreshed_apps = params.store.list_app_records().await?;
        let app_bytes =
            compute_live_app_bundle_bytes(&tenant_store, &refreshed_apps, &app_object_sizes)
                .await?;
        let reconciled = obj_store.reconcile_object_usage(app_bytes).await?;
        report.reconciled_usage_bytes = Some(reconciled);
    }

    // Stage 7: Re-verify zero unmigrated rows remain before deleting any legacy dir.
    check_fenced(tenant, params.fence)?;
    if params.migrate_a7 {
        let remaining_att = obj_store.count_unmigrated_attachments().await?;
        if remaining_att > 0 {
            return Err(Error::Internal(format!(
                "tenant {tenant}: {remaining_att} attachment row(s) still lack object_key after migration"
            )));
        }
        let remaining_apps = params
            .store
            .list_app_records()
            .await?
            .iter()
            .filter(|j| app_record_missing_bundle_files(j))
            .count();
        if remaining_apps > 0 {
            return Err(Error::Internal(format!(
                "tenant {tenant}: {remaining_apps} installed app(s) still lack bundleFiles after migration"
            )));
        }
    }
    if params.migrate_repos {
        let remaining_ws = params
            .store
            .list_workspaces(intent_core::WorkspaceListFilter {
                include_archived: true,
                include_retired: true,
            })
            .await?
            .iter()
            .filter(|ws| workspace_has_legacy_paths(ws))
            .count();
        if remaining_ws > 0 {
            return Err(Error::Internal(format!(
                "tenant {tenant}: {remaining_ws} workspace row(s) still lack repo_id after migration"
            )));
        }
    }

    // Re-check fence immediately before deleting any legacy directory.
    check_fenced(tenant, params.fence)?;

    // Remove legacy directories inside `<tenant_dir>` only.
    if params.migrate_a7 {
        remove_dir_if_exists(&assets_dir).await?;
        remove_dir_if_exists(&apps_dir).await?;
        remove_dir_if_exists(&script_output_dir).await?;
        remove_dir_if_exists(&chief_att_dir).await?;
        prune_empty_dir(&params.dir.join("chief-cwd").join(".intent")).await;
        prune_empty_dir(&params.dir.join("chief-cwd")).await;
    }
    if params.migrate_repos {
        remove_dir_if_exists(&workspaces_dir).await?;
    }

    let post_workspaces = params
        .store
        .list_workspaces(intent_core::WorkspaceListFilter {
            include_archived: true,
            include_retired: true,
        })
        .await?;
    maybe_stamp_marker_if_fully_clean(params.store, &obj_store, params.dir, &post_workspaces)
        .await?;

    tracing::info!(
        tenant,
        attachments = report.attachments_migrated,
        note_assets = report.note_assets_migrated,
        apps = report.apps_migrated,
        script_outputs = report.script_outputs_migrated,
        workspaces = report.workspaces_migrated,
        reconciled_usage_bytes = ?report.reconciled_usage_bytes,
        "completed one-off start-up storage migration into object store"
    );

    Ok(report)
}

#[expect(
    clippy::too_many_arguments,
    reason = "summarizes all detected legacy findings into one actionable fail-closed error"
)]
fn missing_backend_error(
    tenant: &str,
    workspaces_dir: &Path,
    ws_dir_non_empty: bool,
    unmigrated_workspaces: &[Workspace],
    a7_dirs: &[&Path; 4],
    a7_dirs_non_empty: [bool; 4],
    unmigrated_attachments: &[AttachmentRecord],
    unmigrated_app_count: usize,
) -> Error {
    let mut findings = Vec::new();
    if ws_dir_non_empty {
        findings.push(format!("non-empty {}", workspaces_dir.display()));
    }
    if !unmigrated_workspaces.is_empty() {
        findings.push(format!(
            "{} workspace row(s) with repo_id IS NULL and local repo/worktree path set",
            unmigrated_workspaces.len()
        ));
    }
    for (dir, &non_empty) in a7_dirs.iter().zip(a7_dirs_non_empty.iter()) {
        if non_empty {
            findings.push(format!("non-empty {}", dir.display()));
        }
    }
    if !unmigrated_attachments.is_empty() {
        findings.push(format!(
            "{} attachment row(s) with object_key IS NULL",
            unmigrated_attachments.len()
        ));
    }
    if unmigrated_app_count > 0 {
        findings.push(format!(
            "{unmigrated_app_count} installed app(s) without object-backed bundleFiles"
        ));
    }
    Error::Internal(format!(
        "tenant {tenant}: unmigrated legacy on-disk storage detected ({}) and no object storage \
         backend is configured; configure an object store or set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
        findings.join("; ")
    ))
}

async fn maybe_stamp_marker_if_fully_clean(
    store: &Store,
    obj_store: &TenantObjectStore,
    dir: &Path,
    all_workspaces: &[Workspace],
) -> Result<()> {
    let any_legacy_ws = all_workspaces.iter().any(workspace_has_legacy_paths);
    if any_legacy_ws {
        return Ok(());
    }
    if obj_store.count_unmigrated_attachments().await? > 0 {
        return Ok(());
    }
    if store
        .list_app_records()
        .await?
        .iter()
        .any(|j| app_record_missing_bundle_files(j))
    {
        return Ok(());
    }
    for d in [
        dir.join("workspaces"),
        dir.join("assets"),
        dir.join("apps"),
        dir.join("script-output"),
        chief_attachments_dir(dir),
    ] {
        if dir_is_non_empty(&d).await? {
            return Ok(());
        }
    }
    store
        .set_setting(MIGRATION_VERSION_SETTING_KEY, MIGRATION_VERSION_CURRENT)
        .await
}

fn workspace_worktree_path(ws: &Workspace) -> Option<PathBuf> {
    ws.worktree_path
        .as_deref()
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .or_else(|| {
            ws.repository_path
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty())
        })
        .map(PathBuf::from)
}

fn resolve_attachment_path(root: &Path, stored_path: &str) -> Result<PathBuf> {
    let rel = Path::new(stored_path);
    if stored_path.is_empty() || rel.is_absolute() {
        return Err(Error::InvalidParams(format!(
            "attachment stored_path must be relative: {stored_path:?}"
        )));
    }
    let mut out = root.to_path_buf();
    for comp in rel.components() {
        match comp {
            std::path::Component::Normal(seg) => out.push(seg),
            _ => {
                return Err(Error::InvalidParams(format!(
                    "unsafe component in attachment stored_path: {stored_path:?}"
                )));
            }
        }
    }
    Ok(out)
}

/// Confirm an existing object at `key` has exact `expected_size` and
/// `expected_sha256`, streaming chunks when the backend omits `meta.sha256`.
async fn verify_stored_object(
    tenant_store: &TenantStore,
    key: &ObjectKey,
    expected_size: u64,
    expected_sha256: [u8; 32],
) -> Result<()> {
    let meta = tenant_store
        .head(key)
        .await
        .map_err(|e| Error::Internal(format!("verify stored object {key}: {e}")))?;
    if meta.size != expected_size {
        return Err(Error::Internal(format!(
            "object {key} exists with different size (expected {expected_size} bytes, found {} bytes)",
            meta.size
        )));
    }
    let actual_sha256 = if let Some(sha) = meta.sha256 {
        sha
    } else {
        let mut resp = tenant_store.get(key, None).await.map_err(|e| {
            Error::Internal(format!(
                "stream stored object {key} for digest verification: {e}"
            ))
        })?;
        let mut hasher = sha2::Sha256::new();
        let mut streamed: u64 = 0;
        while let Some(chunk) = resp.body.next().await {
            let chunk = chunk.map_err(|e| {
                Error::Internal(format!(
                    "read chunk of stored object {key} for digest verification: {e}"
                ))
            })?;
            hasher.update(&chunk);
            streamed = streamed.saturating_add(chunk.len() as u64);
        }
        if streamed != expected_size {
            return Err(Error::Internal(format!(
                "object {key} streamed {streamed} bytes, expected {expected_size}"
            )));
        }
        hasher.finalize().into()
    };
    if actual_sha256 != expected_sha256 {
        return Err(Error::Internal(format!(
            "object {key} already exists with different content (expected {}, found {})",
            hex_sha256(expected_sha256),
            hex_sha256(actual_sha256)
        )));
    }
    Ok(())
}

/// Idempotently stream-upload on-disk `path` to `key` with
/// `PutCondition::IfNoneMatchAny`. On `PreconditionFailed`, confirms the
/// existing object has identical size and SHA-256 (failing closed on mismatch).
async fn put_file_idempotent(
    tenant_store: &TenantStore,
    key: &ObjectKey,
    path: &Path,
    size: u64,
    expected_sha256: [u8; 32],
) -> Result<u64> {
    match tenant_store
        .put(
            key,
            PutBody::from_file(path.to_path_buf()),
            PutOptions::default()
                .with_content_length(size)
                .if_none_match_any(),
        )
        .await
    {
        Ok(_) => Ok(size),
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            verify_stored_object(tenant_store, key, size, expected_sha256).await?;
            Ok(size)
        }
        Err(err) => Err(Error::Internal(format!("upload object {key}: {err}"))),
    }
}

async fn migrate_attachments(
    tenant: &str,
    dir: &Path,
    fence: &TenantFence,
    tenant_store: &TenantStore,
    obj_store: &TenantObjectStore,
    all_workspaces: &[Workspace],
    unmigrated: &[AttachmentRecord],
) -> Result<usize> {
    let mut ws_roots: HashMap<&str, PathBuf> = HashMap::new();
    for ws in all_workspaces {
        if let Some(p) = workspace_worktree_path(ws) {
            ws_roots.insert(ws.id.as_str(), p);
        }
    }
    let chief_root = dir.join("chief-cwd");

    let mut migrated = 0usize;
    for att in unmigrated {
        check_fenced(tenant, fence)?;
        let root = if att.workspace_id.is_chief() {
            chief_root.clone()
        } else if let Some(p) = ws_roots.get(att.workspace_id.as_str()) {
            p.clone()
        } else {
            dir.join("workspaces").join(att.workspace_id.as_str())
        };
        let src = resolve_attachment_path(&root, &att.stored_path).map_err(|e| {
            Error::Internal(format!(
                "tenant {tenant}: attachment {} (workspace {}) invalid legacy path {:?}: {e}; \
                 set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                att.id, att.workspace_id, att.stored_path
            ))
        })?;
        let meta = tokio::fs::symlink_metadata(&src).await.map_err(|e| {
            Error::Internal(format!(
                "tenant {tenant}: unmigrated attachment {} (workspace {}, object_key IS NULL) \
                 missing local file {}: {e}; run migration on the host with legacy disk data \
                 or set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                att.id,
                att.workspace_id,
                src.display()
            ))
        })?;
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(Error::Internal(format!(
                "tenant {tenant}: unmigrated attachment {} legacy source {} is not a regular file; \
                 set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                att.id,
                src.display()
            )));
        }
        let (size, digest, sha_hex) = hash_file_streaming(src.clone()).await?;
        let size_i64 =
            i64::try_from(size).map_err(|_| Error::Internal("attachment size overflow".into()))?;
        let key = tenant_store
            .key(
                ObjectKind::Attachments,
                &[att.workspace_id.as_str(), &att.id],
            )
            .map_err(|e| Error::Internal(format!("build attachment object key: {e}")))?;
        put_file_idempotent(tenant_store, &key, &src, size, digest).await?;
        obj_store
            .set_attachment_object_pointer(&att.id, key.as_str(), &sha_hex, size_i64)
            .await?;
        migrated += 1;
    }
    Ok(migrated)
}

async fn verify_no_stray_attachments_in_dir(
    tenant: &str,
    store: &Store,
    ws_id: &WorkspaceId,
    root: &Path,
    att_dir: &Path,
) -> Result<()> {
    let mut rd = match tokio::fs::read_dir(att_dir).await {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => {
            return Err(Error::Internal(format!(
                "inspect legacy storage directory {}: {err}",
                att_dir.display()
            )));
        }
    };
    // Allow every file referenced by any attachment row for `ws_id` in Postgres
    // (including rows migrated during an earlier interrupted run before cleanup).
    let mut known_files: HashSet<PathBuf> = HashSet::new();
    for att in store.list_attachments(ws_id).await? {
        if let Ok(resolved) = resolve_attachment_path(root, &att.stored_path) {
            if let Some(canon) = canonicalize_best_effort(resolved.clone()).await {
                known_files.insert(canon);
            }
            known_files.insert(resolved);
        }
    }
    while let Some(entry) = rd.next_entry().await.map_err(|e| {
        Error::Internal(format!(
            "read legacy storage directory {}: {e}",
            att_dir.display()
        ))
    })? {
        let name = entry.file_name();
        if name == ".gitignore" {
            continue;
        }
        let path = entry.path();
        let canon = canonicalize_best_effort(path.clone()).await;
        let is_known =
            known_files.contains(&path) || canon.as_ref().is_some_and(|c| known_files.contains(c));
        if !is_known {
            return Err(Error::Internal(format!(
                "tenant {tenant}: non-empty {} contains unreferenced legacy entry {}; \
                 set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                att_dir.display(),
                path.display()
            )));
        }
    }
    Ok(())
}

async fn verify_no_stray_chief_attachments(
    tenant: &str,
    store: &Store,
    dir: &Path,
    chief_att_dir: &Path,
) -> Result<()> {
    let chief_root = dir.join("chief-cwd");
    verify_no_stray_attachments_in_dir(
        tenant,
        store,
        &WorkspaceId::chief(),
        &chief_root,
        chief_att_dir,
    )
    .await
}

async fn migrate_note_assets(
    tenant: &str,
    assets_dir: &Path,
    fence: &TenantFence,
    tenant_store: &TenantStore,
    obj_store: &TenantObjectStore,
) -> Result<usize> {
    let mut ws_entries = match tokio::fs::read_dir(assets_dir).await {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => {
            return Err(Error::Internal(format!(
                "inspect legacy storage directory {}: {err}",
                assets_dir.display()
            )));
        }
    };
    let mut ws_dirs: Vec<(String, PathBuf)> = Vec::new();
    while let Some(entry) = ws_entries.next_entry().await.map_err(|e| {
        Error::Internal(format!(
            "read legacy storage directory {}: {e}",
            assets_dir.display()
        ))
    })? {
        let path = entry.path();
        let meta = tokio::fs::symlink_metadata(&path).await.map_err(|e| {
            Error::Internal(format!("stat legacy asset entry {}: {e}", path.display()))
        })?;
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(Error::Internal(format!(
                "tenant {tenant}: non-empty {} contains unexpected non-directory entry {}; \
                 set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                assets_dir.display(),
                path.display()
            )));
        }
        let ws_name = entry.file_name().to_string_lossy().into_owned();
        validate_single_segment(&ws_name, "workspace")?;
        ws_dirs.push((ws_name, path));
    }
    ws_dirs.sort_by(|a, b| a.0.cmp(&b.0));

    let mut migrated = 0usize;
    for (ws_name, ws_path) in ws_dirs {
        let mut files: Vec<(String, PathBuf)> = Vec::new();
        let mut rd = tokio::fs::read_dir(&ws_path).await.map_err(|e| {
            Error::Internal(format!("read legacy asset dir {}: {e}", ws_path.display()))
        })?;
        while let Some(entry) = rd.next_entry().await.map_err(|e| {
            Error::Internal(format!("read legacy asset dir {}: {e}", ws_path.display()))
        })? {
            let path = entry.path();
            let meta = tokio::fs::symlink_metadata(&path).await.map_err(|e| {
                Error::Internal(format!("stat legacy asset {}: {e}", path.display()))
            })?;
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(Error::Internal(format!(
                    "tenant {tenant}: unexpected entry {} in legacy assets directory; \
                     set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                    path.display()
                )));
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".meta.json") {
                continue;
            }
            validate_single_segment(&name, "asset")?;
            files.push((name, path));
        }
        files.sort_by(|a, b| a.0.cmp(&b.0));

        let ws_id = WorkspaceId::from_string(ws_name.clone());
        for (asset_id, asset_path) in files {
            check_fenced(tenant, fence)?;
            let (size, digest, sha_hex) = hash_file_streaming(asset_path.clone()).await?;
            let size_i64 =
                i64::try_from(size).map_err(|_| Error::Internal("asset size overflow".into()))?;
            let sidecar = read_legacy_asset_sidecar(&ws_path, &asset_id).await;
            let mime_type = sidecar
                .mime_type
                .unwrap_or_else(|| mime_from_extension(&asset_id));
            let created_at = sidecar.created_at.unwrap_or_else(intent_core::now_iso);

            let key = tenant_store
                .key(ObjectKind::NoteAssets, &[&ws_name, &asset_id])
                .map_err(|e| Error::Internal(format!("build note asset object key: {e}")))?;
            put_file_idempotent(tenant_store, &key, &asset_path, size, digest).await?;

            let record = NoteAssetRecord {
                workspace_id: ws_id.clone(),
                asset_id: asset_id.clone(),
                mime_type,
                original_name: sidecar.original_name,
                size: size_i64,
                sha256: sha_hex.clone(),
                object_key: key.as_str().to_owned(),
                created_at,
            };
            if !obj_store.insert_note_asset(&record).await? {
                let existing = obj_store
                    .get_note_asset(&ws_id, &asset_id)
                    .await?
                    .ok_or_else(|| {
                        Error::Internal(format!(
                            "note_assets conflict for {ws_name}/{asset_id} but row disappeared"
                        ))
                    })?;
                if existing.object_key != key.as_str() || existing.sha256 != sha_hex {
                    return Err(Error::Internal(format!(
                        "note_assets row for {ws_name}/{asset_id} already exists with different \
                         pointer/sha256; refusing to overwrite"
                    )));
                }
            }
            migrated += 1;
        }
    }
    Ok(migrated)
}

#[derive(Default)]
struct LegacyAssetSidecar {
    mime_type: Option<String>,
    original_name: Option<String>,
    created_at: Option<String>,
}

async fn read_legacy_asset_sidecar(dir: &Path, asset_id: &str) -> LegacyAssetSidecar {
    let meta_path = dir.join(format!("{asset_id}.meta.json"));
    let Ok(meta) = tokio::fs::symlink_metadata(&meta_path).await else {
        return LegacyAssetSidecar::default();
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return LegacyAssetSidecar::default();
    }
    let Ok(raw) = tokio::fs::read_to_string(&meta_path).await else {
        return LegacyAssetSidecar::default();
    };
    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return LegacyAssetSidecar::default();
    };
    let str_field = |k: &str| {
        parsed
            .get(k)
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    };
    LegacyAssetSidecar {
        mime_type: str_field("mimeType"),
        original_name: str_field("originalName"),
        created_at: str_field("createdAt"),
    }
}

fn mime_from_extension(asset_id: &str) -> String {
    let ext = Path::new(asset_id)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("svg") => "image/svg+xml",
        Some("bmp") => "image/bmp",
        Some("tif" | "tiff") => "image/tiff",
        Some("mp4") => "video/mp4",
        Some("webm") => "video/webm",
        Some("pdf") => "application/pdf",
        Some("txt" | "log") => "text/plain",
        Some("md") => "text/markdown",
        Some("json") => "application/json",
        _ => "application/octet-stream",
    }
    .to_owned()
}

async fn migrate_app_bundles(
    tenant: &str,
    apps_dir: &Path,
    fence: &TenantFence,
    store: &Store,
    tenant_store: &TenantStore,
    app_records: &[String],
    app_object_sizes: &mut HashMap<(String, String, String), u64>,
) -> Result<usize> {
    let installed_app_ids: HashSet<String> = app_records
        .iter()
        .filter_map(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .filter_map(|v| {
            v.get("id")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
        .collect();

    // Reject unexpected non-directory entries or directories for unknown app IDs
    // directly under `<tenant_dir>/apps/`.
    match tokio::fs::read_dir(apps_dir).await {
        Ok(mut rd) => {
            while let Some(entry) = rd.next_entry().await.map_err(|e| {
                Error::Internal(format!(
                    "read legacy storage directory {}: {e}",
                    apps_dir.display()
                ))
            })? {
                let path = entry.path();
                let meta = tokio::fs::symlink_metadata(&path).await.map_err(|e| {
                    Error::Internal(format!("stat legacy app entry {}: {e}", path.display()))
                })?;
                if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                    return Err(Error::Internal(format!(
                        "tenant {tenant}: non-empty {} contains unexpected non-directory entry {}; \
                         set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                        apps_dir.display(),
                        path.display()
                    )));
                }
                let app_dir_name = entry.file_name().to_string_lossy().into_owned();
                if !installed_app_ids.contains(&app_dir_name) {
                    return Err(Error::Internal(format!(
                        "tenant {tenant}: non-empty {} contains unreferenced app directory {}; \
                         set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                        apps_dir.display(),
                        path.display()
                    )));
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(Error::Internal(format!(
                "inspect legacy storage directory {}: {err}",
                apps_dir.display()
            )));
        }
    }

    let mut migrated = 0usize;
    for raw_json in app_records {
        if !app_record_missing_bundle_files(raw_json) {
            continue;
        }
        check_fenced(tenant, fence)?;
        let mut val: serde_json::Value = serde_json::from_str(raw_json).map_err(|e| {
            Error::Internal(format!(
                "tenant {tenant}: invalid intent_app JSON awaiting bundleFiles migration: {e}"
            ))
        })?;
        let app_id = val
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::Internal(format!(
                    "tenant {tenant}: installed app record missing id during bundleFiles migration"
                ))
            })?
            .to_owned();
        validate_single_segment(&app_id, "app id")?;
        let bundle_hash = val
            .get("bundleHash")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::Internal(format!(
                    "tenant {tenant}: installed app {app_id} missing bundleHash during bundleFiles migration"
                ))
            })?
            .to_owned();
        let hash_hex = bundle_hash
            .strip_prefix("sha256:")
            .unwrap_or(&bundle_hash)
            .to_owned();
        validate_single_segment(&hash_hex, "app bundle hash")?;
        let installed_at = val
            .get("installedAt")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
            .map_or_else(intent_core::now_iso, ToOwned::to_owned);

        let bundle_dir = apps_dir.join(&app_id).join(&hash_hex);
        let collected = collect_bundle_dir_files(bundle_dir.clone())
            .await
            .map_err(|e| {
                Error::Internal(format!(
                    "tenant {tenant}: installed app {app_id} lacks bundleFiles and legacy bundle dir \
                     {} is missing or unreadable: {e}; run migration on the host with legacy disk \
                     data or set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                    bundle_dir.display()
                ))
            })?;
        if collected.is_empty() {
            return Err(Error::Internal(format!(
                "tenant {tenant}: installed app {app_id} lacks bundleFiles and legacy bundle dir \
                 {} is empty; set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                bundle_dir.display()
            )));
        }

        let mut bundle_files_map: BTreeMap<String, String> = BTreeMap::new();
        let mut unique_uploads: BTreeMap<String, ([u8; 32], u64, PathBuf)> = BTreeMap::new();
        for (rel_path, file_path) in collected {
            check_fenced(tenant, fence)?;
            let (size, digest, sha_hex) = hash_file_streaming(file_path.clone()).await?;
            bundle_files_map.insert(rel_path, sha_hex.clone());
            unique_uploads
                .entry(sha_hex)
                .or_insert((digest, size, file_path));
        }

        for (sha_hex, (digest, size, file_path)) in unique_uploads {
            check_fenced(tenant, fence)?;
            let key = tenant_store
                .key(ObjectKind::Apps, &[&app_id, &hash_hex, &sha_hex])
                .map_err(|e| Error::Internal(format!("build app bundle object key: {e}")))?;
            let uploaded_size =
                put_file_idempotent(tenant_store, &key, &file_path, size, digest).await?;
            app_object_sizes.insert((app_id.clone(), hash_hex.clone(), sha_hex), uploaded_size);
        }

        let obj = val.as_object_mut().ok_or_else(|| {
            Error::Internal(format!(
                "tenant {tenant}: installed app {app_id} record_json is not a JSON object"
            ))
        })?;
        obj.insert(
            "bundleFiles".to_owned(),
            serde_json::to_value(&bundle_files_map)
                .map_err(|e| Error::Internal(format!("serialize bundleFiles: {e}")))?,
        );
        let updated_json = serde_json::to_string(&val)
            .map_err(|e| Error::Internal(format!("serialize updated app record: {e}")))?;
        store
            .put_app_record(&app_id, &updated_json, &installed_at)
            .await?;
        migrated += 1;
    }
    Ok(migrated)
}

async fn collect_bundle_dir_files(root: PathBuf) -> Result<Vec<(String, PathBuf)>> {
    tokio::task::spawn_blocking(move || {
        let root_meta = std::fs::symlink_metadata(&root)
            .map_err(|e| Error::Internal(format!("stat {}: {e}", root.display())))?;
        if root_meta.file_type().is_symlink() || !root_meta.file_type().is_dir() {
            return Err(Error::Internal(format!(
                "{} is not a directory",
                root.display()
            )));
        }
        let mut out = Vec::new();
        let mut stack: Vec<(PathBuf, String)> = vec![(root, String::new())];
        while let Some((dir, prefix)) = stack.pop() {
            let entries = std::fs::read_dir(&dir)
                .map_err(|e| Error::Internal(format!("read_dir {}: {e}", dir.display())))?;
            for entry in entries {
                let entry = entry.map_err(|e| {
                    Error::Internal(format!("read_dir entry {}: {e}", dir.display()))
                })?;
                let path = entry.path();
                let meta = std::fs::symlink_metadata(&path)
                    .map_err(|e| Error::Internal(format!("stat {}: {e}", path.display())))?;
                if meta.file_type().is_symlink() {
                    return Err(Error::Internal(format!(
                        "symlink not permitted in app bundle: {}",
                        path.display()
                    )));
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                validate_single_segment(&name, "app bundle path")?;
                let rel = if prefix.is_empty() {
                    name
                } else {
                    format!("{prefix}/{name}")
                };
                if meta.file_type().is_dir() {
                    stack.push((path, rel));
                } else if meta.file_type().is_file() {
                    out.push((rel, path));
                }
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    })
    .await
    .map_err(|e| Error::Internal(format!("collect app bundle worker join error: {e}")))?
}

/// Exact inverse of `intent_svc_runtime::script_output_store::encode_segment`.
fn decode_script_segment(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%' {
            let hex = segment.get(i + 1..i + 3)?;
            let v = u8::from_str_radix(hex, 16).ok()?;
            if v.is_ascii_alphanumeric() || v == b'_' || v == b'-' || hex != format!("{v:02X}") {
                return None;
            }
            out.push(v);
            i += 3;
        } else if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
            out.push(b);
            i += 1;
        } else {
            return None;
        }
    }
    let id = String::from_utf8(out).ok()?;
    (!id.is_empty()).then_some(id)
}

async fn migrate_script_outputs(
    tenant: &str,
    script_output_dir: &Path,
    fence: &TenantFence,
    tenant_store: &TenantStore,
    obj_store: &TenantObjectStore,
) -> Result<usize> {
    let mut ws_dir_reader = match tokio::fs::read_dir(script_output_dir).await {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => {
            return Err(Error::Internal(format!(
                "inspect legacy storage directory {}: {err}",
                script_output_dir.display()
            )));
        }
    };
    let mut ws_dirs = Vec::new();
    while let Some(entry) = ws_dir_reader.next_entry().await.map_err(|e| {
        Error::Internal(format!(
            "read legacy storage directory {}: {e}",
            script_output_dir.display()
        ))
    })? {
        let path = entry.path();
        let meta = tokio::fs::symlink_metadata(&path).await.map_err(|e| {
            Error::Internal(format!(
                "stat legacy script-output entry {}: {e}",
                path.display()
            ))
        })?;
        let raw_seg = entry.file_name().to_string_lossy().into_owned();
        let Some(ws_id) = decode_script_segment(&raw_seg) else {
            return Err(Error::Internal(format!(
                "tenant {tenant}: non-empty {} contains unrecognized entry {}; \
                 set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                script_output_dir.display(),
                path.display()
            )));
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(Error::Internal(format!(
                "tenant {tenant}: non-empty {} contains unexpected non-directory entry {}; \
                 set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                script_output_dir.display(),
                path.display()
            )));
        }
        ws_dirs.push((ws_id, path));
    }
    ws_dirs.sort_by(|a, b| a.0.cmp(&b.0));

    let mut migrated = 0usize;
    for (ws_id_str, ws_path) in ws_dirs {
        let ws_id = WorkspaceId::from_string(ws_id_str.clone());
        let mut sc_rd = tokio::fs::read_dir(&ws_path).await.map_err(|e| {
            Error::Internal(format!(
                "read legacy script-output workspace dir {}: {e}",
                ws_path.display()
            ))
        })?;
        let mut sc_dirs = Vec::new();
        while let Some(entry) = sc_rd.next_entry().await.map_err(|e| {
            Error::Internal(format!(
                "read legacy script-output workspace dir {}: {e}",
                ws_path.display()
            ))
        })? {
            let path = entry.path();
            let meta = tokio::fs::symlink_metadata(&path)
                .await
                .map_err(|e| Error::Internal(format!("stat {}: {e}", path.display())))?;
            let raw_seg = entry.file_name().to_string_lossy().into_owned();
            let Some(script_id) = decode_script_segment(&raw_seg) else {
                return Err(Error::Internal(format!(
                    "tenant {tenant}: unrecognized script dir {} under script-output; \
                     set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                    path.display()
                )));
            };
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(Error::Internal(format!(
                    "tenant {tenant}: unexpected non-directory {} under script-output; \
                     set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                    path.display()
                )));
            }
            sc_dirs.push((script_id, path));
        }
        sc_dirs.sort_by(|a, b| a.0.cmp(&b.0));

        for (script_id, sc_path) in sc_dirs {
            let mut run_dir_reader = tokio::fs::read_dir(&sc_path).await.map_err(|e| {
                Error::Internal(format!(
                    "read legacy script-output dir {}: {e}",
                    sc_path.display()
                ))
            })?;
            let mut logs = Vec::new();
            while let Some(entry) = run_dir_reader.next_entry().await.map_err(|e| {
                Error::Internal(format!(
                    "read legacy script-output dir {}: {e}",
                    sc_path.display()
                ))
            })? {
                let path = entry.path();
                let meta = tokio::fs::symlink_metadata(&path)
                    .await
                    .map_err(|e| Error::Internal(format!("stat {}: {e}", path.display())))?;
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(Error::Internal(format!(
                        "tenant {tenant}: unexpected entry {} in legacy script-output; \
                         set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                        path.display()
                    )));
                }
                let fname = entry.file_name().to_string_lossy().into_owned();
                if fname.ends_with(".compact") {
                    continue;
                }
                let Some(run_seg) = fname.strip_suffix(".log") else {
                    return Err(Error::Internal(format!(
                        "tenant {tenant}: unrecognized file {} in legacy script-output; \
                         set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                        path.display()
                    )));
                };
                let Some(run_id) = decode_script_segment(run_seg) else {
                    return Err(Error::Internal(format!(
                        "tenant {tenant}: invalid run segment {} in legacy script-output; \
                         set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                        path.display()
                    )));
                };
                logs.push((run_id, path));
            }
            logs.sort_by(|a, b| a.0.cmp(&b.0));

            for (run_id, log_path) in logs {
                check_fenced(tenant, fence)?;
                let (local_size, digest, _sha_hex) = hash_file_streaming(log_path.clone()).await?;
                let row_bytes = i64::try_from(local_size)
                    .map_err(|_| Error::Internal("script output size overflow".into()))?;
                let ws_s3 = encode_s3_segment(&ws_id_str);
                let script_s3 = encode_s3_segment(&script_id);
                let run_s3 = encode_s3_segment(&run_id);
                // ObjectScriptOutputArchive::get_snapshot resolves `<row.seq>.log`;
                // using `seq = 1` + `1.log` guarantees exact read & delete parity.
                let key = tenant_store
                    .key(
                        ObjectKind::ScriptOutput,
                        &[&ws_s3, &script_s3, &run_s3, "1.log"],
                    )
                    .map_err(|e| Error::Internal(format!("build script output key: {e}")))?;

                if let Some(existing) = obj_store
                    .get_script_output_snapshot(&ws_id, &script_id, &run_id)
                    .await?
                {
                    verify_existing_script_snapshot(
                        tenant,
                        tenant_store,
                        &ws_s3,
                        &script_s3,
                        &run_s3,
                        &existing,
                        local_size,
                        row_bytes,
                        digest,
                    )
                    .await?;
                    migrated += 1;
                    continue;
                }

                put_file_idempotent(tenant_store, &key, &log_path, local_size, digest).await?;

                let record = ScriptOutputSnapshotRecord {
                    workspace_id: ws_id.clone(),
                    script_id: script_id.clone(),
                    run_id: run_id.clone(),
                    seq: 1,
                    bytes: row_bytes,
                    object_key: key.as_str().to_owned(),
                    updated_at: intent_core::now_iso(),
                };
                match obj_store.move_script_output_snapshot(&record).await? {
                    SnapshotPointerMove::Inserted | SnapshotPointerMove::Moved { .. } => {}
                    SnapshotPointerMove::Stale { current } => {
                        verify_existing_script_snapshot(
                            tenant,
                            tenant_store,
                            &ws_s3,
                            &script_s3,
                            &run_s3,
                            &current,
                            local_size,
                            row_bytes,
                            digest,
                        )
                        .await?;
                    }
                }
                migrated += 1;
            }
        }
    }
    Ok(migrated)
}

#[expect(
    clippy::too_many_arguments,
    reason = "verifies an existing script_output_snapshot row against local bytes and object store"
)]
async fn verify_existing_script_snapshot(
    tenant: &str,
    tenant_store: &TenantStore,
    ws_s3: &str,
    script_s3: &str,
    run_s3: &str,
    existing: &ScriptOutputSnapshotRecord,
    local_size: u64,
    row_bytes: i64,
    local_digest: [u8; 32],
) -> Result<()> {
    if existing.seq < 1 {
        return Err(Error::Internal(format!(
            "tenant {tenant}: existing script_output_snapshot for {}/{}/{} has invalid seq {}; \
             refusing to delete local log; set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
            existing.workspace_id, existing.script_id, existing.run_id, existing.seq
        )));
    }
    let existing_seg = format!("{}.log", existing.seq);
    let expected_key = tenant_store
        .key(
            ObjectKind::ScriptOutput,
            &[ws_s3, script_s3, run_s3, &existing_seg],
        )
        .map_err(|e| Error::Internal(format!("build existing script output key: {e}")))?;
    if existing.object_key != expected_key.as_str() || existing.bytes != row_bytes {
        return Err(Error::Internal(format!(
            "tenant {tenant}: existing script_output_snapshot for {}/{}/{} does not match local \
             legacy log (db key={:?} bytes={}, expected key={:?} bytes={}); refusing to delete \
             local log; set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
            existing.workspace_id,
            existing.script_id,
            existing.run_id,
            existing.object_key,
            existing.bytes,
            expected_key.as_str(),
            row_bytes
        )));
    }
    verify_stored_object(tenant_store, &expected_key, local_size, local_digest)
        .await
        .map_err(|e| {
            Error::Internal(format!(
                "tenant {tenant}: existing script_output_snapshot object for {}/{}/{} failed \
                 verification ({e}); refusing to delete local log; set \
                 {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                existing.workspace_id, existing.script_id, existing.run_id
            ))
        })
}

async fn verify_no_stray_workspace_dirs(
    tenant: &str,
    workspaces_dir: &Path,
    all_workspaces: &[Workspace],
) -> Result<()> {
    let mut rd = match tokio::fs::read_dir(workspaces_dir).await {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => {
            return Err(Error::Internal(format!(
                "inspect legacy storage directory {}: {err}",
                workspaces_dir.display()
            )));
        }
    };

    // Fail closed if any non-Deleted plain-folder workspace stores files inside
    // `<tenant_dir>/workspaces/` so Stage 7 never deletes non-git user data.
    for ws in all_workspaces {
        if ws.status == WorkspaceStatus::Deleted || !ws.plain_folder {
            continue;
        }
        for candidate in [ws.worktree_path.as_deref(), ws.repository_path.as_deref()]
            .into_iter()
            .flatten()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        {
            let path = Path::new(candidate);
            if path.starts_with(workspaces_dir) && dir_is_non_empty(path).await? {
                return Err(Error::Internal(format!(
                    "tenant {tenant}: plain-folder workspace {} has on-disk files in {} that \
                     cannot be migrated to git object storage; set \
                     {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                    ws.id,
                    path.display()
                )));
            }
        }
    }

    let mut allowed_top_names: HashSet<String> = HashSet::new();
    allowed_top_names.insert(".repo-cache".to_owned());
    // Legacy non-hydrated clones live under `<tenant_dir>/workspaces/clones/<target>`.
    // Allow `clones` so a crash after repo Tx 2 clears workspace paths can still
    // retry cleanly instead of tripping the stray-directory check.
    allowed_top_names.insert("clones".to_owned());
    for ws in all_workspaces {
        if ws.plain_folder && ws.status != WorkspaceStatus::Deleted {
            continue;
        }
        allowed_top_names.insert(ws.id.0.clone());
        for candidate in [ws.worktree_path.as_deref(), ws.repository_path.as_deref()]
            .into_iter()
            .flatten()
        {
            let p = Path::new(candidate);
            if let Ok(rel) = p.strip_prefix(workspaces_dir) {
                if let Some(first) = rel.components().next() {
                    allowed_top_names.insert(first.as_os_str().to_string_lossy().into_owned());
                }
            }
        }
    }

    while let Some(entry) = rd.next_entry().await.map_err(|e| {
        Error::Internal(format!(
            "read legacy storage directory {}: {e}",
            workspaces_dir.display()
        ))
    })? {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !allowed_top_names.contains(&name) {
            return Err(Error::Internal(format!(
                "tenant {tenant}: non-empty {} contains unrecognized legacy entry {}; \
                 set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
                workspaces_dir.display(),
                entry.path().display()
            )));
        }
    }
    Ok(())
}

struct DerivedRepoIdentity {
    provider: String,
    host: String,
    owner: String,
    name: String,
    hub_key: String,
    remote_url: String,
    default_branch: Option<String>,
}

async fn derive_repo_identity(
    repo_dir: &Path,
    ws: &Workspace,
    empty_hooks_dir: &Path,
) -> DerivedRepoIdentity {
    let mut origin_cmd = sanitized_git(empty_hooks_dir);
    origin_cmd
        .arg("-C")
        .arg(repo_dir)
        .args(["config", "--get", "remote.origin.url"]);
    let origin_url = run_git_output(origin_cmd, None)
        .await
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    let mut head_cmd = sanitized_git(empty_hooks_dir);
    head_cmd
        .arg("-C")
        .arg(repo_dir)
        .args(["symbolic-ref", "--short", "HEAD"]);
    let default_branch = run_git_output(head_cmd, None)
        .await
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    if let Some(url) = origin_url {
        if let Some(repo_ref) = GitRemoteUrl::parse(&url).and_then(|u| u.repo_slug()) {
            let host = url::Url::parse(&url)
                .ok()
                .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
                .or_else(|| GitRemoteUrl::parse(&url).map(|u| u.host().to_ascii_lowercase()))
                .unwrap_or_else(|| "github.com".to_owned());
            let provider = if host.contains("gitlab") {
                "gitlab".to_owned()
            } else {
                "github".to_owned()
            };
            let hub_key = format!("{host}/{}", repo_ref.identity_key());
            return DerivedRepoIdentity {
                provider,
                host,
                owner: repo_ref.owner,
                name: repo_ref.name,
                hub_key,
                remote_url: url,
                default_branch,
            };
        }
        let fallback_name = Path::new(&url)
            .file_stem()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("repo")
            .to_owned();
        let hub_key = format!("file/{}", url.trim_end_matches('/'));
        return DerivedRepoIdentity {
            provider: "github".to_owned(),
            host: "local".to_owned(),
            owner: "local".to_owned(),
            name: fallback_name,
            hub_key,
            remote_url: url,
            default_branch,
        };
    }

    if let (Some(owner), Some(name)) = (
        ws.repository_owner
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
        ws.repository_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) {
        let repo_ref = RepoRef::new(owner, name);
        let hub_key = format!("github.com/{}", repo_ref.identity_key());
        return DerivedRepoIdentity {
            provider: "github".to_owned(),
            host: "github.com".to_owned(),
            owner: owner.to_owned(),
            name: name.to_owned(),
            hub_key,
            remote_url: format!("https://github.com/{owner}/{name}.git"),
            default_branch,
        };
    }

    let mut common_cmd = sanitized_git(empty_hooks_dir);
    common_cmd.arg("-C").arg(repo_dir).args([
        "rev-parse",
        "--path-format=absolute",
        "--git-common-dir",
    ]);
    let common_dir = run_git_output(common_cmd, None)
        .await
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| repo_dir.to_string_lossy().into_owned());
    let name = repo_dir
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("repo")
        .to_owned();
    DerivedRepoIdentity {
        provider: "local".to_owned(),
        host: "local".to_owned(),
        owner: "local".to_owned(),
        name,
        hub_key: format!("local/{common_dir}"),
        remote_url: format!("file://{}", repo_dir.display()),
        default_branch,
    }
}

struct PackedMigrationPack {
    pack_sha: String,
    pack_path: PathBuf,
    idx_path: PathBuf,
    pack_size: u64,
    idx_size: u64,
    pack_sha256: [u8; 32],
    idx_sha256: [u8; 32],
    bytes: i64,
    objects: i64,
}

/// Returns `true` iff `<repo_dir>/.intent/.gitignore` is a regular,
/// non-symlink file whose contents match the daemon-generated boilerplate
/// [`intent_services::repo_config::REPO_INTENT_GITIGNORE`] verbatim.
async fn is_daemon_boilerplate_intent_gitignore(repo_dir: &Path) -> bool {
    let path = repo_dir.join(".intent").join(".gitignore");
    let Ok(meta) = tokio::fs::symlink_metadata(&path).await else {
        return false;
    };
    let expected = intent_services::repo_config::REPO_INTENT_GITIGNORE.as_bytes();
    if meta.file_type().is_symlink()
        || !meta.file_type().is_file()
        || meta.len() != expected.len() as u64
    {
        return false;
    }
    tokio::fs::read(&path)
        .await
        .is_ok_and(|bytes| bytes == expected)
}

fn format_entry_preview<S: AsRef<str>>(entries: &[S], limit: usize) -> String {
    let head = entries
        .iter()
        .take(limit)
        .map(AsRef::as_ref)
        .collect::<Vec<_>>()
        .join(", ");
    if entries.len() > limit {
        format!("{head} (+{} more)", entries.len() - limit)
    } else {
        head
    }
}

async fn check_workspace_clean_for_migration(
    tenant: &str,
    store: &Store,
    ws: &Workspace,
    repo_dir: &Path,
    empty_hooks_dir: &Path,
) -> Result<()> {
    let mut bare_cmd = sanitized_git(empty_hooks_dir);
    bare_cmd
        .arg("-C")
        .arg(repo_dir)
        .args(["rev-parse", "--is-bare-repository"]);
    let is_bare = run_git_output(bare_cmd, None)
        .await
        .ok()
        .is_some_and(|s| s.trim() == "true");
    if is_bare {
        return Ok(());
    }

    let mut status_cmd = sanitized_git(empty_hooks_dir);
    status_cmd.arg("-C").arg(repo_dir).args([
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        "--",
        ".",
        ":!.intent/attachments",
    ]);
    let status_out = run_git_output(status_cmd, None).await.map_err(|e| {
        Error::Internal(format!(
            "tenant {tenant}: inspect working tree status of workspace {} ({}): {e}; \
             set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
            ws.id,
            repo_dir.display()
        ))
    })?;

    // Pass `--directory` so ignored subtrees like `node_modules/` or `target/`
    // collapse to a single entry instead of enumerating every file inside.
    let mut ignored_cmd = sanitized_git(empty_hooks_dir);
    ignored_cmd.arg("-C").arg(repo_dir).args([
        "ls-files",
        "-z",
        "--others",
        "--ignored",
        "--exclude-standard",
        "--directory",
        "--",
        ".",
        ":!.intent/attachments",
    ]);
    let ignored_out = run_git_output(ignored_cmd, None).await.map_err(|e| {
        Error::Internal(format!(
            "tenant {tenant}: inspect ignored files of workspace {} ({}): {e}; \
             set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
            ws.id,
            repo_dir.display()
        ))
    })?;

    let mut raw_ignored: Vec<String> = Vec::new();
    for entry in ignored_out.split('\0').filter(|entry| !entry.is_empty()) {
        if entry == ".intent/attachments/" || entry == ".intent/attachments" {
            continue;
        }
        if entry == ".intent/" {
            // If `.gitignore` ignores `.intent/` wholesale, `--directory`
            // collapses it into `.intent/` before pathspec excludes
            // `.intent/attachments`. Inspect `.intent/` directly so daemon
            // attachments and verbatim `.intent/.gitignore` do not trip false
            // positives while any other ignored file in `.intent/` still fails.
            let mut intent_ignored_cmd = sanitized_git(empty_hooks_dir);
            intent_ignored_cmd.arg("-C").arg(repo_dir).args([
                "ls-files",
                "-z",
                "--others",
                "--ignored",
                "--exclude-standard",
                "--",
                ".intent",
                ":!.intent/attachments",
            ]);
            let intent_out = run_git_output(intent_ignored_cmd, None)
                .await
                .map_err(|e| {
                    Error::Internal(format!(
                        "tenant {tenant}: inspect ignored files under .intent of workspace {} ({}): \
                         {e}; set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk \
                         storage",
                        ws.id,
                        repo_dir.display()
                    ))
                })?;
            raw_ignored.extend(
                intent_out
                    .split('\0')
                    .filter(|sub| !sub.is_empty())
                    .map(str::to_owned),
            );
            continue;
        }
        raw_ignored.push(entry.to_owned());
    }

    let boilerplate_gitignore = if status_out.contains(".intent/.gitignore")
        || raw_ignored
            .iter()
            .any(|entry| entry == ".intent/.gitignore")
    {
        is_daemon_boilerplate_intent_gitignore(repo_dir).await
    } else {
        false
    };

    let dirty_entries: Vec<&str> = status_out
        .split('\0')
        .filter(|entry| !entry.is_empty())
        .filter(|entry| !(boilerplate_gitignore && *entry == "?? .intent/.gitignore"))
        .collect();
    if !dirty_entries.is_empty() {
        let preview = format_entry_preview(&dirty_entries, 5);
        return Err(Error::Internal(format!(
            "tenant {tenant}: workspace {} ({}) has uncommitted or untracked changes ({preview}); \
             refusing to migrate and delete legacy worktree; commit/stash changes or set \
             {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
            ws.id,
            repo_dir.display()
        )));
    }

    let ignored_entries: Vec<&str> = raw_ignored
        .iter()
        .map(String::as_str)
        .filter(|entry| !(boilerplate_gitignore && *entry == ".intent/.gitignore"))
        .collect();
    if !ignored_entries.is_empty() {
        let preview = format_entry_preview(&ignored_entries, 5);
        return Err(Error::Internal(format!(
            "tenant {tenant}: workspace {} ({}) has ignored local files ({preview}) that are not \
             stored in git; refusing to migrate and delete legacy worktree; back up/remove them \
             or set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy to keep serving on-disk storage",
            ws.id,
            repo_dir.display()
        )));
    }

    let ws_att_dir = repo_dir.join(".intent").join("attachments");
    verify_no_stray_attachments_in_dir(tenant, store, &ws.id, repo_dir, &ws_att_dir).await?;
    Ok(())
}

async fn is_git_ancestor(
    repo_dir: &Path,
    ancestor_oid: &str,
    descendant_oid: &str,
    empty_hooks_dir: &Path,
) -> bool {
    let mut cmd = sanitized_git(empty_hooks_dir);
    cmd.arg("-C")
        .arg(repo_dir)
        .args(["merge-base", "--is-ancestor", ancestor_oid, descendant_oid])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd.status().await.is_ok_and(|s| s.success())
}

async fn pack_legacy_repo(
    repo_dir: &Path,
    scratch_dir: &Path,
    empty_hooks_dir: &Path,
) -> Result<(Vec<(String, String)>, Option<PackedMigrationPack>)> {
    let mut refs_cmd = sanitized_git(empty_hooks_dir);
    refs_cmd
        .arg("-C")
        .arg(repo_dir)
        .args(["for-each-ref", "--format=%(objectname) %(refname)"]);
    let out = run_git_output(refs_cmd, None)
        .await
        .map_err(|e| Error::Internal(format!("list refs in {}: {e}", repo_dir.display())))?;
    let mut refs = Vec::new();
    for line in out.lines() {
        let Some((oid, name)) = line.split_once(' ') else {
            continue;
        };
        if !oid.is_empty() && !name.is_empty() {
            refs.push((name.to_owned(), oid.to_owned()));
        }
    }
    if refs.is_empty() {
        return Ok((refs, None));
    }

    tokio::fs::create_dir_all(scratch_dir).await.map_err(|e| {
        Error::Internal(format!(
            "create migration pack scratch dir {}: {e}",
            scratch_dir.display()
        ))
    })?;
    let base = scratch_dir.join("pack");
    let mut pack_cmd = sanitized_git(empty_hooks_dir);
    pack_cmd
        .arg("-C")
        .arg(repo_dir)
        .args(["pack-objects", "--revs", "--all", "--non-empty", "--quiet"])
        .arg(&base)
        .stdin(Stdio::null());
    let stdout = run_git_output(pack_cmd, None).await.map_err(|e| {
        Error::Internal(format!(
            "pack legacy repository {}: {e}",
            repo_dir.display()
        ))
    })?;
    let pack_sha = stdout.trim().to_owned();
    if pack_sha.is_empty() {
        return Ok((refs, None));
    }

    let pack_path = scratch_dir.join(format!("pack-{pack_sha}.pack"));
    let idx_path = scratch_dir.join(format!("pack-{pack_sha}.idx"));
    let count_path = pack_path.clone();
    let objects = i64::from(
        tokio::task::spawn_blocking(move || read_pack_object_count(&count_path))
            .await
            .map_err(|e| Error::Internal(format!("pack count worker join error: {e}")))?
            .map_err(|e| Error::Internal(format!("read migrated pack object count: {e}")))?,
    );
    let (pack_size, pack_sha256, _) = hash_file_streaming(pack_path.clone()).await?;
    let (idx_size, idx_sha256, _) = hash_file_streaming(idx_path.clone()).await?;
    let bytes = i64::try_from(pack_size.saturating_add(idx_size))
        .map_err(|_| Error::Internal("migrated pack size overflow".into()))?;

    Ok((
        refs,
        Some(PackedMigrationPack {
            pack_sha,
            pack_path,
            idx_path,
            pack_size,
            idx_size,
            pack_sha256,
            idx_sha256,
            bytes,
            objects,
        }),
    ))
}

async fn upload_migration_pack(
    tenant_store: &TenantStore,
    repo_id: &str,
    pack: &PackedMigrationPack,
) -> Result<()> {
    let p_key = pack_key(tenant_store, repo_id, &pack.pack_sha, PackKind::Pack)
        .map_err(|e| Error::Internal(format!("build repo pack key: {e}")))?;
    let i_key = pack_key(tenant_store, repo_id, &pack.pack_sha, PackKind::Idx)
        .map_err(|e| Error::Internal(format!("build repo idx key: {e}")))?;
    put_file_idempotent(
        tenant_store,
        &p_key,
        &pack.pack_path,
        pack.pack_size,
        pack.pack_sha256,
    )
    .await?;
    put_file_idempotent(
        tenant_store,
        &i_key,
        &pack.idx_path,
        pack.idx_size,
        pack.idx_sha256,
    )
    .await?;
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "merges sibling workspace refs and pack into a shared repository without losing commits"
)]
async fn merge_into_existing_repo(
    tenant: &str,
    ref_store: &PostgresRefStore,
    tenant_store: &TenantStore,
    repo_id: &str,
    ws_id: &WorkspaceId,
    repo_dir: &Path,
    empty_hooks_dir: &Path,
    lease_epoch: i64,
    refs: &[(String, String)],
    pack: Option<&PackedMigrationPack>,
) -> Result<()> {
    let obj_tenant = tenant_store.tenant();
    if let Some(p) = pack {
        upload_migration_pack(tenant_store, repo_id, p).await?;
    }

    let live_packs = ref_store
        .list_live_packs(obj_tenant, repo_id)
        .await
        .map_err(|e| Error::Internal(format!("list live packs for {repo_id}: {e}")))?;
    let new_packs: Vec<NewRepositoryPack> = pack
        .filter(|p| !live_packs.iter().any(|lp| lp.pack_sha == p.pack_sha))
        .map(|p| NewRepositoryPack {
            pack_sha: p.pack_sha.clone(),
            bytes: p.bytes,
            objects: p.objects,
            generation: 0,
        })
        .into_iter()
        .collect();

    let existing_refs = ref_store
        .list_refs_by_prefix(obj_tenant, repo_id, "")
        .await
        .map_err(|e| Error::Internal(format!("list existing refs for {repo_id}: {e}")))?;
    let existing_map: HashMap<String, String> = existing_refs
        .into_iter()
        .map(|r| (r.name, r.target))
        .collect();
    let mut planned_targets: HashMap<String, String> = existing_map.clone();
    let mut ref_updates: Vec<RefUpdate> = Vec::new();

    for (name, incoming_oid) in refs {
        if let Some(existing_oid) = existing_map.get(name) {
            if existing_oid == incoming_oid {
                continue;
            }
            if name.starts_with("refs/intent/ws/") {
                return Err(Error::Internal(format!(
                    "tenant {tenant}: conflicting workspace ref {name} while merging workspace \
                     {ws_id} into repository {repo_id} (existing {existing_oid}, incoming \
                     {incoming_oid}); set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy"
                )));
            }
            if is_git_ancestor(repo_dir, existing_oid, incoming_oid, empty_hooks_dir).await {
                planned_targets.insert(name.clone(), incoming_oid.clone());
                ref_updates.push(RefUpdate {
                    name: name.clone(),
                    expected: RefExpectation::Exact(existing_oid.clone()),
                    new_target: Some(incoming_oid.clone()),
                });
            } else {
                // Divergent sibling ref (or unknown ancestry): keep the existing
                // ref untouched and preserve this workspace's target under a
                // deterministic workspace-scoped ref so no commit is ever lost.
                let preserved = format!("refs/intent/ws/{}/migrated/{name}", ws_id.0);
                if let Some(prev) = planned_targets.get(&preserved) {
                    if prev == incoming_oid {
                        continue;
                    }
                    return Err(Error::Internal(format!(
                        "tenant {tenant}: conflicting preserved ref {preserved} while merging \
                         workspace {ws_id} into repository {repo_id} (existing {prev}, incoming \
                         {incoming_oid}); set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy"
                    )));
                }
                planned_targets.insert(preserved.clone(), incoming_oid.clone());
                ref_updates.push(RefUpdate {
                    name: preserved,
                    expected: RefExpectation::Absent,
                    new_target: Some(incoming_oid.clone()),
                });
            }
        } else {
            if let Some(prev) = planned_targets.get(name) {
                if prev == incoming_oid {
                    continue;
                }
                return Err(Error::Internal(format!(
                    "tenant {tenant}: duplicate conflicting ref {name} while migrating workspace \
                     {ws_id}; set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy"
                )));
            }
            planned_targets.insert(name.clone(), incoming_oid.clone());
            ref_updates.push(RefUpdate {
                name: name.clone(),
                expected: RefExpectation::Absent,
                new_target: Some(incoming_oid.clone()),
            });
        }
    }

    if !ref_updates.is_empty() || !new_packs.is_empty() {
        match ref_store
            .commit_push(
                obj_tenant,
                repo_id,
                lease_epoch,
                &new_packs,
                None,
                &ref_updates,
            )
            .await
            .map_err(|e| {
                Error::Internal(format!("commit migrated repo state for {repo_id}: {e}"))
            })? {
            CommitPushOutcome::Applied => {}
            CommitPushOutcome::Conflict(conflict) => {
                return Err(Error::Internal(format!(
                    "ref conflict while migrating repository {repo_id}: {conflict:?}"
                )));
            }
            CommitPushOutcome::QuotaExceeded { used_bytes } => {
                return Err(Error::Internal(format!(
                    "unexpected byte quota exceeded ({used_bytes}) during repo migration"
                )));
            }
        }
    }
    Ok(())
}

enum WorkspaceMigrationPlan<'a> {
    RetiredDeadPath(&'a Workspace),
    LiveRepo(&'a Workspace, PathBuf),
}

struct PreparedHubRepoMigration<'a> {
    plans: Vec<WorkspaceMigrationPlan<'a>>,
    migrate_scratch: PathBuf,
    empty_hooks_dir: Option<PathBuf>,
}

async fn prepare_hub_repo_migration<'a>(
    tenant: &str,
    store: &Store,
    dir: &Path,
    scratch: &Path,
    fence: &TenantFence,
    unmigrated_workspaces: &'a [Workspace],
) -> Result<PreparedHubRepoMigration<'a>> {
    let migrate_scratch = scratch.join("migrate-repos");
    if unmigrated_workspaces.is_empty() {
        return Ok(PreparedHubRepoMigration {
            plans: Vec::new(),
            migrate_scratch,
            empty_hooks_dir: None,
        });
    }

    // Pre-pass 1: separate `Retired` workspaces whose checkouts were already
    // deleted by retirement from workspaces with live on-disk checkouts.
    let mut plans: Vec<WorkspaceMigrationPlan<'a>> =
        Vec::with_capacity(unmigrated_workspaces.len());
    let mut has_live_repos = false;
    for ws in unmigrated_workspaces {
        check_fenced(tenant, fence)?;
        let mut candidate = workspace_worktree_path(ws)
            .unwrap_or_else(|| dir.join("workspaces").join(ws.id.as_str()));
        if ws.status == WorkspaceStatus::Retired {
            let exists = tokio::fs::try_exists(&candidate).await.map_err(|e| {
                Error::Internal(format!(
                    "tenant {tenant}: inspect retired workspace {} path {}: {e}",
                    ws.id,
                    candidate.display()
                ))
            })?;
            if !exists {
                let fallback_repo = ws
                    .repository_path
                    .as_deref()
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .map(PathBuf::from)
                    .filter(|p| p != &candidate);
                let fallback_exists = match fallback_repo {
                    Some(ref repo_path) => tokio::fs::try_exists(repo_path).await.map_err(|e| {
                        Error::Internal(format!(
                            "tenant {tenant}: inspect retired workspace {} repository_path {}: {e}",
                            ws.id,
                            repo_path.display()
                        ))
                    })?,
                    None => false,
                };
                if let (Some(repo_path), true) = (fallback_repo, fallback_exists) {
                    candidate = repo_path;
                } else {
                    plans.push(WorkspaceMigrationPlan::RetiredDeadPath(ws));
                    continue;
                }
            }
        }
        has_live_repos = true;
        plans.push(WorkspaceMigrationPlan::LiveRepo(ws, candidate));
    }

    let empty_hooks_dir = if has_live_repos {
        if !crate::repos::InProcessReposTransport::git_available() {
            return Err(Error::Internal(format!(
                "tenant {tenant}: {} workspace(s) require legacy git repository migration, but `git` \
                 is not on PATH; run migration on a host with git and legacy disk data or set \
                 {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                unmigrated_workspaces.len()
            )));
        }
        tokio::fs::create_dir_all(&migrate_scratch)
            .await
            .map_err(|e| {
                Error::Internal(format!(
                    "create repo migration scratch {}: {e}",
                    migrate_scratch.display()
                ))
            })?;
        Some(
            ensure_empty_hooks_dir(&migrate_scratch)
                .map_err(|e| Error::Internal(format!("create empty git hooks dir: {e}")))?,
        )
    } else {
        None
    };

    // Pre-pass 2: validate EVERY live checkout exists and is clean (no staged,
    // unstaged, untracked, ignored, or unreferenced attachment files) BEFORE
    // any A7 or repository mutation so a dirty workspace fails closed cleanly.
    if let Some(hooks_dir) = empty_hooks_dir.as_deref() {
        for plan in &plans {
            let WorkspaceMigrationPlan::LiveRepo(ws, candidate) = plan else {
                continue;
            };
            check_fenced(tenant, fence)?;
            let mut verify_cmd = sanitized_git(hooks_dir);
            verify_cmd
                .arg("-C")
                .arg(candidate)
                .args(["rev-parse", "--git-common-dir"]);
            if run_git_output(verify_cmd, None).await.is_err() {
                return Err(Error::Internal(format!(
                    "tenant {tenant}: workspace {} has repo_id IS NULL and legacy git repository \
                     {} is missing or unreadable on this host; run migration on the host with \
                     legacy disk data or set {ORCHESTRATOR_STORAGE_MODE_ENV}=legacy",
                    ws.id,
                    candidate.display()
                )));
            }
            check_workspace_clean_for_migration(tenant, store, ws, candidate, hooks_dir).await?;
        }
    }

    Ok(PreparedHubRepoMigration {
        plans,
        migrate_scratch,
        empty_hooks_dir,
    })
}

async fn execute_hub_repo_migration(
    tenant: &str,
    pool: &PgPool,
    lease_epoch: i64,
    fence: &TenantFence,
    tenant_store: &TenantStore,
    obj_store: &TenantObjectStore,
    prepared: PreparedHubRepoMigration<'_>,
) -> Result<usize> {
    if prepared.plans.is_empty() {
        return Ok(0);
    }

    let has_live_repos = prepared.empty_hooks_dir.is_some();
    let migrate_scratch = prepared.migrate_scratch;
    let empty_hooks_dir = prepared.empty_hooks_dir;
    let ref_store = PostgresRefStore::new(RepositoryStore::new(pool.clone()));
    let obj_tenant = tenant_store.tenant();
    let mut migrated = 0usize;

    for plan in prepared.plans {
        check_fenced(tenant, fence)?;
        let (ws, candidate) = match plan {
            WorkspaceMigrationPlan::RetiredDeadPath(ws) => {
                let _ = obj_store.clear_retired_workspace_paths(&ws.id).await?;
                migrated += 1;
                continue;
            }
            WorkspaceMigrationPlan::LiveRepo(ws, candidate) => (ws, candidate),
        };
        let hooks_dir = empty_hooks_dir.as_deref().ok_or_else(|| {
            Error::Internal("missing empty hooks dir for live repo migration".into())
        })?;

        let identity = derive_repo_identity(&candidate, ws, hooks_dir).await;
        let ws_pack_scratch =
            migrate_scratch.join(format!("pack-{}", uuid::Uuid::new_v4().simple()));
        let (refs, pack) = pack_legacy_repo(&candidate, &ws_pack_scratch, hooks_dir).await?;

        // Tx 1: stream-upload pack from `ws_pack_scratch` and commit repository
        // + pack + refs via PostgresRefStore under `lease_epoch`. Keep the
        // scratch pack files on disk until Tx 1 completes.
        let tx1_result: Result<String> = async {
            if let Some(existing) = ref_store
                .get_repository_by_hub_key(obj_tenant, &identity.hub_key)
                .await
                .map_err(|e| Error::Internal(format!("lookup repo by hub_key: {e}")))?
            {
                merge_into_existing_repo(
                    tenant,
                    &ref_store,
                    tenant_store,
                    &existing.repo_id,
                    &ws.id,
                    &candidate,
                    hooks_dir,
                    lease_epoch,
                    &refs,
                    pack.as_ref(),
                )
                .await?;
                Ok(existing.repo_id)
            } else {
                let new_repo_id = uuid::Uuid::new_v4().to_string();
                if let Some(ref p) = pack {
                    upload_migration_pack(tenant_store, &new_repo_id, p).await?;
                }
                let pack_rows: Vec<NewRepositoryPack> = pack
                    .as_ref()
                    .map(|p| NewRepositoryPack {
                        pack_sha: p.pack_sha.clone(),
                        bytes: p.bytes,
                        objects: p.objects,
                        generation: 0,
                    })
                    .into_iter()
                    .collect();
                let ensure = EnsureRepository {
                    repo_id: new_repo_id.clone(),
                    provider: identity.provider,
                    host: identity.host,
                    owner: identity.owner,
                    name: identity.name,
                    hub_key: identity.hub_key,
                    remote_url: identity.remote_url,
                    default_branch: identity.default_branch,
                };
                match ref_store
                    .create_repository_with_initial_state(
                        obj_tenant,
                        &ensure,
                        None,
                        lease_epoch,
                        &pack_rows,
                        None,
                        &refs,
                    )
                    .await
                    .map_err(|e| Error::Internal(format!("create migrated repository: {e}")))?
                {
                    CreateRepoWithStateOutcome::Created(rec) => Ok(rec.repo_id),
                    CreateRepoWithStateOutcome::Existing(existing) => {
                        merge_into_existing_repo(
                            tenant,
                            &ref_store,
                            tenant_store,
                            &existing.repo_id,
                            &ws.id,
                            &candidate,
                            hooks_dir,
                            lease_epoch,
                            &refs,
                            pack.as_ref(),
                        )
                        .await?;
                        Ok(existing.repo_id)
                    }
                    CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos } => {
                        Err(Error::Internal(format!(
                            "unexpected repo quota exceeded ({active_repos}) during migration"
                        )))
                    }
                    CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes } => {
                        Err(Error::Internal(format!(
                            "unexpected byte quota exceeded ({used_bytes}) during migration"
                        )))
                    }
                }
            }
        }
        .await;

        let _ = tokio::fs::remove_dir_all(&ws_pack_scratch).await;
        let repo_id = tx1_result?;

        // Tx 2: update `workspace.repo_id` and clear `repository_path` /
        // `worktree_path` through `Store::begin_write()` under `tenant_writer`.
        check_fenced(tenant, fence)?;
        let _ = obj_store
            .attach_workspace_repo_and_clear_paths(&ws.id, &repo_id)
            .await?;
        migrated += 1;
    }

    if has_live_repos {
        let _ = tokio::fs::remove_dir_all(&migrate_scratch).await;
    }
    Ok(migrated)
}

async fn compute_live_app_bundle_bytes(
    tenant_store: &TenantStore,
    app_records: &[String],
    known_sizes: &HashMap<(String, String, String), u64>,
) -> Result<u64> {
    let mut unique: BTreeSet<(String, String, String)> = BTreeSet::new();
    for raw in app_records {
        let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) else {
            continue;
        };
        let Some(app_id) = val.get("id").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let Some(bundle_hash) = val.get("bundleHash").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let hash_hex = bundle_hash.strip_prefix("sha256:").unwrap_or(bundle_hash);
        let Some(files) = val
            .get("bundleFiles")
            .and_then(serde_json::Value::as_object)
        else {
            continue;
        };
        for sha_val in files.values() {
            if let Some(sha) = sha_val.as_str() {
                unique.insert((app_id.to_owned(), hash_hex.to_owned(), sha.to_owned()));
            }
        }
    }

    let mut total: u64 = 0;
    for triple in unique {
        if let Some(&sz) = known_sizes.get(&triple) {
            total = total.saturating_add(sz);
        } else {
            let key = tenant_store
                .key(ObjectKind::Apps, &[&triple.0, &triple.1, &triple.2])
                .map_err(|e| Error::Internal(format!("build app key for usage reconcile: {e}")))?;
            let meta = tenant_store.head(&key).await.map_err(|e| {
                Error::Internal(format!("head app object {key} for usage reconcile: {e}"))
            })?;
            total = total.saturating_add(meta.size);
        }
    }
    Ok(total)
}

async fn remove_dir_if_exists(path: &Path) -> Result<()> {
    match tokio::fs::remove_dir_all(path).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(Error::Internal(format!(
            "remove migrated legacy directory {}: {err}",
            path.display()
        ))),
    }
}

async fn prune_empty_dir(path: &Path) {
    let _ = tokio::fs::remove_dir(path).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_worktree_path_falls_back_when_worktree_is_empty_or_whitespace() {
        let ws = Workspace {
            id: WorkspaceId::from_string("ws-empty-wt".to_owned()),
            worktree_path: Some("   ".to_owned()),
            repository_path: Some("/data/workspaces/ws-empty-wt/repo".to_owned()),
            ..Default::default()
        };
        assert_eq!(
            workspace_worktree_path(&ws),
            Some(PathBuf::from("/data/workspaces/ws-empty-wt/repo"))
        );
        assert!(workspace_has_legacy_paths(&ws));

        let empty_wt = Workspace {
            worktree_path: Some(String::new()),
            repository_path: Some("/data/workspaces/ws-empty-wt/repo".to_owned()),
            ..ws.clone()
        };
        assert_eq!(
            workspace_worktree_path(&empty_wt),
            Some(PathBuf::from("/data/workspaces/ws-empty-wt/repo"))
        );

        let plain = Workspace {
            plain_folder: true,
            ..ws.clone()
        };
        assert!(!workspace_has_legacy_paths(&plain));

        let deleted = Workspace {
            status: WorkspaceStatus::Deleted,
            ..ws.clone()
        };
        assert!(!workspace_has_legacy_paths(&deleted));

        let retired = Workspace {
            status: WorkspaceStatus::Retired,
            ..ws
        };
        assert!(workspace_has_legacy_paths(&retired));
    }
}
