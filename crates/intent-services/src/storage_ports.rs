//! Storage ports for tenant-owned blobs (A7 design §2.3):
//!
//! - [`AttachmentBlobs`] — workspace attachments (placed directly or copied
//!   from a workspace home)
//! - [`AssetBlobs`] — note assets, workspace status images, and published
//!   remote-agent artifacts
//! - [`AppBundles`] — installed Intent app library bundles
//! - [`ScriptOutputArchive`] — live script output storage plus durable
//!   cross-failover snapshots
//!
//! Each port follows the feature-port style (`Send + Sync + 'static`,
//! [`BoxFuture`] for async methods, no `Services` handle held inside) and has
//! a **local** implementation wrapping today's on-disk layout with no behaviour
//! change. Cloud tenants swap in object-store-backed implementations at
//! composition (`intentd-server::serve::tenant_services`) in later A7 steps.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use intent_core::blob::{BlobStorage, LocalBlobStorage};
use intent_core::{BoxFuture, Error, Result, WorkspaceId};

pub use crate::file_ops::AttachmentSource;

/// Subdirectory under a daemon or tenant data dir for live script output logs.
const SCRIPT_OUTPUT_DIR: &str = "script-output";

// ---------------------------------------------------------------------------
// AttachmentBlobs
// ---------------------------------------------------------------------------

/// Outcome of placing a new attachment via [`AttachmentBlobs::place`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacedAttachmentBlob {
    /// Workspace-relative path (`.intent/attachments/<name>`).
    pub path: String,
    /// Collision-safe sanitized basename.
    pub file_name: String,
    /// Byte length written.
    pub size: u64,
}

/// Port for workspace attachment bytes (A7 design §2.3, §3.1).
pub trait AttachmentBlobs: Send + Sync + 'static {
    /// Place a new attachment payload for `workspace_id`, returning its
    /// collision-safe relative path, sanitized file name, and byte size.
    ///
    /// # Errors
    /// When the payload cannot be validated or written, or (on local storage)
    /// when `root` is absent/empty.
    fn place<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        root: Option<&'a str>,
        file_name: &'a str,
        source: &'a crate::file_ops::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<PlacedAttachmentBlob>>;

    /// Keep a server-side copy of an attachment already placed on a workspace
    /// home at `stored_path` under `attachment_id`.
    ///
    /// Returns `Ok(true)` when a copy was persisted (and the caller should
    /// record the registry row), or `Ok(false)` when no local root exists to
    /// hold a local copy.
    ///
    /// # Errors
    /// When the copy cannot be written.
    fn keep_home_copy<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        attachment_id: &'a str,
        root: Option<&'a str>,
        stored_path: &'a str,
        source: &'a crate::file_ops::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<bool>>;

    /// Best-effort rollback of a blob placed by [`Self::place`] when registry
    /// insertion fails.
    fn delete_placed<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        root: Option<&'a str>,
        stored_path: &'a str,
    ) -> BoxFuture<'a, ()>;
}

/// Local-disk [`AttachmentBlobs`] wrapping `file_ops::place_attachment` and
/// the home-placement copy under `<root>/.intent/attachments/`.
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalAttachmentBlobs;

impl AttachmentBlobs for LocalAttachmentBlobs {
    fn place<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        root: Option<&'a str>,
        file_name: &'a str,
        source: &'a crate::file_ops::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<PlacedAttachmentBlob>> {
        Box::pin(async move {
            let root = root.filter(|r| !r.is_empty()).ok_or_else(|| {
                Error::Internal("workspace has no resolved filesystem root".to_string())
            })?;
            // The exclusion contract (monorepo#1948) rides on the default
            // `.intent/.gitignore` (ignore everything except config.json), so
            // make sure the directory + gitignore exist before placing.
            // `place_attachment` additionally drops an ignore-all `.gitignore`
            // inside `attachments/` to cover repos with a customized
            // `.intent/.gitignore`.
            crate::repo_config::ensure_intent_dir(Path::new(root)).await?;
            let result =
                crate::file_ops::place_attachment(root, file_name, source).map_err(|e| {
                    // Surface placement failures in the daemon log so field
                    // reports are diagnosable without a client-side trace
                    // (monorepo#2144).
                    tracing::warn!(
                        workspace = %workspace_id.as_str(),
                        file_name = %file_name,
                        error = %e,
                        "file.placeAttachment failed"
                    );
                    e
                })?;
            Ok(PlacedAttachmentBlob {
                path: result["path"].as_str().unwrap_or_default().to_string(),
                file_name: result["fileName"].as_str().unwrap_or(file_name).to_string(),
                size: result["size"].as_u64().unwrap_or_default(),
            })
        })
    }

    fn keep_home_copy<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        _attachment_id: &'a str,
        root: Option<&'a str>,
        stored_path: &'a str,
        source: &'a crate::file_ops::AttachmentSource<'a>,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let Some(root) = root.filter(|r| !r.is_empty()) else {
                return Ok(false);
            };
            crate::repo_config::ensure_intent_dir(Path::new(root)).await?;
            let target = crate::file_ops::resolve_within(root, stored_path)?;
            if let Some(dir) = target.parent() {
                tokio::fs::create_dir_all(dir)
                    .await
                    .map_err(|e| Error::Internal(format!("keep the attachment: {e}")))?;
                let marker = dir.join(".gitignore");
                if tokio::fs::metadata(&marker).await.is_err() {
                    tokio::fs::write(&marker, "*\n")
                        .await
                        .map_err(|e| Error::Internal(format!("keep the attachment: {e}")))?;
                }
            }
            match source {
                crate::file_ops::AttachmentSource::Bytes(bytes) => {
                    tokio::fs::write(&target, bytes)
                        .await
                        .map_err(|e| Error::Internal(format!("keep the attachment: {e}")))?;
                }
                crate::file_ops::AttachmentSource::CopyFrom(from) => {
                    tokio::fs::copy(from, &target)
                        .await
                        .map_err(|e| Error::Internal(format!("keep the attachment: {e}")))?;
                }
            }
            Ok(true)
        })
    }

    fn delete_placed<'a>(
        &'a self,
        _workspace_id: &'a WorkspaceId,
        root: Option<&'a str>,
        stored_path: &'a str,
    ) -> BoxFuture<'a, ()> {
        let path = root
            .filter(|r| !r.is_empty())
            .map(|r| Path::new(r).join(stored_path));
        Box::pin(async move {
            if let Some(path) = path {
                let _ = std::fs::remove_file(path);
            }
        })
    }
}

// ---------------------------------------------------------------------------
// AssetBlobs
// ---------------------------------------------------------------------------

/// Outcome of [`AssetBlobs::save`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedAssetBlob {
    pub asset_id: String,
    /// On local storage, the absolute filesystem path; on cloud storage (O6),
    /// the `workspace-asset://` URL.
    pub path: String,
}

/// Complete asset payload and metadata returned by [`AssetBlobs::read`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetBlobData {
    pub asset_id: String,
    pub bytes: Vec<u8>,
    pub mime_type: String,
    pub original_name: Option<String>,
}

/// Byte window and metadata returned by [`AssetBlobs::read_chunk`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetBlobChunk {
    pub asset_id: String,
    pub bytes: Vec<u8>,
    pub total_size: u64,
    pub mime_type: String,
    pub original_name: Option<String>,
}

/// Port for note assets, workspace status images, and published remote-agent
/// artifacts (A7 design §2.3, §3.2).
pub trait AssetBlobs: Send + Sync + 'static {
    /// Whether asset storage is configured for reads and writes.
    fn is_configured(&self) -> bool;

    /// Persist `bytes` under `workspace_id` using `base_asset_id` (adding a
    /// collision suffix if needed) along with its sidecar/row metadata.
    ///
    /// # Errors
    /// When storage is unconfigured or the write fails.
    fn save<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        base_asset_id: &'a str,
        bytes: Vec<u8>,
        original_name: Option<String>,
        mime_type: String,
        created_at: String,
    ) -> BoxFuture<'a, Result<SavedAssetBlob>>;

    /// Read the complete bytes and metadata for `asset_id` in `workspace_id`.
    ///
    /// # Errors
    /// When storage is unconfigured or the asset cannot be read.
    fn read<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
    ) -> BoxFuture<'a, Result<AssetBlobData>>;

    /// Read the byte window `[offset, offset + length)` and metadata for
    /// `asset_id` in `workspace_id`.
    ///
    /// # Errors
    /// When storage is unconfigured or the asset cannot be read.
    fn read_chunk<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
        offset: u64,
        length: u64,
    ) -> BoxFuture<'a, Result<AssetBlobChunk>>;
}

/// Local-disk [`AssetBlobs`] wrapping `note_ops` under `<assets_root>/<ws>/`.
#[derive(Debug, Default, Clone)]
pub struct LocalAssetBlobs {
    root: Option<PathBuf>,
}

impl LocalAssetBlobs {
    /// Local asset store rooted at `root` (`None` when unconfigured).
    #[must_use]
    pub fn new(root: Option<PathBuf>) -> Self {
        Self { root }
    }

    /// Unconfigured local asset store: every operation returns the standard
    /// `"asset storage is not configured"` error.
    #[must_use]
    pub fn unconfigured() -> Self {
        Self { root: None }
    }
}

impl AssetBlobs for LocalAssetBlobs {
    fn is_configured(&self) -> bool {
        self.root.is_some()
    }

    fn save<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        base_asset_id: &'a str,
        bytes: Vec<u8>,
        original_name: Option<String>,
        mime_type: String,
        created_at: String,
    ) -> BoxFuture<'a, Result<SavedAssetBlob>> {
        let root = self.root.clone();
        let ws_id = workspace_id.0.clone();
        let base_asset_id = base_asset_id.to_owned();
        Box::pin(async move {
            let root =
                root.ok_or_else(|| Error::Internal("asset storage is not configured".to_string()))?;
            tokio::task::spawn_blocking(move || -> Result<SavedAssetBlob> {
                let dir = crate::note_ops::resolve_asset_dir(&root, &ws_id)?;
                let (asset_id, path) = crate::note_ops::write_asset_and_metadata(
                    &dir,
                    &base_asset_id,
                    &bytes,
                    original_name.as_deref(),
                    &mime_type,
                    &created_at,
                )?;
                Ok(SavedAssetBlob {
                    asset_id,
                    path: path.to_string_lossy().into_owned(),
                })
            })
            .await
            .map_err(|e| Error::Internal(format!("asset save task failed: {e}")))?
        })
    }

    fn read<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
    ) -> BoxFuture<'a, Result<AssetBlobData>> {
        let root = self.root.clone();
        let ws_id = workspace_id.0.clone();
        let asset_id = asset_id.to_owned();
        Box::pin(async move {
            let root =
                root.ok_or_else(|| Error::Internal("asset storage is not configured".to_string()))?;
            tokio::task::spawn_blocking(move || -> Result<AssetBlobData> {
                let path = crate::note_ops::resolve_asset_path(&root, &ws_id, &asset_id)?;
                let bytes = std::fs::read(&path)
                    .map_err(|e| Error::Internal(format!("Failed to read asset: {e}")))?;
                let meta = crate::note_ops::read_asset_metadata(&path, &asset_id);
                let mime_type = meta
                    .mime_type
                    .unwrap_or_else(|| crate::note_ops::mime_from_extension(&asset_id));
                Ok(AssetBlobData {
                    asset_id,
                    bytes,
                    mime_type,
                    original_name: meta.original_name,
                })
            })
            .await
            .map_err(|e| Error::Internal(format!("note.readAsset task failed: {e}")))?
        })
    }

    fn read_chunk<'a>(
        &'a self,
        workspace_id: &'a WorkspaceId,
        asset_id: &'a str,
        offset: u64,
        length: u64,
    ) -> BoxFuture<'a, Result<AssetBlobChunk>> {
        let root = self.root.clone();
        let ws_id = workspace_id.0.clone();
        let asset_id = asset_id.to_owned();
        Box::pin(async move {
            let root =
                root.ok_or_else(|| Error::Internal("asset storage is not configured".to_string()))?;
            tokio::task::spawn_blocking(move || -> Result<AssetBlobChunk> {
                use std::io::{Read as _, Seek as _};

                let path = crate::note_ops::resolve_asset_path(&root, &ws_id, &asset_id)?;
                let meta = crate::note_ops::read_asset_metadata(&path, &asset_id);
                let mime_type = meta
                    .mime_type
                    .unwrap_or_else(|| crate::note_ops::mime_from_extension(&asset_id));
                let md = std::fs::metadata(&path)
                    .map_err(|e| Error::Internal(format!("Failed to read asset: {e}")))?;
                if md.is_dir() {
                    return Err(Error::InvalidParams(format!(
                        "asset is a directory: {asset_id}"
                    )));
                }
                let total_size = md.len();
                let len = if offset >= total_size {
                    0
                } else {
                    usize::try_from((total_size - offset).min(length)).expect("value fits in usize")
                };
                let mut bytes = vec![0u8; len];
                if len > 0 {
                    let mut file = std::fs::File::open(&path)
                        .map_err(|e| Error::Internal(format!("Failed to read asset: {e}")))?;
                    file.seek(std::io::SeekFrom::Start(offset))
                        .map_err(|e| Error::Internal(format!("Failed to read asset: {e}")))?;
                    file.read_exact(&mut bytes)
                        .map_err(|e| Error::Internal(format!("Failed to read asset: {e}")))?;
                }
                Ok(AssetBlobChunk {
                    asset_id,
                    bytes,
                    total_size,
                    mime_type,
                    original_name: meta.original_name,
                })
            })
            .await
            .map_err(|e| Error::Internal(format!("note.readAssetChunk task failed: {e}")))?
        })
    }
}

// ---------------------------------------------------------------------------
// AppBundles
// ---------------------------------------------------------------------------

/// One file inside an app bundle persisted via [`AppBundles`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppBundleFile {
    /// Bundle-relative path (`/` separators).
    pub path: String,
    pub bytes: Vec<u8>,
}

/// Port for installed Intent app library bundles (A7 design §2.3, §3.3).
pub trait AppBundles: Send + Sync + 'static {
    /// Persist all files of an app bundle identified by `(app_id, bundle_hash)`.
    /// Idempotent when the same `(app_id, bundle_hash)` is already stored.
    ///
    /// # Errors
    /// When the bundle cannot be written.
    fn write_bundle<'a>(
        &'a self,
        app_id: &'a str,
        bundle_hash: &'a str,
        files: Vec<AppBundleFile>,
    ) -> BoxFuture<'a, Result<()>>;

    /// Read one file `path` from the installed bundle `(app_id, bundle_hash)`.
    /// Returns `Ok(None)` when the file does not exist or breaks path rules.
    ///
    /// # Errors
    /// When the storage backend fails to serve the read.
    fn read_file<'a>(
        &'a self,
        app_id: &'a str,
        bundle_hash: &'a str,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>>;

    /// Best-effort removal of a superseded bundle hash after a replace.
    fn delete_bundle<'a>(&'a self, app_id: &'a str, bundle_hash: &'a str) -> BoxFuture<'a, ()>;

    /// Best-effort removal of all bundles for an uninstalled app.
    fn delete_app<'a>(&'a self, app_id: &'a str) -> BoxFuture<'a, ()>;
}

/// Local-disk [`AppBundles`] wrapping `app_ops::bundle::{write_bundle,
/// read_installed}` under `<apps_root>/<app_id>/<hash_hex>/`.
#[derive(Debug, Clone)]
pub struct LocalAppBundles {
    root: PathBuf,
}

impl LocalAppBundles {
    /// Local app-bundle store rooted at `root` (`<data_dir>/apps`).
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    fn app_dir(&self, app_id: &str) -> PathBuf {
        self.root.join(app_id)
    }

    fn bundle_dir(&self, app_id: &str, bundle_hash: &str) -> PathBuf {
        self.app_dir(app_id)
            .join(crate::app_ops::bundle::hash_hex(bundle_hash))
    }
}

impl Default for LocalAppBundles {
    fn default() -> Self {
        Self::new(crate::app_ops::default_apps_root())
    }
}

impl AppBundles for LocalAppBundles {
    fn write_bundle<'a>(
        &'a self,
        app_id: &'a str,
        bundle_hash: &'a str,
        files: Vec<AppBundleFile>,
    ) -> BoxFuture<'a, Result<()>> {
        let target = self.bundle_dir(app_id, bundle_hash);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || -> Result<()> {
                // The directory is named by the hash of exactly these bytes, so
                // an existing one (a same-hash replace) already holds them.
                if target.is_dir() {
                    return Ok(());
                }
                let bundle = crate::app_ops::bundle::Bundle {
                    files: files
                        .into_iter()
                        .map(|f| crate::app_ops::bundle::BundleFile {
                            path: f.path,
                            bytes: f.bytes,
                        })
                        .collect(),
                    signature: None,
                    hash: String::new(),
                    size_bytes: 0,
                };
                crate::app_ops::bundle::write_bundle(&bundle, &target)
                    .map_err(|e| Error::Internal(format!("app bundle write failed: {e}")))
            })
            .await
            .map_err(|e| Error::Internal(format!("bundle write task failed: {e}")))?
        })
    }

    fn read_file<'a>(
        &'a self,
        app_id: &'a str,
        bundle_hash: &'a str,
        path: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        let dir = self.bundle_dir(app_id, bundle_hash);
        let read_path = path.to_owned();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                crate::app_ops::bundle::read_installed(&dir, &read_path)
            })
            .await
            .map_err(|e| Error::Internal(format!("bundle read task failed: {e}")))
        })
    }

    fn delete_bundle<'a>(&'a self, app_id: &'a str, bundle_hash: &'a str) -> BoxFuture<'a, ()> {
        let dir = self.bundle_dir(app_id, bundle_hash);
        Box::pin(async move {
            let _ = tokio::task::spawn_blocking(move || std::fs::remove_dir_all(dir)).await;
        })
    }

    fn delete_app<'a>(&'a self, app_id: &'a str) -> BoxFuture<'a, ()> {
        let dir = crate::app_ops::bundle::is_app_id(app_id).then(|| self.app_dir(app_id));
        Box::pin(async move {
            if let Some(dir) = dir {
                let _ = tokio::task::spawn_blocking(move || std::fs::remove_dir_all(dir)).await;
            }
        })
    }
}

// ---------------------------------------------------------------------------
// ScriptOutputArchive
// ---------------------------------------------------------------------------

/// Port for per-run script output logs and cross-failover snapshots
/// (A7 design §2.3, §3.4).
pub trait ScriptOutputArchive: Send + Sync + 'static {
    /// Local [`BlobStorage`] backing live append writers (under
    /// `<data_dir>/script-output` for local tenants, or under
    /// `<tenant>/scratch/script-output` for server tenants).
    fn live_storage(&self) -> Arc<dyn BlobStorage>;

    /// Upload a compacted snapshot of a run's output log to durable archive
    /// storage (no-op for local storage where the live log is already durable).
    ///
    /// # Errors
    /// When the archive upload fails.
    fn put_snapshot<'a>(
        &'a self,
        workspace_id: &'a str,
        script_id: &'a str,
        run_id: &'a str,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<()>>;

    /// Fetch the latest archived snapshot for a run when no local live log
    /// exists (for example after holder failover). Returns `Ok(None)` for
    /// local storage or when no snapshot exists.
    ///
    /// # Errors
    /// When the archive read fails.
    fn get_snapshot<'a>(
        &'a self,
        workspace_id: &'a str,
        script_id: &'a str,
        run_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>>;

    /// Delete archived snapshots for one run (no-op for local storage).
    ///
    /// # Errors
    /// When the archive delete fails.
    fn delete_run<'a>(
        &'a self,
        workspace_id: &'a str,
        script_id: &'a str,
        run_id: &'a str,
    ) -> BoxFuture<'a, Result<()>>;

    /// Delete archived snapshots for all runs of a script (no-op for local
    /// storage).
    ///
    /// # Errors
    /// When the archive delete fails.
    fn delete_script<'a>(
        &'a self,
        workspace_id: &'a str,
        script_id: &'a str,
    ) -> BoxFuture<'a, Result<()>>;

    /// Delete archived snapshots for an entire workspace (no-op for local
    /// storage).
    ///
    /// # Errors
    /// When the archive delete fails.
    fn delete_workspace<'a>(&'a self, workspace_id: &'a str) -> BoxFuture<'a, Result<()>>;
}

/// Local-disk [`ScriptOutputArchive`]: live logs live under
/// `<data_dir>/script-output` via [`LocalBlobStorage`] and snapshot/archive
/// operations are no-ops because the local log is already durable.
#[derive(Debug, Clone)]
pub struct LocalScriptOutputArchive {
    data_dir: PathBuf,
}

impl LocalScriptOutputArchive {
    /// Local script output archive rooted at `<data_dir>/script-output`.
    #[must_use]
    pub fn new(data_dir: PathBuf) -> Self {
        Self { data_dir }
    }
}

impl Default for LocalScriptOutputArchive {
    fn default() -> Self {
        Self::new(std::env::temp_dir())
    }
}

impl ScriptOutputArchive for LocalScriptOutputArchive {
    fn live_storage(&self) -> Arc<dyn BlobStorage> {
        Arc::new(LocalBlobStorage::new(self.data_dir.join(SCRIPT_OUTPUT_DIR)))
    }

    fn put_snapshot<'a>(
        &'a self,
        _workspace_id: &'a str,
        _script_id: &'a str,
        _run_id: &'a str,
        _bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn get_snapshot<'a>(
        &'a self,
        _workspace_id: &'a str,
        _script_id: &'a str,
        _run_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>>> {
        Box::pin(async { Ok(None) })
    }

    fn delete_run<'a>(
        &'a self,
        _workspace_id: &'a str,
        _script_id: &'a str,
        _run_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn delete_script<'a>(
        &'a self,
        _workspace_id: &'a str,
        _script_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn delete_workspace<'a>(&'a self, _workspace_id: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_attachment_blobs_places_keeps_and_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let ws = WorkspaceId::from_string("ws-1".to_string());
        let blobs = LocalAttachmentBlobs;

        let placed = blobs
            .place(
                &ws,
                Some(root),
                "hello.txt",
                &crate::file_ops::AttachmentSource::Bytes(b"payload"),
            )
            .await
            .unwrap();
        assert_eq!(placed.file_name, "hello.txt");
        assert_eq!(placed.path, ".intent/attachments/hello.txt");
        assert_eq!(placed.size, 7);
        assert_eq!(
            std::fs::read(dir.path().join(&placed.path)).unwrap(),
            b"payload"
        );

        blobs.delete_placed(&ws, Some(root), &placed.path).await;
        assert!(!dir.path().join(&placed.path).exists());

        let kept = blobs
            .keep_home_copy(
                &ws,
                "att-1",
                Some(root),
                ".intent/attachments/from-home.txt",
                &crate::file_ops::AttachmentSource::Bytes(b"home-bytes"),
            )
            .await
            .unwrap();
        assert!(kept);
        assert_eq!(
            std::fs::read(dir.path().join(".intent/attachments/from-home.txt")).unwrap(),
            b"home-bytes"
        );

        assert!(!blobs
            .keep_home_copy(
                &ws,
                "att-2",
                None,
                ".intent/attachments/ignored.txt",
                &crate::file_ops::AttachmentSource::Bytes(b"x"),
            )
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn local_asset_blobs_saves_reads_and_windows_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let ws = WorkspaceId::from_string("ws-asset".to_string());
        let unconfigured = LocalAssetBlobs::unconfigured();
        assert!(!unconfigured.is_configured());
        assert!(unconfigured.read(&ws, "x.png").await.is_err());

        let blobs = LocalAssetBlobs::new(Some(dir.path().to_path_buf()));
        assert!(blobs.is_configured());
        let saved = blobs
            .save(
                &ws,
                "sample.png",
                b"0123456789".to_vec(),
                Some("orig.png".to_string()),
                "image/png".to_string(),
                "2026-12-22T00:00:00Z".to_string(),
            )
            .await
            .unwrap();
        assert_eq!(saved.asset_id, "sample.png");

        let read = blobs.read(&ws, &saved.asset_id).await.unwrap();
        assert_eq!(read.bytes, b"0123456789");
        assert_eq!(read.mime_type, "image/png");
        assert_eq!(read.original_name.as_deref(), Some("orig.png"));

        let chunk = blobs.read_chunk(&ws, &saved.asset_id, 3, 4).await.unwrap();
        assert_eq!(chunk.bytes, b"3456");
        assert_eq!(chunk.total_size, 10);
    }

    #[tokio::test]
    async fn local_app_bundles_writes_reads_and_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let bundles = LocalAppBundles::new(dir.path().to_path_buf());
        let files = vec![AppBundleFile {
            path: "index.html".to_string(),
            bytes: b"<h1>hi</h1>".to_vec(),
        }];
        bundles
            .write_bundle("demo-app", "sha256:abcdef", files)
            .await
            .unwrap();
        let got = bundles
            .read_file("demo-app", "sha256:abcdef", "index.html")
            .await
            .unwrap();
        assert_eq!(got.as_deref(), Some(b"<h1>hi</h1>".as_slice()));

        bundles.delete_bundle("demo-app", "sha256:abcdef").await;
        assert_eq!(
            bundles
                .read_file("demo-app", "sha256:abcdef", "index.html")
                .await
                .unwrap(),
            None
        );

        bundles
            .write_bundle(
                "demo-app",
                "sha256:123456",
                vec![AppBundleFile {
                    path: "a.txt".to_string(),
                    bytes: b"a".to_vec(),
                }],
            )
            .await
            .unwrap();
        bundles.delete_app("demo-app").await;
        assert!(!dir.path().join("demo-app").exists());
    }

    #[tokio::test]
    async fn local_script_output_archive_exposes_live_storage_and_noop_archive() {
        let dir = tempfile::tempdir().unwrap();
        let archive = LocalScriptOutputArchive::new(dir.path().to_path_buf());
        let root = archive
            .live_storage()
            .display_path(&intent_core::blob::BlobKey::root());
        assert_eq!(root, dir.path().join("script-output"));
        archive
            .put_snapshot("ws", "sc", "run", b"hi".to_vec())
            .await
            .unwrap();
        assert_eq!(archive.get_snapshot("ws", "sc", "run").await.unwrap(), None);
        archive.delete_run("ws", "sc", "run").await.unwrap();
        archive.delete_script("ws", "sc").await.unwrap();
        archive.delete_workspace("ws").await.unwrap();
    }
}
