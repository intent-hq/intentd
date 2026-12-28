//! Binary media streaming service logic (PROTOCOL §1.5, §2.8, §5.9; `mediaStream: 1`).
//!
//! Resolves workspace files (local disk, S3 object-backed attachments, or remote
//! `workspace.home` executors) and saved note assets (local disk or S3), enforces
//! membership, containment, MIME allowlist, magic-byte active-content guard, and
//! manages the tenant's HMAC ticket signing authority.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::UNIX_EPOCH;

use intent_core::media::{
    file_etag, has_active_content_signature, media_mime_from_extension, MediaOpen, MediaSource,
    MediaStreamMeta, MediaStreamRange, MAX_MEDIA_STREAM_BYTES, UNSUPPORTED_MEDIA_TYPE_CODE,
};
use intent_core::{Error, Result, WorkspaceGitRootId, WorkspaceId};

use crate::{file_ops, Services};

/// Signing and verification key material for `/media/<ticket>` HMAC tokens.
///
/// Standalone daemons use a process-ephemeral 32-byte random key; multi-tenant
/// servers install keys derived from the shared `SecretKeyring` so `intentd-router`
/// can verify cloud tickets at the edge with zero DB round-trips.
#[derive(Clone)]
pub struct MediaTicketAuthority {
    inner: Arc<RwLock<MediaTicketKeys>>,
}

struct MediaTicketKeys {
    tenant_id: String,
    active_key_id: String,
    keys: HashMap<String, [u8; 32]>,
}

impl MediaTicketAuthority {
    /// Ephemeral process-local authority backed by 256 bits of CSPRNG entropy.
    #[must_use]
    pub fn ephemeral() -> Self {
        let mut key = [0u8; 32];
        let a = uuid::Uuid::new_v4();
        let b = uuid::Uuid::new_v4();
        key[..16].copy_from_slice(a.as_bytes());
        key[16..].copy_from_slice(b.as_bytes());
        let mut keys = HashMap::new();
        keys.insert("ephemeral".to_owned(), key);
        Self {
            inner: Arc::new(RwLock::new(MediaTicketKeys {
                tenant_id: "default".to_owned(),
                active_key_id: "ephemeral".to_owned(),
                keys,
            })),
        }
    }

    /// Replace the tenant id and verification/signing keys (used by
    /// `intentd-server` when mounting a tenant backed by `SecretKeyring`).
    pub fn install(
        &self,
        tenant_id: String,
        active_key_id: String,
        keys: HashMap<String, [u8; 32]>,
    ) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.tenant_id = tenant_id;
        guard.active_key_id = active_key_id;
        guard.keys = keys;
    }

    #[must_use]
    pub fn tenant_id(&self) -> String {
        self.inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tenant_id
            .clone()
    }

    #[must_use]
    pub fn signing_key(&self) -> (String, [u8; 32]) {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = guard
            .keys
            .get(&guard.active_key_id)
            .copied()
            .unwrap_or([0u8; 32]);
        (guard.active_key_id.clone(), key)
    }

    #[must_use]
    pub fn verify_key(&self, key_id: &str) -> Option<[u8; 32]> {
        self.inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys
            .get(key_id)
            .copied()
    }
}

impl Services {
    /// Install tenant-scoped keyring-derived HMAC keys for `/media/<ticket>`.
    pub fn install_media_ticket_authority(
        &self,
        tenant_id: String,
        active_key_id: String,
        keys: HashMap<String, [u8; 32]>,
    ) {
        self.media_ticket_authority
            .install(tenant_id, active_key_id, keys);
    }

    /// Validate caller membership, containment, MIME allowlist, active-content
    /// signature, and size cap for `media.mintTicket`.
    ///
    /// # Errors
    /// Returns an error when the caller is not a workspace member, the path or
    /// asset does not exist, fails containment, exceeds the size cap, or is not
    /// an allowlisted safe media format.
    pub async fn media_inspect_source(
        &self,
        workspace_id: &WorkspaceId,
        source: &MediaSource,
    ) -> Result<MediaStreamMeta> {
        let opened = self
            .media_open_source(workspace_id, source, None, false)
            .await?;
        Ok(opened.meta().clone())
    }

    /// Open a workspace file or note asset for binary HTTP `Range` streaming.
    ///
    /// # Errors
    /// Returns an error when membership, containment, MIME, active-content, or
    /// backing-storage checks fail.
    pub async fn media_open_source(
        &self,
        workspace_id: &WorkspaceId,
        source: &MediaSource,
        range: Option<MediaStreamRange>,
        include_body: bool,
    ) -> Result<MediaOpen> {
        self.require_member(workspace_id).await?;
        match source {
            MediaSource::Asset { asset_id } => {
                let normalized = crate::note_ops::parse_asset_id(asset_id)?;
                self.asset_blobs()
                    .open_media_stream(workspace_id, &normalized, range, include_body)
                    .await
            }
            MediaSource::File { path, git_root_id } => {
                self.media_open_file(
                    workspace_id,
                    path,
                    git_root_id.as_deref(),
                    range,
                    include_body,
                )
                .await
            }
        }
    }

    async fn media_open_file(
        &self,
        workspace_id: &WorkspaceId,
        path: &str,
        git_root_id: Option<&str>,
        range: Option<MediaStreamRange>,
        include_body: bool,
    ) -> Result<MediaOpen> {
        let mime_type = media_mime_from_extension(path).ok_or_else(|| {
            Error::InvalidParams(format!(
                "{UNSUPPORTED_MEDIA_TYPE_CODE}: unsupported media type for {path}"
            ))
        })?;
        let git_root = git_root_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(WorkspaceGitRootId::from);

        // 1. Check remote `workspace.home` routing (matching `home_routing.rs`).
        if let Some(home) = self.store.get_workspace_home(workspace_id).await? {
            if home.node_id.is_some() || home.cloud_machine_id.is_some() {
                let blobs = self.attachment_blobs();
                let is_attachment =
                    git_root.is_none() && file_ops::is_safe_attachment_rel_path(path);
                let serve_from_s3 =
                    blobs.is_object_backed() && home.node_id.is_none() && is_attachment;
                if !serve_from_s3 {
                    // Check orchestrator-local mirror for fresh attachments when attached.
                    let workspace = self.store.get_workspace(workspace_id).await?;
                    let worktree = crate::git_ops::worktree_path(&workspace);
                    let mut params = serde_json::Map::new();
                    params.insert("path".into(), serde_json::Value::String(path.to_owned()));
                    if let Some(id) = &git_root {
                        params.insert(
                            "gitRootId".into(),
                            serde_json::Value::String(id.as_str().to_owned()),
                        );
                    }
                    let use_local_mirror = if let Some(wt) = worktree.as_deref() {
                        self.orchestrator_holds_attachment_for_call(
                            workspace_id,
                            &home,
                            wt,
                            "file.readChunk",
                            &params,
                        )
                        .await
                    } else {
                        false
                    };
                    if !use_local_mirror {
                        let root_rel = match (worktree.as_deref(), git_root.as_ref()) {
                            (Some(wt), Some(_)) => self
                                .home_root_path(&workspace, wt, &params)
                                .await?
                                .map(|(_, rel)| rel),
                            _ => None,
                        };
                        let port = self.feature_remote_launch_port();
                        return port
                            .home_media_open(
                                self,
                                &home,
                                workspace_id,
                                path,
                                root_rel.as_deref(),
                                range,
                                include_body,
                            )
                            .await;
                    }
                }
            }
        }

        // 2. Cloud S3-backed attachments (detached home or direct cloud attachment).
        let blobs = self.attachment_blobs();
        if blobs.is_object_backed() && git_root.is_none() {
            if let Some(norm) = file_ops::normalize_attachment_rel_path(path) {
                if let Some(record) = self
                    .store
                    .get_attachment_by_stored_path(workspace_id, &norm)
                    .await?
                {
                    return blobs
                        .open_media_stream(workspace_id, None, &record, range, include_body)
                        .await;
                }
                return Err(Error::Internal(format!("file not found: {path}")));
            }
        }

        // 3. Local workspace checkout file.
        let root = self
            .resolve_file_read_root(workspace_id, None, git_root.as_ref())
            .await?;
        let path_owned = path.to_owned();
        let mime_owned = mime_type.to_owned();
        tokio::task::spawn_blocking(move || {
            inspect_local_media_file(&root, &path_owned, &mime_owned)
        })
        .await
        .map_err(|e| Error::Internal(format!("media file inspect task failed: {e}")))?
    }
}

/// Validate a local workspace file against containment, regular-file check,
/// size cap, and active-content signature, returning [`MediaOpen::LocalFile`].
///
/// # Errors
/// Returns an error when the root is empty, the path escapes `root`, the target
/// is missing or not a regular file, exceeds the size cap, or carries an active
/// content signature.
pub fn inspect_local_media_file(root: &str, rel_path: &str, mime_type: &str) -> Result<MediaOpen> {
    use std::io::Read as _;

    if root.is_empty() {
        return Err(Error::Internal(
            "access denied: empty workspace root".to_owned(),
        ));
    }
    let full = file_ops::resolve_within(root, rel_path)?;
    let md =
        std::fs::metadata(&full).map_err(|e| Error::Internal(format!("file not found: {e}")))?;
    if !md.is_file() {
        return Err(Error::InvalidParams(format!(
            "path is not a regular file: {rel_path}"
        )));
    }
    let size = md.len();
    if size > MAX_MEDIA_STREAM_BYTES {
        return Err(Error::InvalidParams(format!(
            "file exceeds {MAX_MEDIA_STREAM_BYTES} byte streaming limit"
        )));
    }
    if size > 0 {
        let mut f = std::fs::File::open(&full)
            .map_err(|e| Error::Internal(format!("file open failed: {e}")))?;
        let mut prefix = [0u8; 64];
        let n = f
            .read(&mut prefix)
            .map_err(|e| Error::Internal(format!("file read failed: {e}")))?;
        if has_active_content_signature(&prefix[..n]) {
            return Err(Error::InvalidParams(format!(
                "{UNSUPPORTED_MEDIA_TYPE_CODE}: active content signature rejected"
            )));
        }
    }
    let (mtime_secs, mtime_nanos) = md
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or((0, 0), |d| (d.as_secs(), d.subsec_nanos()));
    let canonical_resource = Path::new(rel_path).to_string_lossy().replace('\\', "/");
    Ok(MediaOpen::LocalFile {
        path: full,
        meta: MediaStreamMeta {
            mime_type: mime_type.to_owned(),
            size,
            etag: file_etag(mtime_secs, mtime_nanos, size),
            immutable: false,
            canonical_resource,
        },
    })
}
