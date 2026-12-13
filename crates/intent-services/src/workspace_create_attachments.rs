//! Creation-time attachments for single-RPC `workspace.create` (§5.1 / §5.9,
//! `workspaceCreateAtomic: 1`).
//!
//! Pre-side-effect preparation validates every entry (fileName, kind, exact
//! single source, host-execution check for `sourcePath`, base64 decoding,
//! pre-uploaded `workspace-create` upload claim + SHA-256 verification, 30 MiB
//! aggregate image cap, and remote prompt link-frame budget) BEFORE any
//! workspace directory, git checkout, DB row, or event is created.
//!
//! Post-insert placement writes every prepared attachment into the new
//! workspace's attachment registry (`.intent/attachments/` + `attachments`
//! table) and returns canonical `fileBlocks` / `imageBlocks` carrying
//! daemon-minted `attachmentId` references — keeping transcripts constant-size
//! and eliminating post-create `file.placeAttachment` / `agent.sendMessage`
//! follow-ups across local, remote runners, and orchestrator deployments.

use std::collections::HashSet;
use std::path::PathBuf;

use base64::Engine as _;
use intent_core::{
    Error, Result, WorkspaceCreateAttachment, WorkspaceCreateAttachmentKind, WorkspaceId,
};
use serde_json::{json, Value};

use crate::attachment_upload::{WorkspaceCreateUploadClaim, ATTACHMENT_UPLOAD_MAX_TOTAL_BYTES};
use crate::Services;

pub(crate) enum PreparedAttachmentSource {
    Bytes(Vec<u8>),
    CopyFrom(PathBuf),
    Upload(WorkspaceCreateUploadClaim),
}

pub(crate) struct PreparedCreateAttachment {
    pub(crate) kind: WorkspaceCreateAttachmentKind,
    pub(crate) file_name: String,
    pub(crate) mime_type: Option<String>,
    pub(crate) source: PreparedAttachmentSource,
}

#[derive(Default)]
pub(crate) struct PreparedCreateAttachments {
    pub(crate) items: Vec<PreparedCreateAttachment>,
}

impl PreparedCreateAttachments {
    pub(crate) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

pub(crate) struct PlacedCreateAttachments {
    pub(crate) file_blocks: Vec<Value>,
    pub(crate) image_blocks: Vec<Value>,
}

/// Merge newly placed blocks onto an optional existing JSON array of blocks
/// (preserving existing caller reference blocks first, then placed blocks).
pub(crate) fn merge_placed_blocks(existing: Option<Value>, placed: Vec<Value>) -> Option<Value> {
    if placed.is_empty() {
        return existing;
    }
    let mut out = match existing {
        Some(Value::Array(arr)) => arr,
        _ => Vec::new(),
    };
    out.extend(placed);
    Some(Value::Array(out))
}

impl Services {
    /// Validate and prepare creation-time attachments pre-side-effect.
    ///
    /// Runs BEFORE any workspace checkout, DB insert, or event. When
    /// `is_remote_agent` is true, also checks `ensure_fits_remote_prompt`
    /// across `prompt_text`, `existing_image_blocks`, and all image
    /// attachments here so oversized image payloads fail `-32602` cleanly
    /// without stranding a workspace row.
    pub(crate) async fn prepare_create_attachments(
        &self,
        method: &str,
        raw: Option<Vec<WorkspaceCreateAttachment>>,
        is_remote_agent: bool,
        existing_image_blocks: Option<&Value>,
        prompt_text: &str,
    ) -> Result<PreparedCreateAttachments> {
        let Some(raw) = raw else {
            return Ok(PreparedCreateAttachments::default());
        };
        if raw.is_empty() {
            return Ok(PreparedCreateAttachments::default());
        }
        let mut items = Vec::with_capacity(raw.len());
        let mut seen_uploads = HashSet::new();
        let mut image_bytes_total: u64 = 0;
        for id in crate::agent_ops::image_block_ref_ids(existing_image_blocks) {
            let record = self.store.get_attachment(&id).await.map_err(|e| match e {
                Error::NotFound(_) => {
                    Error::InvalidParams(format!("{method}: unknown attachment id: {id}"))
                }
                other => other,
            })?;
            image_bytes_total =
                image_bytes_total.saturating_add(u64::try_from(record.size).unwrap_or(0));
        }
        let mut preview_images: Vec<Value> = existing_image_blocks
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        for (i, att) in raw.into_iter().enumerate() {
            let file_name = att.file_name.trim().to_string();
            if file_name.is_empty() {
                return Err(Error::InvalidParams(format!(
                    "{method}: attachments[{i}].fileName must not be empty"
                )));
            }
            if crate::file_ops::sanitize_attachment_name(&file_name).is_none() {
                return Err(Error::InvalidParams(format!(
                    "{method}: attachments[{i}].fileName is invalid: {file_name:?}"
                )));
            }
            let mime_type = att
                .mime_type
                .map(|m| m.trim().to_string())
                .filter(|m| !m.is_empty());

            let has_data = att.data.is_some();
            let has_source_path = att.source_path.is_some();
            let has_upload_id = att.upload_id.is_some();
            let source_count =
                usize::from(has_data) + usize::from(has_source_path) + usize::from(has_upload_id);
            if source_count != 1 {
                return Err(Error::InvalidParams(format!(
                    "{method}: attachments[{i}] must carry exactly one of `data`, `sourcePath`, or `uploadId`"
                )));
            }

            let (source, decoded_size, effective_mime) = if let Some(b64) = att.data {
                let payload = crate::note_ops::strip_data_url_prefix(&b64);
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(payload.trim())
                    .map_err(|e| {
                        Error::InvalidParams(format!(
                            "{method}: attachments[{i}].data is not valid base64: {e}"
                        ))
                    })?;
                if bytes.is_empty() {
                    return Err(Error::InvalidParams(format!(
                        "{method}: attachments[{i}].data must not be empty"
                    )));
                }
                let size = bytes.len() as u64;
                if size > ATTACHMENT_UPLOAD_MAX_TOTAL_BYTES {
                    return Err(Error::InvalidParams(format!(
                        "{method}: attachments[{i}] ({size} bytes) exceeds the {ATTACHMENT_UPLOAD_MAX_TOTAL_BYTES} byte attachment cap"
                    )));
                }
                (PreparedAttachmentSource::Bytes(bytes), size, mime_type)
            } else if let Some(src) = att.source_path {
                if self.orchestrator_mode() {
                    return Err(Error::OrchestratorLocalFolder);
                }
                self.require_host_execution("workspace.create attachment sourcePath")
                    .await?;
                let src_trimmed = src.trim();
                let path = PathBuf::from(src_trimmed);
                if !path.is_absolute() {
                    return Err(Error::InvalidParams(format!(
                        "{method}: attachments[{i}].sourcePath must be absolute: {src_trimmed}"
                    )));
                }
                let check_path = path.clone();
                let size = tokio::task::spawn_blocking(move || -> Result<u64> {
                    crate::file_ops::check_attachment_source(&check_path)?;
                    let meta = std::fs::metadata(&check_path).map_err(|e| {
                        Error::InvalidParams(format!("attachment sourcePath unreadable: {e}"))
                    })?;
                    Ok(meta.len())
                })
                .await
                .map_err(|e| Error::Internal(format!("attachment source check failed: {e}")))??;
                if size == 0 {
                    return Err(Error::InvalidParams(format!(
                        "{method}: attachments[{i}].sourcePath file is empty"
                    )));
                }
                if size > ATTACHMENT_UPLOAD_MAX_TOTAL_BYTES {
                    return Err(Error::InvalidParams(format!(
                        "{method}: attachments[{i}] ({size} bytes) exceeds the {ATTACHMENT_UPLOAD_MAX_TOTAL_BYTES} byte attachment cap"
                    )));
                }
                (PreparedAttachmentSource::CopyFrom(path), size, mime_type)
            } else {
                let upload_id = att
                    .upload_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        Error::InvalidParams(format!(
                            "{method}: attachments[{i}].uploadId must not be empty"
                        ))
                    })?
                    .to_string();
                if !seen_uploads.insert(upload_id.clone()) {
                    return Err(Error::InvalidParams(format!(
                        "{method}: attachments[{i}].uploadId {upload_id:?} is duplicated"
                    )));
                }
                let claim = self.workspace_create_upload_claim(&upload_id).await?;
                let size = claim.size;
                let effective_mime = mime_type.or_else(|| claim.mime_type.clone());
                (
                    PreparedAttachmentSource::Upload(claim),
                    size,
                    effective_mime,
                )
            };

            if att.kind == WorkspaceCreateAttachmentKind::Image {
                image_bytes_total = image_bytes_total.saturating_add(decoded_size);
                if image_bytes_total > crate::agent_ops::IMAGE_REF_MAX_BYTES {
                    return Err(Error::InvalidParams(format!(
                        "{method}: image attachments total {image_bytes_total} bytes, exceeding the {} byte limit",
                        crate::agent_ops::IMAGE_REF_MAX_BYTES
                    )));
                }
                if is_remote_agent {
                    let mime = effective_mime
                        .clone()
                        .unwrap_or_else(|| crate::note_ops::mime_from_extension(&file_name));
                    let bytes = match &source {
                        PreparedAttachmentSource::Bytes(b) => b.clone(),
                        PreparedAttachmentSource::CopyFrom(p) => {
                            tokio::fs::read(p).await.map_err(|e| {
                                Error::InvalidParams(format!(
                                    "{method}: attachments[{i}] unreadable: {e}"
                                ))
                            })?
                        }
                        PreparedAttachmentSource::Upload(claim) => {
                            tokio::fs::read(&claim.assembled_path).await.map_err(|e| {
                                Error::Internal(format!(
                                    "{method}: attachments[{i}] assembled read failed: {e}"
                                ))
                            })?
                        }
                    };
                    preview_images.push(json!({
                        "type": "image",
                        "data": base64::engine::general_purpose::STANDARD.encode(&bytes),
                        "mimeType": mime,
                    }));
                }
            }

            items.push(PreparedCreateAttachment {
                kind: att.kind,
                file_name,
                mime_type: effective_mime,
                source,
            });
        }

        if is_remote_agent && !preview_images.is_empty() {
            self.ensure_fits_remote_prompt(
                method,
                prompt_text,
                Some(&Value::Array(preview_images)),
            )
            .await?;
        }

        Ok(PreparedCreateAttachments { items })
    }

    /// Place every prepared creation attachment into `workspace_id`'s
    /// attachment store (`.intent/attachments/` + `attachments` table) and
    /// retire any consumed `workspace-create` upload sessions.
    pub(crate) async fn place_prepared_create_attachments(
        &self,
        workspace_id: &WorkspaceId,
        prepared: PreparedCreateAttachments,
    ) -> Result<PlacedCreateAttachments> {
        let mut file_blocks = Vec::new();
        let mut image_blocks = Vec::new();
        let mut finished_uploads = Vec::new();

        for item in prepared.items {
            let result = match &item.source {
                PreparedAttachmentSource::Bytes(bytes) => {
                    let src = crate::file_ops::AttachmentSource::Bytes(bytes);
                    self.place_attachment_registered_inner(
                        workspace_id.clone(),
                        &item.file_name,
                        &src,
                        item.mime_type.clone(),
                        None,
                    )
                    .await?
                }
                PreparedAttachmentSource::CopyFrom(path) => {
                    let src = crate::file_ops::AttachmentSource::CopyFrom(path.as_path());
                    self.place_attachment_registered_inner(
                        workspace_id.clone(),
                        &item.file_name,
                        &src,
                        item.mime_type.clone(),
                        None,
                    )
                    .await?
                }
                PreparedAttachmentSource::Upload(claim) => {
                    let src =
                        crate::file_ops::AttachmentSource::CopyFrom(claim.assembled_path.as_path());
                    let placed = self
                        .place_attachment_registered_inner(
                            workspace_id.clone(),
                            &item.file_name,
                            &src,
                            item.mime_type.clone(),
                            None,
                        )
                        .await?;
                    finished_uploads.push(claim.upload_id.clone());
                    placed
                }
            };
            let attachment_id = result
                .get("attachmentId")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    Error::Internal("workspace.create attachment placement returned no id".into())
                })?
                .to_string();
            let stored_file_name = result
                .get("fileName")
                .and_then(Value::as_str)
                .unwrap_or(&item.file_name)
                .to_string();
            let placed_mime = result
                .get("mimeType")
                .and_then(Value::as_str)
                .map(str::to_string)
                .or(item.mime_type);
            let placed_size = result.get("size").and_then(Value::as_u64);

            match item.kind {
                WorkspaceCreateAttachmentKind::File => {
                    let mut block = json!({
                        "type": "file",
                        "attachmentId": attachment_id,
                        "fileName": stored_file_name,
                    });
                    if let Some(mime) = placed_mime {
                        block["mimeType"] = json!(mime);
                    }
                    if let Some(size) = placed_size {
                        block["size"] = json!(size);
                    }
                    file_blocks.push(block);
                }
                WorkspaceCreateAttachmentKind::Image => {
                    let mut block = json!({
                        "type": "image",
                        "attachmentId": attachment_id,
                    });
                    if let Some(mime) = placed_mime {
                        block["mimeType"] = json!(mime);
                    }
                    image_blocks.push(block);
                }
            }
        }

        for upload_id in finished_uploads {
            self.workspace_create_upload_finish(&upload_id).await;
        }

        Ok(PlacedCreateAttachments {
            file_blocks,
            image_blocks,
        })
    }

    /// Run a bounded source-branch pull before inserting an in-place
    /// (`skipIsolation: true`) workspace (`workspace.create { pullSourceBranch: true }`).
    /// A failed pull returns `-32603` with `error.data = { code: "pull-failed", detail }`.
    pub(crate) async fn pull_source_branch_for_create(
        &self,
        repo_path: &str,
        branch: &str,
    ) -> Result<()> {
        use intent_core::WorkspaceApi as _;
        let outcome = self
            .git_pull(repo_path.to_owned(), branch.to_owned())
            .await?;
        if outcome.ok {
            return Ok(());
        }
        let detail = outcome
            .error
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("pull-failed")
            .to_owned();
        Err(Error::remote_machine(
            true,
            detail.clone(),
            json!({
                "code": "pull-failed",
                "detail": detail,
            }),
        ))
    }

    /// Deliver the first user message to a newly created or imported initial
    /// agent during `workspace.create`. Best-effort on send failure (logged,
    /// mirroring the existing `initialAgent` path).
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn deliver_workspace_create_initial_message(
        &self,
        workspace_id: WorkspaceId,
        agent_id: intent_core::AgentId,
        prompt_text: String,
        image_blocks: Option<Value>,
        file_blocks: Option<Value>,
        context_references: Option<Value>,
        message_metadata: Option<Value>,
    ) {
        let options = crate::agent_manager::TurnOptions {
            image_blocks: image_blocks.clone(),
            file_blocks: file_blocks.clone(),
            context_references,
            message_metadata: message_metadata.clone(),
            ..crate::agent_manager::TurnOptions::default()
        };
        let send = match self.agent_manager() {
            Some(manager) => {
                manager
                    .send_message(agent_id, workspace_id.clone(), prompt_text, None, options)
                    .await
            }
            None => {
                self.agent_send_message_op(
                    agent_id,
                    prompt_text,
                    None,
                    image_blocks,
                    file_blocks,
                    message_metadata,
                )
                .await
            }
        };
        if let Err(e) = send {
            tracing::warn!(
                workspace = %workspace_id.as_str(),
                error = %e,
                "workspace.create: failed to start initial agent turn"
            );
        }
    }
}
