//! Staged, atomic workspace import (`workspace.import.*`, PROTOCOL §5.1):
//! the target side of the FE-mediated transfer relay. `begin` validates the
//! manifest header (format version, exact intentd version, id collision) and
//! opens a staging session; `chunk` stages seq-numbered archive bytes
//! (idempotent per seq — a retry overwrites the same chunk file); `commit`
//! reassembles the archive, verifies its SHA-256, unpacks it, applies the row
//! transforms (path rewrites, session-id clearing, in-flight → interrupted),
//! materializes the git payload when the archive carries one
//! ([`crate::transfer_materialize`]: the checkout recreated from the
//! bundle, rows rewritten to the target paths), inserts every row in ONE
//! store transaction, places assets, and rehydrates agent queues /
//! delegation groups / completion watches / event subscriptions / hooks /
//! PR monitors without a daemon restart; `abort` deletes the staging state.
//! Nothing is visible in `workspace.list` until `commit` succeeds.
//!
//! Archive layout (agreed with the export orchestrator):
//! `manifest.json` (the [`TransferManifest`]), `rows/<table>.jsonl` (one JSON
//! object per row, [`intent_store::TRANSFER_TABLES`] vocabulary),
//! `assets/<assetId>`, `attachments/<attachmentId>` (registered attachment
//! files; a registry row whose stored file was deleted rides the rows payload
//! with no file entry), and optionally `git/repo.bundle` + `git/refs.json`
//! (the [`crate::transfer_git::TransferRefsManifest`]).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use intent_core::transfer::{TransferManifest, CREATING_INTENTD_VERSION, TRANSFER_FORMAT_VERSION};
use intent_core::{clock::now_iso, Error, Result, Workspace, WorkspaceId};
use sha2::Digest as _;

use crate::transfer::TransferStateExt;
use crate::transfer_git::TransferRefsManifest;
use crate::transfer_model_selection::TransferModelSelectionExt;
use crate::transfer_model_selection::{resolve_imported_selection, ImportedSelection};
use intent_services::feature_api::capability::gated_collaborator_caller;
use intent_services::feature_api::{
    publish_event, workspace_created_event, workspace_setup_completed_event,
    CloudImportBundleRequest, Services,
};

pub(crate) use intent_services::feature_api::feature_ports::IMPORT_MAX_CHUNK_BYTES;

/// One in-flight staged import: everything `chunk`/`commit`/`abort` need
/// between calls. Lives in [`crate::transfer::TransferFeature::imports`]; in-memory only.
pub(crate) struct ImportSession {
    pub initiator: Option<intent_core::PrincipalId>,
    pub manifest: TransferManifest,
    pub workspace_id: WorkspaceId,
    /// `<workspaces_root>/.import-staging/<importId>/`.
    pub staging_dir: PathBuf,
    /// Declared final archive size — chunks may not exceed it in sum.
    pub declared_size: u64,
    /// Declared lowercase-hex SHA-256 of the complete archive.
    pub declared_sha256: String,
    /// Bytes staged so far, keyed by chunk seq (a retried seq replaces its
    /// entry, so the sum never double-counts).
    pub chunk_sizes: HashMap<u64, u64>,
    /// Set while `commit` is verifying/unpacking/inserting: chunks and
    /// aborts are rejected so concurrent calls cannot mutate the files
    /// being hashed or race the commit's cleanup. Cleared on a failed
    /// commit (the session survives for retry or abort).
    pub committing: bool,
    /// RAII reservation against the server's per-process upload staging budget
    /// (cloud tenants only; dropped on commit, abort, or tenant close).
    #[expect(dead_code, reason = "held for RAII Drop budget release")]
    pub staging_lease: Option<intent_services::feature_api::UploadStagingLease>,
}

impl ImportSession {
    fn received_bytes(&self) -> u64 {
        self.chunk_sizes.values().sum()
    }
}

/// Chunk file name for `seq` inside the staging dir (zero-padded so a
/// directory listing sorts in seq order for humans; commit reads by index).
fn chunk_file_name(seq: u64) -> String {
    format!("chunk-{seq:08}")
}

/// Target-side import (`workspace.import.*`) on [`Services`].
pub(crate) trait TransferImportExt {
    async fn require_import_actor(&self, id: &str, what: &str) -> Result<()>;
    fn import_staging_root(&self) -> PathBuf;
    async fn workspace_import_begin_op(
        &self,
        manifest: serde_json::Value,
        archive_size_bytes: u64,
        archive_sha256: String,
    ) -> Result<serde_json::Value>;
    async fn sweep_orphaned_staging_dirs(&self);
    async fn reject_workspace_collision(&self, id: &WorkspaceId) -> Result<()>;
    async fn workspace_import_chunk_op(
        &self,
        import_id: String,
        seq: u64,
        data: String,
    ) -> Result<serde_json::Value>;
    async fn workspace_import_abort_op(&self, import_id: String) -> Result<serde_json::Value>;
    async fn workspace_import_commit_op(&self, import_id: String) -> Result<serde_json::Value>;
    async fn workspace_import_commit_body(
        &self,
        import_id: &str,
        claim: (
            PathBuf,
            u64,
            String,
            TransferManifest,
            WorkspaceId,
            Vec<u64>,
        ),
    ) -> Result<serde_json::Value>;
    async fn place_imported_assets(
        &self,
        workspace_id: &WorkspaceId,
        assets_dir: &Path,
    ) -> Result<Vec<String>>;
    async fn rollback_imported_git(
        &self,
        imported: &ImportedGit,
        workspace_id: &WorkspaceId,
        ws_dir: &Path,
    );
    async fn materialize_imported_git(
        &self,
        workspace_id: &WorkspaceId,
        extracted_dir: &Path,
        rows: &mut [(String, Vec<serde_json::Value>)],
    ) -> Result<Option<ImportedGit>>;
    async fn rehydrate_after_import(&self) -> serde_json::Value;
}

impl TransferImportExt for Services {
    /// Chunk/session handles never confer another authenticated person's
    /// transfer authority. Reconnects retain access through the same principal.
    async fn require_import_actor(&self, id: &str, what: &str) -> Result<()> {
        self.require_host_execution(what).await?;
        let Some(principal) = gated_collaborator_caller(what)? else {
            return Ok(());
        };
        let imports = self
            .transfer_state()
            .imports
            .lock()
            .expect("transfer import registry poisoned");
        if imports
            .get(id)
            .is_some_and(|s| s.initiator.as_ref() != Some(&principal))
        {
            return Err(Error::NotFound(format!("import {id}")));
        }
        Ok(())
    }

    /// Root directory staged imports live under. Uses the ephemeral tenant
    /// scratch root when configured, otherwise sits beside the workspace
    /// checkouts so the final asset/worktree moves stay on one filesystem.
    fn import_staging_root(&self) -> PathBuf {
        self.feature_scratch_root()
            .or_else(|| self.feature_workspaces_root())
            .map_or_else(
                intent_services::feature_api::default_workspaces_root,
                std::path::Path::to_path_buf,
            )
            .join(".import-staging")
    }

    /// `workspace.import.begin`: validate the manifest header and open a
    /// staging session. Rejects (all `InvalidParams`, each naming the
    /// specifics): unknown archive format versions, archives whose creating
    /// intentd version differs from this daemon's own version (exact match —
    /// no backwards compatibility, spec decision #5), the chief workspace,
    /// and workspace-id collisions (an existing row OR another pending
    /// import). Returns `{ importId, maxChunkBytes }`.
    async fn workspace_import_begin_op(
        &self,
        manifest: serde_json::Value,
        archive_size_bytes: u64,
        archive_sha256: String,
    ) -> Result<serde_json::Value> {
        let manifest: TransferManifest = serde_json::from_value(manifest)
            .map_err(|e| Error::InvalidParams(format!("invalid transfer manifest: {e}")))?;
        if !matches!(manifest.format_version, 1 | TRANSFER_FORMAT_VERSION) {
            return Err(Error::InvalidParams(format!(
                "unsupported transfer format version {} (this daemon supports {})",
                manifest.format_version, TRANSFER_FORMAT_VERSION
            )));
        }
        let own_version = CREATING_INTENTD_VERSION;
        if manifest.creating_intentd_version != own_version {
            return Err(Error::InvalidParams(format!(
                "archive was created by intentd {} but this daemon is {} — versions must match exactly",
                manifest.creating_intentd_version, own_version
            )));
        }
        if manifest.workspace_id.is_chief() {
            return Err(Error::InvalidParams(
                "The chief workspace cannot be imported".to_string(),
            ));
        }
        if archive_size_bytes == 0 {
            return Err(Error::InvalidParams(
                "archiveSizeBytes must be positive".to_string(),
            ));
        }
        let sha = archive_sha256.trim().to_ascii_lowercase();
        if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::InvalidParams(
                "archiveSha256 must be 64 hex characters".to_string(),
            ));
        }
        self.reject_workspace_collision(&manifest.workspace_id)
            .await?;

        let staging_lease = self
            .feature_upload_staging_budget()
            .map(|budget| budget.try_reserve(archive_size_bytes))
            .transpose()?;

        let import_id = format!("import-{}", uuid::Uuid::new_v4());
        let staging_dir = self.import_staging_root().join(&import_id);

        // Register the session BEFORE any directory exists, so every early
        // return leaves nothing on disk — and so the orphan sweep (which
        // checks the registry at removal time) can never classify this
        // import's directory as an orphan.
        {
            let mut imports = self
                .transfer_state()
                .imports
                .lock()
                .expect("transfer import registry poisoned");
            if imports
                .values()
                .any(|s| s.workspace_id == manifest.workspace_id)
            {
                return Err(Error::InvalidParams(format!(
                    "another import of workspace {} is already in progress",
                    manifest.workspace_id.0
                )));
            }
            let session = ImportSession {
                initiator: intent_core::current_caller().and_then(|c| c.principal_id().cloned()),
                workspace_id: manifest.workspace_id.clone(),
                manifest,
                staging_dir: staging_dir.clone(),
                declared_size: archive_size_bytes,
                declared_sha256: sha,
                chunk_sizes: HashMap::new(),
                committing: false,
                staging_lease,
            };
            imports.insert(import_id.clone(), session);
        }

        // Lazy sweep: staging dirs with no live session are orphans (a
        // daemon restart drops the in-memory registry, and pre-fix daemons
        // could leak dirs). Best-effort — a failed sweep never fails begin.
        self.sweep_orphaned_staging_dirs().await;

        if let Err(e) = tokio::fs::create_dir_all(&staging_dir).await {
            self.transfer_state()
                .imports
                .lock()
                .expect("transfer import registry poisoned")
                .remove(&import_id);
            return Err(Error::Internal(format!(
                "create import staging dir failed: {e}"
            )));
        }

        Ok(serde_json::json!({
            "importId": import_id,
            "maxChunkBytes": IMPORT_MAX_CHUNK_BYTES,
        }))
    }

    /// Delete `.import-staging/<id>` directories whose id has no live
    /// session (orphans from a daemon restart mid-upload). Best-effort.
    /// Liveness is checked against the registry immediately before each
    /// removal — not against a snapshot taken before the directory listing —
    /// so a `begin` that registers concurrently with a sweep in flight can
    /// never have its staging directory removed.
    async fn sweep_orphaned_staging_dirs(&self) {
        let root = self.import_staging_root();
        let Ok(mut entries) = tokio::fs::read_dir(&root).await else {
            // no staging root yet — nothing to sweep
            return;
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name().to_string_lossy().to_string();
            let live = self
                .transfer_state()
                .imports
                .lock()
                .expect("transfer import registry poisoned")
                .contains_key(&name);
            if live {
                continue;
            }
            tracing::info!(staging = %name, "sweeping orphaned import staging dir");
            if let Err(e) = tokio::fs::remove_dir_all(entry.path()).await {
                tracing::warn!(staging = %name, error = %e, "orphan staging sweep failed");
            }
        }
    }

    /// `InvalidParams` naming the conflict when `id` already exists on this
    /// daemon (import never overwrites; the user renames/deletes first).
    async fn reject_workspace_collision(&self, id: &WorkspaceId) -> Result<()> {
        match self.store().get_workspace(id).await {
            Ok(existing) => Err(Error::InvalidParams(format!(
                "workspace id {} already exists on this daemon (title: {:?}) — delete it or rename before importing",
                id.0, existing.title
            ))),
            Err(Error::NotFound(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// `workspace.import.chunk`: stage one seq-numbered slice of the archive.
    /// `data` is base64; the decoded slice is written to its own
    /// `chunk-<seq>` file, so retrying a seq is idempotent (same bytes land
    /// in the same file) and chunks may arrive in any order. Rejects decoded
    /// slices over [`IMPORT_MAX_CHUNK_BYTES`] and totals beyond the declared
    /// archive size. Returns `{ importId, seq, receivedBytes }`.
    async fn workspace_import_chunk_op(
        &self,
        import_id: String,
        seq: u64,
        data: String,
    ) -> Result<serde_json::Value> {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(data.trim())
            .map_err(|e| Error::InvalidParams(format!("chunk data is not valid base64: {e}")))?;
        if bytes.is_empty() {
            return Err(Error::InvalidParams("chunk data is empty".to_string()));
        }
        if bytes.len() > IMPORT_MAX_CHUNK_BYTES {
            return Err(Error::InvalidParams(format!(
                "chunk of {} bytes exceeds the {} byte cap",
                bytes.len(),
                IMPORT_MAX_CHUNK_BYTES
            )));
        }
        // Reserve this seq's bytes under ONE lock hold: the size check and
        // the `chunk_sizes` update are atomic, so concurrent chunks cannot
        // both pass the check and push the total past the declared size.
        let (staging_dir, prior_this_seq, received) = {
            let mut imports = self
                .transfer_state()
                .imports
                .lock()
                .expect("transfer import registry poisoned");
            let session = imports
                .get_mut(&import_id)
                .ok_or_else(|| Error::NotFound(format!("no import in progress: {import_id}")))?;
            if session.committing {
                return Err(Error::InvalidParams(format!(
                    "import {import_id} is committing — chunks are no longer accepted"
                )));
            }
            // A retried seq replaces its previous bytes; only NEW bytes
            // count against the declared total.
            let prior_this_seq = session.chunk_sizes.get(&seq).copied();
            let new_total =
                session.received_bytes() - prior_this_seq.unwrap_or(0) + bytes.len() as u64;
            if new_total > session.declared_size {
                return Err(Error::InvalidParams(format!(
                    "received {new_total} bytes exceed the declared archive size {}",
                    session.declared_size
                )));
            }
            session.chunk_sizes.insert(seq, bytes.len() as u64);
            (session.staging_dir.clone(), prior_this_seq, new_total)
        };
        let path = staging_dir.join(chunk_file_name(seq));
        if let Err(e) = tokio::fs::write(&path, &bytes).await {
            // Roll the reservation back so a retry accounts correctly.
            let mut imports = self
                .transfer_state()
                .imports
                .lock()
                .expect("transfer import registry poisoned");
            if let Some(session) = imports.get_mut(&import_id) {
                match prior_this_seq {
                    Some(prior) => session.chunk_sizes.insert(seq, prior),
                    None => session.chunk_sizes.remove(&seq),
                };
            }
            return Err(Error::Internal(format!("write import chunk failed: {e}")));
        }
        Ok(serde_json::json!({
            "importId": import_id,
            "seq": seq,
            "receivedBytes": received,
        }))
    }

    /// `workspace.import.abort`: drop the staging session and delete its
    /// directory. Idempotent — aborting an unknown id succeeds quietly (the
    /// FE may retry an abort after a timeout). Rejected while a commit of
    /// the same import is in flight (abort would race the commit's cleanup).
    async fn workspace_import_abort_op(&self, import_id: String) -> Result<serde_json::Value> {
        let session = {
            let mut imports = self
                .transfer_state()
                .imports
                .lock()
                .expect("transfer import registry poisoned");
            if imports.get(&import_id).is_some_and(|s| s.committing) {
                return Err(Error::InvalidParams(format!(
                    "import {import_id} is committing — wait for the commit to settle"
                )));
            }
            imports.remove(&import_id)
        };
        let aborted = session.is_some();
        if let Some(session) = session {
            let _ = tokio::fs::remove_dir_all(&session.staging_dir).await;
        }
        Ok(serde_json::json!({ "importId": import_id, "aborted": aborted }))
    }

    /// `workspace.import.commit`: reassemble the staged chunks, verify the
    /// archive SHA-256 against the declared checksum, unpack, validate the
    /// embedded manifest matches `begin`'s, transform the rows
    /// ([`transform_rows`]), insert them in ONE store transaction, place
    /// assets, hand the extracted git payload to the materialization seam,
    /// and rehydrate hooks / event subscriptions / PR monitors / agent
    /// queues. The staging session survives a failed commit (the FE can
    /// retry or abort); it is removed only after the rows are committed.
    /// While a commit runs, its session is flagged `committing`, so a
    /// concurrent commit/chunk/abort of the same import is rejected instead
    /// of mutating the files being hashed.
    async fn workspace_import_commit_op(&self, import_id: String) -> Result<serde_json::Value> {
        // Phase 1 — validate and CLAIM the `committing` flag under one lock
        // hold. Errors here (unknown id, already committing, incomplete,
        // gaps) never touch a flag another commit owns.
        let claim = {
            let mut imports = self
                .transfer_state()
                .imports
                .lock()
                .expect("transfer import registry poisoned");
            let session = imports
                .get_mut(&import_id)
                .ok_or_else(|| Error::NotFound(format!("no import in progress: {import_id}")))?;
            if session.committing {
                return Err(Error::InvalidParams(format!(
                    "import {import_id} is already committing"
                )));
            }
            let received = session.received_bytes();
            if received != session.declared_size {
                return Err(Error::InvalidParams(format!(
                    "archive incomplete: received {received} of {} declared bytes",
                    session.declared_size
                )));
            }
            let mut seqs: Vec<u64> = session.chunk_sizes.keys().copied().collect();
            seqs.sort_unstable();
            if seqs.first() != Some(&0) || seqs.last() != Some(&(seqs.len() as u64 - 1)) {
                return Err(Error::InvalidParams(format!(
                    "chunk sequence has gaps: got seqs {seqs:?}, expected contiguous from 0"
                )));
            }
            session.committing = true;
            (
                session.staging_dir.clone(),
                session.declared_size,
                session.declared_sha256.clone(),
                session.manifest.clone(),
                session.workspace_id.clone(),
                seqs,
            )
        };

        // Phase 2 — the fallible work. On failure, clear the flag THIS call
        // set (phase 1 claimed it exclusively), so the session survives for
        // retry or abort without racing a concurrent commit's flag.
        let result = self.workspace_import_commit_body(&import_id, claim).await;
        if result.is_err() {
            if let Some(session) = self
                .transfer_state()
                .imports
                .lock()
                .expect("transfer import registry poisoned")
                .get_mut(&import_id)
            {
                session.committing = false;
            }
        }
        result
    }

    async fn workspace_import_commit_body(
        &self,
        import_id: &str,
        claim: (
            PathBuf,
            u64,
            String,
            TransferManifest,
            WorkspaceId,
            Vec<u64>,
        ),
    ) -> Result<serde_json::Value> {
        let (staging_dir, declared_size, declared_sha, manifest, workspace_id, chunk_seqs) = claim;

        // Reassemble + hash + unpack on the blocking pool (sync I/O + zip).
        let extracted_dir = staging_dir.join("extracted");
        {
            let staging_dir = staging_dir.clone();
            let extracted_dir = extracted_dir.clone();
            tokio::task::spawn_blocking(move || {
                assemble_and_extract(
                    &staging_dir,
                    &chunk_seqs,
                    declared_size,
                    &declared_sha,
                    &extracted_dir,
                )
            })
            .await
            .map_err(|e| Error::Internal(format!("import unpack task failed: {e}")))??;
        }

        // The embedded manifest must be the one `begin` validated.
        let embedded = tokio::fs::read(extracted_dir.join("manifest.json"))
            .await
            .map_err(|e| Error::InvalidParams(format!("archive has no manifest.json: {e}")))?;
        let embedded: TransferManifest = serde_json::from_slice(&embedded)
            .map_err(|e| Error::InvalidParams(format!("archive manifest.json is invalid: {e}")))?;
        if embedded != manifest {
            return Err(Error::InvalidParams(
                "archive manifest.json does not match the manifest supplied to workspace.import.begin"
                    .to_string(),
            ));
        }
        // Re-check the collision window between begin and commit.
        self.reject_workspace_collision(&workspace_id).await?;

        // Load rows/<table>.jsonl (unknown files — including event.jsonl —
        // are skipped defensively; the store layer would reject them anyway).
        let mut rows = load_row_files(&extracted_dir.join("rows")).await?;
        // Every row must be scoped to the manifest's workspace — collision
        // validation only ran for that id, so smuggled rows for other
        // workspaces (or agents outside the archive) fail the commit.
        validate_row_scope(&rows, &workspace_id)?;
        crate::transfer_authorship::prepare_import(&mut rows, manifest.format_version)?;

        // Transform: path rewrites against OUR workspaces root, session-id
        // clearing, in-flight → interrupted, drafts dropped.
        let target_root = self.feature_workspaces_root().map_or_else(
            intent_services::feature_api::default_workspaces_root,
            std::path::Path::to_path_buf,
        );
        let mut outcome = transform_rows(rows, &workspace_id, &target_root, &now_iso())?;
        // Provider discovery inspects the filesystem / enhanced PATH. Keep
        // it off the async runtime, and reconcile before any rows are visible.
        let services = self.clone();
        outcome = tokio::task::spawn_blocking(move || {
            services.reconcile_imported_selections(&mut outcome.rows);
            outcome
        })
        .await
        .map_err(|e| Error::Internal(format!("import selection resolution failed: {e}")))?;
        let pending_placements = crate::transfer_placement::mark_imported_placements(
            &mut outcome.rows,
            !self.may_spawn_provider_locally(),
        );

        // Hold a checkout lifecycle reservation across materialization and DB
        // commit so a concurrent workspace delete/cleanup cannot sweep
        // `<target_root>/<workspace_id>` before the imported row lands.
        let checkout_reservation = if self.repository_host().holds_local_mirror() {
            Some(
                self.feature_reserve_import_checkout(&workspace_id, &target_root)
                    .await,
            )
        } else {
            None
        };

        // Materialize the git payload BEFORE the rows land, so the seam can
        // rewrite the transformed workspace row to either the repository
        // service (`repo_id`) or the target local checkout (`repository_path`,
        // `worktree_path`, `checkout_mode`, `branch`) and the rewritten version
        // is what the store commits. An error fails the commit: nothing has
        // landed in the store, and the staging session survives for retry or
        // abort.
        let materialized = self
            .materialize_imported_git(&workspace_id, &extracted_dir, &mut outcome.rows)
            .await?;

        // Materialize attachment files AFTER git (the destination root is
        // the rewritten checkout) and BEFORE the rows land — same
        // all-or-nothing contract. A failure unwinds the git state and
        // fails the commit with nothing inserted.
        let mut uploaded_attachment_objects: Vec<(String, u64)> = Vec::new();
        let attachment_paths = if self.attachment_blobs().is_object_backed() {
            match materialize_imported_attachments_object(
                self.attachment_blobs().as_ref(),
                &workspace_id,
                &extracted_dir.join("attachments"),
                &mut outcome.rows,
            )
            .await
            {
                Ok(uploaded) => {
                    uploaded_attachment_objects = uploaded;
                    Vec::new()
                }
                Err(e) => {
                    if let Some(out) = &materialized {
                        self.rollback_imported_git(
                            out,
                            &workspace_id,
                            &target_root.join(&workspace_id.0),
                        )
                        .await;
                    }
                    return Err(e);
                }
            }
        } else {
            match materialize_imported_attachments(
                &extracted_dir.join("attachments"),
                &outcome.rows,
            )
            .await
            {
                Ok(paths) => paths,
                Err(e) => {
                    if let Some(out) = &materialized {
                        self.rollback_imported_git(
                            out,
                            &workspace_id,
                            &target_root.join(&workspace_id.0),
                        )
                        .await;
                    }
                    return Err(e);
                }
            }
        };

        // On cloud object storage, upload imported assets before inserting
        // workspace rows so fail-closed (`cloud-managed`), quota, or S3
        // failures abort cleanly before rows commit.
        let uploaded_asset_ids = if self.asset_blobs().is_object_backed() {
            match self
                .place_imported_assets(&workspace_id, &extracted_dir.join("assets"))
                .await
            {
                Ok(ids) => ids,
                Err(e) => {
                    let att_blobs = self.attachment_blobs();
                    for (key, size) in &uploaded_attachment_objects {
                        att_blobs.rollback_imported(key, *size).await;
                    }
                    if let Some(out) = &materialized {
                        self.rollback_imported_git(
                            out,
                            &workspace_id,
                            &target_root.join(&workspace_id.0),
                        )
                        .await;
                    }
                    return Err(e);
                }
            }
        } else {
            Vec::new()
        };

        // If the row insert fails AFTER materialization succeeded, unwind
        // the imported git state so a retried commit does not collide.
        let imported_rows = match self.store().transfer_import_rows(&outcome.rows).await {
            Ok(n) => n,
            Err(e) => {
                let asset_blobs = self.asset_blobs();
                for asset_id in &uploaded_asset_ids {
                    asset_blobs.rollback_imported(&workspace_id, asset_id).await;
                }
                let att_blobs = self.attachment_blobs();
                for (key, size) in &uploaded_attachment_objects {
                    att_blobs.rollback_imported(key, *size).await;
                }
                rollback_materialized_attachments(&attachment_paths).await;
                if let Some(out) = &materialized {
                    self.rollback_imported_git(
                        out,
                        &workspace_id,
                        &target_root.join(&workspace_id.0),
                    )
                    .await;
                }
                return Err(e);
            }
        };
        drop(checkout_reservation);

        // Rows are committed — the import can no longer be rolled back.
        // Everything below is best-effort enrichment of the now-live
        // workspace; failures are logged, never surfaced as a failed import.
        // Boot hydration may have cached the reclaimed orphan definitions.
        // Refresh only imported IDs, after commit so a failed import leaves
        // both the durable rows and their live definitions untouched.
        // The runtime feature resolves imported monitor deadlines/results
        // before compact run recovery manufactures an interruption. No source
        // process is resumed here.
        let imported_script_ids: Vec<String> = outcome
            .rows
            .iter()
            .find(|(table, _)| table == "script")
            .map(|(_, scripts)| {
                scripts
                    .iter()
                    .filter_map(|script| script.get("id").and_then(serde_json::Value::as_str))
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        self.feature_runtime()
            .recover_imported_scripts(self, &workspace_id, &imported_script_ids)
            .await;
        if !self.asset_blobs().is_object_backed() {
            let _ = self
                .place_imported_assets(&workspace_id, &extracted_dir.join("assets"))
                .await;
        }

        let rehydrated = self.rehydrate_after_import().await;

        // Session retired; remove staging dir before releasing the staging
        // budget lease held by `session`.
        let session = self
            .transfer_state()
            .imports
            .lock()
            .expect("transfer import registry poisoned")
            .remove(import_id);
        let _ = tokio::fs::remove_dir_all(&staging_dir).await;
        drop(session);

        let ws = self.store().get_workspace(&workspace_id).await?;
        publish_event(self.feature_event_bus(), workspace_created_event(&ws)).await;
        // Imports run no setup stage: publish the completion immediately so
        // the watcher registry starts this workspace's watchers instead of
        // holding the deferred start until the setup backstop expires.
        intent_services::feature_api::record_setup_skipped(
            self.feature_workspace_setup_states(),
            &workspace_id,
        );
        publish_event(
            self.feature_event_bus(),
            workspace_setup_completed_event(&workspace_id, false, None),
        )
        .await;
        // A home (on an orchestrator) and runners for the marked agents,
        // after the reply: choosing them may wait on machines to connect.
        if self.workspace_homes() || !pending_placements.is_empty() {
            let services = self.clone();
            let workspace_id = workspace_id.clone();
            // caller-binding: allow — places the imported workspace on this daemon's machines
            tokio::spawn(async move { services.place_imported_workspace(&workspace_id).await });
        }

        Ok(serde_json::json!({
            "workspace": ws,
            "importedRows": imported_rows,
            "interruptedAgents": outcome.interrupted_agent_ids,
            "rehydrated": rehydrated,
        }))
    }

    /// Copy `assets/<assetId>` files into `<assets_root>/<workspaceId>/` (local)
    /// or upload them to object storage via [`AssetBlobs::save_imported`] (cloud).
    /// Returns the list of uploaded asset IDs so callers can roll them back if a
    /// subsequent commit step fails.
    async fn place_imported_assets(
        &self,
        workspace_id: &WorkspaceId,
        assets_dir: &Path,
    ) -> Result<Vec<String>> {
        let Ok(mut entries) = tokio::fs::read_dir(assets_dir).await else {
            // no assets/ in the archive
            return Ok(Vec::new());
        };
        let asset_blobs = self.asset_blobs();
        if asset_blobs.is_object_backed() {
            let mut uploaded: Vec<String> = Vec::new();
            let result: Result<()> = async {
                while let Ok(Some(entry)) = entries.next_entry().await {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if name.ends_with(".meta.json") {
                        continue;
                    }
                    let bytes = tokio::fs::read(entry.path()).await.map_err(|e| {
                        Error::Internal(format!("read imported asset {name} failed: {e}"))
                    })?;
                    let sidecar = assets_dir.join(format!("{name}.meta.json"));
                    let (original_name, mime_type, created_at) =
                        if let Ok(raw) = tokio::fs::read(&sidecar).await {
                            let parsed = serde_json::from_slice::<serde_json::Value>(&raw).ok();
                            let orig = parsed
                                .as_ref()
                                .and_then(|v| v.get("originalName"))
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_owned);
                            let mime = parsed
                                .as_ref()
                                .and_then(|v| v.get("mimeType"))
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_owned);
                            let created = parsed
                                .as_ref()
                                .and_then(|v| v.get("createdAt"))
                                .and_then(serde_json::Value::as_str)
                                .map(str::to_owned);
                            (orig, mime, created)
                        } else {
                            (None, None, None)
                        };
                    let mime_type = mime_type.unwrap_or_else(|| {
                        match Path::new(&name)
                            .extension()
                            .and_then(|e| e.to_str())
                            .map(str::to_ascii_lowercase)
                            .as_deref()
                        {
                            Some("png") => "image/png".to_owned(),
                            Some("jpg" | "jpeg") => "image/jpeg".to_owned(),
                            Some("gif") => "image/gif".to_owned(),
                            Some("webp") => "image/webp".to_owned(),
                            Some("svg") => "image/svg+xml".to_owned(),
                            Some("pdf") => "application/pdf".to_owned(),
                            Some("mp4") => "video/mp4".to_owned(),
                            Some("webm") => "video/webm".to_owned(),
                            _ => "application/octet-stream".to_owned(),
                        }
                    });
                    let created_at = created_at.unwrap_or_else(intent_core::now_iso);
                    let saved = asset_blobs
                        .save_imported(
                            workspace_id,
                            &name,
                            bytes,
                            original_name,
                            mime_type,
                            created_at,
                        )
                        .await?;
                    uploaded.push(saved.asset_id);
                }
                Ok(())
            }
            .await;
            if let Err(err) = result {
                for asset_id in &uploaded {
                    asset_blobs.rollback_imported(workspace_id, asset_id).await;
                }
                return Err(err);
            }
            return Ok(uploaded);
        }
        let Some(root) = self.feature_assets_root().map(std::path::Path::to_path_buf) else {
            tracing::warn!(
                workspace = %workspace_id.0,
                "import archive carries assets but no assets root is configured — skipping"
            );
            return Ok(Vec::new());
        };
        let dest_dir = root.join(&workspace_id.0);
        if let Err(e) = tokio::fs::create_dir_all(&dest_dir).await {
            tracing::warn!(error = %e, "create imported assets dir failed");
            return Ok(Vec::new());
        }
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name();
            if let Err(e) = tokio::fs::copy(entry.path(), dest_dir.join(&name)).await {
                tracing::warn!(
                    asset = %name.to_string_lossy(),
                    error = %e,
                    "copy imported asset failed"
                );
            }
        }
        Ok(Vec::new())
    }

    /// Materialize the imported git payload (`git/repo.bundle` +
    /// `git/refs.json`, plus any `git/submodules/<n>.bundle` the refs list,
    /// under `extracted_dir`) via
    /// [`crate::transfer_materialize::materialize_workspace_git`]: clone the
    /// bundle into `<workspaces_root>/<wsId>/<repo-slug>`, hydrate the
    /// bundled submodules, fetch the base ref, and unwind the WIP snapshot
    /// (an older archive's sandbox rows and refs are ignored). The checkout
    /// is workspace-owned storage and is NOT registered in `known_repo`
    /// (intent-hq/monorepo#2227). Runs BEFORE the store insert with the
    /// transformed rows passed mutably: the [`MaterializedGit::apply`] row
    /// rewrites (workspace `repository_path` → the new checkout,
    /// `worktree_path` cleared, `checkout_mode` → direct, `branch` → the
    /// bundled branch, `base_commit_sha` backfill) are written back onto the JSON rows, so the `apply()`'d versions are what
    /// land in the store. An error fails the commit: materialization is
    /// all-or-nothing on disk, no rows have been inserted, and the staging
    /// session survives for retry or abort. Returns the materialization
    /// result (`None` when the archive carries no repository) so the caller
    /// can unwind it via [`rollback_materialized`] if a LATER commit step
    /// fails.
    ///
    /// [`MaterializedGit::apply`]: crate::transfer_materialize::MaterializedGit::apply
    /// [`rollback_materialized`]: crate::transfer_materialize::rollback_materialized
    async fn rollback_imported_git(
        &self,
        imported: &ImportedGit,
        workspace_id: &WorkspaceId,
        ws_dir: &Path,
    ) {
        match imported {
            ImportedGit::Local(out) => {
                crate::transfer_materialize::rollback_materialized(out, ws_dir);
            }
            ImportedGit::RepoService { repo_id } => {
                let repo_host = self.repository_host();
                let repo_path = intent_git::node_git::cloud_repo_path(repo_id);
                let ws_id = workspace_id.0.clone();
                let res = tokio::task::spawn_blocking(move || {
                    repo_host.delete_workspace_refs(&repo_path, &ws_id)
                })
                .await;
                if let Err(e) = res
                    .map_err(|e| Error::Internal(format!("rollback task failed: {e}")))
                    .and_then(|inner| inner)
                {
                    tracing::warn!(
                        workspace = %workspace_id.0,
                        repo_id = %repo_id,
                        error = %e,
                        "rollback of imported repository-service workspace refs failed"
                    );
                }
            }
        }
    }

    async fn materialize_imported_git(
        &self,
        workspace_id: &WorkspaceId,
        extracted_dir: &Path,
        rows: &mut [(String, Vec<serde_json::Value>)],
    ) -> Result<Option<ImportedGit>> {
        let git_dir = extracted_dir.join("git");
        let bundle = git_dir.join("repo.bundle");
        if !bundle.exists() {
            return Ok(None); // no repository in the archive
        }
        let repo_host = self.repository_host();
        if repo_host.holds_local_mirror() {
            // Local-mirror hosts materialize a checkout on the host disk, which
            // spawns local `git` and is refused on default self-hosted
            // orchestrators unless the single-host head-execution opt-in is
            // set. Fail fast before reading `git/refs.json`.
            self.require_head_execution("importing a workspace's repository")?;
        }
        let refs = tokio::fs::read(git_dir.join("refs.json"))
            .await
            .map_err(|e| {
                Error::InvalidParams(format!(
                    "archive carries git/repo.bundle but git/refs.json is unreadable: {e}"
                ))
            })?;
        let refs: TransferRefsManifest = serde_json::from_slice(&refs)
            .map_err(|e| Error::InvalidParams(format!("archive git/refs.json is invalid: {e}")))?;

        // Rebuild just enough of the workspace model from the
        // transformed DB-shaped rows for the materializer / repository-service
        // import (repo naming inputs and the row rewrite targets); everything
        // else takes inert defaults and is never written back.
        let ws_row = rows
            .iter()
            .find(|(t, _)| t == "workspace")
            .and_then(|(_, objects)| objects.first())
            .ok_or_else(|| {
                Error::InvalidParams(
                    "archive carries a git bundle but no workspace row".to_string(),
                )
            })?;
        let mut ws = workspace_for_materialize(workspace_id, ws_row);

        if !repo_host.holds_local_mirror() {
            if !refs.submodules.is_empty() {
                return Err(Error::InvalidParams(
                    "importing workspaces with unpublished git submodules into the repository \
                     service is not yet supported; push submodule commits first"
                        .to_string(),
                ));
            }
            let repo_meta = derive_import_repo_identity(workspace_id, &ws, &refs);
            let tracking_refs: Vec<(intent_git::RefName, String)> = refs
                .remotes
                .iter()
                .find(|r| r.name == "origin")
                .map(|r| {
                    r.tracking_refs
                        .iter()
                        .filter(|t| t.ref_name.starts_with("refs/remotes/origin/"))
                        .map(|t| {
                            let ref_name = intent_git::RefName::parse_under(
                                &t.ref_name,
                                "refs/remotes/origin/",
                            )
                            .map_err(|e| {
                                Error::InvalidParams(format!(
                                    "invalid tracking ref {:?}: {e}",
                                    t.ref_name
                                ))
                            })?;
                            Ok((ref_name, t.sha.clone()))
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();
            let workspace_branch =
                intent_git::RefName::branch(&refs.workspace_branch).map_err(|e| {
                    Error::InvalidParams(format!(
                        "invalid workspace branch {:?}: {e}",
                        refs.workspace_branch
                    ))
                })?;
            let base_ref = refs
                .base_ref
                .as_deref()
                .and_then(canonical_base_branch)
                .or_else(|| ws.base_ref.as_deref().and_then(canonical_base_branch))
                .map(|branch| {
                    intent_git::RefName::branch(&branch).map_err(|e| {
                        Error::InvalidParams(format!("invalid base ref {branch:?}: {e}"))
                    })
                })
                .transpose()?;
            let import_req = CloudImportBundleRequest {
                provider: repo_meta.provider,
                host: repo_meta.host,
                owner: repo_meta.owner.clone(),
                name: repo_meta.name.clone(),
                hub_key: repo_meta.hub_key,
                remote_url: repo_meta.remote_url,
                default_branch: base_ref.clone(),
                workspace_id: workspace_id.0.clone(),
                workspace_branch,
                workspace_head_sha: refs.workspace_head_sha.clone(),
                workspace_wip_commit_sha: refs.workspace_wip_commit_sha.clone(),
                base_ref: base_ref.clone(),
                base_sha: refs.base_sha.clone(),
                tracking_refs,
                bundle_path: bundle,
            };
            let imported = repo_host
                .import_cloud_bundle(&import_req)
                .await?
                .ok_or_else(|| {
                    let msg =
                        "repository service did not ingest the transfer git bundle".to_string();
                    if self.tenant_kind().is_cloud() {
                        Error::CloudManaged(msg)
                    } else {
                        Error::InvalidParams(msg)
                    }
                })?;

            for (_, objects) in rows.iter_mut().filter(|(table, _)| table == "workspace") {
                for row in objects.iter_mut() {
                    let Some(map) = row.as_object_mut() else {
                        continue;
                    };
                    map.insert("repo_id".to_string(), serde_json::json!(imported.repo_id));
                    map.insert("repository_path".to_string(), serde_json::Value::Null);
                    map.insert("worktree_path".to_string(), serde_json::Value::Null);
                    map.insert("checkout_mode".to_string(), serde_json::Value::Null);
                    map.insert(
                        "branch".to_string(),
                        serde_json::json!(refs.workspace_branch),
                    );
                    let missing_str = |m: &serde_json::Map<String, serde_json::Value>, k: &str| {
                        m.get(k)
                            .and_then(serde_json::Value::as_str)
                            .is_none_or(str::is_empty)
                    };
                    if missing_str(map, "base_commit_sha") {
                        if let Some(sha) = &refs.base_sha {
                            map.insert("base_commit_sha".to_string(), serde_json::json!(sha));
                        }
                    }
                    if missing_str(map, "base_ref") {
                        if let Some(branch) = base_ref
                            .as_ref()
                            .and_then(intent_git::RefName::branch_name)
                            .or(imported.default_branch.as_deref())
                        {
                            map.insert("base_ref".to_string(), serde_json::json!(branch));
                        }
                    }
                    if missing_str(map, "repository_owner") && repo_meta.has_portable_remote {
                        map.insert(
                            "repository_owner".to_string(),
                            serde_json::json!(repo_meta.owner),
                        );
                    }
                    if missing_str(map, "repository_name") {
                        map.insert(
                            "repository_name".to_string(),
                            serde_json::json!(repo_meta.display_name),
                        );
                    }
                }
            }
            return Ok(Some(ImportedGit::RepoService {
                repo_id: imported.repo_id,
            }));
        }

        let target_root = self.feature_workspaces_root().map_or_else(
            intent_services::feature_api::default_workspaces_root,
            std::path::Path::to_path_buf,
        );
        let out = crate::transfer_materialize::materialize_workspace_git(
            bundle,
            refs,
            ws.clone(),
            target_root,
        )
        .await?;
        out.apply(&mut ws);

        // Write the applied values back onto the JSON rows.
        for (_, objects) in rows.iter_mut().filter(|(table, _)| table == "workspace") {
            for row in objects.iter_mut() {
                let Some(map) = row.as_object_mut() else {
                    continue;
                };
                map.insert(
                    "repository_path".to_string(),
                    serde_json::json!(ws.repository_path),
                );
                map.insert(
                    "worktree_path".to_string(),
                    serde_json::json!(ws.worktree_path),
                );
                map.insert(
                    "checkout_mode".to_string(),
                    serde_json::json!(ws.checkout_mode),
                );
                map.insert("branch".to_string(), serde_json::json!(ws.branch));
                map.insert(
                    "base_commit_sha".to_string(),
                    serde_json::json!(ws.base_commit_sha),
                );
            }
        }
        Ok(Some(ImportedGit::Local(out)))
    }

    /// Boot-style rehydration after a committed import so the workspace's
    /// agent queues, delegation groups, completion watches, event
    /// subscriptions, hooks, and PR monitors go live without a daemon
    /// restart. Every loader is idempotent (each skips entries already live
    /// in memory), so re-running them over the whole store is safe.
    /// Best-effort: failures are logged per loader.
    async fn rehydrate_after_import(&self) -> serde_json::Value {
        // Boot order (main.rs): queues → delegation groups → completion
        // watches (grouped watches need their live groups) → event
        // subscriptions → hooks → PR monitors.
        let agent_queues = self.rehydrate_agent_queues().await.unwrap_or_else(|e| {
            tracing::warn!(error = %e, "post-import agent queue rehydration failed");
            0
        });
        let delegation_groups = self
            .heal_delegation_groups_on_startup()
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(error = %e, "post-import delegation group rehydration failed");
                0
            });
        let completion_watches = self
            .heal_completion_watches_on_startup()
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(error = %e, "post-import completion watch rehydration failed");
                0
            });
        let event_subscriptions = self
            .heal_event_subscriptions_on_startup()
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(error = %e, "post-import event subscription rehydration failed");
                0
            });
        let hooks = self
            .feature_runtime()
            .reconcile_hook_jobs(self)
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(error = %e, "post-import hook job reconcile failed");
                0
            });
        if let Err(e) = self
            .store()
            .reconcile_keyed_jobs(&intent_store::PR_MONITOR_KEYED_KIND)
            .await
        {
            tracing::warn!(error = %e, "post-import PR monitor job reconcile failed");
        }
        let pr_monitors = match self.store().load_active_pr_monitors().await {
            Ok(rows) => {
                if !rows.is_empty() {
                    self.notify_job_runner();
                }
                rows.len()
            }
            Err(e) => {
                tracing::warn!(error = %e, "post-import PR monitor count failed");
                0
            }
        };
        serde_json::json!({
            "hooks": hooks,
            "eventSubscriptions": event_subscriptions,
            "prMonitors": pr_monitors,
            "agentQueues": agent_queues,
            "delegationGroups": delegation_groups,
            "completionWatches": completion_watches,
        })
    }
}

/// Result of [`Services::materialize_imported_git`], used to unwind the git
/// side effect if a subsequent import-commit step (attachments, assets, or DB
/// insert) fails.
pub(crate) enum ImportedGit {
    Local(crate::transfer_materialize::MaterializedGit),
    RepoService { repo_id: String },
}

struct DerivedImportRepoIdentity {
    provider: String,
    host: String,
    owner: String,
    name: String,
    display_name: String,
    hub_key: String,
    remote_url: Option<intent_git::RemoteUrl>,
    has_portable_remote: bool,
}

fn canonical_base_branch(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix("refs/heads/")
        .or_else(|| trimmed.strip_prefix("refs/remotes/origin/"))
        .or_else(|| trimmed.strip_prefix("origin/"))
        .unwrap_or(trimmed);
    (!stripped.is_empty()).then(|| stripped.to_owned())
}

fn derive_import_repo_identity(
    workspace_id: &WorkspaceId,
    ws: &Workspace,
    refs: &TransferRefsManifest,
) -> DerivedImportRepoIdentity {
    let preferred_remote = refs
        .remotes
        .iter()
        .find(|r| r.name == "origin")
        .or_else(|| refs.remotes.first());

    if let Some(remote) = preferred_remote {
        if let Ok(sanitized) = intent_git::RemoteUrl::parse(&remote.url) {
            if let Some(parsed) = intent_core::GitRemoteUrl::parse(sanitized.as_str()) {
                let host = parsed.host().to_ascii_lowercase();
                if !host.is_empty() && host != "localhost" {
                    if let Some(slug) = parsed.repo_slug() {
                        let resolved = if let Some(gh) = parsed.github_repo() {
                            intent_git::RemoteUrl::parse_https(&format!(
                                "https://github.com/{}/{}.git",
                                gh.owner, gh.name
                            ))
                            .ok()
                            .map(|url| ("github".to_owned(), url))
                        } else {
                            let provider = if host.contains("gitlab") {
                                "gitlab".to_owned()
                            } else {
                                "git".to_owned()
                            };
                            let url = if sanitized.scheme() == intent_git::RemoteUrlScheme::Https {
                                Some(sanitized)
                            } else {
                                let raw_path = parsed.path().trim_start_matches('/');
                                let clean_path = if raw_path
                                    .as_bytes()
                                    .get(raw_path.len().saturating_sub(4)..)
                                    .is_some_and(|tail| tail.eq_ignore_ascii_case(b".git"))
                                {
                                    &raw_path[..raw_path.len() - 4]
                                } else {
                                    raw_path
                                };
                                intent_git::RemoteUrl::parse_https(&format!(
                                    "https://{host}/{clean_path}.git"
                                ))
                                .ok()
                            };
                            url.map(|u| (provider, u))
                        };
                        if let Some((provider, remote_url)) = resolved {
                            let hub_key = format!("{host}/{}", slug.identity_key());
                            return DerivedImportRepoIdentity {
                                provider,
                                host,
                                owner: slug.owner,
                                name: slug.name.clone(),
                                display_name: slug.name,
                                hub_key,
                                remote_url: Some(remote_url),
                                has_portable_remote: true,
                            };
                        }
                    }
                }
            }
        }
    }

    let display_name = intent_services::feature_api::known_repo_name(
        ws.repository_name.as_deref(),
        ws.repository_path.as_deref().unwrap_or(""),
    );
    let slug = intent_services::feature_api::worktree_folder_slug(&display_name);
    let safe_slug = if slug.is_empty() {
        "repo".to_owned()
    } else {
        slug
    };
    DerivedImportRepoIdentity {
        provider: "local".to_owned(),
        host: "local".to_owned(),
        owner: "transfer".to_owned(),
        name: safe_slug.clone(),
        display_name,
        hub_key: format!("transfer/{}/{}", workspace_id.0, safe_slug),
        remote_url: None,
        has_portable_remote: false,
    }
}

/// Concatenate the staged chunk files, verify the SHA-256 and size against
/// the declared values, and extract the resulting zip into `extracted_dir`.
/// Runs on the blocking pool (sync file I/O + zip inflation).
fn assemble_and_extract(
    staging_dir: &Path,
    chunk_seqs: &[u64],
    declared_size: u64,
    declared_sha256: &str,
    extracted_dir: &Path,
) -> Result<()> {
    use std::io::Write as _;

    let archive_path = staging_dir.join("archive.zip");
    let mut hasher = sha2::Sha256::new();
    let mut out = std::fs::File::create(&archive_path)
        .map_err(|e| Error::Internal(format!("create assembled archive failed: {e}")))?;
    let mut total = 0u64;
    for seq in chunk_seqs {
        let bytes = std::fs::read(staging_dir.join(chunk_file_name(*seq)))
            .map_err(|e| Error::Internal(format!("read staged chunk {seq} failed: {e}")))?;
        hasher.update(&bytes);
        total += bytes.len() as u64;
        out.write_all(&bytes)
            .map_err(|e| Error::Internal(format!("assemble archive failed: {e}")))?;
    }
    out.flush()
        .map_err(|e| Error::Internal(format!("assemble archive flush failed: {e}")))?;
    drop(out);
    if total != declared_size {
        return Err(Error::InvalidParams(format!(
            "assembled archive is {total} bytes, expected {declared_size}"
        )));
    }
    let actual: String = hasher.finalize().iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    });
    if actual != declared_sha256 {
        return Err(Error::InvalidParams(format!(
            "archive checksum mismatch: expected sha256 {declared_sha256}, got {actual}"
        )));
    }

    let file = std::fs::File::open(&archive_path)
        .map_err(|e| Error::Internal(format!("open assembled archive failed: {e}")))?;
    let mut zip = zip::ZipArchive::new(file)
        .map_err(|e| Error::InvalidParams(format!("archive is not a valid zip: {e}")))?;
    std::fs::create_dir_all(extracted_dir)
        .map_err(|e| Error::Internal(format!("create extraction dir failed: {e}")))?;
    // `ZipArchive::extract` keeps every entry inside `extracted_dir`
    // (pinned by the `extract_rejects_hostile_entries` regression test).
    zip.extract(extracted_dir)
        .map_err(|e| Error::InvalidParams(format!("archive extraction failed: {e}")))?;
    Ok(())
}

/// Read every `rows/<table>.jsonl` file into `(table, rows)` pairs. Only
/// files named for [`intent_store::TRANSFER_TABLES`] members are read —
/// anything else (`event.jsonl`, stray files) is skipped with a warning.
async fn load_row_files(rows_dir: &Path) -> Result<Vec<(String, Vec<serde_json::Value>)>> {
    let mut out = Vec::new();
    let mut entries = match tokio::fs::read_dir(rows_dir).await {
        Ok(entries) => entries,
        Err(e) => {
            return Err(Error::InvalidParams(format!(
                "archive has no rows/ directory: {e}"
            )))
        }
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().to_string();
        let Some(table) = name.strip_suffix(".jsonl") else {
            tracing::warn!(file = %name, "skipping non-jsonl file in archive rows/");
            continue;
        };
        if !intent_store::TRANSFER_TABLES
            .iter()
            .any(|(t, _)| *t == table)
        {
            tracing::warn!(table = %table, "skipping non-transfer table in archive rows/");
            continue;
        }
        let content = tokio::fs::read_to_string(entry.path())
            .await
            .map_err(|e| Error::Internal(format!("read rows/{name} failed: {e}")))?;
        let mut rows = Vec::new();
        for (i, line) in content.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            rows.push(serde_json::from_str(line).map_err(|e| {
                Error::InvalidParams(format!("rows/{name} line {} is invalid JSON: {e}", i + 1))
            })?);
        }
        out.push((table.to_string(), rows));
    }
    Ok(out)
}

/// Upload staged `attachments/<attachmentId>` files to object storage for a
/// cloud tenant and stamp `object_key` + `sha256` onto the transformed
/// `attachments` rows before database insertion. Rolls back uploaded objects on
/// any failure.
async fn materialize_imported_attachments_object(
    blobs: &dyn intent_services::feature_api::AttachmentBlobs,
    workspace_id: &WorkspaceId,
    attachments_dir: &Path,
    rows: &mut [(String, Vec<serde_json::Value>)],
) -> Result<Vec<(String, u64)>> {
    // Clear any source-tenant `object_key`/`sha256` on imported rows so
    // deleted-is-deleted rows never retain a foreign tenant's key.
    let known_ids: std::collections::HashSet<String> = rows
        .iter_mut()
        .find(|(t, _)| t == "attachments")
        .map(|(_, att_rows)| {
            att_rows
                .iter_mut()
                .filter_map(|r| {
                    if let Some(obj) = r.as_object_mut() {
                        obj.insert("object_key".to_owned(), serde_json::Value::Null);
                        obj.insert("sha256".to_owned(), serde_json::Value::Null);
                    }
                    r.get("id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned)
                })
                .collect()
        })
        .unwrap_or_default();

    let mut entries = match tokio::fs::read_dir(attachments_dir).await {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => {
            return Err(Error::Internal(format!(
                "read staged attachments dir failed: {e}"
            )));
        }
    };
    let mut staged_files: Vec<(String, PathBuf)> = Vec::new();
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|e| Error::Internal(format!("read staged attachments dir failed: {e}")))?
    {
        let id = entry.file_name().to_string_lossy().into_owned();
        if known_ids.contains(&id) {
            staged_files.push((id, entry.path()));
        }
    }
    if staged_files.is_empty() {
        return Ok(Vec::new());
    }
    let mut uploaded: Vec<(String, u64)> = Vec::new();
    let result: Result<()> = async {
        for (id, src_path) in staged_files {
            let Some(imported) = blobs.import_file(workspace_id, &id, &src_path).await? else {
                continue;
            };
            uploaded.push((imported.object_key.clone(), imported.size));
            if let Some((_, att_rows)) = rows.iter_mut().find(|(t, _)| t == "attachments") {
                if let Some(row) = att_rows
                    .iter_mut()
                    .find(|r| r.get("id").and_then(serde_json::Value::as_str) == Some(id.as_str()))
                {
                    if let Some(obj) = row.as_object_mut() {
                        obj.insert(
                            "object_key".to_owned(),
                            serde_json::Value::String(imported.object_key),
                        );
                        obj.insert(
                            "sha256".to_owned(),
                            serde_json::Value::String(imported.sha256),
                        );
                    }
                }
            }
        }
        Ok(())
    }
    .await;
    if let Err(err) = result {
        for (key, size) in &uploaded {
            blobs.rollback_imported(key, *size).await;
        }
        return Err(err);
    }
    Ok(uploaded)
}

/// Materialize `attachments/<attachmentId>` archive entries into the target
/// workspace's canonical `.intent/attachments/` store, at the `stored_path`
/// each (transformed) registry row records. Runs AFTER git materialization
/// (the workspace row already points at the target checkout) and BEFORE the
/// row insert, preserving the commit's all-or-nothing contract: any failure
/// returns `Err` and the caller unwinds. Returns every path created so
/// [`rollback_materialized_attachments`] can delete them if a LATER commit
/// step fails.
///
/// Registry rows with no matching file entry are the exported
/// deleted-is-deleted state — nothing to place, `getAttachment` on the
/// target reports the deleted-from-disk error. File entries with no
/// matching registry row are skipped with a warning (defensive, mirroring
/// `load_row_files`). A `stored_path` that escapes the workspace root fails
/// the commit — a tampered row must never write outside the workspace.
async fn materialize_imported_attachments(
    attachments_dir: &Path,
    rows: &[(String, Vec<serde_json::Value>)],
) -> Result<Vec<PathBuf>> {
    let mut entries = match tokio::fs::read_dir(attachments_dir).await {
        Ok(entries) => entries,
        // Absent dir = no attachments/ in the archive; any OTHER read_dir
        // failure must fail the commit — silently committing registry rows
        // without their promised files would break the all-or-nothing
        // contract.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => {
            return Err(Error::Internal(format!(
                "read staged attachments dir failed: {e}"
            )))
        }
    };

    // id → stored_path from the transformed registry rows.
    let stored_paths: HashMap<&str, &str> = rows
        .iter()
        .filter(|(t, _)| t == "attachments")
        .flat_map(|(_, objects)| objects)
        .filter_map(|r| {
            Some((
                r.get("id").and_then(|v| v.as_str())?,
                r.get("stored_path").and_then(|v| v.as_str())?,
            ))
        })
        .collect();

    // The canonical workspace root the runtime resolves attachments against
    // (`file_ops::workspace_root`: worktree || repository), from the
    // transformed (and git-materialized) workspace row; the workspace `path`
    // column is the repo-less fallback.
    let ws_row = rows
        .iter()
        .find(|(t, _)| t == "workspace")
        .and_then(|(_, objects)| objects.first());
    let root = ws_row
        .and_then(|r| {
            ["worktree_path", "repository_path", "path"]
                .iter()
                .find_map(|k| r.get(*k).and_then(|v| v.as_str()).filter(|s| !s.is_empty()))
        })
        .map(str::to_string);

    let mut created: Vec<PathBuf> = Vec::new();
    let result: Result<()> = async {
        loop {
            // An iteration error is a real I/O failure mid-materialization —
            // propagate it (and unwind) rather than silently stopping short.
            let Some(entry) = entries.next_entry().await.map_err(|e| {
                Error::Internal(format!("read staged attachments dir failed: {e}"))
            })?
            else {
                break;
            };
            let id = entry.file_name().to_string_lossy().to_string();
            let Some(stored_path) = stored_paths.get(id.as_str()) else {
                tracing::warn!(attachment = %id, "skipping archive attachment with no registry row");
                continue;
            };
            let Some(root) = root.as_deref() else {
                return Err(Error::InvalidParams(format!(
                    "archive carries attachment {id} but the workspace row resolves no \
                     filesystem root to place it under"
                )));
            };
            let escape_err = || {
                Error::InvalidParams(format!(
                    "attachment {id} stored_path {stored_path:?} escapes the workspace \
                     root — import rejected"
                ))
            };
            // The root may not exist yet on repo-less imports; the import
            // owns creating it, and `resolve_attachment_source`'s
            // symlink-aware gate needs it on disk to canonicalize — ensure
            // it before resolving.
            tokio::fs::create_dir_all(root)
                .await
                .map_err(|e| Error::Internal(format!("create workspace root failed: {e}")))?;
            let dest = intent_services::feature_api::file_ops::resolve_attachment_source(root, stored_path)
                .map_err(|_| escape_err())?;
            let file_name = dest.file_name().map(PathBuf::from).ok_or_else(escape_err)?;
            let parent = dest.parent().ok_or_else(escape_err)?;
            // `resolve_attachment_source` already re-checks containment
            // through symlinks, but the checks below stay: the git bundle
            // just materialized tracked content, which can include a
            // symlinked ancestor (e.g. a tracked `.intent` symlink) pointing
            // outside the checkout, and both `create_dir_all` and `copy`
            // would follow it. Canonicalize the deepest EXISTING ancestor
            // and require it inside the canonical root BEFORE creating
            // anything — a symlinked escape fails the commit — and re-verify
            // the created parent afterwards (TOCTOU belt-and-braces).
            // Keep all operands verbatim on Windows so `starts_with` matches
            // across MAX_PATH and internal fs writes/copies work on deep
            // attachment paths; none of these canonical paths escape.
            #[expect(clippy::disallowed_methods)]
            let canon_root = tokio::fs::canonicalize(root)
                .await
                .map_err(|e| Error::Internal(format!("canonicalize workspace root failed: {e}")))?;
            let mut probe = parent.to_path_buf();
            let existing = loop {
                #[expect(clippy::disallowed_methods)]
                match tokio::fs::canonicalize(&probe).await {
                    Ok(canon) => break canon,
                    Err(_) => match probe.parent() {
                        Some(p) => probe = p.to_path_buf(),
                        None => return Err(escape_err()),
                    },
                }
            };
            if !existing.starts_with(&canon_root) {
                return Err(escape_err());
            }
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| Error::Internal(format!("create attachments dir failed: {e}")))?;
            #[expect(clippy::disallowed_methods)]
            let parent = tokio::fs::canonicalize(parent).await.map_err(|e| {
                Error::Internal(format!("canonicalize attachments dir failed: {e}"))
            })?;
            if !parent.starts_with(&canon_root) {
                return Err(escape_err());
            }
            let dest = parent.join(file_name);
            // Nor may the destination itself be a pre-existing symlink —
            // `copy` would follow it and write through to its target.
            if let Ok(meta) = tokio::fs::symlink_metadata(&dest).await {
                if meta.file_type().is_symlink() {
                    return Err(escape_err());
                }
            }
            // Same ignore-all marker `place_attachment` drops, so imported
            // files stay out of git tracking on the target.
            let marker = parent.join(".gitignore");
            if !marker.exists() {
                tokio::fs::write(&marker, "*\n")
                    .await
                    .map_err(|e| Error::Internal(format!("write attachments marker failed: {e}")))?;
                created.push(marker);
            }
            // Record BEFORE copying: a copy that fails partway can leave a
            // partial dest, and rollback must remove it (it tolerates a
            // missing file).
            created.push(dest.clone());
            tokio::fs::copy(entry.path(), &dest)
                .await
                .map_err(|e| Error::Internal(format!("materialize attachment {id} failed: {e}")))?;
        }
        Ok(())
    }
    .await;
    if let Err(e) = result {
        // All-or-nothing on disk: a partial materialization never leaks.
        rollback_materialized_attachments(&created).await;
        return Err(e);
    }
    Ok(created)
}

/// Best-effort unwind of [`materialize_imported_attachments`]: delete every
/// created file, then prune the (now possibly empty) parent directories.
/// A missing file is fine — destinations are recorded before the copy, so
/// the last entry may never have been written.
async fn rollback_materialized_attachments(created: &[PathBuf]) {
    for path in created {
        if let Err(e) = tokio::fs::remove_file(path).await {
            if e.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(path = %path.display(), error = %e, "attachment rollback failed");
            }
        }
    }
    for path in created {
        if let Some(parent) = path.parent() {
            // Fails (and is ignored) unless the directory is empty.
            let _ = tokio::fs::remove_dir(parent).await;
        }
    }
}

/// Rebuild the [`Workspace`] fields the materializer consumes from the
/// transformed DB-shaped workspace row: `repository_name`/`repository_path`
/// name the checkout slug, `base_commit_sha` gates the backfill, and
/// `branch` labels errors. Everything else takes inert defaults — the model
/// is only an input to `materialize_workspace_git` and its `apply()`; the
/// JSON row (not this struct) is what lands in the store.
fn workspace_for_materialize(workspace_id: &WorkspaceId, row: &serde_json::Value) -> Workspace {
    let s = |key: &str| -> Option<String> {
        row.get(key)
            .and_then(|v| v.as_str())
            .map(std::string::ToString::to_string)
    };
    let now = now_iso();
    Workspace {
        id: workspace_id.clone(),
        title: s("title").unwrap_or_default(),
        branch: s("branch").unwrap_or_default(),
        base_ref: s("base_ref"),
        base_commit_sha: s("base_commit_sha"),
        created_at: now.clone(),
        updated_at: now,
        path: s("path"),
        repository_path: s("repository_path"),
        repository_owner: s("repository_owner"),
        repository_name: s("repository_name"),
        worktree_path: s("worktree_path"),
        ..Default::default()
    }
}

/// Reject archives whose rows reach beyond the manifest's workspace:
/// `workspace` rows must carry exactly the imported id, every table with a
/// `workspace_id` column must match it, `completion_watch` must touch it
/// from at least one end, and `agent_message`/`agent_queue` rows (scoped
/// through their owning session) must name an `agent_session` in the
/// archive. `agent_message_payload` rows additionally must name an
/// `agent_message` in the archive — the row attaches (and hydrates) by
/// `message_id`, so an in-scope `agent_id` alone would let a hostile
/// archive splice payload bytes into an existing message elsewhere.
/// Collision validation ran only for the manifest's id, so anything else
/// would land unvalidated.
/// `agent_usage_cell` rows use the same owning-session scope.
fn validate_row_scope(
    rows: &[(String, Vec<serde_json::Value>)],
    workspace_id: &WorkspaceId,
) -> Result<()> {
    let session_ids: std::collections::HashSet<&str> = rows
        .iter()
        .filter(|(t, _)| t == "agent_session")
        .flat_map(|(_, objects)| objects)
        .filter_map(|r| r.get("id").and_then(|v| v.as_str()))
        .collect();
    let message_ids: std::collections::HashSet<&str> = rows
        .iter()
        .filter(|(t, _)| t == "agent_message")
        .flat_map(|(_, objects)| objects)
        .filter_map(|r| r.get("id").and_then(|v| v.as_str()))
        .collect();
    let field = |row: &serde_json::Value, key: &str| -> String {
        row.get(key)
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string()
    };
    for (table, objects) in rows {
        for row in objects {
            let ok = match table.as_str() {
                "workspace" => field(row, "id") == workspace_id.0,
                "script_monitor" => {
                    let monitor: intent_core::ScriptMonitor =
                        serde_json::from_str(row["row_json"].as_str().unwrap_or_default())
                            .map_err(|e| {
                                Error::InvalidParams(format!(
                                    "invalid imported script monitor: {e}"
                                ))
                            })?;
                    field(row, "workspace_id") == workspace_id.0
                        && monitor.workspace_id == *workspace_id
                        && monitor.monitor_id == field(row, "id")
                        && monitor.agent_id.as_str() == field(row, "agent_id")
                        && monitor.script_id == field(row, "script_id")
                        && monitor.run_id == field(row, "run_id")
                        && monitor.state == field(row, "state")
                        && monitor.state == "active"
                        && session_ids.contains(monitor.agent_id.as_str())
                }
                "script_notification_job" | "agent_queue_admission" => {
                    let encoded = if table == "script_notification_job" {
                        "metadata"
                    } else {
                        "payload"
                    };
                    let value: serde_json::Value =
                        serde_json::from_str(row[encoded].as_str().unwrap_or_default()).map_err(
                            |e| Error::InvalidParams(format!("invalid imported notification: {e}")),
                        )?;
                    let metadata = if table == "script_notification_job" {
                        &value
                    } else {
                        &value["messageMetadata"]
                    };
                    let key = if table == "script_notification_job" {
                        "wake_id"
                    } else {
                        "id"
                    };
                    field(row, "workspace_id") == workspace_id.0
                        && session_ids.contains(field(row, "agent_id").as_str())
                        && metadata["type"] == "script_monitor_wake"
                        && metadata["workspaceId"].as_str() == Some(workspace_id.as_str())
                        && metadata["agentId"]
                            .as_str()
                            .is_none_or(|id| id == field(row, "agent_id"))
                        && metadata["monitorId"]
                            .as_str()
                            .is_some_and(|id| field(row, key) == format!("script-monitor:{id}"))
                }
                "agent_message" | "agent_usage_cell" | "agent_queue" => {
                    session_ids.contains(field(row, "agent_id").as_str())
                }
                "agent_message_payload" => {
                    session_ids.contains(field(row, "agent_id").as_str())
                        && message_ids.contains(field(row, "message_id").as_str())
                }
                "completion_watch" => {
                    field(row, "parent_workspace_id") == workspace_id.0
                        || field(row, "child_workspace_id") == workspace_id.0
                }
                _ => field(row, "workspace_id") == workspace_id.0,
            };
            if !ok {
                return Err(Error::InvalidParams(format!(
                    "archive rows/{table}.jsonl contains a row outside workspace {} — import rejected",
                    workspace_id.0
                )));
            }
        }
    }
    Ok(())
}

/// What [`transform_rows`] produced: the insert-ready batch plus the agents
/// that were in-flight at export time (now carrying `interrupted_agent`
/// rows with `resolution='pending'`).
pub(crate) struct TransformOutcome {
    pub rows: Vec<(String, Vec<serde_json::Value>)>,
    pub interrupted_agent_ids: Vec<String>,
}

fn has_discussion_reference(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(map) => {
            map.contains_key("discussionMessageId") || map.values().any(has_discussion_reference)
        }
        serde_json::Value::Array(items) => items.iter().any(has_discussion_reference),
        _ => false,
    }
}

/// Agent statuses that count as in-flight at export time — the same set
/// [`intent_services::feature_api::is_stale_in_flight_status`] heals after a daemon restart, in
/// their persisted DB spellings (serde wire forms of `Active` / `Processing`
/// / `Waiting`).
const IN_FLIGHT_STATUSES: &[&str] = &["active", "Processing", "Waiting"];

/// Apply the import-side row transforms (spec §3/§4):
///
/// - **workspace**: `worktree_path`, `repository_path`, and `path` are
///   rewritten under `<target_root>/<workspaceId>/`; PR linkage columns are
///   kept (monitors re-poll); `browser_client_id` is nulled — it names a
///   client of the source daemon (the `client` table never transfers), so
///   the imported workspace starts unpinned; `owner_principal_id` /
///   `legacy_author_principal_id` are nulled — they name source-daemon
///   principals (the `principal` table never transfers), and the target's
///   workspace insert trigger re-derives the owner from its own primary;
///   `parent_workspace_id` is nulled — lineage does not transfer (§5.1
///   "Workspace lineage").
/// - **`agent_session`**: `acp_session_id` / `backend_session_id` nulled (no
///   stale resume, ACP sessions are process-local), `is_active` forced 0;
///   in-flight statuses (`active`/`Processing`/`Waiting`) become `idle` with
///   a stop reason, and each such agent gains an `interrupted_agent` row
///   (`resolution='pending'`) so `agent.listInterrupted` offers resumption.
///   The 0103 stats counters (`message_count` / `assistant_message_count` /
///   `conversation_bytes`) are zeroed: the target re-inserts the transferred
///   `agent_message` rows through the counter triggers, which rebuild them
///   from zero — importing the exported values would double-count (same
///   rebuild-on-target approach as the FTS index). The next-turn selection
///   is normalized by
///   [`crate::transfer_model_selection::resolve_imported_selection`]: a
///   provider-less row (legacy archive, or a source with no default
///   provider) keeps its model / effort on legacy model-prefix or last-turn
///   evidence for the provider, else the selection is cleared so the target's defaults apply
///   as a unit (intent-hq/intent#5815); `last_turn_*` history is untouched.
///   The conversation `goal` rides as-is, but its `goal_set_by` attribution
///   is nulled: its `principalId` names a source-daemon principal that could
///   collide with (or be forged to match) a target member, the same reason
///   the principal columns above are nulled, and an undecodable archive
///   value must not reach the target (PROTOCOL §5.5 "Conversation goal" →
///   "Attribution": no resolvable writer stores no attribution).
/// - **sandbox** (older archives only): never read — the table no longer
///   exists, so its rows file is skipped. The retired `agent_session`
///   sandbox link columns (`sandbox_id` / `sandbox_path` / `sandbox_branch`)
///   are removed from each session row: the columns no longer exist.
/// - **script**: absolute `cwd` rewritten under the target root.
/// - **draft**: dropped — drafts FK onto `client`, which never transfers.
/// - **`workspace_discussion_message`**: keep the immutable author snapshot;
///   clear the private retry principal so a destination identity collision
///   cannot consume an imported message as a new send's retry. Clear selected
///   principal notification identities while retaining historical body text.
/// - **`interrupted_agent`**: exported pending rows are kept; synthesized rows
///   for newly-interrupted agents are added unless the agent already has one.
fn transform_rows(
    rows: Vec<(String, Vec<serde_json::Value>)>,
    workspace_id: &WorkspaceId,
    target_root: &Path,
    now: &str,
) -> Result<TransformOutcome> {
    let ws_dir = target_root.join(&workspace_id.0);
    let mut interrupted: Vec<(String, String)> = Vec::new(); // (agent_id, prev_status)
    let mut out: Vec<(String, Vec<serde_json::Value>)> = Vec::new();
    let mut existing_interrupted: Vec<serde_json::Value> = Vec::new();

    for (table, mut objects) in rows {
        match table.as_str() {
            "draft"
            | "discussion_agent_grant"
            | "discussion_agent_delivery"
            | "discussion_agent_activity" => continue,
            "agent_queue" => {
                // Also fence archives produced before the source-side filter,
                // including discussion references nested in combined retry groups.
                objects.retain(|row| {
                    !row.get("payload")
                        .and_then(serde_json::Value::as_str)
                        .and_then(|p| serde_json::from_str::<serde_json::Value>(p).ok())
                        .is_some_and(|payload| has_discussion_reference(&payload))
                });
            }
            "workspace_discussion_conversation" => {
                for object in &mut objects {
                    let map = expect_object(&table, object)?;
                    map.insert("first_principal_id".into(), serde_json::Value::Null);
                    map.insert("first_client_message_id".into(), serde_json::Value::Null);
                }
            }
            "workspace_discussion_message" | "discussion_participant" | "discussion_reaction" => {
                for object in &mut objects {
                    let map = expect_object(&table, object)?;
                    map.insert("principal_id".into(), serde_json::Value::Null);
                    if table == "workspace_discussion_message" || table == "discussion_reaction" {
                        map.insert("agent_id".into(), serde_json::Value::Null);
                    }
                    if table == "workspace_discussion_message" {
                        map.insert("agent_activity_json".into(), serde_json::json!("[]"));
                        map.insert("principal_mentions_json".into(), serde_json::json!("[]"));
                    }
                }
            }
            "interrupted_agent" => {
                existing_interrupted = objects;
                continue;
            }
            "hook" => {
                // The owner-wake outbox is the source daemon's delivery
                // state: that daemon may still deliver those wakes, so an
                // imported hook starts with none. Archives exported before
                // the column existed lack it and keep NULL.
                for object in &mut objects {
                    let map = expect_object(&table, object)?;
                    if map.contains_key("pending_wake") {
                        map.insert("pending_wake".into(), serde_json::Value::Null);
                    }
                }
            }
            "event_subscription" => {
                // `delivered_seq` is a source-DB event rowid/row_seq and has
                // no meaning in the destination DB's event log; reset to 0.
                for object in &mut objects {
                    let map = expect_object(&table, object)?;
                    if map.contains_key("delivered_seq") {
                        map.insert("delivered_seq".into(), serde_json::json!(0));
                    }
                }
            }
            "workspace" => {
                for object in &mut objects {
                    let map = expect_object(&table, object)?;
                    for key in ["worktree_path", "repository_path"] {
                        rewrite_path(map, key, &ws_dir);
                    }
                    // `path` is the workspace dir itself — re-root it whole.
                    if let Some(serde_json::Value::String(value)) = map.get_mut("path") {
                        if Path::new(value.as_str()).is_absolute() {
                            *value = ws_dir.to_string_lossy().to_string();
                        }
                    }
                    for key in [
                        "browser_client_id",
                        "owner_principal_id",
                        "legacy_author_principal_id",
                        "parent_workspace_id",
                        "repo_id",
                    ] {
                        if map.contains_key(key) {
                            map.insert(key.into(), serde_json::Value::Null);
                        }
                    }
                    // A retired source workspace lands as Archived: the
                    // import provisions a checkout on this host, so the
                    // "folder deleted" state does not carry over. Archives
                    // exported before `retired_at` existed lack the column
                    // and simply keep NULL.
                    if map.get("status").and_then(serde_json::Value::as_str) == Some("Retired") {
                        map.insert("status".into(), serde_json::json!("Archived"));
                        map.insert("archived".into(), serde_json::json!(1));
                    }
                    if map.contains_key("retired_at") {
                        map.insert("retired_at".into(), serde_json::Value::Null);
                    }
                }
            }
            "agent_session" => {
                for object in &mut objects {
                    let map = expect_object(&table, object)?;
                    map.insert("acp_session_id".into(), serde_json::Value::Null);
                    map.insert("backend_session_id".into(), serde_json::Value::Null);
                    map.insert("is_active".into(), serde_json::json!(0));
                    if map.contains_key("goal_set_by") {
                        map.insert("goal_set_by".into(), serde_json::Value::Null);
                    }
                    for retired in ["sandbox_id", "sandbox_path", "sandbox_branch"] {
                        map.remove(retired);
                    }
                    for counter in [
                        "message_count",
                        "assistant_message_count",
                        "conversation_bytes",
                    ] {
                        map.insert(counter.into(), serde_json::json!(0));
                    }
                    match resolve_imported_selection(map) {
                        ImportedSelection::Kept => {}
                        ImportedSelection::RecoveredFromModelPrefix(provider) => {
                            tracing::info!(
                                agent = map.get("id").and_then(|v| v.as_str()).unwrap_or_default(),
                                provider = %provider,
                                "import: provider-less session selection recovered from its legacy model prefix"
                            );
                        }
                        ImportedSelection::RecoveredFromLastTurn(provider) => {
                            tracing::info!(
                                agent = map.get("id").and_then(|v| v.as_str()).unwrap_or_default(),
                                provider = %provider,
                                "import: provider-less session selection recovered from its last turn"
                            );
                        }
                        ImportedSelection::ClearedToDestinationDefault => {
                            tracing::info!(
                                agent = map.get("id").and_then(|v| v.as_str()).unwrap_or_default(),
                                "import: provider-less session selection cleared to the target defaults"
                            );
                        }
                    }
                    let status = map
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    if IN_FLIGHT_STATUSES.contains(&status.as_str()) {
                        let agent_id = map
                            .get("id")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string();
                        interrupted.push((agent_id, status.clone()));
                        map.insert("status".into(), serde_json::json!("idle"));
                        map.insert(
                            "stop_reason".into(),
                            serde_json::json!(format!(
                                "workspace was transferred while the agent was responding (previous status: {status})"
                            )),
                        );
                        map.insert("stop_reason_timestamp".into(), serde_json::json!(now));
                        map.insert("stop_reason_error_code".into(), serde_json::Value::Null);
                        map.insert("stop_reason_provider_id".into(), serde_json::Value::Null);
                    }
                }
            }
            "attachments" => {
                for object in &mut objects {
                    let map = expect_object(&table, object)?;
                    // Never accept archive-supplied object storage pointers:
                    // cloud imports stamp freshly uploaded destination keys in
                    // `materialize_imported_attachments_object`, and local /
                    // self-hosted imports never store S3 object pointers.
                    map.remove("object_key");
                    map.remove("sha256");
                }
            }
            "script" => {
                for object in &mut objects {
                    let map = expect_object(&table, object)?;
                    rewrite_path(map, "cwd", &ws_dir);
                    // Source process ownership cannot cross daemon hosts.
                    map.insert("was_running".into(), serde_json::json!(0));
                    // The remote agent and machine that authored the script
                    // belong to the source daemon.
                    map.insert("remote_author".into(), serde_json::Value::Null);
                }
            }
            _ => {}
        }
        out.push((table, objects));
    }

    // Merge synthesized interrupted rows with exported ones. Exported
    // PENDING rows win (they carry the original interruption context), but
    // resolved rows are audit history and must not suppress a fresh pending
    // row for an agent in-flight at export time — `agent_id` is the table's
    // PRIMARY KEY, so such a row is rewritten back to pending in place.
    let mut pending: std::collections::HashSet<String> = existing_interrupted
        .iter()
        .filter(|r| r.get("resolution").and_then(|v| v.as_str()) == Some("pending"))
        .filter_map(|r| r.get("agent_id").and_then(|v| v.as_str()))
        .map(str::to_string)
        .collect();
    let mut interrupted_ids: Vec<String> = pending.iter().cloned().collect();
    for (agent_id, prev_status) in interrupted {
        if agent_id.is_empty() || pending.contains(&agent_id) {
            continue;
        }
        pending.insert(agent_id.clone());
        let row = serde_json::json!({
            "agent_id": agent_id,
            "workspace_id": workspace_id.0,
            "prev_status": prev_status,
            "interrupted_at": now,
            "resolution": "pending",
            "resolved_at": serde_json::Value::Null,
        });
        match existing_interrupted
            .iter_mut()
            .find(|r| r.get("agent_id").and_then(|v| v.as_str()) == Some(agent_id.as_str()))
        {
            Some(resolved_audit_row) => *resolved_audit_row = row,
            None => existing_interrupted.push(row),
        }
        interrupted_ids.push(agent_id);
    }
    interrupted_ids.sort();
    out.push(("interrupted_agent".to_string(), existing_interrupted));

    Ok(TransformOutcome {
        rows: out,
        interrupted_agent_ids: interrupted_ids,
    })
}

/// Replace `map[key]`'s LAST path component context: the stored absolute
/// source path keeps only its final component, re-rooted under `ws_dir`.
/// Non-string / relative / empty values are left untouched.
fn rewrite_path(map: &mut serde_json::Map<String, serde_json::Value>, key: &str, ws_dir: &Path) {
    let Some(serde_json::Value::String(value)) = map.get_mut(key) else {
        return;
    };
    let path = Path::new(value.as_str());
    if !path.is_absolute() {
        return;
    }
    let Some(name) = path.file_name() else {
        return;
    };
    *value = ws_dir.join(name).to_string_lossy().to_string();
}

fn expect_object<'v>(
    table: &str,
    value: &'v mut serde_json::Value,
) -> Result<&'v mut serde_json::Map<String, serde_json::Value>> {
    value
        .as_object_mut()
        .ok_or_else(|| Error::InvalidParams(format!("{table} row is not a JSON object")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_core::AgentId;

    fn ws() -> WorkspaceId {
        WorkspaceId("ws-import".to_string())
    }

    fn root() -> PathBuf {
        PathBuf::from("/target/workspaces")
    }

    fn transform_one(table: &str, row: serde_json::Value) -> TransformOutcome {
        transform_rows(
            vec![(table.to_string(), vec![row])],
            &ws(),
            &root(),
            "2026-08-11T00:00:00Z",
        )
        .expect("transform")
    }

    fn find<'o>(outcome: &'o TransformOutcome, table: &str) -> &'o Vec<serde_json::Value> {
        &outcome
            .rows
            .iter()
            .find(|(t, _)| t == table)
            .unwrap_or_else(|| panic!("table {table} missing from outcome"))
            .1
    }

    #[test]
    fn imported_scripts_drop_the_source_daemons_remote_author() {
        let outcome = transform_one(
            "script",
            serde_json::json!({"id":"s", "workspace_id":ws(), "cwd":null, "was_running":1,
                "remote_author":"{\"agentId\":\"a\",\"nodeId\":\"mac\"}"}),
        );
        let script = &find(&outcome, "script")[0];
        assert_eq!(script["remote_author"], serde_json::Value::Null);
        assert_eq!(script["was_running"], serde_json::json!(0));
    }

    #[test]
    fn imported_script_monitor_scope_checks_owner_and_embedded_identity() {
        let monitor = serde_json::json!({"monitorId":"m", "workspaceId":ws(), "agentId":"a",
            "scriptId":"s", "runId":"r", "scriptName":"script", "mode":"command", "state":"active",
            "createdAt":"2026-10-01T00:00:00Z", "expiresAt":"2026-10-01T01:00:00Z"});
        let row = serde_json::json!({"id":"m", "workspace_id":ws(), "agent_id":"a", "script_id":"s",
            "run_id":"r", "state":"active", "row_json":monitor.to_string(), "wake_state":"none"});
        let mut rows = vec![
            (
                "agent_session".into(),
                vec![serde_json::json!({"id":"a", "workspace_id":ws()})],
            ),
            ("script_monitor".into(), vec![row.clone()]),
        ];
        validate_row_scope(&rows, &ws()).unwrap();
        rows[1].1[0]["agent_id"] = serde_json::json!("foreign");
        assert!(validate_row_scope(&rows, &ws()).is_err());
        rows[1].1[0] = row.clone();
        let mut forged = monitor.clone();
        forged["workspaceId"] = serde_json::json!("foreign");
        rows[1].1[0]["row_json"] = serde_json::json!(forged.to_string());
        assert!(validate_row_scope(&rows, &ws()).is_err());
        rows[1].1[0] = row;
        rows[0].1.clear();
        assert!(validate_row_scope(&rows, &ws()).is_err());
        let mut cancelled = monitor;
        cancelled["state"] = serde_json::json!("cancelled");
        rows[1].1[0]["state"] = serde_json::json!("cancelled");
        rows[1].1[0]["row_json"] = serde_json::json!(cancelled.to_string());
        rows[1].1[0]["wake_state"] = serde_json::json!("suppressed");
        assert!(validate_row_scope(&rows, &ws()).is_err());
    }

    #[test]
    fn imported_script_delivery_is_scoped_by_owner_and_embedded_identity() {
        for table in ["script_notification_job", "agent_queue_admission"] {
            let metadata = serde_json::json!({"type":"script_monitor_wake","monitorId":"m","workspaceId":ws(),"agentId":"a"});
            let mut row = serde_json::json!({"id":"script-monitor:m","wake_id":"script-monitor:m","workspace_id":ws(),"agent_id":"a",
                "metadata":metadata.to_string(),"payload":serde_json::json!({"messageMetadata":metadata}).to_string()});
            let mut rows = vec![
                (
                    "agent_session".into(),
                    vec![serde_json::json!({"id":"a","workspace_id":ws()})],
                ),
                (table.into(), vec![row.clone()]),
            ];
            validate_row_scope(&rows, &ws()).unwrap();
            rows[1].1[0]["agent_id"] = serde_json::json!("foreign");
            assert!(validate_row_scope(&rows, &ws()).is_err());
            row["workspace_id"] = serde_json::json!("foreign");
            rows[1].1[0] = row;
            assert!(validate_row_scope(&rows, &ws()).is_err());
        }
    }

    /// Workspace paths are re-rooted under `<target_root>/<workspaceId>/`,
    /// keeping only the source path's final component.
    #[test]
    fn transform_rewrites_workspace_paths() {
        let outcome = transform_one(
            "workspace",
            serde_json::json!({
                "id": "ws-import",
                "worktree_path": "/home/src/intent/workspaces/ws-import/repo",
                "repository_path": "/home/src/code/repo",
                "path": "/home/src/intent/workspaces/ws-import",
            }),
        );
        let row = &find(&outcome, "workspace")[0];
        assert_eq!(row["worktree_path"], "/target/workspaces/ws-import/repo");
        assert_eq!(row["repository_path"], "/target/workspaces/ws-import/repo");
        assert_eq!(row["path"], "/target/workspaces/ws-import");
    }

    /// The browser-client pin names a source-daemon client (the `client`
    /// table never transfers), so the imported workspace starts unpinned;
    /// archives predating the column import untouched.
    #[test]
    fn transform_nulls_workspace_browser_client_pin() {
        let outcome = transform_one(
            "workspace",
            serde_json::json!({ "id": "ws-import", "browser_client_id": "desktop-a" }),
        );
        let row = &find(&outcome, "workspace")[0];
        assert_eq!(row["browser_client_id"], serde_json::Value::Null);

        let outcome = transform_one("workspace", serde_json::json!({ "id": "ws-import" }));
        let row = &find(&outcome, "workspace")[0];
        assert!(row.get("browser_client_id").is_none());
    }

    /// Principal columns name source-daemon principals (the `principal`
    /// table never transfers), so both are nulled and the target's insert
    /// trigger assigns its own primary principal as owner; archives predating
    /// the columns import untouched.
    #[test]
    fn transform_nulls_workspace_principal_columns() {
        let outcome = transform_one(
            "workspace",
            serde_json::json!({
                "id": "ws-import",
                "owner_principal_id": "principal-src",
                "legacy_author_principal_id": "principal-src",
            }),
        );
        let row = &find(&outcome, "workspace")[0];
        assert_eq!(row["owner_principal_id"], serde_json::Value::Null);
        assert_eq!(row["legacy_author_principal_id"], serde_json::Value::Null);

        let outcome = transform_one("workspace", serde_json::json!({ "id": "ws-import" }));
        let row = &find(&outcome, "workspace")[0];
        assert!(row.get("owner_principal_id").is_none());
        assert!(row.get("legacy_author_principal_id").is_none());
    }

    /// The goal attribution names a source-daemon principal that could match
    /// a target member, so the import keeps the goal and nulls `goal_set_by`;
    /// archives predating the column import untouched.
    #[test]
    fn transform_keeps_goal_and_nulls_goal_set_by() {
        let set_by = serde_json::json!({"principalId":"principal-target-member","displayName":"Forged","login":null});
        let outcome = transform_one(
            "agent_session",
            serde_json::json!({
                "id": "agent-import",
                "status": "idle",
                "goal": "ship it",
                "goal_set_by": set_by.to_string(),
            }),
        );
        let row = &find(&outcome, "agent_session")[0];
        assert_eq!(row["goal"], "ship it");
        assert_eq!(row["goal_set_by"], serde_json::Value::Null);

        let outcome = transform_one(
            "agent_session",
            serde_json::json!({ "id": "agent-import", "status": "idle" }),
        );
        let row = &find(&outcome, "agent_session")[0];
        assert!(row.get("goal_set_by").is_none());
    }

    #[test]
    fn discussion_agent_import_clears_retry_identity_grants_and_nested_queue_references() {
        let author = serde_json::json!({"principalId":null,"agentId":"source-agent","displayName":"Source helper","login":null,"avatarUrl":null});
        let rows = vec![
            (
                "workspace_discussion_message".into(),
                vec![
                    serde_json::json!({"principal_id":null,"agent_id":"source-agent","author_json":author.to_string()}),
                ],
            ),
            (
                "discussion_reaction".into(),
                vec![
                    serde_json::json!({"principal_id":null,"agent_id":"source-agent","author_json":author.to_string()}),
                ],
            ),
            (
                "discussion_agent_grant".into(),
                vec![serde_json::json!({"agent_id":"source-agent"})],
            ),
            (
                "discussion_agent_delivery".into(),
                vec![serde_json::json!({"agent_id":"source-agent"})],
            ),
            (
                "agent_queue".into(),
                vec![
                    serde_json::json!({"payload":serde_json::json!({"deliveryGroups":[{"messageMetadata":{"discussionMessageId":"source-message"}}]}).to_string()}),
                    serde_json::json!({"payload":"{}"}),
                ],
            ),
        ];
        let transformed = transform_rows(rows, &ws(), &root(), "now").unwrap();
        assert!(!transformed.rows.iter().any(
            |(name, _)| name == "discussion_agent_grant" || name == "discussion_agent_delivery"
        ));
        let message = &transformed
            .rows
            .iter()
            .find(|(name, _)| name == "workspace_discussion_message")
            .unwrap()
            .1[0];
        let reaction = &transformed
            .rows
            .iter()
            .find(|(name, _)| name == "discussion_reaction")
            .unwrap()
            .1[0];
        assert!(reaction["agent_id"].is_null() && reaction["principal_id"].is_null());
        assert_eq!(reaction["author_json"], author.to_string());
        assert!(message["agent_id"].is_null());
        assert_eq!(message["author_json"], author.to_string());
        assert_eq!(
            transformed
                .rows
                .iter()
                .find(|(name, _)| name == "agent_queue")
                .unwrap()
                .1
                .len(),
            1
        );
    }

    #[test]
    fn discussion_import_clears_principal_mentions_before_store_insertion() {
        let mentions =
            serde_json::json!([{"principalId":"collision","name":"Bob","start":0,"end":4}]);
        let transformed = transform_rows(vec![("workspace_discussion_message".into(), vec![serde_json::json!({"body":"@Bob","principal_mentions_json":mentions.to_string()})])], &ws(), &root(), "now").unwrap();
        let message = &transformed
            .rows
            .iter()
            .find(|(name, _)| name == "workspace_discussion_message")
            .unwrap()
            .1[0];
        assert_eq!(message["principal_mentions_json"], "[]");
        assert_eq!(message["body"], "@Bob");
    }

    #[tokio::test]
    async fn discussion_transfer_does_not_rebind_colliding_human_or_retry_identity() {
        use intent_core::discussion::DiscussionAuthor;
        use intent_core::{with_caller, Caller, HostRole};
        use intent_services::feature_api::tests::{workspace, TempDb};

        let source_db = TempDb::new();
        let source = Store::open(&source_db.path).await.unwrap();
        let target_db = TempDb::new();
        let target = Store::open(&target_db.path).await.unwrap();
        let mut local = target.get_primary_principal().await.unwrap();
        local.login = Some("destination-human".into());
        local.display_name = Some("Destination Human".into());
        local.avatar_url = Some("https://example.test/destination.png".into());
        target.upsert_principal(&local).await.unwrap();
        source.insert_workspace(&workspace(&ws())).await.unwrap();
        // The source author deliberately collides with a different destination
        // profile; historic labels must remain a snapshot, never a live lookup.
        let author = DiscussionAuthor {
            agent_id: None,
            principal_id: Some(local.id.clone()),
            login: Some("source-human".into()),
            display_name: Some("Source Human".into()),
            avatar_url: Some("https://example.test/source.png".into()),
        };
        let mut source_owner = local.clone();
        source_owner.is_primary =
            source.get_primary_principal().await.unwrap().id == source_owner.id;
        source_owner.login = author.login.clone();
        source.upsert_principal(&source_owner).await.unwrap();
        source
            .add_workspace_member(
                &ws(),
                &source_owner.id,
                intent_core::WorkspaceRole::Collaborator,
            )
            .await
            .unwrap();
        let (mut original, _) = source
            .insert_discussion_message(&ws(), "same-key", "source history", &author)
            .await
            .unwrap();
        source
            .set_discussion_reaction(&ws(), "default", &original.id, &source_owner.id, "👍", true)
            .await
            .unwrap();
        original = source
            .list_discussion_messages(&ws(), None, None, 50)
            .await
            .unwrap()
            .messages
            .remove(0);
        let (reply, _) = source
            .send_discussion_message(
                &ws(),
                "source-reply",
                "Quoted response",
                &author,
                &intent_core::discussion::DiscussionTarget {
                    reply_to_message_id: Some(original.id.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut peer = source_owner.clone();
        peer.id = intent_core::PrincipalId::new();
        peer.is_primary = false;
        source.upsert_principal(&peer).await.unwrap();
        source
            .add_workspace_member(&ws(), &peer.id, intent_core::WorkspaceRole::Collaborator)
            .await
            .unwrap();
        let (private, _) = source
            .send_discussion_message(
                &ws(),
                "private-key",
                "private history",
                &author,
                &intent_core::discussion::DiscussionTarget {
                    conversation_id: None,
                    recipient_principal_ids: Some(vec![peer.id]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let rows = source.transfer_export_rows(&ws()).await.unwrap();
        validate_row_scope(&rows, &ws()).unwrap();
        let transformed = transform_rows(rows, &ws(), &root(), "now").unwrap();
        target
            .transfer_import_rows(&transformed.rows)
            .await
            .unwrap();
        let service = crate::register(Services::new_isolated(target));
        let caller = Caller::Wire {
            principal_id: local.id.clone(),
            host_role: HostRole::Owner,
        };
        assert!(!service
            .store()
            .discussion_is_participant(&ws(), &private.conversation.id, &local.id)
            .await
            .unwrap());
        assert!(with_caller(
            caller.clone(),
            service.discussion_history_op(&ws(), &private.conversation.id, None, None, 50)
        )
        .await
        .is_err());
        let archived = service
            .store()
            .discussion_conversation(&ws(), &private.conversation.id)
            .await
            .unwrap();
        assert_eq!(
            archived, private.conversation,
            "source snapshots survive without destination grants"
        );
        let history = with_caller(
            caller.clone(),
            service.discussion_list_op(&ws(), None, None, 50),
        )
        .await
        .unwrap();
        assert_eq!(
            history.messages,
            vec![original.clone(), reply.message.clone()]
        );
        assert_eq!(
            history.messages[1].reply_to.as_ref().unwrap().author,
            author
        );
        let inert = service
            .store()
            .discussion_reaction_state(&ws(), "default", &original.id, &local.id)
            .await
            .unwrap();
        assert_eq!(inert.reactions[0].reactors, original.reactions[0].reactors);
        assert_eq!(inert.reactions[0].count, 1);
        assert!(!inert.reactions[0].reacted);
        let (removed, changed) = service
            .store()
            .set_discussion_reaction(&ws(), "default", &original.id, &local.id, "👍", false)
            .await
            .unwrap();
        assert!(!changed);
        assert_eq!(removed, inert);
        let (added, changed) = service
            .store()
            .set_discussion_reaction(&ws(), "default", &original.id, &local.id, "👍", true)
            .await
            .unwrap();
        assert!(changed);
        assert_eq!(added.reactions[0].reactors.len(), 2);
        assert_eq!(
            added.reactions[0].reactors[0],
            inert.reactions[0].reactors[0]
        );
        assert_eq!(added.reactions[0].count, 2);
        assert!(added.reactions[0].reacted);
        assert_eq!(added.reaction_version, 2);
        let next = with_caller(
            caller.clone(),
            service.discussion_send_op(&ws(), "same-key", "destination message"),
        )
        .await
        .unwrap();
        assert_ne!(next.id, original.id);
        assert_eq!(next.sequence, 3);
        assert_eq!(next.body, "destination message");
        assert_eq!(next.author.principal_id, Some(local.id));
        assert_eq!(next.author.login, local.login);
        assert_eq!(next.author.display_name, local.display_name);
        assert_eq!(next.author.avatar_url, local.avatar_url);
        let retry = with_caller(
            caller,
            service.discussion_send_op(&ws(), "same-key", "destination message"),
        )
        .await
        .unwrap();
        assert_eq!(retry, next);
    }

    /// Relative / null path values are left untouched by the rewrite.
    #[test]
    fn transform_leaves_relative_and_null_paths() {
        let outcome = transform_one(
            "workspace",
            serde_json::json!({
                "id": "ws-import",
                "worktree_path": null,
                "repository_path": "relative/path",
            }),
        );
        let row = &find(&outcome, "workspace")[0];
        assert_eq!(row["worktree_path"], serde_json::Value::Null);
        assert_eq!(row["repository_path"], "relative/path");
    }

    /// Next-turn selection normalization (intent-hq/intent#5815): an
    /// explicit provider passes through with its model / effort; a legacy
    /// provider-less row keeps its selection only when the last committed
    /// turn ran exactly that model on a named provider (adopted); without
    /// such evidence the model and effort are cleared as a unit so the
    /// target's defaults apply — the provider is never inferred from the
    /// target. `last_turn_*` history is preserved in every case.
    #[test]
    fn transform_normalizes_session_selection() {
        let rows = vec![(
            "agent_session".to_string(),
            vec![
                serde_json::json!({
                    "id": "explicit", "status": "idle",
                    "provider": "codex", "model": "gpt-6-astra", "reasoning_effort": "xhigh",
                    "last_turn_provider": "auggie", "last_turn_model": "gpt6-astra"
                }),
                serde_json::json!({
                    "id": "recovered", "status": "idle",
                    "provider": null, "model": "gpt6-astra", "reasoning_effort": "high",
                    "last_turn_provider": "auggie", "last_turn_model": "gpt6-astra"
                }),
                serde_json::json!({
                    "id": "cleared", "status": "idle",
                    "provider": null, "model": "gpt6-astra", "reasoning_effort": "high",
                    "last_turn_provider": null, "last_turn_model": null
                }),
                serde_json::json!({
                    "id": "auto", "status": "idle",
                    "provider": null, "model": null, "reasoning_effort": null,
                    "last_turn_provider": "auggie", "last_turn_model": null
                }),
            ],
        )];
        let outcome =
            transform_rows(rows, &ws(), &root(), "2026-08-11T00:00:00Z").expect("transform");
        let sessions = find(&outcome, "agent_session");
        let by_id = |id: &str| {
            sessions
                .iter()
                .find(|s| s["id"] == id)
                .unwrap_or_else(|| panic!("session {id}"))
        };
        let explicit = by_id("explicit");
        assert_eq!(explicit["provider"], "codex");
        assert_eq!(explicit["model"], "gpt-6-astra");
        assert_eq!(explicit["reasoning_effort"], "xhigh");
        assert_eq!(explicit["last_turn_provider"], "auggie");
        assert_eq!(explicit["last_turn_model"], "gpt6-astra");

        let recovered = by_id("recovered");
        assert_eq!(
            recovered["provider"], "auggie",
            "adopted from the last turn"
        );
        assert_eq!(recovered["model"], "gpt6-astra");
        assert_eq!(recovered["reasoning_effort"], "high");
        assert_eq!(recovered["last_turn_provider"], "auggie");
        assert_eq!(recovered["last_turn_model"], "gpt6-astra");

        let cleared = by_id("cleared");
        assert_eq!(
            cleared["provider"],
            serde_json::Value::Null,
            "never inferred"
        );
        assert_eq!(cleared["model"], serde_json::Value::Null);
        assert_eq!(cleared["reasoning_effort"], serde_json::Value::Null);

        let auto = by_id("auto");
        assert_eq!(auto["provider"], serde_json::Value::Null);
        assert_eq!(auto["model"], serde_json::Value::Null);
        assert_eq!(auto["reasoning_effort"], serde_json::Value::Null);
        assert_eq!(auto["last_turn_provider"], "auggie", "history untouched");
    }

    /// In-flight agent sessions (all three spellings) are forced idle with
    /// nulled session ids and gain a pending `interrupted_agent` row; settled
    /// sessions only get the session-id/is_active scrub.
    #[test]
    fn transform_interrupts_in_flight_agents() {
        let rows = vec![(
            "agent_session".to_string(),
            vec![
                serde_json::json!({
                    "id": "agent-a", "status": "active",
                    "acp_session_id": "acp-1", "backend_session_id": "b-1",
                    "is_active": 1
                }),
                serde_json::json!({ "id": "agent-b", "status": "Processing" }),
                serde_json::json!({ "id": "agent-c", "status": "Waiting" }),
                serde_json::json!({
                    "id": "agent-d", "status": "idle", "acp_session_id": "acp-4"
                }),
            ],
        )];
        let outcome =
            transform_rows(rows, &ws(), &root(), "2026-08-11T00:00:00Z").expect("transform");
        let sessions = find(&outcome, "agent_session");
        for s in sessions {
            assert_eq!(s["acp_session_id"], serde_json::Value::Null);
            assert_eq!(s["backend_session_id"], serde_json::Value::Null);
            assert_eq!(s["is_active"], 0);
            assert_eq!(s["message_count"], 0, "0103 counters zeroed for rebuild");
            assert_eq!(s["assistant_message_count"], 0);
            assert_eq!(s["conversation_bytes"], 0);
        }
        assert!(sessions[..3].iter().all(|s| s["status"] == "idle"));
        assert!(sessions[..3]
            .iter()
            .all(|s| s["stop_reason"].as_str().unwrap().contains("transferred")));
        assert_eq!(sessions[3]["status"], "idle");
        assert!(sessions[3].get("stop_reason").is_none());

        assert_eq!(
            outcome.interrupted_agent_ids,
            vec!["agent-a", "agent-b", "agent-c"]
        );
        let interrupted = find(&outcome, "interrupted_agent");
        assert_eq!(interrupted.len(), 3);
        let a = interrupted
            .iter()
            .find(|r| r["agent_id"] == "agent-a")
            .expect("agent-a row");
        assert_eq!(a["prev_status"], "active");
        assert_eq!(a["resolution"], "pending");
        assert_eq!(a["workspace_id"], "ws-import");
    }

    /// An exported pending `interrupted_agent` row wins over a synthesized
    /// one for the same agent (original interruption context preserved).
    #[test]
    fn transform_keeps_exported_interrupted_rows() {
        let rows = vec![
            (
                "agent_session".to_string(),
                vec![serde_json::json!({ "id": "agent-a", "status": "active" })],
            ),
            (
                "interrupted_agent".to_string(),
                vec![serde_json::json!({
                    "agent_id": "agent-a", "workspace_id": "ws-import",
                    "prev_status": "Waiting", "interrupted_at": "2026-01-01T00:00:00Z",
                    "resolution": "pending"
                })],
            ),
        ];
        let outcome =
            transform_rows(rows, &ws(), &root(), "2026-08-11T00:00:00Z").expect("transform");
        let interrupted = find(&outcome, "interrupted_agent");
        assert_eq!(interrupted.len(), 1, "no duplicate for agent-a");
        assert_eq!(interrupted[0]["prev_status"], "Waiting");
        assert_eq!(interrupted[0]["interrupted_at"], "2026-01-01T00:00:00Z");
    }

    /// A RESOLVED audit row (the agent was interrupted before, then resumed)
    /// must NOT suppress the fresh pending row for an agent in-flight at
    /// export time: `agent_id` is the PK, so the audit row is rewritten back
    /// to pending in place.
    #[test]
    fn transform_resolved_audit_row_does_not_suppress_new_interruption() {
        let rows = vec![
            (
                "agent_session".to_string(),
                vec![serde_json::json!({ "id": "agent-a", "status": "active" })],
            ),
            (
                "interrupted_agent".to_string(),
                vec![serde_json::json!({
                    "agent_id": "agent-a", "workspace_id": "ws-import",
                    "prev_status": "Waiting", "interrupted_at": "2026-01-01T00:00:00Z",
                    "resolution": "resumed", "resolved_at": "2026-01-02T00:00:00Z"
                })],
            ),
        ];
        let outcome =
            transform_rows(rows, &ws(), &root(), "2026-08-11T00:00:00Z").expect("transform");
        let interrupted = find(&outcome, "interrupted_agent");
        assert_eq!(interrupted.len(), 1, "one row per agent (PK)");
        assert_eq!(interrupted[0]["resolution"], "pending");
        assert_eq!(interrupted[0]["prev_status"], "active");
        assert_eq!(interrupted[0]["interrupted_at"], "2026-08-11T00:00:00Z");
        assert_eq!(interrupted[0]["resolved_at"], serde_json::Value::Null);
        assert_eq!(outcome.interrupted_agent_ids, vec!["agent-a"]);
    }

    /// Rows outside the manifest's workspace are rejected: smuggled second
    /// `workspace` rows, child rows scoped to another workspace, and
    /// `agent_message` rows whose owning session is not in the archive.
    #[test]
    fn validate_row_scope_rejects_out_of_scope_rows() {
        let ws = ws();
        let scoped = |rows: Vec<(&str, Vec<serde_json::Value>)>| {
            validate_row_scope(
                &rows
                    .into_iter()
                    .map(|(t, r)| (t.to_string(), r))
                    .collect::<Vec<_>>(),
                &ws,
            )
        };

        assert!(scoped(vec![(
            "workspace",
            vec![
                serde_json::json!({ "id": "ws-import" }),
                serde_json::json!({ "id": "ws-smuggled" }),
            ],
        )])
        .is_err());
        assert!(scoped(vec![(
            "note",
            vec![serde_json::json!({ "id": "n1", "workspace_id": "ws-other" })],
        )])
        .is_err());
        assert!(scoped(vec![(
            "agent_message",
            vec![serde_json::json!({ "id": 1, "agent_id": "agent-elsewhere" })],
        )])
        .is_err());
        // Payload row with an in-scope agent_id but a message_id pointing
        // outside the archive: rejected — it would splice payload bytes
        // into an existing message of another workspace.
        assert!(scoped(vec![
            ("workspace", vec![serde_json::json!({ "id": "ws-import" })],),
            (
                "agent_session",
                vec![serde_json::json!({ "id": "agent-a", "workspace_id": "ws-import" })],
            ),
            (
                "agent_message",
                vec![serde_json::json!({ "id": "msg-a", "agent_id": "agent-a" })],
            ),
            (
                "agent_message_payload",
                vec![serde_json::json!({
                    "message_id": "msg-foreign", "agent_id": "agent-a",
                    "block_ordinal": 0, "kind": "tool_result_output",
                    "encoding": "none", "body": { "$base64": "e30=" }
                })],
            ),
        ])
        .is_err());
        assert!(scoped(vec![(
            "completion_watch",
            vec![serde_json::json!({
                "id": "w1", "parent_workspace_id": "ws-a", "child_workspace_id": "ws-b"
            })],
        )])
        .is_err());

        assert!(scoped(vec![
            ("workspace", vec![serde_json::json!({ "id": "ws-import" })],),
            (
                "agent_session",
                vec![serde_json::json!({ "id": "agent-a", "workspace_id": "ws-import" })],
            ),
            (
                "agent_message",
                vec![serde_json::json!({ "id": "msg-a", "agent_id": "agent-a" })],
            ),
            (
                "agent_message_payload",
                vec![serde_json::json!({
                    "message_id": "msg-a", "agent_id": "agent-a",
                    "block_ordinal": 0, "kind": "tool_result_output",
                    "encoding": "none", "body": { "$base64": "e30=" }
                })],
            ),
            (
                "agent_usage_cell",
                vec![serde_json::json!({ "agent_id": "agent-a", "model": "m" })],
            ),
            (
                "completion_watch",
                vec![serde_json::json!({
                    "id": "w1", "parent_workspace_id": "ws-import",
                    "child_workspace_id": "ws-b"
                })],
            ),
        ])
        .is_ok());
    }

    /// Drafts are dropped entirely (their owning `client` never transfers).
    #[test]
    fn transform_drops_drafts() {
        let outcome = transform_one(
            "draft",
            serde_json::json!({ "workspace_id": "ws-import", "text": "d" }),
        );
        assert!(!outcome.rows.iter().any(|(t, _)| t == "draft"));
    }

    /// An older archive's session sandbox link columns are removed (the
    /// columns no longer exist); script cwds re-root like workspace paths.
    #[test]
    fn transform_clears_sandbox_links_and_rewrites_script_paths() {
        let outcome = transform_one(
            "agent_session",
            serde_json::json!({
                "id": "agent-a", "workspace_id": "ws-import", "status": "idle",
                "sandbox_id": "sb-1",
                "sandbox_path": "/src/ws/old/sandboxes/agent-a/repo-slug",
                "sandbox_branch": "sb/agent-a"
            }),
        );
        let session = &find(&outcome, "agent_session")[0];
        for key in ["sandbox_id", "sandbox_path", "sandbox_branch"] {
            assert!(session.get(key).is_none(), "{key} removed: {session}");
        }

        let outcome = transform_one(
            "script",
            serde_json::json!({ "id": "s-1", "cwd": "/src/ws/old/repo" }),
        );
        assert_eq!(
            find(&outcome, "script")[0]["cwd"],
            "/target/workspaces/ws-import/repo"
        );
    }

    /// Untouched tables (notes, monitors…) and hook rows without an outbox
    /// pass through verbatim.
    #[test]
    fn transform_passes_other_tables_through() {
        let row = serde_json::json!({
            "hook_id": "h-1", "workspace_id": "ws-import",
            "code": "return { dispatch: false }", "state": "scheduled"
        });
        let outcome = transform_one("hook", row.clone());
        assert_eq!(find(&outcome, "hook")[0], row);
    }

    /// An imported hook starts with an empty owner-wake outbox: the source
    /// daemon's undelivered wakes stay its own.
    #[test]
    fn transform_clears_the_hook_wake_outbox() {
        let mut row = serde_json::json!({
            "hook_id": "h-1", "workspace_id": "ws-import",
            "code": "return { dispatch: false }", "state": "scheduled",
            "pending_wake": "[{\"id\":\"hook-wake:h-1:1\"}]"
        });
        let outcome = transform_one("hook", row.clone());
        row["pending_wake"] = serde_json::Value::Null;
        assert_eq!(find(&outcome, "hook")[0], row);
    }

    // ---- functional lifecycle tests -------------------------------------

    use intent_store::Store;

    struct TempDir(PathBuf);
    impl TempDir {
        fn new(prefix: &str) -> Self {
            let p = std::env::temp_dir().join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&p).expect("mkdir");
            Self(p)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Pin the zip-slip safety `assemble_and_extract` relies on: hostile
    /// entry names (`../evil`, absolute paths) and symlinks targeting
    /// outside the destination must not write outside the extraction dir,
    /// whatever the `zip` crate's policy (sanitize or error) is. This is the
    /// guard for `zip` upgrades: a bump must keep it passing unchanged.
    #[test]
    fn extract_rejects_hostile_entries() {
        use std::io::Write as _;

        type Writer<'a> = zip::ZipWriter<&'a mut std::io::Cursor<Vec<u8>>>;
        let run = |build: &dyn for<'a> Fn(&mut Writer<'a>)| {
            let staging = TempDir::new("import-zip-slip");
            let mut buf = std::io::Cursor::new(Vec::new());
            let mut writer = zip::ZipWriter::new(&mut buf);
            build(&mut writer);
            writer.finish().expect("zip");
            let archive = buf.into_inner();
            std::fs::write(staging.0.join(chunk_file_name(0)), &archive).expect("chunk");
            let extracted = staging.0.join("extracted");
            let result = assemble_and_extract(
                &staging.0,
                &[0],
                archive.len() as u64,
                &sha256_hex(&archive),
                &extracted,
            );
            (staging, result)
        };
        let options = || zip::write::FileOptions::<'_, '_, ()>::default();

        // Path traversal in an entry name (`/` and `\\` separators) fails
        // the extraction outright and writes nothing outside it.
        for name in ["../evil.txt", "a/../../evil.txt", "..\\evil.txt"] {
            let (staging, result) = run(&|writer| {
                writer.start_file(name, options()).expect("entry");
                writer.write_all(b"escaped").expect("bytes");
            });
            assert!(
                result.is_err(),
                "traversal entry {name:?} must fail the extraction (result: {result:?})"
            );
            assert!(
                !staging.0.parent().unwrap().join("evil.txt").exists(),
                "traversal entry {name:?} must not escape the extraction dir"
            );
        }

        // Absolute entry name.
        let escape_target = TempDir::new("import-zip-slip-target");
        let abs = escape_target.0.join("evil-abs.txt");
        let abs_name = abs.to_string_lossy().to_string();
        let (staging, result) = run(&|writer| {
            writer.start_file(&*abs_name, options()).expect("entry");
            writer.write_all(b"escaped").expect("bytes");
        });
        assert!(
            !abs.exists(),
            "absolute entry must not escape the extraction dir (result: {result:?})"
        );
        // ...because it is re-rooted under the extraction dir instead
        // (Unix only: elsewhere the absolute form carries a drive prefix).
        if cfg!(unix) {
            assert!(result.is_ok(), "absolute entry is re-rooted: {result:?}");
            assert!(
                staging
                    .0
                    .join("extracted")
                    .join(abs.strip_prefix("/").unwrap())
                    .is_file(),
                "absolute entry must land inside the extraction dir"
            );
        }

        // Symlink whose target points outside the destination, plus a file
        // extracted THROUGH it. The extraction must FAIL (failing the whole
        // commit — extraction is not atomic, so an intermediate entry may
        // linger inside the staging dir, which a failed commit discards) and
        // nothing may land outside the extraction dir.
        let (_staging, result) = run(&|writer| {
            writer
                .add_symlink("link", "/", options())
                .expect("symlink entry");
            writer
                .start_file("link/evil-via-link.txt", options())
                .expect("entry");
            writer.write_all(b"escaped").expect("bytes");
        });
        assert!(
            result.is_err(),
            "escaping symlink must fail the extraction (result: {result:?})"
        );
        assert!(
            !Path::new("/evil-via-link.txt").exists(),
            "symlink-relayed entry must not escape (result: {result:?})"
        );

        // Symlink entries targeting outside the destination fail the
        // extraction and leave nothing behind.
        for target in ["/etc", "../outside"] {
            let (staging, result) = run(&|writer| {
                writer
                    .add_symlink("link", target, options())
                    .expect("symlink entry");
            });
            assert!(
                result.is_err(),
                "escaping symlink to {target:?} must fail the extraction (result: {result:?})"
            );
            assert!(
                std::fs::symlink_metadata(staging.0.join("extracted").join("link")).is_err(),
                "escaping symlink to {target:?} must not be created"
            );
        }
    }

    /// Pin `zip`'s entry-name sanitizing rules, as exposed by
    /// `ZipFile::enclosed_name`, across `zip` upgrades: any `..` that climbs
    /// out of the root (with `/` or `\\` separators) is rejected, absolute
    /// names are re-rooted, and `.` / inner `..` normalize within the root.
    /// `extract` applies the same rules through an internal path
    /// (`safe_prepare_path`), so `extract_rejects_hostile_entries` is what
    /// pins the extraction itself.
    #[test]
    fn enclosed_name_rejects_traversal() {
        use std::io::Write as _;

        let cases: &[(&str, Option<&str>)] = &[
            ("../evil.txt", None),
            ("a/../../evil.txt", None),
            ("../evildir/", None),
            ("..\\evil.txt", None),
            ("/abs/evil.txt", Some("abs/evil.txt")),
            ("./ok.txt", Some("ok.txt")),
            ("a/../ok2.txt", Some("ok2.txt")),
            ("a/b/c.txt", Some("a/b/c.txt")),
            ("dir/", Some("dir")),
        ];
        let mut buf = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut buf);
            let options = zip::write::FileOptions::<'_, '_, ()>::default();
            for (name, _) in cases {
                if name.ends_with('/') {
                    writer.add_directory(*name, options).expect("dir entry");
                } else {
                    writer.start_file(*name, options).expect("entry");
                    writer.write_all(b"x").expect("bytes");
                }
            }
            writer.finish().expect("zip");
        }
        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(buf.into_inner())).expect("zip");
        assert_eq!(zip.len(), cases.len());
        for (index, (name, expected)) in cases.iter().enumerate() {
            let entry = zip.by_index(index).expect("entry");
            assert_eq!(
                entry.enclosed_name(),
                expected.map(std::path::PathBuf::from),
                "enclosed_name({name:?})"
            );
        }
    }

    // Bind the directory before Services so consumers drop before cleanup.
    async fn fresh_services(
        workspaces_root: &Path,
        assets_root: &Path,
    ) -> (tempfile::TempDir, Services) {
        let db_dir = intent_services::feature_api::test_support::test_tempdir("import-test-");
        let db = db_dir.path().join("store.db");
        let store = Store::open(&db).await.expect("open store");
        let svc = crate::register(Services::new_isolated(store))
            .with_workspaces_root(workspaces_root.to_path_buf())
            .with_assets_root(assets_root.to_path_buf());
        (db_dir, svc)
    }

    fn manifest(ws: &WorkspaceId) -> TransferManifest {
        TransferManifest {
            format_version: TRANSFER_FORMAT_VERSION,
            creating_intentd_version: CREATING_INTENTD_VERSION.to_string(),
            workspace_id: ws.clone(),
            created_at: "2026-08-11T00:00:00Z".to_string(),
            tables: vec![],
            assets: vec![],
            attachments: vec![],
            git: intent_core::transfer::TransferGitSummary {
                has_repository: false,
                branch: None,
                dirty_files: vec![],
                sandbox_branches: vec![],
                submodules: vec![],
            },
        }
    }

    /// Build a fixture archive: manifest.json + rows/*.jsonl (+ one asset).
    fn build_archive(m: &TransferManifest, rows: &[(&str, Vec<serde_json::Value>)]) -> Vec<u8> {
        build_archive_full(m, rows, None, &[])
    }

    /// [`build_archive`] plus an optional `git/repo.bundle` + `git/refs.json`
    /// payload, matching the export orchestrator's archive layout.
    fn build_archive_with_git(
        m: &TransferManifest,
        rows: &[(&str, Vec<serde_json::Value>)],
        git: Option<(&Path, &TransferRefsManifest)>,
    ) -> Vec<u8> {
        build_archive_full(m, rows, git, &[])
    }

    /// [`build_archive`] plus optional git payload and
    /// `attachments/<attachmentId>` file entries.
    fn build_archive_full(
        m: &TransferManifest,
        rows: &[(&str, Vec<serde_json::Value>)],
        git: Option<(&Path, &TransferRefsManifest)>,
        attachments: &[(&str, &[u8])],
    ) -> Vec<u8> {
        use std::io::Write as _;
        let mut buf = std::io::Cursor::new(Vec::new());
        let mut zip = zip::ZipWriter::new(&mut buf);
        let options: zip::write::FileOptions<'_, '_, ()> = zip::write::FileOptions::default();
        zip.start_file("manifest.json", options).expect("manifest");
        zip.write_all(serde_json::to_string(m).expect("json").as_bytes())
            .expect("manifest bytes");
        for (table, objects) in rows {
            zip.start_file(format!("rows/{table}.jsonl"), options)
                .expect("row file");
            for o in objects {
                let line = format!("{}\n", serde_json::to_string(o).expect("row json"));
                zip.write_all(line.as_bytes()).expect("row bytes");
            }
        }
        zip.start_file("assets/img.png", options).expect("asset");
        zip.write_all(b"asset-bytes").expect("asset bytes");
        for (id, bytes) in attachments {
            zip.start_file(format!("attachments/{id}"), options)
                .expect("attachment");
            zip.write_all(bytes).expect("attachment bytes");
        }
        if let Some((bundle_path, refs)) = git {
            zip.start_file("git/repo.bundle", options).expect("bundle");
            zip.write_all(&std::fs::read(bundle_path).expect("bundle bytes"))
                .expect("bundle write");
            zip.start_file("git/refs.json", options).expect("refs");
            zip.write_all(serde_json::to_string(refs).expect("refs json").as_bytes())
                .expect("refs write");
        }
        zip.finish().expect("finish zip");
        buf.into_inner()
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        let mut hasher = sha2::Sha256::new();
        hasher.update(bytes);
        hasher.finalize().iter().fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
    }

    fn b64(bytes: &[u8]) -> String {
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    fn fixture_rows(ws: &WorkspaceId) -> Vec<(&'static str, Vec<serde_json::Value>)> {
        let t = "2026-08-11T00:00:00Z";
        vec![
            (
                "workspace",
                vec![serde_json::json!({
                    "id": ws.0, "title": "Imported", "branch": "main",
                    "status": "Active", "worktree_path": "/src/ws/repo",
                    "created_at": t, "updated_at": t
                })],
            ),
            (
                "note",
                vec![serde_json::json!({
                    "id": "n1", "workspace_id": ws.0, "title": "N", "content": "body",
                    "created_at": t, "updated_at": t
                })],
            ),
            (
                "agent_session",
                // Exported 0103 counter values are deliberately wrong (999):
                // the import transform zeroes them and the agent_message
                // re-inserts below rebuild them through the triggers.
                vec![serde_json::json!({
                    "id": "agent-live", "workspace_id": ws.0, "name": "A",
                    "status": "active", "is_active": 1,
                    "acp_session_id": "acp-1", "backend_session_id": "b-1",
                    "message_count": 999, "assistant_message_count": 999,
                    "conversation_bytes": 999,
                    "created_at": t, "updated_at": t
                })],
            ),
            (
                "agent_message",
                vec![
                    serde_json::json!({
                        "id": "m-1", "agent_id": "agent-live", "seq": 1,
                        "role": "user", "content": "[\"hi\"]", "created_at": t
                    }),
                    serde_json::json!({
                        "id": "m-2", "agent_id": "agent-live", "seq": 2,
                        "role": "assistant", "content": "[\"hello\"]", "created_at": t
                    }),
                ],
            ),
            (
                "hook",
                vec![serde_json::json!({
                    "hook_id": "h-1", "workspace_id": ws.0, "agent_id": "agent-live",
                    "name": "H", "code": "return { dispatch: false }",
                    "delay_ms": 10000, "state": "scheduled", "created_at": t,
                    "next_run_at": "2027-01-01T00:00:00Z",
                    "expires_at": "2027-01-01T00:30:00Z"
                })],
            ),
            (
                "draft",
                vec![serde_json::json!({
                    "workspace_id": ws.0, "agent_id": "agent-live",
                    "client_id": "client-x", "text": "d", "updated_at": t
                })],
            ),
            (
                "attachments",
                vec![
                    serde_json::json!({
                        "id": "att-live", "workspace_id": ws.0,
                        "file_name": "doc.pdf", "mime_type": "application/pdf",
                        "size": 16, "uploaded_at": t,
                        "stored_path": ".intent/attachments/doc.pdf"
                    }),
                    // Deleted-is-deleted: a registry row with no matching
                    // archive file entry imports as a row without a file.
                    serde_json::json!({
                        "id": "att-gone", "workspace_id": ws.0,
                        "file_name": "gone.txt", "mime_type": null,
                        "size": 3, "uploaded_at": t,
                        "stored_path": ".intent/attachments/gone.txt"
                    }),
                ],
            ),
        ]
    }

    struct SelectionFixture {
        root: TempDir,
        _env: intent_services::feature_api::agent_manager::tests::EnvGuard,
    }

    impl Drop for SelectionFixture {
        fn drop(&mut self) {
            if !std::thread::panicking() {
                assert!(
                    !self.root.0.join("bin/codex.launched").exists(),
                    "import selection must not launch the installed CLI"
                );
            }
        }
    }

    async fn selection_fixture() -> (SelectionFixture, TempDir, tempfile::TempDir, Services) {
        let root = TempDir::new("import-selection");
        // Codex availability requires its canonical installed CLI, even when
        // the legacy adapter override below is present. Import only inspects
        // executable paths and cached catalogs; it must not run the CLI.
        let bin = root.0.join("bin");
        std::fs::create_dir(&bin).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let cli = bin.join("codex");
            std::fs::write(&cli, "#!/bin/sh\n: > \"$0.launched\"\nexit 91\n").unwrap();
            std::fs::set_permissions(cli, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        #[cfg(windows)]
        std::fs::write(bin.join("codex.exe"), b"discovery-only fixture").unwrap();
        let mut paths = vec![bin];
        paths.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        let path = std::env::join_paths(paths).unwrap();
        let env = intent_services::feature_api::agent_manager::tests::EnvGuard::set_all(&[(
            "PATH",
            path.to_str().unwrap(),
        )]);
        let assets = TempDir::new("import-selection-assets");
        let registry = std::sync::Arc::new(
            intent_services::feature_api::SettingsRegistry::load(root.0.join("config.toml"))
                .unwrap(),
        );
        // Discovery and resolve_spawn only inspect these executable paths;
        // importing must never execute them or open an ACP session.
        registry
            .apply(&[
                ("model.defaultProvider".into(), serde_json::json!("codex")),
                ("model.default".into(), serde_json::json!("global-default")),
                (
                    "model.providerDefaults".into(),
                    serde_json::json!({"codex": "gpt-6-astra"}),
                ),
                (
                    "model.defaultReasoningEffort".into(),
                    serde_json::json!("high"),
                ),
                (
                    "providers.paths".into(),
                    serde_json::json!({
                        "auggie": std::env::current_exe().unwrap(),
                        "codex": std::env::current_exe().unwrap()
                    }),
                ),
            ])
            .unwrap();
        let (db_dir, svc) = fresh_services(&root.0, &assets.0).await;
        let svc = svc.with_settings_registry(registry);
        for (provider, model) in [("codex", "gpt-6-astra"), ("auggie", "gpt6-astra")] {
            seed_selection_catalog(
                &svc,
                provider,
                model,
                intent_services::feature_api::model_catalog::ModelCatalogCache::now_ms(),
            );
        }
        (SelectionFixture { root, _env: env }, assets, db_dir, svc)
    }

    fn seed_selection_catalog(svc: &Services, provider: &str, model: &str, now: u64) {
        let source = intent_services::feature_api::model_catalog::source_for(provider).unwrap();
        svc.models_catalog_for_test().test_store(provider, &(source.version_key)(), vec![serde_json::json!({
            "id": model, "provider": provider, "isDefault": true, "effortLevels": ["low", "high"]
        })], now);
    }

    async fn import_selection(
        svc: &Services,
        selection: serde_json::Value,
    ) -> intent_core::AgentSession {
        let ws = WorkspaceId::from("ws-selection");
        let mut rows = fixture_rows(&ws);
        let row = &mut rows
            .iter_mut()
            .find(|(table, _)| *table == "agent_session")
            .unwrap()
            .1[0];
        row["status"] = serde_json::json!("idle");
        row["last_turn_provider"] = serde_json::json!("auggie");
        row["last_turn_model"] = serde_json::json!("gpt6-astra");
        row["effort_levels"] = serde_json::json!("[\"source-only-effort\"]");
        row.as_object_mut()
            .unwrap()
            .extend(selection.as_object().unwrap().clone());
        let historical_model = row["last_turn_model"].clone();
        let historical_provider = row["last_turn_provider"].clone();
        let manifest = manifest(&ws);
        let archive = build_archive_full(&manifest, &rows, None, &[]);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(manifest).unwrap(),
                archive.len() as u64,
                sha256_hex(&archive),
            )
            .await
            .unwrap();
        let id = begin["importId"].as_str().unwrap().to_string();
        svc.workspace_import_chunk_op(id.clone(), 0, b64(&archive))
            .await
            .unwrap();
        svc.workspace_import_commit_op(id).await.unwrap();
        let agent = intent_core::AgentId::from("agent-live");
        let session = svc
            .store()
            .get_agent_session_with_transcript(&agent)
            .await
            .unwrap();
        assert!(!session.is_active);
        assert!(session.acp_session_id.is_none());
        assert!(session.backend_session_id.is_none());
        let persisted = svc.store().transfer_export_rows(&ws).await.unwrap();
        let raw = &persisted
            .iter()
            .find(|(table, _)| table == "agent_session")
            .unwrap()
            .1[0];
        assert_eq!(
            raw["last_turn_model"], historical_model,
            "import must not rewrite history"
        );
        assert_eq!(
            raw["last_turn_provider"], historical_provider,
            "import must not rewrite history"
        );
        assert_eq!(
            svc.store()
                .transfer_table_stats(&ws)
                .await
                .unwrap()
                .iter()
                .find(|s| s.name == "agent_message")
                .unwrap()
                .row_count,
            2
        );
        session
    }

    fn assert_selection(
        svc: &Services,
        session: &intent_core::AgentSession,
        provider: &str,
        model: Option<&str>,
        effort: Option<&str>,
    ) {
        assert_eq!(
            (
                session.provider.as_deref(),
                session.model.as_deref(),
                session.reasoning_effort.as_deref()
            ),
            (Some(provider), model, effort)
        );
        assert_eq!(
            intent_services::feature_api::agent_manager::imported_spawn_selection_for_test(
                session,
                &svc.effective_settings()
            ),
            (
                provider.into(),
                model.map(str::to_string),
                effort.map(str::to_string)
            )
        );
        assert!(
            session.effort_levels.is_none(),
            "source capabilities are not destination evidence"
        );
        assert!(session.attention_request_kind.is_none());
    }

    #[tokio::test]
    async fn import_selection_disabled_auggie_uses_destination_defaults() {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        svc.settings_registry()
            .unwrap()
            .apply(&[(
                "providers.enabled".into(),
                serde_json::json!({"auggie": false}),
            )])
            .unwrap();
        let session = import_selection(&svc, serde_json::json!({"provider":"auggie", "model":"gpt6-astra", "reasoning_effort":"low"})).await;
        assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("high"));
    }

    #[tokio::test]
    async fn import_selection_missing_model_uses_destination_defaults() {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        let session = import_selection(&svc, serde_json::json!({"provider":"auggie", "model":"removed-model", "reasoning_effort":"low"})).await;
        assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("high"));
    }

    #[tokio::test]
    async fn import_selection_unsupported_effort_replaces_entire_selection() {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        let session = import_selection(&svc, serde_json::json!({"provider":"auggie", "model":"gpt6-astra", "reasoning_effort":"source-only-effort"})).await;
        assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("high"));
    }

    #[tokio::test]
    async fn import_selection_supported_explicit_and_auto_survive() {
        for selection in [
            serde_json::json!({"provider":"auggie", "model":"gpt6-astra", "reasoning_effort":"HIGH"}),
            serde_json::json!({"provider":"auggie", "model":null, "reasoning_effort":null}),
        ] {
            let (_root, _assets, _db_dir, svc) = selection_fixture().await;
            let session = import_selection(&svc, selection.clone()).await;
            assert_selection(
                &svc,
                &session,
                "auggie",
                selection["model"].as_str(),
                selection["reasoning_effort"].as_str(),
            );
        }
    }

    #[tokio::test]
    async fn import_selection_supported_legacy_compound_survives() {
        for provider in [Some("auggie"), Some("codex"), None] {
            let (_root, _assets, _db_dir, svc) = selection_fixture().await;
            let session = import_selection(&svc, serde_json::json!({"provider":provider, "model":"auggie:gpt6-astra", "reasoning_effort":"high"})).await;
            // The store's legacy read backstop splits compound ids. Verify the
            // unchanged persisted selection independently of normalized reads.
            let rows = svc
                .store()
                .transfer_export_rows(&session.workspace_id)
                .await
                .unwrap();
            let stored = &rows
                .iter()
                .find(|(table, _)| table == "agent_session")
                .unwrap()
                .1[0];
            assert_eq!(
                (
                    stored["provider"].as_str(),
                    stored["model"].as_str(),
                    stored["reasoning_effort"].as_str()
                ),
                (
                    provider.or(Some("auggie")),
                    Some("auggie:gpt6-astra"),
                    Some("high")
                )
            );
            assert_selection(&svc, &session, "auggie", Some("gpt6-astra"), Some("high"));
        }
    }

    #[tokio::test]
    async fn import_selection_codex_legacy_slash_effort_survives() {
        assert_imported_codex_legacy_selection("gpt-6-astra/low", None, "low").await;
    }

    #[tokio::test]
    async fn import_selection_codex_legacy_bracket_effort_survives() {
        for model in ["gpt-6-astra[low]", "gpt-6-astra[LOW]"] {
            assert_imported_codex_legacy_selection(model, None, "low").await;
        }
    }

    #[tokio::test]
    async fn import_selection_codex_legacy_explicit_effort_overrides_suffix() {
        for model in [
            "gpt-6-astra/high",
            "gpt-6-astra[high]",
            "gpt-6-astra/medium",
            "gpt-6-astra[medium]",
        ] {
            assert_imported_codex_legacy_selection(model, Some("low"), "low").await;
        }
    }

    async fn assert_imported_codex_legacy_selection(
        model: &str,
        explicit_effort: Option<&str>,
        effective_effort: &str,
    ) {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        let session = import_selection(
            &svc,
            serde_json::json!({
                "provider":"codex", "model":model, "reasoning_effort":explicit_effort
            }),
        )
        .await;
        let rows = svc
            .store()
            .transfer_export_rows(&session.workspace_id)
            .await
            .unwrap();
        let stored = &rows
            .iter()
            .find(|(table, _)| table == "agent_session")
            .unwrap()
            .1[0];
        assert_eq!(stored["provider"], "codex");
        assert_eq!(stored["model"], model);
        assert_eq!(stored["reasoning_effort"].as_str(), explicit_effort);
        assert_eq!(session.provider.as_deref(), Some("codex"));
        assert_eq!(session.model.as_deref(), Some(model));
        assert_eq!(session.reasoning_effort.as_deref(), explicit_effort);
        assert!(session.effort_levels.is_none());
        assert!(session.attention_request_kind.is_none());
        assert_eq!(
            intent_services::feature_api::agent_manager::imported_spawn_selection_for_test(
                &session,
                &svc.effective_settings()
            ),
            (
                "codex".into(),
                Some("gpt-6-astra".into()),
                Some(effective_effort.into())
            )
        );
    }

    #[tokio::test]
    async fn import_selection_codex_legacy_unsupported_embedded_effort_falls_back() {
        for model in ["gpt-6-astra/medium", "gpt-6-astra[medium]"] {
            let (_root, _assets, _db_dir, svc) = selection_fixture().await;
            let session = import_selection(
                &svc,
                serde_json::json!({
                    "provider":"codex", "model":model, "reasoning_effort":null
                }),
            )
            .await;
            assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("high"));
        }
    }

    #[tokio::test]
    async fn import_selection_non_codex_slash_model_is_not_effort() {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        let model = "gpt-6-astra/low";
        seed_selection_catalog(
            &svc,
            "auggie",
            model,
            intent_services::feature_api::model_catalog::ModelCatalogCache::now_ms(),
        );
        let session = import_selection(
            &svc,
            serde_json::json!({
                "provider":"auggie", "model":model, "reasoning_effort":null
            }),
        )
        .await;
        assert_selection(&svc, &session, "auggie", Some(model), None);
    }

    #[tokio::test]
    async fn import_selection_disabled_legacy_prefix_replaces_conflicting_provider() {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        svc.settings_registry()
            .unwrap()
            .apply(&[(
                "providers.enabled".into(),
                serde_json::json!({"auggie": false}),
            )])
            .unwrap();
        let session = import_selection(
            &svc,
            serde_json::json!({
                "provider":"codex", "model":"auggie:gpt-6-astra", "reasoning_effort":"low"
            }),
        )
        .await;
        assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("high"));
    }

    #[tokio::test]
    async fn import_selection_legacy_alias_direct_survives() {
        for alias in ["acp", "augment", "default"] {
            assert_imported_legacy_alias(alias, "direct", false).await;
        }
    }

    #[tokio::test]
    async fn import_selection_legacy_alias_history_survives() {
        for alias in ["acp", "augment", "default"] {
            assert_imported_legacy_alias(alias, "history", false).await;
        }
    }

    #[tokio::test]
    async fn import_selection_legacy_alias_prefix_survives() {
        for alias in ["acp", "augment", "default"] {
            assert_imported_legacy_alias(alias, "prefix", false).await;
        }
    }

    #[tokio::test]
    async fn import_selection_legacy_alias_auto_survives() {
        for alias in ["acp", "augment", "default"] {
            assert_imported_legacy_alias(alias, "auto", false).await;
        }
    }

    #[tokio::test]
    async fn import_selection_legacy_alias_disabled_canonical_provider_falls_back() {
        for alias in ["acp", "augment", "default"] {
            for mode in ["direct", "history", "prefix", "auto"] {
                assert_imported_legacy_alias(alias, mode, true).await;
            }
        }
    }

    async fn assert_imported_legacy_alias(alias: &str, mode: &str, disabled: bool) {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        svc.settings_registry()
            .unwrap()
            .apply(&[(
                "providers.enabled".into(),
                serde_json::json!({"auggie": !disabled, "codex": disabled}),
            )])
            .unwrap();
        let inherited = matches!(mode, "history" | "prefix");
        let model = match mode {
            "auto" => None,
            "prefix" => Some(format!("{alias}:gpt6-astra")),
            _ => Some("gpt6-astra".into()),
        };
        let effort = (mode != "auto").then_some("low");
        let selection = serde_json::json!({
            "provider": if inherited { None } else { Some(alias) },
            "model":model, "reasoning_effort":effort,
            "last_turn_provider":alias,
            "last_turn_model": if mode == "auto" { None } else { Some("gpt6-astra") }
        });
        let session = import_selection(&svc, selection.clone()).await;
        if disabled {
            assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("high"));
            return;
        }
        // Consumers must receive the same canonical identity as spawn, even
        // when the destination application default is disabled.
        let public = svc.agent_get_session_op(session.id.clone()).await.unwrap();
        assert_selection(
            &svc,
            &public,
            "auggie",
            (mode != "auto").then_some("gpt6-astra"),
            effort,
        );
        let rows = svc
            .store()
            .transfer_export_rows(&session.workspace_id)
            .await
            .unwrap();
        let stored = &rows
            .iter()
            .find(|(table, _)| table == "agent_session")
            .unwrap()
            .1[0];
        assert_eq!(stored["provider"], "auggie");
        assert_eq!(
            stored["model"],
            serde_json::json!((mode != "auto").then_some("gpt6-astra"))
        );
        assert_eq!(stored["reasoning_effort"], selection["reasoning_effort"]);
        assert_eq!(
            intent_providers::provider_config(session.provider.as_deref().unwrap()).id,
            "auggie"
        );
        assert_eq!(
            intent_services::feature_api::agent_manager::imported_spawn_selection_for_test(
                &session,
                &svc.effective_settings()
            ),
            (
                "auggie".into(),
                model.map(|_| "gpt6-astra".into()),
                effort.map(str::to_string)
            )
        );
        assert!(session.attention_request_kind.is_none());
        assert!(session.effort_levels.is_none());
    }

    #[tokio::test]
    async fn import_selection_unknown_identity_uses_configured_defaults() {
        for selection in [
            serde_json::json!({"provider":null, "model":"unknown-old-model", "reasoning_effort":"low"}),
            serde_json::json!({"provider":null, "model":null, "reasoning_effort":null}),
            serde_json::json!({"provider":"foreign-provider", "model":"foreign-model", "reasoning_effort":"low"}),
        ] {
            let (_root, _assets, _db_dir, svc) = selection_fixture().await;
            let session = import_selection(&svc, selection).await;
            assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("high"));
        }
    }

    #[tokio::test]
    async fn import_selection_no_viable_default_requests_configuration() {
        for setting in [
            ("model.defaultProvider", serde_json::Value::Null),
            ("providers.enabled", serde_json::json!({"codex":false})),
            (
                "model.providerDefaults",
                serde_json::json!({"codex":"missing-default-model"}),
            ),
        ] {
            let (_root, _assets, _db_dir, svc) = selection_fixture().await;
            svc.settings_registry()
                .unwrap()
                .apply(&[(setting.0.into(), setting.1)])
                .unwrap();
            let session = import_selection(&svc, serde_json::json!({"provider":"auggie", "model":"missing-model", "reasoning_effort":"low"})).await;
            assert_eq!(session.attention_request_kind.as_deref(), Some("blocker"));
            assert!(session
                .attention_request_reason
                .as_deref()
                .unwrap()
                .contains("Settings > Agents"));
            assert_eq!(
                session.model.as_deref(),
                Some("missing-model"),
                "do not persist an unusable fallback"
            );
        }
    }

    #[tokio::test]
    async fn import_selection_temporary_catalog_uncertainty_preserves_source() {
        for uncertainty in ["cold", "stale", "version", "failed-refresh"] {
            let (_root, _assets, _db_dir, mut svc) = selection_fixture().await;
            let source = intent_services::feature_api::model_catalog::source_for("auggie").unwrap();
            let version = (source.version_key)();
            match uncertainty {
                "cold" => {
                    svc.set_models_catalog_for_test(std::sync::Arc::new(
                        intent_services::feature_api::model_catalog::ModelCatalogCache::new(None),
                    ));
                }
                "stale" => seed_selection_catalog(&svc, "auggie", "different-model", 0),
                "version" => svc.models_catalog_for_test().store_for_test(
                    "auggie",
                    "old-adapter",
                    vec![serde_json::json!({"id":"different-model"})],
                ),
                "failed-refresh" => {
                    intent_services::feature_api::model_catalog::resolve_with_cache(
                        svc.models_catalog_for_test(),
                        "auggie",
                        &version,
                        true,
                        intent_services::feature_api::model_catalog::ModelCatalogCache::now_ms(),
                        || {
                            Box::pin(async {
                                intent_services::feature_api::model_catalog::ModelFetchResult {
                                    models: None,
                                    warning: Some("temporary authentication probe failure".into()),
                                    warning_kind: None,
                                }
                            })
                        },
                    )
                    .await;
                }
                _ => unreachable!(),
            }
            intent_services::feature_api::provider_auth::seed_auth_verdict_for_tests(
                "auggie", None,
            );
            let session = import_selection(&svc, serde_json::json!({"provider":"auggie", "model":"new-model", "reasoning_effort":"new-effort"})).await;
            assert_selection(
                &svc,
                &session,
                "auggie",
                Some("new-model"),
                Some("new-effort"),
            );
        }
    }

    #[tokio::test]
    async fn import_selection_fallback_uses_auto_when_default_effort_is_unset() {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        svc.settings_registry()
            .unwrap()
            .apply(&[(
                "model.defaultReasoningEffort".into(),
                serde_json::Value::Null,
            )])
            .unwrap();
        let session = import_selection(&svc, serde_json::json!({"provider":"auggie", "model":"removed-model", "reasoning_effort":"high"})).await;
        assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), None);
    }

    #[tokio::test]
    async fn import_selection_fallback_uses_global_default_then_catalog_then_cli() {
        for tier in ["global", "catalog", "cli"] {
            let (_root, _assets, _db_dir, mut svc) = selection_fixture().await;
            let mut settings = vec![("model.providerDefaults".into(), serde_json::json!({}))];
            settings.push((
                "model.default".into(),
                if tier == "global" {
                    serde_json::json!("gpt-6-astra")
                } else {
                    serde_json::Value::Null
                },
            ));
            svc.settings_registry().unwrap().apply(&settings).unwrap();
            if tier == "cli" {
                svc.set_models_catalog_for_test(std::sync::Arc::new(
                    intent_services::feature_api::model_catalog::ModelCatalogCache::new(None),
                ));
            }
            let session = import_selection(&svc, serde_json::json!({"provider":"unknown-provider", "model":"foreign-model", "reasoning_effort":"low"})).await;
            assert_selection(
                &svc,
                &session,
                "codex",
                (tier != "cli").then_some("gpt-6-astra"),
                (tier == "global").then_some("high"),
            );
        }
    }

    #[tokio::test]
    async fn import_selection_effort_evidence_is_scoped_to_source_provider() {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        // The same bare id can have different effort vocabularies. Auggie
        // precedes Codex in the catalog registry but cannot reject its effort.
        seed_selection_catalog(
            &svc,
            "auggie",
            "gpt-6-astra",
            intent_services::feature_api::model_catalog::ModelCatalogCache::now_ms(),
        );
        let source = intent_services::feature_api::model_catalog::source_for("codex").unwrap();
        svc.models_catalog_for_test().store_for_test(
            "codex",
            &(source.version_key)(),
            vec![serde_json::json!({
                "id":"gpt-6-astra", "effortLevels":["xhigh"]
            })],
        );
        let session = import_selection(&svc, serde_json::json!({"provider":"codex", "model":"gpt-6-astra", "reasoning_effort":"xhigh"})).await;
        assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("xhigh"));
    }

    #[tokio::test]
    async fn import_selection_auto_with_unsupported_explicit_effort_falls_back() {
        let (_root, _assets, _db_dir, svc) = selection_fixture().await;
        let session = import_selection(
            &svc,
            serde_json::json!({"provider":"auggie", "model":null, "reasoning_effort":"xhigh"}),
        )
        .await;
        assert_selection(&svc, &session, "codex", Some("gpt-6-astra"), Some("high"));
    }

    #[intent_test_macros::daemon_test]
    async fn import_reclaims_orphan_metadata_atomically_with_attachment_files() {
        for fail_late in [false, true] {
            let ws = WorkspaceId::from("ws-reimport");
            let root = TempDir::new("reimport-root");
            let assets = TempDir::new("reimport-assets");
            let (_db_dir, svc) = fresh_services(&root.0, &assets.0).await;
            let mut rows = fixture_rows(&ws);
            rows.push((
                "script",
                vec![serde_json::json!({
                    "id":"script-reimport", "workspace_id":ws.0, "name":"Script",
                    "command":"echo imported > imported-script.txt", "cwd":".intent/attachments",
                    "mode":"command", "source":"user", "created_at":"t0"
                })],
            ));
            let mut stale: Vec<_> = rows
                .iter()
                .filter(|(table, _)| matches!(*table, "script" | "attachments"))
                .map(|(table, rows)| ((*table).to_string(), rows.clone()))
                .collect();
            stale.push((
                "interrupted_agent".into(),
                vec![serde_json::json!({
                    "agent_id":"agent-live", "workspace_id":ws.0, "prev_status":"active",
                    "interrupted_at":"t0", "resolution":"resumed"
                })],
            ));
            svc.store().transfer_import_rows(&stale).await.unwrap();
            sqlx::query(
                "UPDATE script SET command='echo stale', cwd='old-cwd' WHERE id='script-reimport'",
            )
            .execute(svc.store().write_pool())
            .await
            .unwrap();
            sqlx::query("INSERT INTO script (id, workspace_id, name, command, mode, source, created_at) VALUES ('script-keeper', 'keeper', 'Keep', 'echo keep', 'command', 'user', 't0'), ('script-unlisted', 'ws-reimport', 'Unlisted', 'echo unlisted', 'command', 'user', 't0')")
                .execute(svc.store().write_pool()).await.unwrap();
            sqlx::query("INSERT INTO attachment_idempotency_keys (workspace_id, key, attachment_id, fingerprint, created_at) VALUES (?, 'retry', 'att-live', 'old', 't0')")
                .bind(&ws.0).execute(svc.store().write_pool()).await.unwrap();
            let before = svc.store().transfer_export_rows(&ws).await.unwrap();
            if fail_late {
                rows.iter_mut()
                    .find(|(t, _)| *t == "attachments")
                    .unwrap()
                    .1
                    .push(serde_json::json!({"id":"bad", "workspace_id":ws.0}));
            }
            let manifest = manifest(&ws);
            let archive =
                build_archive_full(&manifest, &rows, None, &[("att-live", b"attachment-bytes")]);
            let begun = svc
                .workspace_import_begin_op(
                    serde_json::to_value(manifest).unwrap(),
                    archive.len() as u64,
                    sha256_hex(&archive),
                )
                .await
                .unwrap();
            let id = begun["importId"].as_str().unwrap().to_string();
            svc.workspace_import_chunk_op(id.clone(), 0, b64(&archive))
                .await
                .unwrap();
            let result = svc.workspace_import_commit_op(id.clone()).await;
            let file = root.0.join(&ws.0).join("repo/.intent/attachments/doc.pdf");
            if fail_late {
                let err = result.unwrap_err();
                assert!(err.to_string().contains("attachments.file_name"), "{err}");
                assert!(!file.exists(), "failed insert unwinds materialized files");
                assert_eq!(svc.store().transfer_export_rows(&ws).await.unwrap(), before);
                svc.workspace_import_abort_op(id).await.unwrap();
            } else {
                let result = result.unwrap();
                assert_eq!(result["workspace"]["id"], ws.0);
                assert_eq!(tokio::fs::read(file).await.unwrap(), b"attachment-bytes");
                // The runtime's script cache refresh after an import is
                // pinned by intent-app's transfer_runtime_e2e. Here, the rows.
                let script = svc
                    .store()
                    .get_script_in_workspace(&ws, "script-reimport")
                    .await
                    .unwrap()
                    .expect("imported script row");
                assert_eq!(script.command, "echo imported > imported-script.txt");
                assert_eq!(script.cwd.as_deref(), Some(".intent/attachments"));
                let resolution: String = sqlx::query_scalar(
                    "SELECT resolution FROM interrupted_agent WHERE agent_id='agent-live'",
                )
                .fetch_one(svc.store().read_pool())
                .await
                .unwrap();
                assert_eq!(
                    resolution, "pending",
                    "incoming interruption replaces stale resolved history"
                );
            }
            let retry_keys: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM attachment_idempotency_keys WHERE workspace_id=?",
            )
            .bind(&ws.0)
            .fetch_one(svc.store().read_pool())
            .await
            .unwrap();
            assert_eq!(retry_keys, i64::from(fail_late));
            assert!(sqlx::query("PRAGMA foreign_key_check")
                .fetch_all(svc.store().read_pool())
                .await
                .unwrap()
                .is_empty());
        }
    }

    /// Full lifecycle: begin → two chunks (out of order, one retried) →
    /// commit. The workspace is invisible before commit and live after, with
    /// transforms applied (paths re-rooted, session ids nulled, in-flight
    /// agent interrupted, draft dropped), the asset placed, and the hook
    /// rehydrated without a restart.
    #[tokio::test]
    async fn import_lifecycle_begin_chunk_commit() {
        let ws = WorkspaceId("ws-imported".to_string());
        let ws_root = TempDir::new("import-ws-root");
        let assets_root = TempDir::new("import-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        let m = manifest(&ws);
        let archive = build_archive_full(
            &m,
            &fixture_rows(&ws),
            None,
            &[("att-live", b"attachment-bytes")],
        );
        let sha = sha256_hex(&archive);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        assert!(begin["maxChunkBytes"].as_u64().unwrap() > 0);

        // Nothing visible before commit.
        assert!(matches!(
            svc.store().get_workspace(&ws).await,
            Err(Error::NotFound(_))
        ));

        // Chunks out of order; seq 0 retried (idempotent overwrite).
        let mid = archive.len() / 2;
        svc.workspace_import_chunk_op(import_id.clone(), 1, b64(&archive[mid..]))
            .await
            .expect("chunk 1");
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive[..mid]))
            .await
            .expect("chunk 0");
        let retried = svc
            .workspace_import_chunk_op(import_id.clone(), 0, b64(&archive[..mid]))
            .await
            .expect("chunk 0 retry");
        assert_eq!(
            retried["receivedBytes"].as_u64().unwrap(),
            archive.len() as u64,
            "retried chunk must not double-count"
        );

        let committed = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect("commit");

        let imported = svc
            .store()
            .get_workspace(&ws)
            .await
            .expect("workspace live");
        assert_eq!(imported.title, "Imported");
        // Imports run no setup stage: the setup state records `skipped`
        // alongside the immediate `workspace:setup:completed` publish.
        assert_eq!(
            intent_core::WorkspaceApi::workspace_setup_status(&svc, &ws).state,
            intent_core::WorkspaceSetupState::Skipped
        );
        let expected_wt = ws_root.0.join(&ws.0).join("repo");
        assert_eq!(
            imported.worktree_path.as_deref(),
            Some(expected_wt.to_str().unwrap()),
            "worktree path re-rooted under the target workspaces root"
        );

        let session = svc
            .store()
            .get_agent_session_with_transcript(&intent_core::AgentId("agent-live".to_string()))
            .await
            .expect("session");
        assert_eq!(session.status, intent_core::AgentStatus::RuntimeIdle);
        assert!(session.acp_session_id.is_none());

        // 0103 stats counters rebuilt from the re-inserted messages by the
        // triggers — not the exported 999s, and not doubled.
        let stats = svc
            .store()
            .get_agent_session_message_stats(&ws)
            .await
            .expect("message stats");
        assert_eq!(
            stats.get("agent-live"),
            Some(&(2, true, ("[\"hi\"]".len() + "[\"hello\"]".len()) as u64)),
            "counters must equal a live recompute of the imported messages"
        );
        assert_eq!(
            committed["interruptedAgents"],
            serde_json::json!(["agent-live"])
        );
        // Re-arming the imported hook is the runtime's: intent-app's
        // transfer_runtime_e2e pins the rehydrated count. Here, the row landed.
        svc.store()
            .get_hook(&intent_core::HookId::from("h-1"))
            .await
            .expect("imported hook row");
        assert!(committed["importedRows"].as_u64().unwrap() >= 4);

        // Draft dropped; asset placed.
        let stats = svc.store().transfer_table_stats(&ws).await.expect("stats");
        let row_count = |n: &str| {
            stats
                .iter()
                .find(|s| s.name == n)
                .map_or(-1, |s| s.row_count)
        };
        assert_eq!(row_count("draft"), 0);
        assert_eq!(row_count("note"), 1);
        assert_eq!(row_count("interrupted_agent"), 1);
        assert_eq!(
            std::fs::read(assets_root.0.join(&ws.0).join("img.png")).expect("asset"),
            b"asset-bytes"
        );

        // Attachment registry rows landed; the existing file materialized at
        // its stored path (under the re-rooted worktree) with the ignore-all
        // marker, while the deleted one imported as a row without a file.
        let atts = svc
            .store()
            .list_attachments(&ws)
            .await
            .expect("attachments");
        assert_eq!(atts.len(), 2);
        let att_dir = expected_wt.join(".intent/attachments");
        assert_eq!(
            std::fs::read(att_dir.join("doc.pdf")).expect("attachment file"),
            b"attachment-bytes"
        );
        assert_eq!(
            std::fs::read_to_string(att_dir.join(".gitignore")).expect("marker"),
            "*\n"
        );
        assert!(!att_dir.join("gone.txt").exists(), "deleted-is-deleted");

        // Session retired: a second commit is NotFound.
        assert!(matches!(
            svc.workspace_import_commit_op(import_id).await,
            Err(Error::NotFound(_))
        ));
    }

    #[intent_test_macros::daemon_test]
    async fn transfer_human_legacy_archive_import_is_unknown_even_with_colliding_ids() {
        use intent_core::WorkspaceApi;
        let root = TempDir::new("legacy-authors");
        let (_db_dir, svc) =
            fresh_services(&root.0.join("workspaces"), &root.0.join("assets")).await;
        let owner = svc.store().get_primary_principal().await.unwrap();
        let ws = WorkspaceId::new();
        let mut m = manifest(&ws);
        m.format_version = 1;
        let mut rows = fixture_rows(&ws);
        rows.retain(|(t, _)| matches!(*t, "workspace" | "agent_session" | "agent_message"));
        let messages = &mut rows
            .iter_mut()
            .find(|(t, _)| *t == "agent_message")
            .unwrap()
            .1;
        messages[0]["metadata"]=serde_json::json!({"fromPrincipalId":owner.id,"humanAuthor":{"login":"planted","displayName":null,"avatarUrl":null},"keep":42}).to_string().into();
        let originals =
            intent_services::feature_api::human_attribution_tests::legacy_metadata_values();
        let prototype = messages[0].clone();
        let mut queue = Vec::new();
        for (i, metadata) in originals.iter().enumerate() {
            let mut row = prototype.clone();
            row["id"] = serde_json::json!(format!("old-human-{i}"));
            row["seq"] = serde_json::json!(i + 3);
            row["metadata"] = metadata.as_ref().map_or(serde_json::Value::Null, |v| {
                serde_json::json!(v.to_string())
            });
            messages.push(row);
            let id = format!("old-pending-{i}");
            let mut payload = serde_json::json!({"id":id,"content":"old input","queuedAt":"2020-01-01T00:00:00Z"});
            if let Some(value) = metadata {
                payload["messageMetadata"] = value.clone();
            }
            queue.push(serde_json::json!({"id":id,"agent_id":"agent-live","position":i,"payload":payload.to_string(),"created_at":"2020-01-01T00:00:00Z","turn_id":id}));
        }
        rows.push(("agent_queue", queue));
        let archive = build_archive(&m, &rows);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).unwrap(),
                archive.len() as u64,
                sha256_hex(&archive),
            )
            .await
            .unwrap();
        let import = begin["importId"].as_str().unwrap().to_string();
        svc.workspace_import_chunk_op(import.clone(), 0, b64(&archive))
            .await
            .unwrap();
        svc.workspace_import_commit_op(import).await.unwrap();
        let view = svc
            .agent_get_conversation(
                AgentId::from("agent-live"),
                None,
                Some(ws.clone()),
                None,
                None,
                None,
                None,
                false,
            )
            .await
            .unwrap();
        let human = &view["messages"][0];
        assert_eq!(
            human["author"],
            serde_json::json!({"principalId":null,"login":null,"displayName":null,"avatarUrl":null})
        );
        assert_eq!(human["metadata"]["keep"], 42);
        assert!(human["metadata"].get("fromPrincipalId").is_none());
        assert!(view["messages"][1].get("author").is_none());
        for (i, original) in originals.iter().enumerate() {
            let human = view["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["id"] == format!("old-human-{i}"))
                .unwrap();
            assert_eq!(
                human["author"],
                serde_json::json!({"principalId":null,"login":null,"displayName":null,"avatarUrl":null})
            );
            match original {
                Some(serde_json::Value::Object(object)) => {
                    for (key, value) in object {
                        assert_eq!(&human["metadata"][key], value);
                    }
                }
                Some(value) => assert_eq!(
                    human["metadata"].get("humanAuthorOriginalMetadata"),
                    Some(value)
                ),
                None => assert!(human["metadata"]
                    .get("humanAuthorOriginalMetadata")
                    .is_none()),
            }
            let pending = svc
                .find_queued_message(&AgentId::from("agent-live"), &format!("old-pending-{i}"))
                .unwrap();
            assert_eq!(pending.message_metadata.as_ref(), Some(&human["metadata"]));
            assert!(!pending.ready_to_send());
        }
        let exported = svc.store().transfer_export_rows(&ws).await.unwrap();
        let row = exported
            .iter()
            .find(|(t, _)| t == "agent_message")
            .unwrap()
            .1
            .iter()
            .find(|r| r["id"] == "m-1")
            .unwrap();
        let md: serde_json::Value =
            serde_json::from_str(row["metadata"].as_str().unwrap()).unwrap();
        assert_eq!(
            md["humanAuthor"],
            serde_json::json!({"login":null,"displayName":null,"avatarUrl":null})
        );
        for (i, _) in originals.iter().enumerate() {
            let id = format!("old-human-{i}");
            let row = exported
                .iter()
                .find(|(t, _)| t == "agent_message")
                .unwrap()
                .1
                .iter()
                .find(|r| r["id"] == id)
                .unwrap();
            let metadata: serde_json::Value =
                serde_json::from_str(row["metadata"].as_str().unwrap()).unwrap();
            let projected = view["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["id"] == id)
                .unwrap();
            assert_eq!(
                metadata, projected["metadata"],
                "unknown and original payload survive re-export"
            );
        }
    }

    #[intent_test_macros::daemon_test]
    async fn transfer_human_invalid_v2_author_rejects_before_workspace_visibility() {
        let root = TempDir::new("invalid-authors");
        let (_db_dir, svc) =
            fresh_services(&root.0.join("workspaces"), &root.0.join("assets")).await;
        let ws = WorkspaceId::new();
        let m = manifest(&ws);
        let mut rows = fixture_rows(&ws);
        rows.retain(|(t, _)| matches!(*t, "workspace" | "agent_session" | "agent_message"));
        rows.iter_mut().find(|(t,_)|*t=="agent_message").unwrap().1[0]["metadata"]=serde_json::json!({"humanAuthor":{"login":"bad","displayName":null,"avatarUrl":null,"identity":{"provider":"gitlab","host":"https://gitlab.com/","externalUserId":"42"}}}).to_string().into();
        let archive = build_archive(&m, &rows);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).unwrap(),
                archive.len() as u64,
                sha256_hex(&archive),
            )
            .await
            .unwrap();
        let import = begin["importId"].as_str().unwrap().to_string();
        svc.workspace_import_chunk_op(import.clone(), 0, b64(&archive))
            .await
            .unwrap();
        assert!(svc.workspace_import_commit_op(import).await.is_err());
        assert!(svc.store().get_workspace(&ws).await.is_err());
        assert!(svc
            .store()
            .get_agent_session_with_transcript(&AgentId::from("agent-live"))
            .await
            .is_err());
    }

    // ---- git materialization e2e ----------------------------------------

    fn init_repo(repo_path: &Path) {
        std::fs::create_dir_all(repo_path).unwrap();
        let repo = git2::Repository::init_opts(
            repo_path,
            git2::RepositoryInitOptions::new().initial_head("main"),
        )
        .unwrap();
        std::fs::write(repo_path.join("README.md"), "hello\n").unwrap();
        let sig = git2::Signature::now("Test", "test@example.com").unwrap();
        let tree_id = {
            let mut index = repo.index().unwrap();
            index.add_path(Path::new("README.md")).unwrap();
            index.write().unwrap();
            index.write_tree().unwrap()
        };
        let tree = repo.find_tree(tree_id).unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, "Initial commit", &tree, &[])
            .unwrap();
    }

    fn commit_file(repo_path: &Path, file: &str, content: &str, message: &str) -> String {
        let repo = git2::Repository::open(repo_path).unwrap();
        std::fs::write(repo_path.join(file), content).unwrap();
        let mut index = repo.index().unwrap();
        index.add_path(Path::new(file)).unwrap();
        index.write().unwrap();
        let tree_oid = index.write_tree().unwrap();
        let tree = repo.find_tree(tree_oid).unwrap();
        let sig = git2::Signature::now("Test", "test@example.com").unwrap();
        let parent = repo.head().unwrap().peel_to_commit().unwrap();
        repo.commit(Some("HEAD"), &sig, &sig, message, &tree, &[&parent])
            .unwrap()
            .to_string()
    }

    fn repo_head(repo_path: &Path) -> String {
        let repo = git2::Repository::open(repo_path).unwrap();
        let sha = repo.head().unwrap().target().unwrap().to_string();
        sha
    }

    /// Full `begin → chunk → commit` over an archive that carries a real git
    /// payload: a dirty workspace repo (staged + untracked). It is an archive
    /// from a daemon before per-agent `CoW` sandboxes were retired: it carries
    /// sandbox rows and a `refs.sandboxes` entry, which the import ignores. The
    /// workspace ROW records a stale branch name (`feature-stale`) that
    /// diverges from the branch HEAD actually pointed at when the bundle was
    /// built (`feature`) — the bundle wins. Commit must materialize the
    /// checkout on disk, rewrite the stored workspace row
    /// (`repository_path` → checkout, `worktree_path` cleared, `checkout_mode`
    /// direct, branch → the bundled branch, `base_commit_sha` backfilled),
    /// drop every sandbox row without making a sandbox folder — WITHOUT
    /// registering the workspace-owned checkout in `known_repo`
    /// (intent-hq/monorepo#2227).
    #[tokio::test]
    async fn import_commit_materializes_git() {
        let ws = WorkspaceId("ws-git-imported".to_string());
        let ws_root = TempDir::new("import-git-ws-root");
        let assets_root = TempDir::new("import-git-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        // Source workspace repo on branch `feature` with committed work and
        // dirty state (staged + untracked).
        let src = TempDir::new("import-git-src");
        let repo = src.0.join("source-repo");
        init_repo(&repo);
        let base = repo_head(&repo);
        {
            let r = git2::Repository::open(&repo).unwrap();
            let head = r.head().unwrap().peel_to_commit().unwrap();
            r.branch("feature", &head, false).unwrap();
            r.set_head("refs/heads/feature").unwrap();
        }
        let feature_tip = commit_file(&repo, "feature.txt", "feature\n", "feat: branch work");
        std::fs::write(repo.join("staged.txt"), "staged\n").unwrap();
        {
            let r = git2::Repository::open(&repo).unwrap();
            let mut index = r.index().unwrap();
            index.add_path(Path::new("staged.txt")).unwrap();
            index.write().unwrap();
        }
        std::fs::write(repo.join("untracked.txt"), "untracked\n").unwrap();

        // The legacy sandbox the old archive names. Its folder and branch
        // never reach the bundle: only the row and the refs entry do.
        let agent = "agent-sb";
        let sb_branch = format!("sb/{agent}");
        let sb_src = src.0.join("sandbox");

        // Source-side rows (DB-shaped, source-absolute paths). The row's
        // `branch` is stale — HEAD is on `feature`, so the bundle records
        // `feature` and the import must rewrite the row to match.
        let t = "2026-08-11T00:00:00Z";
        let ws_row = serde_json::json!({
            "id": ws.0, "title": "Git WS", "branch": "feature-stale",
            "base_ref": "main", "status": "Active",
            "repository_path": repo.to_string_lossy(),
            "repository_name": "test-repo",
            "created_at": t, "updated_at": t
        });
        let sb_row = serde_json::json!({
            "id": "sb-1", "workspace_id": ws.0, "agent_id": agent,
            "path": sb_src.to_string_lossy(), "branch": sb_branch,
            "base_commit_sha": base, "status": "created",
            "created_at": t, "updated_at": t
        });
        // A second sandbox row with no branch in the bundle — dropped.
        let ghost_row = serde_json::json!({
            "id": "sb-ghost", "workspace_id": ws.0, "agent_id": "agent-ghost",
            "path": "/gone/sandbox", "branch": "sb/agent-ghost",
            "base_commit_sha": base, "status": "created",
            "created_at": t, "updated_at": t
        });
        let sessions = serde_json::json!([
            { "id": agent, "workspace_id": ws.0, "name": "SB",
              "status": "idle", "created_at": t, "updated_at": t,
              "sandbox_id": "sb-1", "sandbox_path": sb_src.to_string_lossy(),
              "sandbox_branch": sb_branch },
            { "id": "agent-ghost", "workspace_id": ws.0, "name": "G",
              "status": "idle", "created_at": t, "updated_at": t }
        ]);

        // Bundle the source exactly as the export orchestrator would — the
        // models are built as independent literals (not via the
        // workspace_for_materialize / sandbox_for_materialize helpers under
        // test) so a row-key mapping mistake in a helper cannot cancel out
        // across the export/import round-trip.
        let src_ws = {
            let mut w = intent_services::feature_api::tests::workspace(&ws);
            w.branch = "feature".to_string();
            w.base_ref = Some("main".to_string());
            w.repository_path = Some(repo.to_string_lossy().into_owned());
            w.repository_name = Some("test-repo".to_string());
            w
        };
        let staging = src.0.join("staging");
        let crate::transfer_git::TransferBundle {
            bundle_path,
            mut refs,
            ..
        } = crate::transfer_git::create_transfer_bundle(&src_ws, &staging).expect("bundle");
        assert!(refs.workspace_wip_commit_sha.is_some(), "source was dirty");
        assert!(refs.sandboxes.is_empty(), "export carries no sandbox refs");
        // What an older daemon wrote for a live sandbox.
        refs.sandboxes.push(serde_json::json!({
            "agentId": agent,
            "branch": sb_branch,
            "bundleRef": format!("refs/intent/transfer/{}/sandbox/{agent}", ws.0),
            "headSha": base,
            "baseCommitSha": base,
        }));

        let m = manifest(&ws);
        let rows: Vec<(&str, Vec<serde_json::Value>)> = vec![
            ("workspace", vec![ws_row]),
            ("agent_session", sessions.as_array().unwrap().clone()),
            ("sandbox", vec![sb_row, ghost_row]),
        ];
        let archive = build_archive_with_git(&m, &rows, Some((&bundle_path, &refs)));
        let sha = sha256_hex(&archive);

        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive))
            .await
            .expect("chunk");
        svc.workspace_import_commit_op(import_id)
            .await
            .expect("commit");

        // Stored workspace row: rewritten to the materialized checkout, and
        // the stale row branch replaced by the branch the bundle carried.
        let imported = svc
            .store()
            .get_workspace(&ws)
            .await
            .expect("workspace live");
        let checkout = ws_root.0.join(&ws.0).join("test-repo");
        assert_eq!(
            imported.repository_path.as_deref(),
            Some(checkout.to_str().unwrap())
        );
        assert_eq!(
            imported.worktree_path.as_deref(),
            Some(checkout.to_str().unwrap())
        );
        assert_eq!(
            imported.checkout_mode,
            Some(intent_core::CheckoutMode::Direct)
        );
        assert_eq!(imported.branch, "feature", "row branch follows the bundle");
        assert_eq!(imported.base_commit_sha.as_deref(), Some(base.as_str()));

        // Checkout on disk: right branch/tip with the WIP snapshot unwound
        // (dirty files restored, not committed).
        assert_eq!(repo_head(&checkout), feature_tip);
        assert_eq!(
            std::fs::read_to_string(checkout.join("untracked.txt")).unwrap(),
            "untracked\n"
        );
        assert_eq!(
            std::fs::read_to_string(checkout.join("staged.txt")).unwrap(),
            "staged\n"
        );

        // Old sandbox refs, rows and session links are ignored: the import
        // commits (the dropped columns never reach the store) and makes no
        // sandbox folder.
        assert!(
            !ws_root.0.join(&ws.0).join("sandboxes").exists(),
            "no sandbox folder materialised"
        );
        for id in [agent, "agent-ghost"] {
            let session = svc
                .store()
                .get_agent_session_without_messages(&AgentId(id.to_string()))
                .await
                .expect("agent imported");
            assert_eq!(session.workspace_id, ws, "{id} imported");
        }

        // The workspace-owned checkout stays out of known_repo.
        assert_eq!(
            svc.store().list_known_repos().await.expect("known repos"),
            vec![],
            "materialized checkout is not registered in known_repo"
        );
    }

    /// A cloud tenant (monorepo cloud accounts design §6.8) makes no
    /// repository checkout on the server: a git-carrying import is refused
    /// with `cloud-managed` before anything is materialized.
    #[tokio::test]
    async fn a_cloud_tenant_refuses_a_git_carrying_import() {
        let ws = WorkspaceId("ws-git-cloud".to_string());
        let ws_root = TempDir::new("import-git-cloud-root");
        let assets_root = TempDir::new("import-git-cloud-assets");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;
        let svc = svc.with_tenant_kind(intent_core::TenantKind::Cloud);

        let m = manifest(&ws);
        let t = "2026-08-11T00:00:00Z";
        let rows: Vec<(&str, Vec<serde_json::Value>)> = vec![(
            "workspace",
            vec![serde_json::json!({
                "id": ws.0, "title": "W", "branch": "main", "status": "Active",
                "created_at": t, "updated_at": t
            })],
        )];
        let archive = {
            use std::io::Write as _;
            let mut buf = std::io::Cursor::new(build_archive(&m, &rows));
            buf.set_position(buf.get_ref().len() as u64);
            let mut zip = zip::ZipWriter::new_append(buf).expect("append zip");
            let options: zip::write::FileOptions<'_, '_, ()> = zip::write::FileOptions::default();
            zip.start_file("git/repo.bundle", options).expect("bundle");
            zip.write_all(b"not a real bundle").expect("bundle bytes");
            zip.finish().expect("finish").into_inner()
        };
        let sha = sha256_hex(&archive);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive))
            .await
            .expect("chunk");

        let err = svc
            .workspace_import_commit_op(import_id)
            .await
            .expect_err("a cloud tenant refuses the import");
        assert!(matches!(err, Error::CloudManaged(_)), "{err:?}");
        assert!(
            !ws_root.0.join(&ws.0).exists(),
            "nothing is materialized on the server"
        );
    }

    /// A git-carrying archive whose `git/refs.json` is missing or invalid
    /// fails the commit, and the staging session survives for retry/abort.
    #[tokio::test]
    async fn import_commit_rejects_bundle_without_refs() {
        let ws = WorkspaceId("ws-git-norefs".to_string());
        let ws_root = TempDir::new("import-git-ws-root");
        let assets_root = TempDir::new("import-git-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        // Archive with a git/repo.bundle but no git/refs.json.
        let m = manifest(&ws);
        let t = "2026-08-11T00:00:00Z";
        let rows: Vec<(&str, Vec<serde_json::Value>)> = vec![(
            "workspace",
            vec![serde_json::json!({
                "id": ws.0, "title": "W", "branch": "main", "status": "Active",
                "created_at": t, "updated_at": t
            })],
        )];
        let archive = {
            use std::io::Write as _;
            let mut buf = std::io::Cursor::new(build_archive(&m, &rows));
            buf.set_position(buf.get_ref().len() as u64);
            let mut zip = zip::ZipWriter::new_append(buf).expect("append zip");
            let options: zip::write::FileOptions<'_, '_, ()> = zip::write::FileOptions::default();
            zip.start_file("git/repo.bundle", options).expect("bundle");
            zip.write_all(b"not a real bundle").expect("bundle bytes");
            zip.finish().expect("finish").into_inner()
        };
        let sha = sha256_hex(&archive);

        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive))
            .await
            .expect("chunk");

        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("commit must fail");
        assert!(
            err.to_string().contains("refs.json"),
            "error names refs.json: {err}"
        );
        // Nothing landed; the session survives for abort.
        assert!(matches!(
            svc.store().get_workspace(&ws).await,
            Err(Error::NotFound(_))
        ));
        svc.workspace_import_abort_op(import_id)
            .await
            .expect("abort after failed commit");
    }

    /// If the row insert fails AFTER git materialization succeeded, the
    /// commit unwinds the materialization: the checkout directory is
    /// removed and a retried commit re-materializes cleanly instead of
    /// failing on "materialize target already exists".
    #[tokio::test]
    async fn import_commit_rolls_back_materialization_on_row_failure() {
        let ws = WorkspaceId("ws-git-rollback".to_string());
        let ws_root = TempDir::new("import-git-rb-ws-root");
        let assets_root = TempDir::new("import-git-rb-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        let src = TempDir::new("import-git-rb-src");
        let repo = src.0.join("source-repo");
        init_repo(&repo);

        let t = "2026-08-11T00:00:00Z";
        let ws_row = serde_json::json!({
            "id": ws.0, "title": "RB WS", "branch": "main", "status": "Active",
            "repository_path": repo.to_string_lossy(),
            "repository_name": "test-repo",
            "created_at": t, "updated_at": t
        });
        // A note row with a column the schema does not have — the row
        // insert fails after materialization has already succeeded.
        let bad_note = serde_json::json!({
            "id": "note-1", "workspace_id": ws.0, "title": "N",
            "no_such_column": "boom",
            "created_at": t, "updated_at": t
        });

        let src_ws = {
            let mut w = intent_services::feature_api::tests::workspace(&ws);
            w.repository_path = Some(repo.to_string_lossy().into_owned());
            w.repository_name = Some("test-repo".to_string());
            w
        };
        let staging = src.0.join("staging");
        let crate::transfer_git::TransferBundle {
            bundle_path, refs, ..
        } = crate::transfer_git::create_transfer_bundle(&src_ws, &staging).expect("bundle");

        let m = manifest(&ws);
        let rows: Vec<(&str, Vec<serde_json::Value>)> =
            vec![("workspace", vec![ws_row]), ("note", vec![bad_note])];
        let archive = build_archive_with_git(&m, &rows, Some((&bundle_path, &refs)));
        let sha = sha256_hex(&archive);

        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive))
            .await
            .expect("chunk");

        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("commit must fail on the bad row");
        assert!(
            err.to_string().contains("no column"),
            "row insert failure surfaced: {err}"
        );

        // Materialization unwound: no checkout on disk, no known_repo
        // registration, no rows landed.
        let checkout = ws_root.0.join(&ws.0).join("test-repo");
        assert!(!checkout.exists(), "checkout removed by rollback");
        assert!(!ws_root.0.join(&ws.0).exists(), "workspace dir removed");
        assert!(
            svc.store()
                .list_known_repos()
                .await
                .expect("known repos")
                .is_empty(),
            "known_repo registration rolled back"
        );
        assert!(matches!(
            svc.store().get_workspace(&ws).await,
            Err(Error::NotFound(_))
        ));

        // The session survived; a retried commit re-materializes cleanly
        // and fails on the same row error — NOT on "materialize target
        // already exists".
        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("retry fails on the same rows");
        assert!(
            err.to_string().contains("no column"),
            "retry re-materialized cleanly then hit the row error: {err}"
        );
        assert!(!checkout.exists(), "retry rollback also unwound");

        svc.workspace_import_abort_op(import_id)
            .await
            .expect("abort after failed commits");
    }

    /// If the row insert fails AFTER attachment materialization succeeded,
    /// the commit unwinds the attachment files (and prunes the created
    /// dirs), keeping the all-or-nothing contract; a tampered registry row
    /// whose stored path escapes the workspace root fails the commit before
    /// anything lands.
    #[tokio::test]
    async fn import_commit_rolls_back_attachments_on_row_failure() {
        let ws = WorkspaceId("ws-att-rollback".to_string());
        let ws_root = TempDir::new("import-att-rb-ws-root");
        let assets_root = TempDir::new("import-att-rb-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        let t = "2026-08-11T00:00:00Z";
        let ws_row = serde_json::json!({
            "id": ws.0, "title": "RB WS", "branch": "main", "status": "Active",
            "worktree_path": "/src/ws/repo",
            "created_at": t, "updated_at": t
        });
        let att_row = serde_json::json!({
            "id": "att-live", "workspace_id": ws.0,
            "file_name": "doc.pdf", "mime_type": null, "size": 16,
            "uploaded_at": t, "stored_path": ".intent/attachments/doc.pdf"
        });
        // A note row with a column the schema does not have — the row
        // insert fails after the attachment file has landed.
        let bad_note = serde_json::json!({
            "id": "note-1", "workspace_id": ws.0, "title": "N",
            "no_such_column": "boom",
            "created_at": t, "updated_at": t
        });

        let m = manifest(&ws);
        let rows: Vec<(&str, Vec<serde_json::Value>)> = vec![
            ("workspace", vec![ws_row.clone()]),
            ("attachments", vec![att_row.clone()]),
            ("note", vec![bad_note]),
        ];
        let archive = build_archive_full(&m, &rows, None, &[("att-live", b"attachment-bytes")]);
        let sha = sha256_hex(&archive);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive))
            .await
            .expect("chunk");

        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("commit must fail on the bad row");
        assert!(
            err.to_string().contains("no column"),
            "row insert failure surfaced: {err}"
        );

        // The materialized attachment (and its marker) was unwound with the
        // re-rooted worktree dir pruned; no rows landed.
        let att_dir = ws_root.0.join(&ws.0).join("repo/.intent/attachments");
        assert!(!att_dir.join("doc.pdf").exists(), "attachment rolled back");
        assert!(!att_dir.exists(), "empty attachments dir pruned");
        assert!(matches!(
            svc.store().get_workspace(&ws).await,
            Err(Error::NotFound(_))
        ));

        svc.workspace_import_abort_op(import_id)
            .await
            .expect("abort after failed commit");

        // Containment: a stored_path escaping the workspace root fails the
        // commit before any row lands. A good attachment rides the same
        // archive so — depending on read_dir order — the internal
        // partial-materialization rollback is exercised: whichever entry is
        // processed first, NOTHING may survive the failed commit.
        let good_att = serde_json::json!({
            "id": "att-good", "workspace_id": ws.0,
            "file_name": "good.txt", "mime_type": null, "size": 4,
            "uploaded_at": t, "stored_path": ".intent/attachments/good.txt"
        });
        let hostile_att = serde_json::json!({
            "id": "att-live", "workspace_id": ws.0,
            "file_name": "evil", "mime_type": null, "size": 4,
            "uploaded_at": t, "stored_path": "../../evil"
        });
        let rows: Vec<(&str, Vec<serde_json::Value>)> = vec![
            ("workspace", vec![ws_row]),
            ("attachments", vec![good_att, hostile_att]),
        ];
        let archive = build_archive_full(
            &m,
            &rows,
            None,
            &[("att-good", b"good"), ("att-live", b"evil")],
        );
        let sha = sha256_hex(&archive);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin hostile");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive))
            .await
            .expect("chunk hostile");
        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("escaping stored_path rejected");
        assert!(
            err.to_string().contains("escapes the workspace root"),
            "containment error surfaced: {err}"
        );
        // Whichever entry read_dir served first, the good file (if placed)
        // was unwound and the escape target never materialized.
        assert!(
            !att_dir.join("good.txt").exists(),
            "partially materialized attachment rolled back"
        );
        assert!(
            !ws_root.0.join("evil").exists() && !ws_root.0.join(&ws.0).join("evil").exists(),
            "escaping stored_path never landed"
        );
        assert!(matches!(
            svc.store().get_workspace(&ws).await,
            Err(Error::NotFound(_))
        ));
        svc.workspace_import_abort_op(import_id)
            .await
            .expect("abort hostile");
    }

    /// A symlinked ancestor inside the materialized checkout (e.g. a tracked
    /// `.intent` symlink riding the git bundle) must not let an attachment
    /// escape the workspace root: the canonical-ancestor re-check fails the
    /// commit and nothing lands outside.
    #[cfg(unix)]
    #[tokio::test]
    async fn import_commit_rejects_symlinked_attachment_ancestor() {
        let ws = WorkspaceId("ws-att-symlink".to_string());
        let ws_root = TempDir::new("import-att-sym-ws-root");
        let assets_root = TempDir::new("import-att-sym-assets-root");
        let outside = TempDir::new("import-att-sym-outside");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        // Simulate what a hostile bundle materializes: the checkout exists
        // and `.intent` is a symlink pointing outside the workspace.
        let checkout = ws_root.0.join(&ws.0).join("repo");
        std::fs::create_dir_all(&checkout).expect("checkout dir");
        std::os::unix::fs::symlink(&outside.0, checkout.join(".intent")).expect("evil symlink");

        let t = "2026-08-11T00:00:00Z";
        let ws_row = serde_json::json!({
            "id": ws.0, "title": "Sym WS", "branch": "main", "status": "Active",
            "worktree_path": "/src/ws/repo",
            "created_at": t, "updated_at": t
        });
        let att_row = serde_json::json!({
            "id": "att-live", "workspace_id": ws.0,
            "file_name": "doc.pdf", "mime_type": null, "size": 5,
            "uploaded_at": t, "stored_path": ".intent/attachments/doc.pdf"
        });
        let m = manifest(&ws);
        let rows: Vec<(&str, Vec<serde_json::Value>)> =
            vec![("workspace", vec![ws_row]), ("attachments", vec![att_row])];
        let archive = build_archive_full(&m, &rows, None, &[("att-live", b"bytes")]);
        let sha = sha256_hex(&archive);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive))
            .await
            .expect("chunk");
        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("symlinked ancestor rejected");
        assert!(
            err.to_string().contains("escapes the workspace root"),
            "containment error surfaced: {err}"
        );
        // Nothing escaped through the symlink; no rows landed.
        assert!(
            std::fs::read_dir(&outside.0)
                .expect("outside dir")
                .next()
                .is_none(),
            "nothing written outside the workspace"
        );
        assert!(matches!(
            svc.store().get_workspace(&ws).await,
            Err(Error::NotFound(_))
        ));
        svc.workspace_import_abort_op(import_id)
            .await
            .expect("abort symlink");
    }

    /// `begin` rejects: bad format version, version mismatch (naming both
    /// versions), chief workspace, malformed sha, and id collisions.
    #[tokio::test]
    async fn import_begin_rejections() {
        let ws = WorkspaceId("ws-reject".to_string());
        let ws_root = TempDir::new("import-ws-root");
        let assets_root = TempDir::new("import-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;
        let sha = "a".repeat(64);

        let mut bad_format = manifest(&ws);
        bad_format.format_version = 999;
        let err = svc
            .workspace_import_begin_op(serde_json::to_value(&bad_format).unwrap(), 10, sha.clone())
            .await
            .expect_err("format");
        assert!(err.to_string().contains("999"));

        let mut bad_version = manifest(&ws);
        bad_version.creating_intentd_version = "0.0.1-other".to_string();
        let err = svc
            .workspace_import_begin_op(serde_json::to_value(&bad_version).unwrap(), 10, sha.clone())
            .await
            .expect_err("version");
        let msg = err.to_string();
        assert!(msg.contains("0.0.1-other") && msg.contains(CREATING_INTENTD_VERSION));

        let chief = manifest(&WorkspaceId::chief());
        assert!(svc
            .workspace_import_begin_op(serde_json::to_value(&chief).unwrap(), 10, sha.clone())
            .await
            .is_err());

        let err = svc
            .workspace_import_begin_op(
                serde_json::to_value(manifest(&ws)).unwrap(),
                10,
                "nothex".to_string(),
            )
            .await
            .expect_err("sha");
        assert!(err.to_string().contains("64 hex"));

        // Collision with an existing workspace row.
        let existing = intent_services::feature_api::tests::workspace(&ws);
        svc.store().insert_workspace(&existing).await.expect("seed");
        let err = svc
            .workspace_import_begin_op(serde_json::to_value(manifest(&ws)).unwrap(), 10, sha)
            .await
            .expect_err("collision");
        assert!(err.to_string().contains(ws.0.as_str()));
    }

    /// `commit` rejects an incomplete upload and a checksum mismatch — and
    /// the session survives the failed commit for a retry or abort; `abort`
    /// removes the staging dir and is idempotent.
    #[tokio::test]
    async fn import_commit_verification_and_abort() {
        let ws = WorkspaceId("ws-verify".to_string());
        let ws_root = TempDir::new("import-ws-root");
        let assets_root = TempDir::new("import-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        let m = manifest(&ws);
        let archive = build_archive(&m, &fixture_rows(&ws));
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                "b".repeat(64), // deliberately wrong checksum
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().unwrap().to_string();

        // Incomplete: only half the bytes staged.
        let mid = archive.len() / 2;
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive[..mid]))
            .await
            .expect("chunk 0");
        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("incomplete");
        assert!(err.to_string().contains("incomplete"));

        // Complete but checksum mismatch.
        svc.workspace_import_chunk_op(import_id.clone(), 1, b64(&archive[mid..]))
            .await
            .expect("chunk 1");
        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("checksum");
        assert!(err.to_string().contains("checksum mismatch"));
        assert!(matches!(
            svc.store().get_workspace(&ws).await,
            Err(Error::NotFound(_))
        ));

        // Session survived both failures; abort cleans it up.
        let staging = svc.import_staging_root().join(&import_id);
        assert!(staging.exists());
        let aborted = svc
            .workspace_import_abort_op(import_id.clone())
            .await
            .expect("abort");
        assert_eq!(aborted["aborted"], true);
        assert!(!staging.exists());
        let again = svc
            .workspace_import_abort_op(import_id)
            .await
            .expect("abort again");
        assert_eq!(again["aborted"], false);
    }

    /// Chunk staging enforces the per-chunk cap, the declared total, and
    /// rejects unknown import ids; a second `begin` for the same workspace
    /// while one import is pending is rejected.
    #[tokio::test]
    async fn import_chunk_guards() {
        let ws = WorkspaceId("ws-chunk".to_string());
        let ws_root = TempDir::new("import-ws-root");
        let assets_root = TempDir::new("import-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        let m = manifest(&ws);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                8,
                "c".repeat(64),
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().unwrap().to_string();

        // Duplicate begin for the same workspace id.
        let err = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                8,
                "c".repeat(64),
            )
            .await
            .expect_err("dup begin");
        assert!(err.to_string().contains("already in progress"));

        // Over the declared total.
        let err = svc
            .workspace_import_chunk_op(import_id.clone(), 0, b64(b"123456789"))
            .await
            .expect_err("over total");
        assert!(err.to_string().contains("declared archive size"));

        // Unknown import id.
        assert!(matches!(
            svc.workspace_import_chunk_op("import-nope".to_string(), 0, b64(b"x"))
                .await,
            Err(Error::NotFound(_))
        ));

        svc.workspace_import_abort_op(import_id)
            .await
            .expect("abort");
    }

    /// Regression (monorepo#2274): a commit rejected with "already
    /// committing" must NOT clear the `committing` flag owned by the
    /// in-flight commit — chunks and aborts stay rejected while the first
    /// commit runs.
    #[tokio::test]
    async fn rejected_concurrent_commit_leaves_committing_flag_intact() {
        let ws = WorkspaceId("ws-commit-flag".to_string());
        let ws_root = TempDir::new("import-ws-root");
        let assets_root = TempDir::new("import-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        let m = manifest(&ws);
        let archive = build_archive(&m, &fixture_rows(&ws));
        let sha = sha256_hex(&archive);
        let begin = svc
            .workspace_import_begin_op(
                serde_json::to_value(&m).expect("manifest json"),
                archive.len() as u64,
                sha,
            )
            .await
            .expect("begin");
        let import_id = begin["importId"].as_str().expect("importId").to_string();
        svc.workspace_import_chunk_op(import_id.clone(), 0, b64(&archive))
            .await
            .expect("chunk");
        // Simulate an in-flight first commit holding the claim.
        svc.transfer_state()
            .imports
            .lock()
            .unwrap()
            .get_mut(&import_id)
            .unwrap()
            .committing = true;

        let err = svc
            .workspace_import_commit_op(import_id.clone())
            .await
            .expect_err("second commit rejected");
        assert!(err.to_string().contains("already committing"), "got {err}");
        // The rejection did not release the first commit's claim: the flag
        // is still set, and chunk/abort remain rejected.
        assert!(
            svc.transfer_state()
                .imports
                .lock()
                .unwrap()
                .get(&import_id)
                .unwrap()
                .committing,
            "committing flag must still be held"
        );
        let err = svc
            .workspace_import_chunk_op(import_id.clone(), 1, b64(b"x"))
            .await
            .expect_err("chunk during commit");
        assert!(err.to_string().contains("committing"), "got {err}");
        let err = svc
            .workspace_import_abort_op(import_id.clone())
            .await
            .expect_err("abort during commit");
        assert!(err.to_string().contains("committing"), "got {err}");

        // Release the claim (as the first commit's failure path would) and
        // the retry path works end to end.
        svc.transfer_state()
            .imports
            .lock()
            .unwrap()
            .get_mut(&import_id)
            .unwrap()
            .committing = false;
        svc.workspace_import_commit_op(import_id)
            .await
            .expect("commit after release");
    }

    /// Regression (monorepo#2274): the sweep checks session liveness against
    /// the registry at removal time, so a session registered while a sweep
    /// is in flight (its id absent from any pre-listing snapshot) keeps its
    /// staging dir; only truly session-less dirs are removed.
    #[tokio::test]
    async fn sweep_spares_live_sessions_registered_after_listing() {
        let ws = WorkspaceId("ws-sweep-race".to_string());
        let ws_root = TempDir::new("import-ws-root");
        let assets_root = TempDir::new("import-assets-root");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;

        let staging_root = svc.import_staging_root();
        let live_dir = staging_root.join("import-live");
        let orphan_dir = staging_root.join("import-orphan");
        std::fs::create_dir_all(&live_dir).unwrap();
        std::fs::create_dir_all(&orphan_dir).unwrap();
        // Register `import-live` directly (as a begin racing the sweep
        // would), so it is live in the registry but absent from any snapshot
        // taken before its directory existed.
        svc.transfer_state().imports.lock().unwrap().insert(
            "import-live".to_string(),
            super::ImportSession {
                initiator: None,
                manifest: manifest(&ws),
                workspace_id: ws.clone(),
                staging_dir: live_dir.clone(),
                declared_size: 1,
                declared_sha256: "a".repeat(64),
                chunk_sizes: std::collections::HashMap::new(),
                committing: false,
                staging_lease: None,
            },
        );

        svc.sweep_orphaned_staging_dirs().await;
        assert!(live_dir.exists(), "live session dir must survive the sweep");
        assert!(!orphan_dir.exists(), "orphan dir must be swept");
    }

    #[tokio::test]
    async fn import_begin_enforces_upload_staging_budget_and_releases_on_abort() {
        let ws_root = TempDir::new("import-budget-ws");
        let assets_root = TempDir::new("import-budget-assets");
        let (_db_dir, svc) = fresh_services(&ws_root.0, &assets_root.0).await;
        let budget = intent_services::feature_api::UploadStagingBudget::new(100);
        let svc = svc.with_upload_staging_budget(budget.clone());
        let ws1 = WorkspaceId::new();
        let ws2 = WorkspaceId::new();
        let m1 = serde_json::to_value(manifest(&ws1)).unwrap();
        let m2 = serde_json::to_value(manifest(&ws2)).unwrap();
        let sha = "a".repeat(64);

        let res = svc
            .workspace_import_begin_op(m1, 80, sha.clone())
            .await
            .expect("80 B fits in 100 B staging budget");
        let import_id = res["importId"].as_str().unwrap().to_owned();
        assert_eq!(budget.used_bytes(), 80);

        let err = svc
            .workspace_import_begin_op(m2.clone(), 40, sha.clone())
            .await
            .expect_err("80 + 40 > 100 must fail with storage-busy");
        assert!(matches!(err, Error::StorageBusy(_)), "{err:?}");
        assert_eq!(budget.used_bytes(), 80);

        svc.workspace_import_abort_op(import_id).await.unwrap();
        assert_eq!(budget.used_bytes(), 0);

        let res2 = svc
            .workspace_import_begin_op(m2, 40, sha)
            .await
            .expect("retry after abort succeeds");
        assert_eq!(budget.used_bytes(), 40);
        svc.workspace_import_abort_op(res2["importId"].as_str().unwrap().to_owned())
            .await
            .unwrap();
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn derive_import_repo_identity_sanitizes_credentials_and_normalizes_https() {
        let ws_id = WorkspaceId::from("ws-remote-norm");
        let ws = Workspace {
            id: ws_id.clone(),
            repository_name: Some("fallback-repo".into()),
            ..Workspace::default()
        };
        let make_refs = |url: &str| TransferRefsManifest {
            workspace_branch: "main".into(),
            workspace_bundle_ref: "refs/heads/main".into(),
            workspace_head_sha: "a".repeat(40),
            workspace_wip_commit_sha: None,
            base_ref: Some("main".into()),
            base_bundle_ref: None,
            base_sha: None,
            sandboxes: Vec::new(),
            submodules: Vec::new(),
            remotes: vec![crate::transfer_git::RemoteBundleRef {
                name: "origin".into(),
                url: url.into(),
                push_url: None,
                additional_urls: Vec::new(),
                additional_push_urls: Vec::new(),
                fetch_refspecs: None,
                push_refspecs: Vec::new(),
                tracking_refs: Vec::new(),
            }],
            workspace_upstream: None,
            workspace_push_remote: None,
            remote_push_default: None,
            push_default: None,
        };

        // HTTPS with embedded credentials -> stripped and normalized.
        let github_creds = derive_import_repo_identity(
            &ws_id,
            &ws,
            &make_refs("https://x-access-token:ghp_secret123@github.com/acme/widget.git"),
        );
        assert!(github_creds.has_portable_remote);
        assert_eq!(github_creds.provider, "github");
        assert_eq!(github_creds.hub_key, "github.com/acme/widget");
        assert_eq!(
            github_creds
                .remote_url
                .as_ref()
                .map(intent_git::RemoteUrl::as_str),
            Some("https://github.com/acme/widget.git")
        );
        assert!(!github_creds
            .remote_url
            .as_ref()
            .unwrap()
            .as_str()
            .contains("ghp_secret123"));

        // SSH GitHub -> normalized to credential-free HTTPS.
        let github_ssh =
            derive_import_repo_identity(&ws_id, &ws, &make_refs("git@github.com:acme/widget.git"));
        assert!(github_ssh.has_portable_remote);
        assert_eq!(
            github_ssh
                .remote_url
                .as_ref()
                .map(intent_git::RemoteUrl::as_str),
            Some("https://github.com/acme/widget.git")
        );

        // Self-hosted GitLab HTTPS with credentials -> userinfo stripped.
        let gitlab_creds = derive_import_repo_identity(
            &ws_id,
            &ws,
            &make_refs("https://oauth2:glpat_secret@gitlab.corp.example/team/sub/app.git"),
        );
        assert!(gitlab_creds.has_portable_remote);
        assert_eq!(gitlab_creds.provider, "gitlab");
        assert_eq!(
            gitlab_creds
                .remote_url
                .as_ref()
                .map(intent_git::RemoteUrl::as_str),
            Some("https://gitlab.corp.example/team/sub/app.git")
        );
        assert!(!gitlab_creds
            .remote_url
            .as_ref()
            .unwrap()
            .as_str()
            .contains("glpat_secret"));

        // Self-hosted GitLab SSH -> normalized to HTTPS.
        let gitlab_ssh = derive_import_repo_identity(
            &ws_id,
            &ws,
            &make_refs("git@gitlab.corp.example:team/app.git"),
        );
        assert!(gitlab_ssh.has_portable_remote);
        assert_eq!(gitlab_ssh.provider, "gitlab");
        assert_eq!(
            gitlab_ssh
                .remote_url
                .as_ref()
                .map(intent_git::RemoteUrl::as_str),
            Some("https://gitlab.corp.example/team/app.git")
        );

        // Plain HTTP / SSH generic git host -> normalized to HTTPS.
        let git_http = derive_import_repo_identity(
            &ws_id,
            &ws,
            &make_refs("http://git.corp.example/org/svc.git"),
        );
        assert!(git_http.has_portable_remote);
        assert_eq!(git_http.provider, "git");
        assert_eq!(
            git_http
                .remote_url
                .as_ref()
                .map(intent_git::RemoteUrl::as_str),
            Some("https://git.corp.example/org/svc.git")
        );

        // Multi-byte UTF-8 char straddling `len - 4` must never panic on `.git` check.
        let utf8_ssh = derive_import_repo_identity(
            &ws_id,
            &ws,
            &make_refs("ssh://git@gitlab.corp.example/team/caf\u{00e9}123"),
        );
        assert!(utf8_ssh.has_portable_remote);
        assert_eq!(
            utf8_ssh
                .remote_url
                .as_ref()
                .map(intent_git::RemoteUrl::as_str),
            Some("https://gitlab.corp.example/team/caf\u{00e9}123.git")
        );

        // Unportable file:// remote -> falls back to local-only transfer identity with no remote URL.
        let local_file =
            derive_import_repo_identity(&ws_id, &ws, &make_refs("file:///tmp/local/repo"));
        assert!(!local_file.has_portable_remote);
        assert_eq!(local_file.provider, "local");
        assert_eq!(local_file.remote_url, None);
        assert!(local_file.hub_key.starts_with("transfer/ws-remote-norm/"));
    }
}
