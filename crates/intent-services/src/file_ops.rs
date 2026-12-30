//! Wire-policy + filesystem glue for the `file.*` methods (PROTOCOL §5.10).
//!
//! Ports the TS `buildFileApi` / `LocalFileSystemAdapter` semantics: the
//! workspace root is `worktreePath || repositoryPath` (the Assistant
//! `__chief__` workspace uses the daemon's chief-cwd dir); an unset/unknown root
//! (empty string) is rejected rather than falling back to the process CWD, so a
//! bogus `workspaceId` cannot escape workspace containment
//! (intent-hq/intent#3839). Every path is
//! validated within that root via a lexical prefix check (Node's `path.resolve`
//! then `startsWith`), and all access/IO failures surface as
//! [`Error::Internal`] (-32603), matching the TS handler which wraps the
//! builder errors in `INTERNAL_ERROR`. On top of the TS-parity lexical check,
//! a symlink-aware canonicalization gate re-verifies containment before any
//! IO ([`enforce_symlink_containment`]; intent-hq/intent#3847) — the lexical
//! check alone cannot see a symlink inside the workspace pointing outside it.

use std::path::{Component, Path, PathBuf};

use intent_core::{Error, Result, Workspace, WorkspaceId};
use intent_store::Store;
use serde_json::{json, Value};

use crate::git_ops;

/// TS `LocalFileSystemAdapter` access-denied message.
const ACCESS_DENIED: &str = "Access denied: path outside workspace";

/// Workspace-relative directory attachments are placed into by
/// `file.placeAttachment` (intent-hq/monorepo#1948). Lives under `.intent/`
/// so the default `.intent/.gitignore` (`*` with only `.gitignore` and
/// `config.json` re-included) keeps placed files out of git tracking,
/// auto-commit, and attribution.
pub(crate) const ATTACHMENTS_DIR: &str = ".intent/attachments";

/// Normalize a workspace-relative `.intent/attachments/<name>` path if it
/// refers to a single normal file directly inside `.intent/attachments/`
/// (no traversal, no nested subdirectories, no leading slash).
pub(crate) fn normalize_attachment_rel_path(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.contains('\\') {
        return None;
    }
    let stripped = trimmed.strip_prefix("./").unwrap_or(trimmed);
    let rest = stripped.strip_prefix(ATTACHMENTS_DIR)?.strip_prefix('/')?;
    if rest.is_empty() || rest.contains('/') || rest == "." || rest == ".." {
        return None;
    }
    Some(format!("{ATTACHMENTS_DIR}/{rest}"))
}

/// Whether `raw` is a safe single-segment path under `.intent/attachments/`.
pub(crate) fn is_safe_attachment_rel_path(raw: &str) -> bool {
    normalize_attachment_rel_path(raw).is_some()
}

/// Resolve the workspace filesystem root the way the TS protocol adapter does:
/// `worktreePath || repositoryPath`, else empty — which [`is_within`] then
/// fails closed instead of falling back to CWD-relative resolution
/// (intent-hq/intent#3839).
#[expect(
    clippy::must_use_candidate,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn workspace_root(ws: &Workspace) -> String {
    git_ops::worktree_path(ws)
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// The Assistant (`__chief__`) workspace's file root: the configured
/// chief-cwd directory, created owner-only (0700) on demand. Chief has no
/// worktree or repository, so without this its `file.*` calls had no root
/// (intent-hq/intent#8644). An unconfigured root or a failed create yields
/// an empty root, which [`is_within`] fails closed — never the process CWD
/// or the temp dir.
fn chief_root(chief_cwd_root: Option<&Path>) -> String {
    let Some(root) = chief_cwd_root else {
        return String::new();
    };
    if let Err(e) = intent_core::create_chief_cwd_dir(root) {
        tracing::warn!(error = %e, path = %root.display(), "failed to create chief file root");
        return String::new();
    }
    root.to_string_lossy().into_owned()
}

/// Load the workspace and resolve its filesystem root: every agent works in
/// the workspace checkout (per-agent `CoW` sandboxes are retired). The Assistant
/// (`__chief__`) workspace resolves to `chief_cwd_root` (see [`chief_root`]).
/// A missing workspace (or any load error) yields an empty root; the guard in
/// [`is_within`] then fails such a request closed rather than resolving it
/// CWD-relative, so a bogus `workspaceId` cannot escape workspace containment
/// (intent-hq/intent#3839).
pub(crate) async fn resolve_root(
    store: &Store,
    workspace_id: &WorkspaceId,
    _caller_agent_id: Option<&intent_core::AgentId>,
    chief_cwd_root: Option<&Path>,
) -> String {
    if workspace_id.is_chief() {
        return chief_root(chief_cwd_root);
    }
    match store.get_workspace(workspace_id).await {
        Ok(ws) => workspace_root(&ws),
        Err(_) => String::new(),
    }
}

/// Normalize `..`/`.` segments lexically (no filesystem access), like the
/// normalization Node's `path.resolve` performs.
fn normalize_lexical(p: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in p.components() {
        match comp {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Mirror `path.resolve(base, rel)`: absolute `rel` wins; otherwise `rel` is
/// joined onto `base` (or the process CWD when `base` is empty/relative), then
/// normalized lexically.
fn node_resolve(base: &str, rel: &str) -> PathBuf {
    let rel_path = Path::new(rel);
    let combined = if rel_path.is_absolute() {
        PathBuf::from(rel)
    } else {
        let base_path = Path::new(base);
        if base.is_empty() {
            std::env::current_dir().unwrap_or_default().join(rel)
        } else if base_path.is_absolute() {
            base_path.join(rel)
        } else {
            std::env::current_dir()
                .unwrap_or_default()
                .join(base)
                .join(rel)
        }
    };
    normalize_lexical(&combined)
}

/// TS `isWithinWorkspace`, hardened to a path-boundary check: the resolved
/// path must BE the root or sit under it across a path separator — a raw
/// string prefix would let `/tmp/ws-escape` pass for root `/tmp/ws`. An empty
/// root (unknown or pathless workspace) is rejected outright: treating it as
/// "matches everything" (as JS did) let a bogus `workspaceId` plus an absolute
/// path escape workspace containment (intent-hq/intent#3839). A root that is
/// itself the filesystem root (all separators, e.g. `/`) is distinguished from
/// the empty root: it legitimately contains every absolute path.
///
/// The comparison is per path component after lexical normalization of the
/// root, so a Windows root stored with mixed separators
/// (`C:\Users\me\Developer/repo`) still contains the `\`-joined resolved path;
/// a raw string prefix rejected every path in such a workspace. Windows
/// components compare ASCII case-insensitively, like the filesystem.
fn is_within(root: &str, full: &Path) -> bool {
    if root.is_empty() {
        return false;
    }
    if root.trim_end_matches(['/', '\\']).is_empty() {
        // Non-empty root that was all separators: the workspace is rooted at
        // the filesystem root, which contains any absolute resolved path.
        return full.is_absolute();
    }
    let root = normalize_lexical(Path::new(root));
    let mut full_comps = full.components();
    root.components().all(|r| {
        full_comps
            .next()
            .is_some_and(|f| component_eq(r.as_os_str(), f.as_os_str()))
    })
}

#[cfg(windows)]
fn component_eq(a: &std::ffi::OsStr, b: &std::ffi::OsStr) -> bool {
    a.to_string_lossy()
        .eq_ignore_ascii_case(&b.to_string_lossy())
}

#[cfg(not(windows))]
fn component_eq(a: &std::ffi::OsStr, b: &std::ffi::OsStr) -> bool {
    a == b
}

/// Workspace-relative, forward-slash form of `path` for attribution rows:
/// resolve against `root` the same way the file ops do, then strip the root
/// prefix and normalize. `None` when the root is empty or the resolved path
/// does not sit under it.
pub(crate) fn workspace_relative(root: &str, path: &str) -> Option<String> {
    if root.is_empty() {
        return None;
    }
    let full = node_resolve(root, path);
    let rel = full.strip_prefix(root).ok()?;
    Some(crate::file_tracking::normalize_path(&rel.to_string_lossy()))
}

/// Symlink-aware second containment gate (intent-hq/intent#3847), applied
/// AFTER the lexical [`is_within`] check passes: the lexical guard cannot see
/// symlinks, so a link inside the workspace pointing outside it would pass
/// the prefix check while the OS follows it out of the root. Canonicalizes
/// the root and the deepest existing ancestor of `full` (the leaf itself when
/// it exists) and requires the canonical form to sit at or under the
/// canonical root.
///
/// - `Path::starts_with` compares whole components, preserving `is_within`'s
///   be-the-root-or-under-a-separator boundary (never a raw string prefix),
///   and both operands go through `canonicalize`, keeping the comparison
///   OS-consistent (on Windows both sides carry the same `\\?\` prefix).
/// - Trailing non-existent components need no re-check of their own: they
///   were lexically normalized by [`node_resolve`] (no `..`/`.` remain —
///   re-rejected defensively below), so a new file/dir under a verified
///   in-root parent cannot escape. This blocks writing THROUGH an
///   out-of-root symlinked directory while allowing new-file creation.
/// - An entry that exists but fails `canonicalize` (typically a broken
///   symlink) fails closed: IO through it could still follow the link to an
///   unverifiable target (e.g. `fs::write` would create the link's target).
/// - An empty (or `/`, which trims to empty) root enforces nothing here,
///   mirroring [`is_within`]'s empty-root TS parity — the fail-closed guards
///   for empty roots live with the callers (see `read_chunk`).
///
/// Residual TOCTOU window (accepted, NOT a guarantee): this is a
/// check-then-use gate — between the `canonicalize` here and the IO in the
/// caller (`fs::write`, `create_dir_all`, `fs::rename`, …), a concurrently
/// running local process could swap a verified in-root directory for an
/// out-of-root symlink and the IO would follow it. Winning that race
/// requires already having concurrent code execution on the daemon host,
/// which is outside this guard's threat model (intent-hq/intent#3847 covers
/// planted static symlinks, which this gate fully closes). Closing the race
/// needs descriptor-anchored IO (`openat2(RESOLVE_BENEATH)` / `O_NOFOLLOW`
/// per component), not more path checks.
fn enforce_symlink_containment(root: &str, full: &Path) -> Result<()> {
    let denied = || Error::Internal(ACCESS_DENIED.to_string());
    if root.trim_end_matches(['/', '\\']).is_empty() {
        return Ok(());
    }
    // Internal-only containment gate: both operands stay verbatim on Windows so
    // `starts_with` matches even when a nested path exceeds MAX_PATH, and
    // neither canonical path escapes this function.
    #[expect(clippy::disallowed_methods)]
    let canon_root = std::fs::canonicalize(root).map_err(|_| denied())?;
    let mut probe = full.to_path_buf();
    let canon = loop {
        #[expect(clippy::disallowed_methods)]
        if let Ok(c) = std::fs::canonicalize(&probe) {
            break c;
        }
        // Exists but won't canonicalize (broken symlink): fail closed.
        if std::fs::symlink_metadata(&probe).is_ok() {
            return Err(denied());
        }
        // A non-existent `..` leaf would re-escape the verified
        // parent; node_resolve already removed these lexically.
        if probe.file_name().is_none() {
            return Err(denied());
        }
        if let Some(parent) = probe.parent().filter(|p| !p.as_os_str().is_empty()) {
            probe = parent.to_path_buf();
        } else {
            return Err(denied());
        }
    };
    if canon.starts_with(&canon_root) {
        Ok(())
    } else {
        Err(denied())
    }
}

/// Resolve `rel` against `root` and enforce the within-workspace guard:
/// the lexical [`is_within`] check first, then the symlink-aware
/// [`enforce_symlink_containment`] gate. Every `file.*` op routes through
/// here (or replicates both checks), so the returned path is safe to hand
/// to IO that follows symlinks.
pub(crate) fn resolve_within(root: &str, rel: &str) -> Result<PathBuf> {
    let full = node_resolve(root, rel);
    if !is_within(root, &full) {
        return Err(Error::Internal(ACCESS_DENIED.to_string()));
    }
    enforce_symlink_containment(root, &full)?;
    Ok(full)
}

fn io_err(e: &std::io::Error) -> Error {
    Error::Internal(e.to_string())
}

/// The OS error number of a missing path where no `io::Error` carries one.
const ENOENT: i32 = 2;

/// [`io_err`] for an operation on the file `path`: a missing path reads as
/// [`Error::PathNotFound`].
fn path_err(path: &str) -> impl Fn(std::io::Error) -> Error + '_ {
    not_found_err(path, false)
}

/// [`path_err`] for a listing of the folder `path`.
fn folder_err(path: &str) -> impl Fn(std::io::Error) -> Error + '_ {
    not_found_err(path, true)
}

fn not_found_err(path: &str, folder: bool) -> impl Fn(std::io::Error) -> Error + '_ {
    move |e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::PathNotFound {
                path: path.to_owned(),
                folder,
                os_error: e.raw_os_error().unwrap_or(ENOENT),
            }
        } else {
            io_err(&e)
        }
    }
}

/// Resolve an attachment-registry `stored_path` against the canonical root
/// with the within-workspace guard — shared by the `getAttachment` copy path
/// and the `getAttachmentInfo` exists-probe so a tampered row can never read
/// or probe outside the store.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn resolve_attachment_source(canonical_root: &str, stored_path: &str) -> Result<PathBuf> {
    resolve_within(canonical_root, stored_path)
}

/// `file.read` → bare UTF-8 string.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn read(root: &str, path: &str) -> Result<Value> {
    let full = resolve_within(root, path)?;
    let content = std::fs::read_to_string(&full).map_err(path_err(path))?;
    Ok(Value::String(content))
}

/// Maximum bytes served per `file.readChunk` call BEFORE base64 encoding.
/// Matches the transfer chunk cap ([`crate::feature_ports::IMPORT_MAX_CHUNK_BYTES`])
/// so the ~21.4 MiB encoded frame stays comfortably under the 40 MiB
/// outbound cap (PROTOCOL §1.3).
pub(crate) const READ_CHUNK_MAX_BYTES: usize = crate::feature_ports::IMPORT_MAX_CHUNK_BYTES;

/// `file.readChunk` → `{ content (base64), bytesRead, size }` — one
/// offset-windowed slice of a workspace file's raw bytes, the FE-ward
/// binary counterpart of the UTF-8-only `file.read` (PROTOCOL §5.9;
/// intent-hq/monorepo#2458). `length` is capped at
/// [`READ_CHUNK_MAX_BYTES`] decoded (over-cap → -32602); a read at/past
/// EOF returns an empty chunk with `bytesRead: 0`; a short window at EOF
/// returns just the remaining bytes. Directories are rejected as -32602;
/// a missing file surfaces as -32603 per the existing file-op convention.
///
/// An empty root (unknown or pathless workspace) is rejected outright: the
/// shared [`is_within`] guard fails closed on an empty root, and this explicit
/// early-out keeps that rejection ahead of the length validation. Without it an
/// arbitrary `workspaceId` + absolute path could turn this endpoint into an
/// unrestricted raw-byte file reader (intent-hq/intent#3839).
pub(crate) fn read_chunk(root: &str, path: &str, offset: u64, length: u64) -> Result<Value> {
    use base64::Engine as _;
    use std::io::{Read as _, Seek as _};

    if root.is_empty() {
        return Err(Error::Internal(ACCESS_DENIED.to_string()));
    }
    validate_chunk_length(length)?;
    let full = resolve_within(root, path)?;
    let md = std::fs::metadata(&full).map_err(path_err(path))?;
    if md.is_dir() {
        return Err(Error::InvalidParams(format!(
            "path is a directory — file.readChunk serves regular files: {path}"
        )));
    }
    let size = md.len();
    let len = if offset >= size {
        0
    } else {
        usize::try_from((size - offset).min(length)).expect("value fits in usize")
    };
    let mut buf = vec![0u8; len];
    if len > 0 {
        let mut file = std::fs::File::open(&full).map_err(|e: std::io::Error| io_err(&e))?;
        file.seek(std::io::SeekFrom::Start(offset))
            .map_err(|e: std::io::Error| io_err(&e))?;
        file.read_exact(&mut buf)
            .map_err(|e: std::io::Error| io_err(&e))?;
    }
    let content = base64::engine::general_purpose::STANDARD.encode(&buf);
    Ok(json!({ "content": content, "bytesRead": len, "size": size }))
}

/// Reject a zero or over-cap chunk `length` (-32602), shared by every
/// windowed read (`file.readChunk`, `git.showFileChunk`,
/// `note.readAssetChunk`).
pub(crate) fn validate_chunk_length(length: u64) -> Result<()> {
    if length == 0 {
        return Err(Error::InvalidParams("length must be positive".to_string()));
    }
    if length > READ_CHUNK_MAX_BYTES as u64 {
        return Err(Error::InvalidParams(format!(
            "length of {length} bytes exceeds the {READ_CHUNK_MAX_BYTES} byte cap"
        )));
    }
    Ok(())
}

/// One offset window of an in-memory object as `{ content (base64),
/// bytesRead, size }`, with the `file.readChunk` rules: a window at/past the
/// end is empty, one crossing the end is shortened.
pub(crate) fn window_bytes(bytes: &[u8], offset: u64, length: u64) -> Result<Value> {
    use base64::Engine as _;

    validate_chunk_length(length)?;
    let size = bytes.len();
    let start = usize::try_from(offset).unwrap_or(usize::MAX).min(size);
    let len = usize::try_from(length)
        .unwrap_or(usize::MAX)
        .min(size - start);
    let slice = &bytes[start..start + len];
    let content = base64::engine::general_purpose::STANDARD.encode(slice);
    Ok(json!({ "content": content, "bytesRead": len, "size": size }))
}

/// `file.write` → `{ ok, path, size }` (size = UTF-16 code-unit length, matching
/// JS `content.length`). Parent directories are created.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn write(root: &str, path: &str, content: &str) -> Result<Value> {
    let full = resolve_within(root, path)?;
    if let Some(parent) = full.parent() {
        std::fs::create_dir_all(parent).map_err(|e: std::io::Error| io_err(&e))?;
    }
    std::fs::write(&full, content).map_err(|e: std::io::Error| io_err(&e))?;
    let size = content.encode_utf16().count();
    Ok(json!({ "ok": true, "path": path, "size": size }))
}

/// `file_create_bytes`: create a new file with bytes that need not be
/// UTF-8; `size` is the byte length. Never overwrites: an existing file or
/// link at `path` fails with `file-exists:` and is left as it was.
pub fn create_bytes(root: &str, path: &str, content: &[u8]) -> Result<Value> {
    use std::io::Write as _;
    let full = resolve_within(root, path)?;
    if let Some(parent) = full.parent() {
        std::fs::create_dir_all(parent).map_err(|e: std::io::Error| io_err(&e))?;
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&full)
        .map_err(|e: std::io::Error| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                Error::InvalidParams(format!("{FILE_EXISTS_CODE}: {path} already exists"))
            } else {
                io_err(&e)
            }
        })?;
    file.write_all(content)
        .map_err(|e: std::io::Error| io_err(&e))?;
    Ok(json!({ "ok": true, "path": path, "size": content.len() }))
}

/// The message code [`create_bytes`] gives an existing file.
pub const FILE_EXISTS_CODE: &str = "file-exists";

/// Reduce a client-supplied attachment file name to a safe basename: keep
/// only the final path component (either separator style), then drop any
/// remaining `..`/`.`/empty outcome. `None` when nothing usable is left.
pub(crate) fn sanitize_attachment_name(file_name: &str) -> Option<String> {
    let base = file_name
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or_default()
        .trim();
    if base.is_empty() || base == "." || base == ".." {
        return None;
    }
    Some(base.to_string())
}

/// Split a file name into (stem, extension-with-dot) for collision suffixing:
/// `report.tar.gz` → (`report.tar`, `.gz`), `Makefile` → (`Makefile`, ``),
/// `.env` → (`.env`, ``) — a leading dot is part of the stem, not an extension.
fn split_name(name: &str) -> (&str, &str) {
    let first = name.chars().next().map_or(0, char::len_utf8);
    match name[first..].rfind('.') {
        Some(i) => name.split_at(first + i),
        None => (name, ""),
    }
}

/// Payload source for `place_attachment`.
pub enum AttachmentSource<'a> {
    /// Decoded payload bytes (the base64 `data` arm).
    Bytes(&'a [u8]),
    /// Absolute host-local file to copy (the `sourcePath` arm) — streamed via
    /// `fs::copy`, never buffered in memory.
    CopyFrom(&'a std::path::Path),
}

/// Refuse a `sourcePath` that cannot be attached with an actionable
/// `-32602`: a directory, not a regular file, missing or unreadable
/// (intent-hq/monorepo#2144). Other stat outcomes pass; the copy reports
/// them.
pub(crate) fn check_attachment_source(src: &std::path::Path) -> Result<()> {
    let refused = |what: &str| {
        Err(Error::InvalidParams(format!(
            "sourcePath {what}: {}",
            src.display()
        )))
    };
    match std::fs::metadata(src) {
        Ok(md) if md.is_dir() => refused("is a directory — only individual files can be attached"),
        Ok(md) if !md.is_file() => refused("is not a regular file"),
        // `NotADirectory`: an intermediate path component is a file
        // (e.g. `/tmp/file/child`) — client-invalid, same as NotFound.
        Err(e)
            if e.kind() == std::io::ErrorKind::NotFound
                || e.kind() == std::io::ErrorKind::NotADirectory =>
        {
            refused("does not exist")
        }
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            refused("is not readable by the daemon (permission denied)")
        }
        // Any other stat outcome falls through to the copy, whose error
        // carries the I/O detail.
        _ => Ok(()),
    }
}

/// `file.placeAttachment` → `{ ok, path, fileName, size }` (PROTOCOL §5.9;
/// intent-hq/monorepo#1948). Places the payload into `.intent/attachments/`
/// under a collision-safe name: the sanitized basename as-is when free, else
/// `<stem>-2<ext>`, `<stem>-3<ext>`, … (bounded, then a UUID fallback). The
/// name is claimed atomically (`create_new`), so concurrent placements can
/// never pick the same one and overwrite each other. `path` in the result is
/// workspace-relative; `size` is the byte length written. The directory sits
/// under `.intent/`, whose default `.gitignore` excludes it from git tracking
/// (and therefore auto-commit and attribution).
pub(crate) fn place_attachment(
    root: &str,
    file_name: &str,
    source: &AttachmentSource<'_>,
) -> Result<Value> {
    let name = sanitize_attachment_name(file_name).ok_or_else(|| {
        Error::InvalidParams(format!("invalid attachment fileName: {file_name:?}"))
    })?;
    // Classify a doomed `sourcePath` up front (before the directory and the
    // destination name are claimed) so the caller gets an actionable -32602
    // instead of an opaque -32603 "Internal error" from the copy step: a
    // dragged FOLDER is the common real-world case, alongside a vanished or
    // unreadable file (intent-hq/monorepo#2144).
    if let AttachmentSource::CopyFrom(src) = &source {
        check_attachment_source(src)?;
    }
    let dir = resolve_within(root, ATTACHMENTS_DIR)?;
    std::fs::create_dir_all(&dir).map_err(|e: std::io::Error| io_err(&e))?;
    // Belt-and-braces exclusion: an ignore-all `.gitignore` inside the
    // attachments directory keeps placed files out of git even when the
    // repo carries a customized `.intent/.gitignore` that does not cover
    // `attachments/`.
    let marker = dir.join(".gitignore");
    if !marker.exists() {
        std::fs::write(&marker, "*\n").map_err(|e: std::io::Error| io_err(&e))?;
    }

    let staged = stage_attachment_temp(&dir, source)?;
    let (stem, ext) = split_name(&name);
    let mut chosen = name.clone();
    let mut n = 2u32;
    loop {
        let candidate = dir.join(&chosen);
        match std::fs::hard_link(staged.path(), &candidate) {
            Ok(()) => break,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                chosen = if n > 1000 {
                    format!("{stem}-{}{ext}", uuid::Uuid::new_v4().simple())
                } else {
                    format!("{stem}-{n}{ext}")
                };
                n += 1;
            }
            Err(e) if hard_link_unsupported(&e) => {
                claim_and_copy_fallback(&dir, staged.path(), stem, ext, &mut chosen, &mut n)?;
                break;
            }
            Err(e) => return Err(io_err(&e)),
        }
    }
    let size = staged.size();
    drop(staged);
    let rel = format!("{ATTACHMENTS_DIR}/{chosen}");
    Ok(json!({
        "ok": true,
        "path": rel,
        "fileName": chosen,
        "size": size,
    }))
}

struct StagedAttachmentTemp {
    path: PathBuf,
    size: u64,
}

impl StagedAttachmentTemp {
    fn path(&self) -> &Path {
        &self.path
    }

    fn size(&self) -> u64 {
        self.size
    }
}

impl Drop for StagedAttachmentTemp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Write an attachment payload to a hidden temp file in `.intent/` (outside
/// `.intent/attachments/`) so watchers of `.intent/attachments/` never observe
/// a 0-byte or partially written file before `hard_link` publishes it.
fn stage_attachment_temp(
    attachments_dir: &Path,
    source: &AttachmentSource<'_>,
) -> Result<StagedAttachmentTemp> {
    let staging_dir = attachments_dir.parent().unwrap_or(attachments_dir);
    let path = staging_dir.join(format!(".att-{}.tmp", uuid::Uuid::new_v4().simple()));
    let mut guard = StagedAttachmentTemp { path, size: 0 };
    let size = match source {
        AttachmentSource::Bytes(bytes) => {
            std::fs::write(&guard.path, bytes).map_err(|e: std::io::Error| io_err(&e))?;
            bytes.len() as u64
        }
        // The stat above classified the common cases; this residual arm
        // covers races (file replaced/removed between stat and copy) and
        // genuine I/O failures.
        AttachmentSource::CopyFrom(src) => {
            std::fs::copy(src, &guard.path).map_err(|e| match e.kind() {
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory => {
                    Error::InvalidParams(format!("sourcePath does not exist: {}", src.display()))
                }
                std::io::ErrorKind::PermissionDenied => Error::InvalidParams(format!(
                    "sourcePath is not readable by the daemon (permission denied): {}",
                    src.display()
                )),
                // `fs::copy` reports a non-regular-file source (e.g. the
                // path swapped to a directory between stat and copy) as
                // InvalidInput.
                std::io::ErrorKind::InvalidInput => Error::InvalidParams(format!(
                    "sourcePath is not a regular file: {}",
                    src.display()
                )),
                _ => Error::Internal(format!("failed to copy sourcePath {}: {e}", src.display())),
            })?
        }
    };
    guard.size = size;
    Ok(guard)
}

fn hard_link_unsupported(e: &std::io::Error) -> bool {
    if matches!(
        e.kind(),
        std::io::ErrorKind::Unsupported | std::io::ErrorKind::PermissionDenied
    ) {
        return true;
    }
    #[cfg(unix)]
    {
        // EPERM (1), EXDEV (18), EMLINK (31), ENOSYS / EOPNOTSUPP
        if matches!(
            e.raw_os_error(),
            Some(libc::EPERM | libc::EXDEV | libc::EMLINK | libc::ENOSYS | libc::EOPNOTSUPP)
        ) {
            return true;
        }
    }
    false
}

fn claim_and_copy_fallback(
    dir: &Path,
    staged: &Path,
    stem: &str,
    ext: &str,
    chosen: &mut String,
    n: &mut u32,
) -> Result<()> {
    let full = loop {
        let candidate = dir.join(&*chosen);
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(_) => break candidate,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                *chosen = if *n > 1000 {
                    format!("{stem}-{}{ext}", uuid::Uuid::new_v4().simple())
                } else {
                    format!("{stem}-{}{ext}", *n)
                };
                *n += 1;
            }
            Err(e) => return Err(io_err(&e)),
        }
    };
    std::fs::copy(staged, &full).map_err(|e| {
        let _ = std::fs::remove_file(&full);
        io_err(&e)
    })?;
    Ok(())
}

/// The largest attachment `ws.file.getAttachment` copies, for a local agent
/// and on a remote agent's machine: 200 MiB.
pub const ATTACHMENT_COPY_MAX_BYTES: u64 = 200 * 1024 * 1024;

/// Refuse a `ws.file.getAttachment` copy of a `size`-byte file over
/// [`ATTACHMENT_COPY_MAX_BYTES`] with `-32602`
/// `attachment-exceeds-cap: <size> bytes; limit <cap>`, before anything is
/// written.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn check_attachment_size(size: u64) -> Result<()> {
    if size <= ATTACHMENT_COPY_MAX_BYTES {
        return Ok(());
    }
    Err(Error::InvalidParams(format!(
        "attachment-exceeds-cap: {size} bytes; limit {ATTACHMENT_COPY_MAX_BYTES}"
    )))
}

/// MCP `ws.file.getAttachment` copy op (PROTOCOL §6.8): copy a registered
/// attachment from the CANONICAL workspace store (`canonical_root` +
/// `record.stored_path`) into the caller's working directory (`dest_root`,
/// the workspace checkout) under `dest_dir`
/// (default [`ATTACHMENTS_DIR`] — git-ignored by construction). Returns
/// `{ path, fileName, mimeType?, size, uploadedAt }` with `path` relative to
/// `dest_root`. The copy is skipped when the destination already holds an
/// identical file (same size + bytes); a partial copy is removed on failure.
///
/// The deleted-from-disk case is a DISTINCT error from an unknown id (which
/// the caller maps before reaching here): the registry row exists but the
/// stored file is gone, so the error names the original `fileName` and
/// `uploadedAt` and instructs the model to continue without the file rather
/// than retry.
pub(crate) fn get_attachment(
    canonical_root: &str,
    dest_root: &str,
    record: &intent_store::AttachmentRecord,
    dest_dir: Option<&str>,
) -> Result<Value> {
    if canonical_root.is_empty() || dest_root.is_empty() {
        return Err(Error::Internal(
            "workspace has no resolved filesystem root".to_string(),
        ));
    }
    // Source side: the stored path must stay inside the canonical store —
    // a tampered registry row must never read outside it.
    let src = resolve_attachment_source(canonical_root, &record.stored_path)?;
    let src_len = match std::fs::metadata(&src) {
        Ok(md) if md.is_file() => md.len(),
        _ => return Err(deleted_attachment(record)),
    };
    check_attachment_size(src_len)?;
    let (rel, dest) = attachment_destination(dest_root, dest_dir, &record.file_name)?;
    let identical = match (std::fs::metadata(&src), std::fs::metadata(&dest)) {
        (Ok(s), Ok(d)) if s.len() == d.len() => {
            // Same size — confirm contents before skipping the copy.
            matches!(
                (std::fs::read(&src), std::fs::read(&dest)),
                (Ok(a), Ok(b)) if a == b
            )
        }
        _ => false,
    };
    if !identical {
        std::fs::copy(&src, &dest).map_err(|e| {
            let _ = std::fs::remove_file(&dest);
            Error::Internal(format!(
                "failed to copy attachment \"{}\": {e}",
                record.file_name
            ))
        })?;
    }
    let size = std::fs::metadata(&dest)
        .map(|m| m.len())
        .unwrap_or_default();
    Ok(attachment_copy_result(
        &rel,
        &record.file_name,
        size,
        &record.uploaded_at,
        record.mime_type.as_deref(),
    ))
}

/// The error for a registry row whose stored file is gone from disk.
pub(crate) fn deleted_attachment(record: &intent_store::AttachmentRecord) -> Error {
    Error::Internal(format!(
        "attachment file was deleted from the workspace store: \"{}\" (uploaded {}) no \
         longer exists on disk. Continue without this file — do not retry the download.",
        record.file_name, record.uploaded_at
    ))
}

/// Where a copy of `file_name` goes under `dest_root`: `dest_dir` (default
/// [`ATTACHMENTS_DIR`]) is created and kept out of git tracking (same
/// ignore-all marker `place_attachment` drops), whatever directory the
/// caller picked. Returns the copy's relative and full paths.
fn attachment_destination(
    dest_root: &str,
    dest_dir: Option<&str>,
    file_name: &str,
) -> Result<(String, PathBuf)> {
    let dir = dest_dir.unwrap_or(ATTACHMENTS_DIR);
    let dest_dir_full = resolve_within(dest_root, dir)?;
    std::fs::create_dir_all(&dest_dir_full).map_err(|e: std::io::Error| io_err(&e))?;
    let marker = dest_dir_full.join(".gitignore");
    if !marker.exists() {
        std::fs::write(&marker, "*\n").map_err(|e: std::io::Error| io_err(&e))?;
    }
    // resolve_within on the joined relative path guards a crafted fileName.
    let rel = format!("{}/{}", dir.trim_end_matches('/'), file_name);
    let dest = resolve_within(dest_root, &rel)?;
    Ok((rel, dest))
}

/// Refuse a `ws.file.getAttachment` `dest_dir` outside `dest_root` before
/// anything is fetched; [`write_attachment_copy`] checks again.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn check_attachment_dest(dest_root: &str, dest_dir: Option<&str>) -> Result<()> {
    resolve_within(dest_root, dest_dir.unwrap_or(ATTACHMENTS_DIR)).map(drop)
}

/// `{ path, fileName, mimeType?, size, uploadedAt }`, the
/// `ws.file.getAttachment` result.
fn attachment_copy_result(
    rel: &str,
    file_name: &str,
    size: u64,
    uploaded_at: &str,
    mime_type: Option<&str>,
) -> Value {
    let mut result = json!({
        "path": rel,
        "fileName": file_name,
        "size": size,
        "uploadedAt": uploaded_at,
    });
    if let Some(mime) = mime_type {
        result["mimeType"] = json!(mime);
    }
    result
}

/// `ws.file.getAttachment` on a remote agent's machine: write `bytes` (the
/// attachment head sent) into the agent's checkout `dest_root`, as
/// [`get_attachment`] copies a local one: under `dest_dir` (default
/// [`ATTACHMENTS_DIR`]), git-ignored, skipped when an identical file is
/// already there, with the same result.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn write_attachment_copy(
    dest_root: &str,
    dest_dir: Option<&str>,
    file_name: &str,
    mime_type: Option<&str>,
    uploaded_at: &str,
    bytes: &[u8],
) -> Result<Value> {
    if dest_root.is_empty() {
        return Err(Error::Internal(ACCESS_DENIED.to_string()));
    }
    let (rel, dest) = attachment_destination(dest_root, dest_dir, file_name)?;
    let identical = std::fs::read(&dest).is_ok_and(|existing| existing == bytes);
    if !identical {
        std::fs::write(&dest, bytes).map_err(|e| {
            let _ = std::fs::remove_file(&dest);
            Error::Internal(format!("failed to copy attachment \"{file_name}\": {e}"))
        })?;
    }
    Ok(attachment_copy_result(
        &rel,
        file_name,
        bytes.len() as u64,
        uploaded_at,
        mime_type,
    ))
}

/// A `ws.file.getAttachment` copy on a remote agent's machine that head
/// sends in pieces: written to a hidden part file beside its destination
/// and kept, by [`Self::finish`], only when its size and sha256 match
/// head's. A copy that is dropped unfinished leaves nothing behind.
pub struct AttachmentPieces {
    rel: String,
    dest: PathBuf,
    part: PathBuf,
    file: Option<std::fs::File>,
    hasher: sha2::Sha256,
    written: u64,
}

impl AttachmentPieces {
    /// Start the copy of `file_name` under `dest_dir` (default
    /// [`ATTACHMENTS_DIR`]) in `dest_root`, as [`write_attachment_copy`]
    /// places it.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn begin(dest_root: &str, dest_dir: Option<&str>, file_name: &str) -> Result<Self> {
        use sha2::Digest as _;
        if dest_root.is_empty() {
            return Err(Error::Internal(ACCESS_DENIED.to_string()));
        }
        let (rel, dest) = attachment_destination(dest_root, dest_dir, file_name)?;
        // Not derived from the name, so a name near the file system's limit
        // still fits.
        let part = dest.with_file_name(format!(".{}.part", uuid::Uuid::new_v4().simple()));
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&part)
            .map_err(|e| {
                Error::Internal(format!("failed to copy attachment \"{file_name}\": {e}"))
            })?;
        Ok(Self {
            rel,
            dest,
            part,
            file: Some(file),
            hasher: sha2::Sha256::new(),
            written: 0,
        })
    }

    /// The bytes written so far: the offset of the next piece.
    #[must_use]
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Write the next piece.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn append(&mut self, bytes: &[u8]) -> Result<()> {
        use sha2::Digest as _;
        use std::io::Write as _;
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| Error::Internal("attachment copy already finished".into()))?;
        file.write_all(bytes)
            .map_err(|e| Error::Internal(format!("failed to copy attachment: {e}")))?;
        self.hasher.update(bytes);
        self.written += bytes.len() as u64;
        Ok(())
    }

    /// Keep the copy when it is `size` bytes with `sha256` (lowercase hex);
    /// otherwise remove it and fail with `-32602` `attachment-copy-mismatch`.
    /// An identical file already at the destination is left as it is. The
    /// result is [`write_attachment_copy`]'s.
    #[expect(
        clippy::missing_errors_doc,
        reason = "internal doc-hidden feature API, not a public library API"
    )]
    pub fn finish(
        mut self,
        size: u64,
        sha256: &str,
        file_name: &str,
        mime_type: Option<&str>,
        uploaded_at: &str,
    ) -> Result<Value> {
        use sha2::Digest as _;
        let file = self.file.take();
        if let Some(file) = file {
            file.sync_all().map_err(|e| {
                Error::Internal(format!("failed to copy attachment \"{file_name}\": {e}"))
            })?;
        }
        let digest = lower_hex(&self.hasher.clone().finalize());
        if self.written != size || !digest.eq_ignore_ascii_case(sha256) {
            return Err(Error::InvalidParams(format!(
                "attachment-copy-mismatch: \"{file_name}\" arrived as {} bytes with sha256 {digest}, but the backend has {size} bytes with sha256 {sha256}. Try again, or continue without this file.",
                self.written
            )));
        }
        let identical = std::fs::metadata(&self.dest)
            .is_ok_and(|md| md.is_file() && md.len() == size)
            && std::fs::File::open(&self.dest)
                .and_then(|mut existing| sha256_hex(&mut existing))
                .is_ok_and(|existing| existing == digest);
        if !identical {
            std::fs::rename(&self.part, &self.dest).map_err(|e| {
                Error::Internal(format!("failed to copy attachment \"{file_name}\": {e}"))
            })?;
        }
        Ok(attachment_copy_result(
            &self.rel,
            file_name,
            size,
            uploaded_at,
            mime_type,
        ))
    }
}

impl Drop for AttachmentPieces {
    fn drop(&mut self) {
        self.file.take();
        let _ = std::fs::remove_file(&self.part);
    }
}

/// The bytes of a registered attachment for a remote agent's machine:
/// `{ fileName, mimeType?, size, uploadedAt, data }` with `data` base64,
/// read from the canonical store like [`get_attachment`]'s source. A file
/// over [`ATTACHMENT_COPY_MAX_BYTES`] is `-32602` `attachment-exceeds-cap`,
/// with or without `range`. Without
/// `range` a file larger than `max_bytes` is `-32602`
/// `attachment-too-large-for-link`. With `range` (`offset`, `length`) the
/// answer is one piece of a file of any size: at most `length` bytes from
/// `offset`, with `offset` and, at offset 0, the whole file's `sha256`; an
/// offset past the end is `-32602`.
pub(crate) fn attachment_data(
    canonical_root: &str,
    record: &intent_store::AttachmentRecord,
    max_bytes: u64,
    range: Option<(u64, u64)>,
) -> Result<Value> {
    use base64::Engine as _;
    use std::io::{Read as _, Seek as _};
    if canonical_root.is_empty() {
        return Err(Error::Internal(
            "workspace has no resolved filesystem root".to_string(),
        ));
    }
    let src = resolve_attachment_source(canonical_root, &record.stored_path)?;
    let size = match std::fs::metadata(&src) {
        Ok(md) if md.is_file() => md.len(),
        _ => return Err(deleted_attachment(record)),
    };
    check_attachment_size(size)?;
    let (bytes, piece) = if let Some((offset, length)) = range {
        if offset > size {
            return Err(Error::InvalidParams(format!(
                "attachment-range-invalid: offset {offset} is past the end of \"{}\" ({size} bytes)",
                record.file_name
            )));
        }
        let mut file = std::fs::File::open(&src).map_err(|_| deleted_attachment(record))?;
        let sha256 = if offset == 0 {
            Some(sha256_hex(&mut file).map_err(|_| deleted_attachment(record))?)
        } else {
            None
        };
        file.seek(std::io::SeekFrom::Start(offset))
            .map_err(|_| deleted_attachment(record))?;
        let mut bytes = Vec::new();
        file.take(length.min(max_bytes))
            .read_to_end(&mut bytes)
            .map_err(|_| deleted_attachment(record))?;
        (bytes, Some((offset, size, sha256)))
    } else {
        if size > max_bytes {
            return Err(Error::InvalidParams(format!(
                "attachment-too-large-for-link: \"{}\" is {size} bytes; a remote agent can copy attachments of at most {max_bytes} bytes. Continue without this file, or ask the user to share it another way.",
                record.file_name
            )));
        }
        (
            std::fs::read(&src).map_err(|_| deleted_attachment(record))?,
            None,
        )
    };
    let mut result = json!({
        "fileName": record.file_name,
        "size": bytes.len(),
        "uploadedAt": record.uploaded_at,
        "data": base64::engine::general_purpose::STANDARD.encode(&bytes),
    });
    if let Some((offset, size, sha256)) = piece {
        result["size"] = json!(size);
        result["offset"] = json!(offset);
        if let Some(sha256) = sha256 {
            result["sha256"] = json!(sha256);
        }
    }
    if let Some(mime) = &record.mime_type {
        result["mimeType"] = json!(mime);
    }
    Ok(result)
}

/// `bytes` as lowercase hex.
fn lower_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

/// Lowercase hex SHA-256 of everything `reader` yields.
fn sha256_hex(reader: &mut impl std::io::Read) -> std::io::Result<String> {
    use sha2::Digest as _;
    let mut hasher = sha2::Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let read = reader.read(&mut buf)?;
        if read == 0 {
            break;
        }
        hasher.update(&buf[..read]);
    }
    Ok(lower_hex(&hasher.finalize()))
}

/// `file.list` → bare array of `{ name, type }`.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn list(root: &str, path: &str) -> Result<Value> {
    let full = resolve_within(root, path)?;
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(&full).map_err(folder_err(path))? {
        let entry = entry.map_err(|e: std::io::Error| io_err(&e))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let kind = if entry
            .file_type()
            .map_err(|e: std::io::Error| io_err(&e))?
            .is_dir()
        {
            "directory"
        } else {
            "file"
        };
        entries.push(json!({ "name": name, "type": kind }));
    }
    Ok(Value::Array(entries))
}

/// Build the relative path of a child entry under the requested directory,
/// dropping a leading `.`/`./`/empty base so root entries are bare names.
fn join_rel(base: &str, name: &str) -> String {
    let b = base.trim();
    let b = b.strip_prefix("./").unwrap_or(b);
    let b = b.trim_matches('/');
    if b.is_empty() || b == "." {
        name.to_string()
    } else {
        format!("{b}/{name}")
    }
}

/// `file.tree` → bare array of `{ path, name, isDirectory }` for the entries
/// directly under `path` (defaulting to the workspace root). The FE anchors the
/// explorer here and lazy-lists children via `file.list`, so a shallow listing
/// is sufficient. Shares the same within-workspace guard as the other file ops.
pub(crate) fn tree(root: &str, path: &str) -> Result<Value> {
    let full = resolve_within(root, path)?;
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(&full).map_err(folder_err(path))? {
        let entry = entry.map_err(|e: std::io::Error| io_err(&e))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_directory = entry
            .file_type()
            .map_err(|e: std::io::Error| io_err(&e))?
            .is_dir();
        let rel = join_rel(path, &name);
        entries.push(json!({ "path": rel, "name": name, "isDirectory": is_directory }));
    }
    Ok(Value::Array(entries))
}

/// `file.delete` → `{ ok, path, deleted: true }` (rejects directories).
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn delete(root: &str, path: &str) -> Result<Value> {
    let full = resolve_within(root, path)?;
    if !full.exists() {
        return Err(Error::PathNotFound {
            path: path.to_owned(),
            folder: false,
            os_error: ENOENT,
        });
    }
    if full.is_dir() {
        return Err(Error::Internal(format!(
            "Cannot delete directory with this method: {path}"
        )));
    }
    std::fs::remove_file(&full).map_err(path_err(path))?;
    Ok(json!({ "ok": true, "path": path, "deleted": true }))
}

/// `file.mkdir` → `{ ok, path, created: true }` or `{ ok, path, existed: true }`.
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn mkdir(root: &str, path: &str) -> Result<Value> {
    let full = resolve_within(root, path)?;
    if full.exists() {
        if full.is_dir() {
            return Ok(json!({ "ok": true, "path": path, "existed": true }));
        }
        return Err(Error::Internal(format!(
            "Path exists but is not a directory: {path}"
        )));
    }
    std::fs::create_dir_all(&full).map_err(|e: std::io::Error| io_err(&e))?;
    Ok(json!({ "ok": true, "path": path, "created": true }))
}

/// `file.exists` → `{ exists, isFile, isDirectory }`, mirroring the legacy
/// `intent-server.cjs` `fileExists` shape so retirement-wave consumers
/// (`RemoteExecutor`, `RemoteMetadataFS`, `RemoteFileSystemService`,
/// `MetadataSyncService`) swap over 1:1. Any lookup error yields the same
/// all-false shape as the legacy handler, rather than surfacing as `-32603`.
pub(crate) fn exists(root: &str, path: &str) -> Result<Value> {
    let full = resolve_within(root, path)?;
    match std::fs::metadata(&full) {
        Ok(md) => Ok(json!({
            "exists": true,
            "isFile": md.is_file(),
            "isDirectory": md.is_dir(),
        })),
        Err(_) => Ok(json!({
            "exists": false,
            "isFile": false,
            "isDirectory": false,
        })),
    }
}

/// `file.stat` → `{ size, mtime, isFile, isDirectory, isSymlink, permissions }`,
/// mirroring the legacy `intent-server.cjs` `stat` shape. Symlinks are followed
/// for size/type reporting (matching `fs.lstatSync` + `fs.statSync` when the
/// entry is a symlink), and `permissions` is the octal mode string ("0644").
pub(crate) fn stat(root: &str, path: &str) -> Result<Value> {
    let full = resolve_within(root, path)?;
    let lmd = std::fs::symlink_metadata(&full).map_err(|e: std::io::Error| io_err(&e))?;
    let is_symlink = lmd.file_type().is_symlink();
    let md = if is_symlink {
        std::fs::metadata(&full).map_err(|e: std::io::Error| io_err(&e))?
    } else {
        lmd
    };
    let mtime = md
        .modified()
        .ok()
        .map_or_else(|| "1970-01-01T00:00:00.000Z".to_string(), mtime_iso);
    let permissions = permissions_octal(&md);
    Ok(json!({
        "size": md.len(),
        "mtime": mtime,
        "isFile": md.is_file(),
        "isDirectory": md.is_dir(),
        "isSymlink": is_symlink,
        "permissions": permissions,
    }))
}

/// Format a `SystemTime` as the ISO-8601 string legacy `stat` produced via
/// `Date.prototype.toISOString` (millisecond precision, always `Z`). Falls back
/// to the epoch when the timestamp is outside the representable range.
fn mtime_iso(t: std::time::SystemTime) -> String {
    let dur = t.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    let secs = dur.as_secs().cast_signed();
    let ms = dur.subsec_millis();
    match time::OffsetDateTime::from_unix_timestamp(secs) {
        Ok(dt) => format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
            dt.year(),
            u8::from(dt.month()),
            dt.day(),
            dt.hour(),
            dt.minute(),
            dt.second(),
            ms,
        ),
        Err(_) => "1970-01-01T00:00:00.000Z".to_string(),
    }
}

/// Render POSIX permission bits as the legacy octal string ("0" + mode & 0o777).
/// On non-Unix targets we fall back to "0000" — the FE only inspects this
/// string on POSIX hosts, mirroring the legacy behaviour.
#[cfg(unix)]
fn permissions_octal(md: &std::fs::Metadata) -> String {
    use std::os::unix::fs::PermissionsExt;
    let mode = md.permissions().mode() & 0o777;
    format!("0{mode:o}")
}

#[cfg(not(unix))]
fn permissions_octal(_md: &std::fs::Metadata) -> String {
    "0000".to_string()
}

/// `file.rename` → `{ ok, oldPath, newPath, renamed: true, isDirectory }`.
/// Both endpoints go through [`resolve_within`], so the symlink-aware gate
/// covers the source and the destination (a rename through an out-of-root
/// symlinked directory is denied on either side).
#[expect(
    clippy::missing_errors_doc,
    reason = "internal doc-hidden feature API, not a public library API"
)]
pub fn rename(root: &str, old_path: &str, new_path: &str) -> Result<Value> {
    let old_full = resolve_within(root, old_path)?;
    let new_full = resolve_within(root, new_path)?;
    if !old_full.exists() {
        return Err(Error::Internal(format!(
            "Source file not found: {old_path}"
        )));
    }
    if new_full.exists() {
        return Err(Error::Internal(format!(
            "Destination already exists: {new_path}"
        )));
    }
    // `symlink_metadata` (no follow): a symlink-to-directory is renamed and
    // attributed as the single symlink entry git actually tracks — walking the
    // link target would record rows for paths git never reports.
    let is_directory = std::fs::symlink_metadata(&old_full).is_ok_and(|m| m.is_dir());
    if let Some(parent) = new_full.parent() {
        std::fs::create_dir_all(parent).map_err(|e: std::io::Error| io_err(&e))?;
    }
    std::fs::rename(&old_full, &new_full).map_err(|e: std::io::Error| io_err(&e))?;
    Ok(json!({
        "ok": true,
        "oldPath": old_path,
        "newPath": new_path,
        "renamed": true,
        "isDirectory": is_directory,
    }))
}

/// Recursively list the regular files under `dir` (workspace-relative),
/// returned as paths relative to `dir` itself, sorted. Used by the
/// directory-rename attribution path (monorepo#957) to enumerate the moved
/// tree. Enforces the same within-workspace guard as the other file ops —
/// including the symlink-aware gate via [`resolve_within`] — with
/// out-of-root dirs yielding an empty list. Best-effort: unreadable entries
/// and symlinks (neither dir nor regular file without following) are skipped.
pub(crate) fn walk_files(root: &str, dir: &str) -> Vec<String> {
    let Ok(base) = resolve_within(root, dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut stack = vec![base.clone()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            match entry.file_type() {
                Ok(t) if t.is_dir() => stack.push(path),
                Ok(t) if t.is_file() => {
                    if let Ok(rel) = path.strip_prefix(&base) {
                        out.push(rel.to_string_lossy().into_owned());
                    }
                }
                _ => {}
            }
        }
    }
    out.sort();
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct TempRoot {
        path: PathBuf,
    }

    impl TempRoot {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("intentd-fileops-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&path).unwrap();
            // Canonicalize so the root matches the resolved paths' prefix (the
            // OS temp dir may be a symlink, e.g. macOS `/var` → `/private/var`).
            let path = intent_core::canonicalize(&path).unwrap();
            Self { path }
        }
        fn root(&self) -> String {
            self.path.to_string_lossy().into_owned()
        }
    }

    impl Drop for TempRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    /// A missing file names its path and reads as "file not found", not as
    /// an internal error with the OS text (the intent1 re-test read
    /// "internal error: No such file or directory (os error 2)"). Its code
    /// stays -32603, the file-op convention.
    #[test]
    fn a_missing_file_is_reported_as_not_found() {
        let t = TempRoot::new();
        for error in [
            read(&t.root(), "missing.txt").unwrap_err(),
            read_chunk(&t.root(), "missing.txt", 0, 10).unwrap_err(),
            delete(&t.root(), "missing.txt").unwrap_err(),
        ] {
            assert_eq!(
                error.to_string(),
                "file not found: missing.txt (os error 2)"
            );
            assert_eq!(error.code(), -32603);
        }
        for error in [
            list(&t.root(), "missing-dir").unwrap_err(),
            tree(&t.root(), "missing-dir").unwrap_err(),
        ] {
            assert_eq!(
                error.to_string(),
                "folder not found: missing-dir (os error 2)"
            );
            assert_eq!(error.code(), -32603);
        }
    }

    #[test]
    fn chief_root_creates_configured_dir_owner_only() {
        let t = TempRoot::new();
        let dir = intent_core::chief_cwd_root(&t.path);
        assert_eq!(chief_root(Some(&dir)), dir.to_string_lossy());
        assert!(dir.is_dir());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700);
        }
        // Idempotent on an existing dir.
        assert_eq!(chief_root(Some(&dir)), dir.to_string_lossy());
    }

    #[test]
    fn chief_root_fails_closed_when_unconfigured_or_uncreatable() {
        assert_eq!(chief_root(None), "");
        let t = TempRoot::new();
        let file = t.path.join("not-a-dir");
        std::fs::write(&file, "x").unwrap();
        // A path under a regular file cannot be created.
        assert_eq!(chief_root(Some(&file.join("chief-cwd"))), "");
        // An empty root is denied, never resolved against the process CWD.
        assert!(read("", "notes.md").is_err());
    }

    #[test]
    fn write_then_read_round_trips_bare_string() {
        let t = TempRoot::new();
        let root = t.root();
        let w = write(&root, "sub/hello.txt", "héllo").unwrap();
        assert_eq!(w, json!({ "ok": true, "path": "sub/hello.txt", "size": 5 }));
        let r = read(&root, "sub/hello.txt").unwrap();
        assert_eq!(r, Value::String("héllo".to_string()));
    }

    #[test]
    fn list_returns_bare_array_with_types() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "a.txt", "x").unwrap();
        mkdir(&root, "d").unwrap();
        let mut items = list(&root, ".").unwrap().as_array().unwrap().clone();
        items.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        assert_eq!(
            items,
            vec![
                json!({ "name": "a.txt", "type": "file" }),
                json!({ "name": "d", "type": "directory" }),
            ]
        );
    }

    #[test]
    fn list_defaults_to_dot() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "only.txt", "x").unwrap();
        let items = list(&root, ".").unwrap();
        assert_eq!(items.as_array().unwrap().len(), 1);
    }

    #[test]
    fn tree_returns_root_entries_with_three_fields() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "a.txt", "x").unwrap();
        mkdir(&root, "d").unwrap();
        let mut items = tree(&root, ".").unwrap().as_array().unwrap().clone();
        items.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        assert_eq!(
            items,
            vec![
                json!({ "path": "a.txt", "name": "a.txt", "isDirectory": false }),
                json!({ "path": "d", "name": "d", "isDirectory": true }),
            ]
        );
    }

    #[test]
    fn tree_prefixes_subpath_in_path_field() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "sub/inner.txt", "x").unwrap();
        let items = tree(&root, "sub").unwrap();
        let items = items.as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(
            items[0],
            json!({ "path": "sub/inner.txt", "name": "inner.txt", "isDirectory": false })
        );
    }

    #[test]
    fn tree_rejects_path_traversal() {
        let t = TempRoot::new();
        let root = t.root();
        match tree(&root, "..") {
            Err(Error::Internal(m)) => assert_eq!(m, ACCESS_DENIED),
            other => panic!("expected access denied, got {other:?}"),
        }
    }

    #[test]
    fn delete_removes_file_and_rejects_dirs() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "gone.txt", "x").unwrap();
        let d = delete(&root, "gone.txt").unwrap();
        assert_eq!(
            d,
            json!({ "ok": true, "path": "gone.txt", "deleted": true })
        );
        mkdir(&root, "dir").unwrap();
        assert!(matches!(delete(&root, "dir"), Err(Error::Internal(_))));
        assert!(matches!(
            delete(&root, "missing"),
            Err(Error::PathNotFound { folder: false, .. })
        ));
    }

    #[test]
    fn mkdir_created_then_existed() {
        let t = TempRoot::new();
        let root = t.root();
        assert_eq!(
            mkdir(&root, "x/y").unwrap(),
            json!({ "ok": true, "path": "x/y", "created": true })
        );
        assert_eq!(
            mkdir(&root, "x/y").unwrap(),
            json!({ "ok": true, "path": "x/y", "existed": true })
        );
    }

    #[test]
    fn rename_reports_directory_flag() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "a.txt", "x").unwrap();
        let r = rename(&root, "a.txt", "b.txt").unwrap();
        assert_eq!(
            r,
            json!({
                "ok": true, "oldPath": "a.txt", "newPath": "b.txt",
                "renamed": true, "isDirectory": false
            })
        );
        mkdir(&root, "d1").unwrap();
        let rd = rename(&root, "d1", "d2").unwrap();
        assert_eq!(rd["isDirectory"], json!(true));
        // Destination exists / source missing both error.
        write(&root, "c.txt", "x").unwrap();
        assert!(matches!(
            rename(&root, "c.txt", "b.txt"),
            Err(Error::Internal(_))
        ));
        assert!(matches!(
            rename(&root, "nope", "z.txt"),
            Err(Error::Internal(_))
        ));
    }

    #[test]
    fn path_traversal_is_rejected() {
        let t = TempRoot::new();
        let root = t.root();
        for res in [
            read(&root, "../escape.txt"),
            write(&root, "../escape.txt", "x"),
            list(&root, ".."),
            delete(&root, "../escape.txt"),
            mkdir(&root, "../escape"),
            rename(&root, "../a", "b"),
            rename(&root, "a", "../b"),
            exists(&root, "../escape.txt"),
            stat(&root, "../escape.txt"),
        ] {
            match res {
                Err(Error::Internal(m)) => assert_eq!(m, ACCESS_DENIED),
                other => panic!("expected access denied, got {other:?}"),
            }
        }
    }

    #[test]
    fn empty_root_rejects_absolute_paths() {
        // An unknown/pathless workspace collapses the containment root to "".
        // Every string `file.*` op must fail such a request closed rather than
        // fall back to CWD/absolute resolution — otherwise a bogus workspaceId
        // plus an absolute path is an arbitrary read/write primitive
        // (intent-hq/intent#3839). `exists` folds a genuine lookup error to a
        // present:false shape, but the containment guard fires ahead of the
        // lookup, so it too surfaces ACCESS_DENIED here.
        //
        // Escape targets live in a unique per-run temp dir (never pre-created)
        // so a leftover from another run/process can't flip the assertions.
        let escape_dir =
            std::env::temp_dir().join(format!("intentd-empty-root-{}", uuid::Uuid::new_v4()));
        let escape_file = escape_dir.join("escape");
        let escape_file_s = escape_file.to_string_lossy().into_owned();
        let escape_dir_s = escape_dir.to_string_lossy().into_owned();
        for res in [
            read("", "/etc/passwd"),
            write("", &escape_file_s, "x"),
            list("", "/etc"),
            delete("", "/etc/passwd"),
            mkdir("", &escape_dir_s),
            rename("", "/etc/passwd", &escape_file_s),
            rename("", &escape_file_s, "/etc/passwd"),
            stat("", "/etc/passwd"),
            exists("", "/etc/passwd"),
            read_chunk("", "/etc/passwd", 0, 16),
        ] {
            match res {
                Err(Error::Internal(m)) => assert_eq!(m, ACCESS_DENIED),
                other => panic!("expected access denied for empty root, got {other:?}"),
            }
        }
        // The bogus write/mkdir targets must not have been created.
        assert!(!escape_file.exists());
        assert!(!escape_dir.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_mixed_separator_root_contains_its_files() {
        let root = r"C:\Users\me\Developer/anticheat";
        assert!(is_within(root, &node_resolve(root, "README.md")));
        assert!(is_within(root, &node_resolve(root, "src/main.rs")));
        assert!(is_within(
            root,
            Path::new(r"c:\users\me\developer\anticheat")
        ));
        assert!(!is_within(root, &node_resolve(root, "../other/x")));
        assert!(!is_within(
            root,
            Path::new(r"C:\Users\me\Developer\anticheat-escape\x")
        ));
    }

    #[cfg(unix)]
    #[test]
    fn filesystem_root_workspace_is_not_rejected() {
        // A workspace legitimately rooted at `/` must not be confused with
        // the empty (unknown-workspace) root: trimming the sole separator
        // yields "" too, but the fail-closed branch applies only to a root
        // that was empty before trimming.
        assert!(is_within("/", Path::new("/etc/passwd")));
        assert!(is_within("/", Path::new("/")));
        assert!(!is_within("/", Path::new("relative/path")));
        // Empty root stays rejected even for the same paths.
        assert!(!is_within("", Path::new("/etc/passwd")));
        let r = read("/", "etc/hostname");
        assert!(
            !matches!(&r, Err(Error::Internal(m)) if m == ACCESS_DENIED),
            "read with / root must pass containment, got {r:?}"
        );
    }

    #[test]
    fn exists_reports_present_absent_and_type() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "a.txt", "x").unwrap();
        mkdir(&root, "d").unwrap();
        assert_eq!(
            exists(&root, "a.txt").unwrap(),
            json!({ "exists": true, "isFile": true, "isDirectory": false })
        );
        assert_eq!(
            exists(&root, "d").unwrap(),
            json!({ "exists": true, "isFile": false, "isDirectory": true })
        );
        // A missing path is not an error — legacy handler returned the same shape.
        assert_eq!(
            exists(&root, "missing.txt").unwrap(),
            json!({ "exists": false, "isFile": false, "isDirectory": false })
        );
    }

    #[test]
    fn stat_returns_full_legacy_shape() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "a.txt", "hello").unwrap();
        let s = stat(&root, "a.txt").unwrap();
        assert_eq!(s["size"], json!(5u64));
        assert_eq!(s["isFile"], json!(true));
        assert_eq!(s["isDirectory"], json!(false));
        assert_eq!(s["isSymlink"], json!(false));
        let mtime = s["mtime"].as_str().expect("mtime is string");
        assert!(mtime.ends_with('Z'), "mtime {mtime} not Z-terminated");
        assert!(mtime.contains('T'), "mtime {mtime} missing T separator");
        let perms = s["permissions"].as_str().expect("perms is string");
        assert!(
            perms.starts_with('0') && perms.len() >= 4,
            "unexpected permissions: {perms}"
        );

        mkdir(&root, "sub").unwrap();
        let ds = stat(&root, "sub").unwrap();
        assert_eq!(ds["isFile"], json!(false));
        assert_eq!(ds["isDirectory"], json!(true));

        assert!(matches!(stat(&root, "nope"), Err(Error::Internal(_))));
    }

    fn decode_chunk(v: &Value) -> Vec<u8> {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD
            .decode(v["content"].as_str().expect("content is base64 string"))
            .expect("valid base64")
    }

    #[test]
    fn read_chunk_serves_offset_windows_and_eof_short_read() {
        let t = TempRoot::new();
        let root = t.root();
        // Binary bytes (invalid UTF-8) — exactly what `file.read` rejects.
        let bytes: Vec<u8> = (0..=255u8).collect();
        std::fs::write(std::path::Path::new(&root).join("blob.bin"), &bytes).unwrap();

        // Full read in one window.
        let full = read_chunk(&root, "blob.bin", 0, 1024).unwrap();
        assert_eq!(full["size"], json!(256u64));
        assert_eq!(full["bytesRead"], json!(256));
        assert_eq!(decode_chunk(&full), bytes);

        // Interior window.
        let mid = read_chunk(&root, "blob.bin", 100, 50).unwrap();
        assert_eq!(mid["bytesRead"], json!(50));
        assert_eq!(decode_chunk(&mid), &bytes[100..150]);

        // Short read at EOF: window extends past the end → remaining bytes.
        let tail = read_chunk(&root, "blob.bin", 250, 50).unwrap();
        assert_eq!(tail["bytesRead"], json!(6));
        assert_eq!(tail["size"], json!(256u64));
        assert_eq!(decode_chunk(&tail), &bytes[250..]);

        // Offset at/past EOF: empty chunk, not an error.
        let past = read_chunk(&root, "blob.bin", 256, 16).unwrap();
        assert_eq!(past["bytesRead"], json!(0));
        assert_eq!(decode_chunk(&past), Vec::<u8>::new());
        let far = read_chunk(&root, "blob.bin", 10_000, 16).unwrap();
        assert_eq!(far["bytesRead"], json!(0));
    }

    #[test]
    fn read_chunk_rejects_containment_directory_cap_and_zero_length() {
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "a.txt", "x").unwrap();
        mkdir(&root, "dir").unwrap();

        // Containment: same ACCESS_DENIED as the other file ops.
        match read_chunk(&root, "../escape.bin", 0, 16) {
            Err(Error::Internal(m)) => assert_eq!(m, ACCESS_DENIED),
            other => panic!("expected access denied, got {other:?}"),
        }
        // Directory → -32602 naming the cause.
        match read_chunk(&root, "dir", 0, 16) {
            Err(Error::InvalidParams(m)) => {
                assert!(m.contains("directory"), "unexpected message: {m}");
            }
            other => panic!("expected InvalidParams, got {other:?}"),
        }
        // Over-cap length → -32602 naming the cap.
        match read_chunk(&root, "a.txt", 0, READ_CHUNK_MAX_BYTES as u64 + 1) {
            Err(Error::InvalidParams(m)) => {
                assert!(
                    m.contains(&READ_CHUNK_MAX_BYTES.to_string()),
                    "unexpected message: {m}"
                );
            }
            other => panic!("expected InvalidParams, got {other:?}"),
        }
        // Zero length → -32602.
        assert!(matches!(
            read_chunk(&root, "a.txt", 0, 0),
            Err(Error::InvalidParams(_))
        ));
        // Missing file → -32603 per the existing file-op convention.
        assert!(matches!(
            read_chunk(&root, "missing.bin", 0, 16),
            Err(Error::PathNotFound { folder: false, .. })
        ));
        // Empty root (unknown/pathless workspace) → ACCESS_DENIED, never the
        // CWD fallback: the empty-root guard fails closed, so this endpoint
        // cannot become an unrestricted raw-byte reader for absolute paths.
        match read_chunk("", "/etc/hostname", 0, 16) {
            Err(Error::Internal(m)) => assert_eq!(m, ACCESS_DENIED),
            other => panic!("expected access denied for empty root, got {other:?}"),
        }
    }

    fn place_bytes(root: &str, file_name: &str, bytes: &[u8]) -> Result<Value> {
        place_attachment(root, file_name, &AttachmentSource::Bytes(bytes))
    }

    #[test]
    fn place_attachment_writes_into_attachments_dir() {
        let t = TempRoot::new();
        let root = t.root();
        let r = place_bytes(&root, "report.har", b"payload").unwrap();
        assert_eq!(
            r,
            json!({
                "ok": true,
                "path": ".intent/attachments/report.har",
                "fileName": "report.har",
                "size": 7
            })
        );
        let on_disk =
            std::fs::read(std::path::Path::new(&root).join(".intent/attachments/report.har"))
                .unwrap();
        assert_eq!(on_disk, b"payload");
        // The belt-and-braces ignore-all marker inside attachments/ exists.
        let marker = std::fs::read_to_string(
            std::path::Path::new(&root).join(".intent/attachments/.gitignore"),
        )
        .unwrap();
        assert_eq!(marker, "*\n");
        // Staging temp files in .intent/ must be cleaned up after atomic link.
        let leftover: Vec<_> = std::fs::read_dir(std::path::Path::new(&root).join(".intent"))
            .unwrap()
            .filter_map(std::result::Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with(".att-"))
            .collect();
        assert!(leftover.is_empty(), "leftover temp files: {leftover:?}");
    }

    #[test]
    fn place_attachment_collision_safe_naming() {
        let t = TempRoot::new();
        let root = t.root();
        let a = place_bytes(&root, "dump.tar.gz", b"one").unwrap();
        let b = place_bytes(&root, "dump.tar.gz", b"two").unwrap();
        let c = place_bytes(&root, "dump.tar.gz", b"three").unwrap();
        assert_eq!(a["fileName"], json!("dump.tar.gz"));
        assert_eq!(b["fileName"], json!("dump.tar-2.gz"));
        assert_eq!(c["fileName"], json!("dump.tar-3.gz"));
        // Extension-less and dotfile names suffix at the end.
        place_bytes(&root, "Makefile", b"x").unwrap();
        let m2 = place_bytes(&root, "Makefile", b"y").unwrap();
        assert_eq!(m2["fileName"], json!("Makefile-2"));
        place_bytes(&root, ".env", b"x").unwrap();
        let e2 = place_bytes(&root, ".env", b"y").unwrap();
        assert_eq!(e2["fileName"], json!(".env-2"));
        // Collisions never clobber: the originals still hold their bytes.
        let dir = std::path::Path::new(&root).join(".intent/attachments");
        assert_eq!(std::fs::read(dir.join("dump.tar.gz")).unwrap(), b"one");
        assert_eq!(std::fs::read(dir.join("dump.tar-2.gz")).unwrap(), b"two");
    }

    /// Regression (intentd#1090 review): names whose first character is
    /// multi-byte UTF-8 must not panic in `split_name` — placement and
    /// collision suffixing both work.
    #[test]
    #[expect(clippy::many_single_char_names)] // sequential placement results a..e
    fn place_attachment_multibyte_leading_names() {
        let t = TempRoot::new();
        let root = t.root();
        let a = place_bytes(&root, "截图.png", b"one").unwrap();
        assert_eq!(a["fileName"], json!("截图.png"));
        let b = place_bytes(&root, "截图.png", b"two").unwrap();
        assert_eq!(b["fileName"], json!("截图-2.png"));
        let c = place_bytes(&root, "é.txt", b"x").unwrap();
        assert_eq!(c["fileName"], json!("é.txt"));
        let d = place_bytes(&root, "é", b"x").unwrap();
        assert_eq!(d["fileName"], json!("é"));
        let e = place_bytes(&root, "é", b"y").unwrap();
        assert_eq!(e["fileName"], json!("é-2"));
    }

    #[test]
    fn place_attachment_sanitizes_names_and_rejects_unusable() {
        let t = TempRoot::new();
        let root = t.root();
        // Path components are stripped down to the basename — no escape.
        let r = place_bytes(&root, "../../etc/passwd", b"x").unwrap();
        assert_eq!(r["fileName"], json!("passwd"));
        let w = place_bytes(&root, "C:\\Users\\me\\file.txt", b"x").unwrap();
        assert_eq!(w["fileName"], json!("file.txt"));
        for bad in ["", "   ", ".", "..", "dir/"] {
            assert!(
                matches!(place_bytes(&root, bad, b"x"), Err(Error::InvalidParams(_))),
                "expected InvalidParams for {bad:?}"
            );
        }
    }

    #[test]
    fn place_attachment_copy_from_source_path() {
        let t = TempRoot::new();
        let root = t.root();
        let src = std::path::Path::new(&root).join("src.bin");
        std::fs::write(&src, b"copied bytes").unwrap();
        let r = place_attachment(&root, "src.bin", &AttachmentSource::CopyFrom(&src)).unwrap();
        assert_eq!(r["fileName"], json!("src.bin"));
        assert_eq!(r["size"], json!(12));
        assert_eq!(
            std::fs::read(std::path::Path::new(&root).join(".intent/attachments/src.bin")).unwrap(),
            b"copied bytes"
        );
        // A missing source fails as classified InvalidParams (monorepo#2144)
        // without leaving the claimed placeholder behind.
        let missing = std::path::Path::new(&root).join("nope.bin");
        let err = place_attachment(&root, "gone.bin", &AttachmentSource::CopyFrom(&missing));
        match err {
            Err(Error::InvalidParams(msg)) => {
                assert!(msg.contains("does not exist"), "unexpected message: {msg}");
            }
            other => panic!("expected InvalidParams, got {other:?}"),
        }
        assert!(!std::path::Path::new(&root)
            .join(".intent/attachments/gone.bin")
            .exists());
    }

    /// Regression (monorepo#2144): a dragged FOLDER used to fail the copy step
    /// with an opaque -32603 "Internal error"; it must be rejected up front as
    /// `InvalidParams` naming the cause, with no placeholder left behind.
    #[test]
    fn place_attachment_copy_from_directory_is_classified() {
        let t = TempRoot::new();
        let root = t.root();
        let subdir = std::path::Path::new(&root).join("some-folder");
        std::fs::create_dir_all(&subdir).unwrap();
        let err = place_attachment(&root, "some-folder", &AttachmentSource::CopyFrom(&subdir));
        match err {
            Err(Error::InvalidParams(msg)) => {
                assert!(msg.contains("directory"), "unexpected message: {msg}");
            }
            other => panic!("expected InvalidParams, got {other:?}"),
        }
        assert!(!std::path::Path::new(&root)
            .join(".intent/attachments/some-folder")
            .exists());
    }

    /// An intermediate path component that is a file (e.g. `/tmp/file/child`)
    /// stats as `NotADirectory` — classified as the same client-invalid
    /// "does not exist" as a plain missing path, never `-32603 Internal`.
    #[test]
    fn place_attachment_copy_from_file_intermediate_component_is_classified() {
        let t = TempRoot::new();
        let root = t.root();
        let file = std::path::Path::new(&root).join("plain.txt");
        std::fs::write(&file, b"x").unwrap();
        let bogus = file.join("child.txt");
        let err = place_attachment(&root, "child.txt", &AttachmentSource::CopyFrom(&bogus));
        match err {
            Err(Error::InvalidParams(msg)) => {
                assert!(msg.contains("does not exist"), "unexpected message: {msg}");
            }
            other => panic!("expected InvalidParams, got {other:?}"),
        }
    }

    /// A symlink to a regular file is accepted: `fs::metadata` follows links,
    /// matching the Finder/Explorer drag behavior for aliased files.
    #[cfg(unix)]
    #[test]
    fn place_attachment_copy_from_symlink_to_file() {
        use std::os::unix::fs::symlink;
        let t = TempRoot::new();
        let root = t.root();
        let target = std::path::Path::new(&root).join("real.txt");
        std::fs::write(&target, b"linked").unwrap();
        let link = std::path::Path::new(&root).join("alias.txt");
        symlink(&target, &link).unwrap();
        let r = place_attachment(&root, "alias.txt", &AttachmentSource::CopyFrom(&link)).unwrap();
        assert_eq!(r["fileName"], json!("alias.txt"));
        assert_eq!(r["size"], json!(6));
    }

    #[cfg(unix)]
    #[test]
    fn stat_follows_symlinks_and_flags_them() {
        use std::os::unix::fs::symlink;
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "target.txt", "abc").unwrap();
        symlink(
            std::path::Path::new(&root).join("target.txt"),
            std::path::Path::new(&root).join("link.txt"),
        )
        .unwrap();
        let s = stat(&root, "link.txt").unwrap();
        assert_eq!(s["isSymlink"], json!(true));
        assert_eq!(s["isFile"], json!(true));
        assert_eq!(s["size"], json!(3u64));
    }

    /// HIGH-severity regression (intent-hq/intent#3847): a symlink INSIDE the
    /// workspace pointing OUTSIDE it passes the lexical `is_within` guard but
    /// the OS follows it — every op must be stopped by the symlink-aware
    /// gate with the containment `ACCESS_DENIED`, and the outside target must
    /// be neither read nor written.
    #[cfg(unix)]
    #[test]
    fn symlink_escape_is_rejected_for_all_ops() {
        use std::os::unix::fs::symlink;
        let outside = TempRoot::new();
        let t = TempRoot::new();
        let root = t.root();
        std::fs::write(outside.path.join("secret.txt"), "secret").unwrap();
        symlink(&outside.path, t.path.join("escape")).unwrap();
        write(&root, "victim.txt", "x").unwrap();

        for res in [
            read(&root, "escape/secret.txt"),
            write(&root, "escape/planted.txt", "x"),
            write(&root, "escape/secret.txt", "clobbered"),
            read_chunk(&root, "escape/secret.txt", 0, 16),
            stat(&root, "escape/secret.txt"),
            exists(&root, "escape/secret.txt"),
            list(&root, "escape"),
            tree(&root, "escape"),
            delete(&root, "escape/secret.txt"),
            mkdir(&root, "escape/newdir"),
            rename(&root, "escape/secret.txt", "stolen.txt"),
            rename(&root, "victim.txt", "escape/out.txt"),
            rename(&root, "escape", "renamed-link"),
        ] {
            match res {
                Err(Error::Internal(m)) => assert_eq!(m, ACCESS_DENIED),
                other => panic!("expected access denied, got {other:?}"),
            }
        }
        // The outside directory is untouched: nothing read out is provable
        // here, but nothing was written, moved, or created through the link.
        assert_eq!(
            std::fs::read_to_string(outside.path.join("secret.txt")).unwrap(),
            "secret"
        );
        assert!(!outside.path.join("planted.txt").exists());
        assert!(!outside.path.join("newdir").exists());
        assert!(!outside.path.join("out.txt").exists());
        // The attribution walker refuses the linked dir too.
        assert!(walk_files(&root, "escape").is_empty());
    }

    /// A symlink leaf pointing directly at an outside FILE is rejected the
    /// same way, and a BROKEN symlink pointing outside must not let a write
    /// create the link's target (`fs::write` through a dangling link would).
    #[cfg(unix)]
    #[test]
    fn symlink_file_leaf_and_broken_link_escapes_rejected() {
        use std::os::unix::fs::symlink;
        let outside = TempRoot::new();
        let t = TempRoot::new();
        let root = t.root();
        std::fs::write(outside.path.join("host.txt"), "host").unwrap();
        symlink(outside.path.join("host.txt"), t.path.join("leak.txt")).unwrap();
        for res in [read(&root, "leak.txt"), write(&root, "leak.txt", "x")] {
            match res {
                Err(Error::Internal(m)) => assert_eq!(m, ACCESS_DENIED),
                other => panic!("expected access denied, got {other:?}"),
            }
        }
        assert_eq!(
            std::fs::read_to_string(outside.path.join("host.txt")).unwrap(),
            "host"
        );

        symlink(outside.path.join("never.txt"), t.path.join("dangle.txt")).unwrap();
        match write(&root, "dangle.txt", "x") {
            Err(Error::Internal(m)) => assert_eq!(m, ACCESS_DENIED),
            other => panic!("expected access denied, got {other:?}"),
        }
        assert!(!outside.path.join("never.txt").exists());
    }

    /// POSITIVE: symlinks whose targets stay INSIDE the workspace keep
    /// working across the gate — reads and writes through an in-root dir
    /// link resolve, and `stat` still reports `isSymlink` for in-root links.
    #[cfg(unix)]
    #[test]
    fn in_workspace_symlinks_still_resolve() {
        use std::os::unix::fs::symlink;
        let t = TempRoot::new();
        let root = t.root();
        write(&root, "data/real.txt", "content").unwrap();
        symlink(t.path.join("data"), t.path.join("alias")).unwrap();
        assert_eq!(
            read(&root, "alias/real.txt").unwrap(),
            Value::String("content".to_string())
        );
        write(&root, "alias/new.txt", "via-link").unwrap();
        assert_eq!(
            read(&root, "data/new.txt").unwrap(),
            Value::String("via-link".to_string())
        );
        assert_eq!(
            exists(&root, "alias/real.txt").unwrap()["exists"],
            json!(true)
        );
        symlink(t.path.join("data/real.txt"), t.path.join("file-link.txt")).unwrap();
        let s = stat(&root, "file-link.txt").unwrap();
        assert_eq!(s["isSymlink"], json!(true));
        assert_eq!(s["isFile"], json!(true));
    }

    #[test]
    fn create_bytes_writes_new_files_and_never_overwrites() {
        let t = TempRoot::new();
        let root = t.root();
        let out = create_bytes(&root, "apps/x/icon.png", &[0x89, b'P', 0xff]).unwrap();
        assert_eq!(out["size"], json!(3));
        assert_eq!(
            std::fs::read(t.path.join("apps/x/icon.png")).unwrap(),
            [0x89, b'P', 0xff]
        );
        let err = create_bytes(&root, "apps/x/icon.png", b"new").unwrap_err();
        assert!(
            matches!(&err, Error::InvalidParams(m) if m.starts_with("file-exists: apps/x/icon.png")),
            "{err}"
        );
        assert_eq!(
            std::fs::read(t.path.join("apps/x/icon.png")).unwrap(),
            [0x89, b'P', 0xff]
        );
    }
}
