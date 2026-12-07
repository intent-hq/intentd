//! Durable workspace artifact publishing (`ws.file.publish`) and automatic
//! remote-agent artifact transfer on turn completion and note writes.
//!
//! Remote agents outside the workspace home checkout write media, documents,
//! and binaries into their own checkout, which the desktop app cannot read and
//! which disappears when a cloud sandbox stops. Both paths pull file bytes from
//! the agent's checkout in 4 MiB chunks via [`Services::pull_piece`] (using
//! `CheckoutRead` on remote machines and direct confined reads for local
//! agents), persist them under `assets_root/<workspaceId>/` with sidecar
//! metadata, and return or substitute durable `workspace-asset://` URLs.

use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{json, Value};

use intent_core::node_link::CheckoutEntryKind;
use intent_core::remote_launch::workspace_api::{
    MAX_LINK_ATTACHMENT_CHUNK_BYTES, MAX_PUBLISH_ASSET_BYTES,
};
use intent_core::{now_iso, AgentId, Error, Result, WorkspaceId};

use crate::checkout_transfer::PieceRequest;
use crate::{note_ops, Services};

/// Maximum size of a single file eagerly transferred during automatic link rewriting.
pub(crate) const MAX_AUTO_TRANSFER_FILE_BYTES: u64 = 25 * 1024 * 1024;

/// Maximum cumulative bytes eagerly transferred during a single turn or note write.
pub(crate) const MAX_AUTO_TRANSFER_TOTAL_BYTES: u64 = 100 * 1024 * 1024;

/// Maximum distinct files eagerly transferred during a single turn or note write.
pub(crate) const MAX_AUTO_TRANSFER_FILES: usize = 32;

/// Wall-clock time budget for automatic artifact transfers on one turn or note write.
pub(crate) const AUTO_TRANSFER_BUDGET: Duration = Duration::from_secs(30);

/// Extensions eligible for automatic eager transfer when referenced by an
/// isolated remote agent. Normal tracked source-code files flow via git refs
/// and are intentionally excluded here; agents can still publish any file
/// explicitly via `ws.file.publish`.
const AUTO_TRANSFER_EXTENSIONS: &[&str] = &[
    // Images
    "png", "jpg", "jpeg", "gif", "webp", "bmp", "tif", "tiff", "svg", "ico", "avif",
    // Video
    "mp4", "webm", "mov", "mkv", // Audio
    "mp3", "wav", "ogg", "m4a", "flac", // Documents & reports
    "pdf", "doc", "docx", "xls", "xlsx", "ppt", "pptx", "odt", "ods", "odp", "rtf", "epub", "csv",
    "tsv", "html", "htm", // Archives & binaries
    "zip", "tar", "gz", "tgz", "bz2", "xz", "7z", "rar", "dmg", "pkg", "deb", "rpm", "apk", "ipa",
    "wasm", "sqlite", "db", "parquet", "arrow", "feather", "pkl", "onnx", "bin", "exe",
];

fn publish_error(code: &str, detail: impl std::fmt::Display) -> Error {
    Error::InvalidParams(format!("file-publish-{code}: {detail}"))
}

fn lower_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    lower_hex(&sha2::Sha256::digest(bytes))
}

fn is_valid_mime_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
        )
}

/// Validate an explicit `mimeType` argument (no parameters, valid `type/subtype`).
pub(crate) fn validate_explicit_mime(mime: &str) -> Result<String> {
    let trimmed = mime.trim();
    if trimmed.is_empty() || trimmed.contains(';') {
        return Err(publish_error(
            "invalid-mime",
            "mimeType must be a bare type/subtype without parameters",
        ));
    }
    let Some((kind, subtype)) = trimmed.split_once('/') else {
        return Err(publish_error(
            "invalid-mime",
            format!("invalid mimeType: {trimmed}"),
        ));
    };
    if kind.is_empty()
        || subtype.is_empty()
        || subtype.contains('/')
        || !kind.bytes().all(is_valid_mime_token_char)
        || !subtype.bytes().all(is_valid_mime_token_char)
    {
        return Err(publish_error(
            "invalid-mime",
            format!("invalid mimeType: {trimmed}"),
        ));
    }
    Ok(trimmed.to_ascii_lowercase())
}

fn mime_from_known_extension(path: &str) -> Option<&'static str> {
    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)?;
    match ext.as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "svg" => Some("image/svg+xml"),
        "bmp" => Some("image/bmp"),
        "tiff" | "tif" => Some("image/tiff"),
        "ico" => Some("image/x-icon"),
        "avif" => Some("image/avif"),
        "mp4" => Some("video/mp4"),
        "webm" => Some("video/webm"),
        "mov" => Some("video/quicktime"),
        "mkv" => Some("video/x-matroska"),
        "mp3" => Some("audio/mpeg"),
        "wav" => Some("audio/wav"),
        "ogg" => Some("audio/ogg"),
        "m4a" => Some("audio/mp4"),
        "flac" => Some("audio/flac"),
        "pdf" => Some("application/pdf"),
        "md" | "markdown" => Some("text/markdown"),
        "txt" | "log" => Some("text/plain"),
        "csv" => Some("text/csv"),
        "tsv" => Some("text/tab-separated-values"),
        "html" | "htm" => Some("text/html"),
        "json" => Some("application/json"),
        "xml" => Some("application/xml"),
        "doc" => Some("application/msword"),
        "docx" => Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
        "xls" => Some("application/vnd.ms-excel"),
        "xlsx" => Some("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        "ppt" => Some("application/vnd.ms-powerpoint"),
        "pptx" => Some("application/vnd.openxmlformats-officedocument.presentationml.presentation"),
        "rtf" => Some("application/rtf"),
        "epub" => Some("application/epub+zip"),
        "zip" => Some("application/zip"),
        "gz" | "tgz" => Some("application/gzip"),
        "tar" => Some("application/x-tar"),
        "7z" => Some("application/x-7z-compressed"),
        "wasm" => Some("application/wasm"),
        _ => None,
    }
}

fn sniff_mime_from_bytes(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else if bytes.starts_with(b"%PDF-") {
        Some("application/pdf")
    } else if bytes.starts_with(&[0x50, 0x4B, 0x03, 0x04]) {
        Some("application/zip")
    } else if bytes.starts_with(&[0x1F, 0x8B]) {
        Some("application/gzip")
    } else if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        Some("video/mp4")
    } else if bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        Some("video/webm")
    } else {
        None
    }
}

/// Infer MIME type from an explicit override, file extension, or magic bytes.
pub(crate) fn infer_mime_type(path: &str, bytes: &[u8], explicit: Option<&str>) -> Result<String> {
    if let Some(mime) = explicit {
        return validate_explicit_mime(mime);
    }
    if let Some(mime) = mime_from_known_extension(path) {
        return Ok(mime.to_string());
    }
    if let Some(mime) = sniff_mime_from_bytes(bytes) {
        return Ok(mime.to_string());
    }
    Ok("application/octet-stream".to_string())
}

fn extension_for_mime(mime_type: &str) -> &'static str {
    if let Some(ext) = intent_core::asset_extension_from_mime(mime_type) {
        return ext;
    }
    match mime_type {
        "image/x-icon" => ".ico",
        "image/avif" => ".avif",
        "video/quicktime" => ".mov",
        "video/x-matroska" => ".mkv",
        "audio/mpeg" => ".mp3",
        "audio/wav" => ".wav",
        "audio/ogg" => ".ogg",
        "audio/mp4" => ".m4a",
        "audio/flac" => ".flac",
        "application/pdf" => ".pdf",
        "text/markdown" => ".md",
        "text/plain" => ".txt",
        "text/csv" => ".csv",
        "text/tab-separated-values" => ".tsv",
        "text/html" => ".html",
        "application/json" => ".json",
        "application/xml" | "text/xml" => ".xml",
        "application/msword" => ".doc",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document" => ".docx",
        "application/vnd.ms-excel" => ".xls",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => ".xlsx",
        "application/vnd.ms-powerpoint" => ".ppt",
        "application/vnd.openxmlformats-officedocument.presentationml.presentation" => ".pptx",
        "application/rtf" => ".rtf",
        "application/epub+zip" => ".epub",
        "application/zip" => ".zip",
        "application/gzip" => ".gz",
        "application/x-tar" => ".tar",
        "application/x-7z-compressed" => ".7z",
        "application/wasm" => ".wasm",
        _ => ".bin",
    }
}

/// Derive a safe persisted extension (with leading dot) for a published asset.
/// Prefers the canonical extension for `mime_type` so viewer routing never
/// disagrees with the persisted MIME type, preserving safe aliases of the same
/// MIME type (such as `.jpeg` for `image/jpeg`) and falling back to
/// `original_name`'s extension only for opaque/unrecognized MIME types.
pub(crate) fn safe_extension_for_asset(original_name: &str, mime_type: &str) -> String {
    let name_ext = Path::new(original_name)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .filter(|ext| {
            (1..=12).contains(&ext.len()) && ext.bytes().all(|b| b.is_ascii_alphanumeric())
        });
    let mime_ext = extension_for_mime(mime_type);
    if mime_ext != ".bin" {
        if let Some(ext) = name_ext {
            if mime_from_known_extension(&format!("x.{ext}")) == Some(mime_type) {
                return format!(".{ext}");
            }
        }
        return mime_ext.to_string();
    }
    if let Some(ext) = name_ext {
        return format!(".{ext}");
    }
    mime_ext.to_string()
}

/// Whether `mime_type` renders inline via `![alt](url)` in Intent chat and notes.
pub(crate) fn is_inline_media_mime(mime_type: &str) -> bool {
    matches!(
        mime_type,
        "image/png"
            | "image/jpeg"
            | "image/jpg"
            | "image/gif"
            | "image/webp"
            | "video/mp4"
            | "video/webm"
    )
}

fn sanitize_original_name(explicit: Option<&str>, path: &str) -> String {
    let raw = explicit
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| Path::new(path).file_name().and_then(|n| n.to_str()))
        .unwrap_or("artifact");
    let basename = Path::new(raw)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("artifact");
    let cleaned: String = basename
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        "artifact".to_string()
    } else {
        trimmed.to_string()
    }
}

pub(crate) fn format_markdown_link(original_name: &str, url: &str, mime_type: &str) -> String {
    let label = original_name
        .replace('[', "(")
        .replace(']', ")")
        .replace('\n', " ");
    if is_inline_media_mime(mime_type) {
        format!("![{label}]({url})")
    } else {
        format!("[{label}]({url})")
    }
}

/// Whether `rel_path` has a media, document, report, archive, or binary
/// extension eligible for automatic remote artifact transfer.
pub(crate) fn is_auto_transfer_artifact_path(rel_path: &str) -> bool {
    let Some(ext) = Path::new(rel_path)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
    else {
        return false;
    };
    AUTO_TRANSFER_EXTENSIONS.contains(&ext.as_str())
}

/// Percent-decode a single URL path segment (UTF-8). Rejects malformed escapes
/// and decoded path separators or NUL bytes.
fn decode_url_segment(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = (bytes[i + 1] as char).to_digit(16)?;
            let lo = (bytes[i + 2] as char).to_digit(16)?;
            let byte = u8::try_from((hi << 4) | lo).ok()?;
            if byte == 0 || byte == b'/' || byte == b'\\' {
                return None;
            }
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8(out).ok()?;
    if decoded.is_empty() || decoded == "." || decoded == ".." {
        return None;
    }
    Some(decoded)
}

/// Decode a slash-separated URL path into a safe workspace-relative path.
fn decode_relative_url_path(raw: &str) -> Option<String> {
    let trimmed = raw.split(['?', '#']).next().unwrap_or("");
    if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.contains('\\') {
        return None;
    }
    let mut parts = Vec::new();
    for segment in trimmed.split('/') {
        if segment == "." && parts.is_empty() {
            continue;
        }
        let decoded = decode_url_segment(segment)?;
        if decoded.eq_ignore_ascii_case(".git") {
            return None;
        }
        parts.push(decoded);
    }
    if parts.is_empty() {
        return None;
    }
    Some(parts.join("/"))
}

/// Extract a checkout-relative artifact path from a link target if it points at
/// a workspace-local artifact in `workspace_id`. Returns `None` for web URLs,
/// `workspace-asset://` URLs, other workspaces, traversal paths, or non-artifact
/// file extensions.
pub(crate) fn extract_local_artifact_path(target: &str, workspace_id: &str) -> Option<String> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        return None;
    }
    let rel = if let Some(rest) = trimmed.strip_prefix("intent://") {
        let mut parts = rest.splitn(4, '/');
        let org = parts.next()?;
        if org.is_empty() {
            return None;
        }
        let second = parts.next()?;
        if second == "file" {
            let tail = match (parts.next(), parts.next()) {
                (Some(a), Some(b)) => format!("{a}/{b}"),
                (Some(a), None) => a.to_string(),
                _ => return None,
            };
            decode_relative_url_path(&tail)?
        } else if second == workspace_id && parts.next() == Some("file") {
            let tail = parts.next()?;
            decode_relative_url_path(tail)?
        } else {
            return None;
        }
    } else if let Some(rest) = trimmed.strip_prefix("workspace-file://") {
        let (ws, tail) = rest.split_once('/')?;
        if ws != workspace_id {
            return None;
        }
        decode_relative_url_path(tail)?
    } else if trimmed.contains("://")
        || trimmed.starts_with('#')
        || trimmed.starts_with('/')
        || trimmed.starts_with("mailto:")
        || trimmed.starts_with("tel:")
        || trimmed.starts_with("data:")
    {
        return None;
    } else {
        decode_relative_url_path(trimmed)?
    };
    is_auto_transfer_artifact_path(&rel).then_some(rel)
}

/// A parsed markdown link destination span inside a text string.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LinkSpan {
    /// Byte range of the raw URL inside `(...)` (excluding optional `<...>`).
    url_start: usize,
    url_end: usize,
    /// Decoded checkout-relative artifact path.
    rel_path: String,
}

/// Parse the destination inside a markdown `(...)` starting right after `(`.
/// Returns `(url_start, url_end, close_paren_end)` relative to `text`.
fn parse_markdown_link_dest(text: &str, open_paren: usize) -> Option<(usize, usize, usize)> {
    let bytes = text.as_bytes();
    let mut i = open_paren + 1;
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
        i += 1;
    }
    if i >= bytes.len() {
        return None;
    }
    if bytes[i] == b'<' {
        let url_start = i + 1;
        i = url_start;
        while i < bytes.len() && bytes[i] != b'>' && bytes[i] != b'\n' {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'>' {
            return None;
        }
        let url_end = i;
        i += 1;
        // Skip optional title before closing `)`.
        while i < bytes.len() && bytes[i] != b')' && bytes[i] != b'\n' {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b')' {
            return None;
        }
        Some((url_start, url_end, i + 1))
    } else {
        let url_start = i;
        let mut depth = 0usize;
        while i < bytes.len() {
            match bytes[i] {
                b'(' => depth += 1,
                b')' => {
                    if depth == 0 {
                        return Some((url_start, i, i + 1));
                    }
                    depth -= 1;
                }
                b' ' | b'\t' | b'\n' | b'\r' => break,
                _ => {}
            }
            i += 1;
        }
        let url_end = i;
        if url_end == url_start {
            return None;
        }
        while i < bytes.len() && bytes[i] != b')' && bytes[i] != b'\n' {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b')' {
            return None;
        }
        Some((url_start, url_end, i + 1))
    }
}

/// Find markdown link/image spans in `line` (skipping inline code spans).
fn scan_inline_markdown_links(line: &str, line_offset: usize, workspace_id: &str) -> Vec<LinkSpan> {
    let bytes = line.as_bytes();
    let mut spans = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        // Skip inline code spans (matching backtick count).
        if bytes[i] == b'`' {
            let start = i;
            while i < bytes.len() && bytes[i] == b'`' {
                i += 1;
            }
            let ticks = i - start;
            let mut found = false;
            while i < bytes.len() {
                if bytes[i] == b'`' {
                    let close_start = i;
                    while i < bytes.len() && bytes[i] == b'`' {
                        i += 1;
                    }
                    if i - close_start == ticks {
                        found = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !found {
                break;
            }
            continue;
        }
        // Match `]` immediately followed by `(`.
        if bytes[i] == b']' && i + 1 < bytes.len() && bytes[i + 1] == b'(' {
            if let Some((url_start, url_end, next_i)) = parse_markdown_link_dest(line, i + 1) {
                let raw_url = &line[url_start..url_end];
                if let Some(rel_path) = extract_local_artifact_path(raw_url, workspace_id) {
                    spans.push(LinkSpan {
                        url_start: line_offset + url_start,
                        url_end: line_offset + url_end,
                        rel_path,
                    });
                }
                i = next_i;
                continue;
            }
        }
        i += 1;
    }
    spans
}

fn parse_fence_open(line: &str) -> Option<(u8, usize, &str)> {
    let trimmed = line.trim_start_matches(' ');
    if line.len() - trimmed.len() > 3 {
        return None;
    }
    let first = *trimmed.as_bytes().first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    let count = trimmed.bytes().take_while(|&b| b == first).count();
    if count < 3 {
        return None;
    }
    let info = trimmed[count..].trim();
    // Per CommonMark §4.5, a backtick code fence info string cannot contain backticks.
    if first == b'`' && info.contains('`') {
        return None;
    }
    Some((first, count, info))
}

fn is_fence_close(line: &str, marker: u8, min_count: usize) -> bool {
    let trimmed = line.trim();
    trimmed.len() >= min_count && trimmed.bytes().all(|b| b == marker)
}

/// Compute the changed byte range in `after` relative to `before`, aligned to
/// UTF-8 character boundaries.
pub(crate) fn changed_byte_range(before: &str, after: &str) -> std::ops::Range<usize> {
    let mut prefix = 0usize;
    for (a, b) in before.chars().zip(after.chars()) {
        if a != b {
            break;
        }
        prefix += a.len_utf8();
    }
    let before_tail = &before[prefix..];
    let after_tail = &after[prefix..];
    let mut suffix = 0usize;
    for (a, b) in before_tail.chars().rev().zip(after_tail.chars().rev()) {
        if a != b {
            break;
        }
        suffix += a.len_utf8();
    }
    prefix..(after.len() - suffix)
}

pub(crate) fn adjusted_char_len(base: usize, before: usize, after: usize) -> usize {
    if after >= before {
        base.saturating_add(after - before)
    } else {
        base.saturating_sub(before - after)
    }
}

fn span_touched_by_edit(
    span_start: usize,
    span_end: usize,
    active: &std::ops::Range<usize>,
) -> bool {
    if active.is_empty() {
        span_start <= active.start && active.start <= span_end
    } else {
        span_start < active.end && active.start < span_end
    }
}

/// Shared transfer state and caps for one turn or note write.
pub(crate) struct TransferSession<'a> {
    services: &'a Services,
    workspace_id: &'a WorkspaceId,
    agent_id: &'a AgentId,
    cache: HashMap<String, Option<String>>,
    transferred_files: usize,
    transferred_bytes: u64,
    deadline: Instant,
}

impl<'a> TransferSession<'a> {
    pub(crate) fn new(
        services: &'a Services,
        workspace_id: &'a WorkspaceId,
        agent_id: &'a AgentId,
    ) -> Self {
        Self {
            services,
            workspace_id,
            agent_id,
            cache: HashMap::new(),
            transferred_files: 0,
            transferred_bytes: 0,
            deadline: Instant::now() + AUTO_TRANSFER_BUDGET,
        }
    }

    async fn resolve(&mut self, rel_path: &str) -> Option<String> {
        if let Some(cached) = self.cache.get(rel_path) {
            return cached.clone();
        }
        if self.transferred_files >= MAX_AUTO_TRANSFER_FILES
            || self.transferred_bytes >= MAX_AUTO_TRANSFER_TOTAL_BYTES
            || Instant::now() >= self.deadline
        {
            return None;
        }
        let remaining_total = MAX_AUTO_TRANSFER_TOTAL_BYTES - self.transferred_bytes;
        let max_bytes = MAX_AUTO_TRANSFER_FILE_BYTES.min(remaining_total);
        let remaining_time = self
            .deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1));
        let transferred = tokio::time::timeout(
            remaining_time,
            self.services.transfer_checkout_file_to_asset(
                self.workspace_id,
                self.agent_id,
                rel_path,
                None,
                None,
                max_bytes,
            ),
        )
        .await;
        let outcome = match transferred {
            Ok(Ok(saved)) => {
                self.transferred_files += 1;
                self.transferred_bytes = self.transferred_bytes.saturating_add(saved.size);
                Some(saved.url)
            }
            Ok(Err(error)) => {
                tracing::debug!(
                    workspace = %self.workspace_id,
                    agent = %self.agent_id,
                    path = %rel_path,
                    %error,
                    "auto-transfer of remote artifact skipped"
                );
                None
            }
            Err(_) => {
                tracing::warn!(
                    workspace = %self.workspace_id,
                    agent = %self.agent_id,
                    path = %rel_path,
                    "auto-transfer of remote artifact hit turn budget timeout"
                );
                None
            }
        };
        self.cache.insert(rel_path.to_string(), outcome.clone());
        outcome
    }

    async fn rewrite_text(&mut self, text: &str) -> String {
        self.rewrite_text_in_range(text, None).await
    }

    pub(crate) async fn rewrite_note_edit(&mut self, before: &str, after: &str) -> String {
        if before == after {
            return after.to_string();
        }
        let active = changed_byte_range(before, after);
        self.rewrite_text_in_range(after, Some(&active)).await
    }

    async fn rewrite_text_in_range(
        &mut self,
        text: &str,
        active: Option<&std::ops::Range<usize>>,
    ) -> String {
        let mut out = String::with_capacity(text.len());
        let mut pos = 0usize;
        let mut lines = text.split_inclusive('\n').peekable();

        while let Some(line) = lines.next() {
            let line_no_nl = line.strip_suffix('\n').unwrap_or(line);
            let line_no_cr = line_no_nl.strip_suffix('\r').unwrap_or(line_no_nl);
            if let Some((marker, count, info)) = parse_fence_open(line_no_cr) {
                let is_video_fence = info == "ws-block:video";
                let body_start = pos + line.len();
                let mut body = String::new();
                let mut closing: Option<&str> = None;
                for next_line in lines.by_ref() {
                    let trimmed = next_line
                        .strip_suffix('\n')
                        .unwrap_or(next_line)
                        .strip_suffix('\r')
                        .unwrap_or(next_line);
                    if is_fence_close(trimmed, marker, count) {
                        closing = Some(next_line);
                        break;
                    }
                    body.push_str(next_line);
                }
                let body_end = body_start + body.len();
                let body_touched =
                    active.is_none_or(|range| span_touched_by_edit(body_start, body_end, range));
                if is_video_fence && closing.is_some() && body_touched {
                    if let Some(rewritten_body) = self
                        .rewrite_video_fence_json(&body, body_start, active)
                        .await
                    {
                        out.push_str(line);
                        out.push_str(&rewritten_body);
                        if !rewritten_body.ends_with('\n') {
                            out.push('\n');
                        }
                        if let Some(close) = closing {
                            out.push_str(close);
                        }
                        pos += line.len() + body.len() + closing.map_or(0, str::len);
                        continue;
                    }
                }
                out.push_str(line);
                out.push_str(&body);
                if let Some(close) = closing {
                    out.push_str(close);
                }
                pos += line.len() + body.len() + closing.map_or(0, str::len);
                continue;
            }

            let spans = scan_inline_markdown_links(line, pos, &self.workspace_id.0);
            if spans.is_empty() {
                out.push_str(line);
            } else {
                let mut cursor = pos;
                for span in spans {
                    out.push_str(&text[cursor..span.url_start]);
                    let should_rewrite = active.is_none_or(|range| {
                        span_touched_by_edit(span.url_start, span.url_end, range)
                    });
                    if should_rewrite {
                        if let Some(asset_url) = self.resolve(&span.rel_path).await {
                            out.push_str(&asset_url);
                        } else {
                            out.push_str(&text[span.url_start..span.url_end]);
                        }
                    } else {
                        out.push_str(&text[span.url_start..span.url_end]);
                    }
                    cursor = span.url_end;
                }
                out.push_str(&text[cursor..pos + line.len()]);
            }
            pos += line.len();
        }
        out
    }

    async fn rewrite_video_fence_json(
        &mut self,
        body: &str,
        body_start: usize,
        active: Option<&std::ops::Range<usize>>,
    ) -> Option<String> {
        let mut payload: Value = serde_json::from_str(body.trim()).ok()?;
        let obj = payload.as_object_mut()?;
        let mut changed = false;
        for field in ["path", "poster"] {
            let Some(raw) = obj
                .get(field)
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
            else {
                continue;
            };
            if let Some(range) = active {
                let quoted = serde_json::to_string(&raw).ok();
                let touched = quoted.as_deref().is_none_or(|needle| {
                    let mut search_from = 0;
                    while let Some(idx) = body[search_from..].find(needle) {
                        let start = body_start + search_from + idx;
                        let end = start + needle.len();
                        if span_touched_by_edit(start, end, range) {
                            return true;
                        }
                        search_from += idx + needle.len();
                    }
                    false
                });
                if !touched {
                    continue;
                }
            }
            let Some(rel_path) = extract_local_artifact_path(&raw, &self.workspace_id.0) else {
                continue;
            };
            if let Some(asset_url) = self.resolve(&rel_path).await {
                obj.insert(field.to_string(), Value::String(asset_url));
                changed = true;
            }
        }
        if !changed {
            return None;
        }
        serde_json::to_string(&payload).ok()
    }

    async fn rewrite_blocks(&mut self, blocks: &mut [Value]) {
        for block in blocks {
            let Some(obj) = block.as_object_mut() else {
                continue;
            };
            let kind = obj.get("type").and_then(Value::as_str).unwrap_or("");
            match kind {
                "text" => {
                    if let Some(text) = obj.get("text").and_then(Value::as_str) {
                        let rewritten = self.rewrite_text(text).await;
                        if rewritten != text {
                            obj.insert("text".to_string(), Value::String(rewritten));
                        }
                    }
                }
                "video" | "image" => {
                    let is_video = kind == "video";
                    let url = obj
                        .get("source")
                        .and_then(|s| s.get("url"))
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned);
                    if let Some(raw_url) = url {
                        if let Some(rel_path) =
                            extract_local_artifact_path(&raw_url, &self.workspace_id.0)
                        {
                            if let Some(asset_url) = self.resolve(&rel_path).await {
                                if let Some(src) =
                                    obj.get_mut("source").and_then(Value::as_object_mut)
                                {
                                    src.insert("url".to_string(), Value::String(asset_url));
                                }
                            }
                        }
                    }
                    if is_video {
                        let poster = obj
                            .get("metadata")
                            .and_then(|m| m.get("poster"))
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned);
                        if let Some(raw_poster) = poster {
                            if let Some(rel_path) =
                                extract_local_artifact_path(&raw_poster, &self.workspace_id.0)
                            {
                                if let Some(asset_url) = self.resolve(&rel_path).await {
                                    if let Some(meta) =
                                        obj.get_mut("metadata").and_then(Value::as_object_mut)
                                    {
                                        meta.insert("poster".to_string(), Value::String(asset_url));
                                    }
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

/// Result of persisting a checkout file into head's workspace asset store.
pub(crate) struct PublishedCheckoutAsset {
    pub asset_id: String,
    pub url: String,
    pub original_name: String,
    pub mime_type: String,
    pub size: u64,
    pub markdown_link: String,
}

impl Services {
    /// Whether `agent_id` is a remote agent running outside the workspace
    /// home's own checkout (matches `AgentManager::works_in_workspace_home`).
    pub(crate) async fn is_isolated_remote_agent(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
    ) -> bool {
        if workspace_id.is_chief() {
            return false;
        }
        let Ok(Some(_)) = self.store.get_remote_agent(agent_id).await else {
            return false;
        };
        let Ok(session) = self
            .store
            .get_agent_session_without_messages(agent_id)
            .await
        else {
            return true;
        };
        let Some(view) = intent_core::remote_launch::RemotePlacementView::from_metadata(
            session.metadata.as_ref(),
        ) else {
            return true;
        };
        let Some(checkout) = view.home_checkout.as_ref() else {
            return true;
        };
        !matches!(
            self.machine_home(workspace_id).await,
            Ok(Some(home)) if &home.home_id == checkout
                && home.node_id.as_deref() == Some(view.node_id.as_str())
                && home.state != intent_core::HomeState::Moving
        )
    }

    /// Pull a single regular file from `agent_id`'s checkout (remote via
    /// `CheckoutRead` or local via confined checkout read) in chunks up to
    /// `max_bytes`, verifying total length and SHA-256.
    async fn read_agent_checkout_file(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        path: &str,
        max_bytes: u64,
    ) -> Result<Vec<u8>> {
        let trimmed = path.trim();
        if trimmed.is_empty() {
            return Err(publish_error("invalid-path", "path is required"));
        }
        let first = self
            .pull_piece(
                workspace_id,
                Some(agent_id),
                agent_id,
                PieceRequest {
                    path: trimmed.to_string(),
                    offset: 0,
                    length: MAX_LINK_ATTACHMENT_CHUNK_BYTES,
                    transfer_id: None,
                },
            )
            .await?;

        let cleanup_transfer = |transfer_id: &str| {
            self.pull_transfers.remove(transfer_id);
        };

        if first.kind != CheckoutEntryKind::File {
            cleanup_transfer(&first.transfer_id);
            return Err(publish_error(
                "not-a-file",
                format!("path must be a regular file, not a directory: {trimmed}"),
            ));
        }
        if first.size > max_bytes {
            cleanup_transfer(&first.transfer_id);
            return Err(publish_error(
                "too-large",
                format!(
                    "{trimmed} is {} bytes, over the {max_bytes}-byte limit",
                    first.size
                ),
            ));
        }
        let total = usize::try_from(first.size)
            .map_err(|_| publish_error("too-large", "file size exceeds addressable memory"))?;
        let expected_sha = first.sha256.clone();
        let transfer_id = first.transfer_id.clone();

        let mut bytes = Vec::with_capacity(total);
        let first_chunk = base64::engine::general_purpose::STANDARD
            .decode(first.data.as_bytes())
            .map_err(|e| {
                cleanup_transfer(&transfer_id);
                Error::Internal(format!("file publish: invalid base64 chunk: {e}"))
            })?;
        bytes.extend_from_slice(&first_chunk);

        while (bytes.len() as u64) < first.size {
            let offset = bytes.len() as u64;
            let remaining = first.size - offset;
            let piece = self
                .pull_piece(
                    workspace_id,
                    Some(agent_id),
                    agent_id,
                    PieceRequest {
                        path: trimmed.to_string(),
                        offset,
                        length: remaining.min(MAX_LINK_ATTACHMENT_CHUNK_BYTES),
                        transfer_id: Some(transfer_id.clone()),
                    },
                )
                .await
                .inspect_err(|_| cleanup_transfer(&transfer_id))?;
            if piece.offset != offset {
                cleanup_transfer(&transfer_id);
                return Err(publish_error(
                    "mismatch",
                    format!("expected offset {offset}, got {}", piece.offset),
                ));
            }
            let chunk = base64::engine::general_purpose::STANDARD
                .decode(piece.data.as_bytes())
                .map_err(|e| {
                    cleanup_transfer(&transfer_id);
                    Error::Internal(format!("file publish: invalid base64 chunk: {e}"))
                })?;
            if chunk.is_empty() {
                cleanup_transfer(&transfer_id);
                return Err(publish_error("mismatch", "received empty chunk before EOF"));
            }
            bytes.extend_from_slice(&chunk);
            if (bytes.len() as u64) > first.size {
                cleanup_transfer(&transfer_id);
                return Err(publish_error(
                    "mismatch",
                    "received more bytes than declared size",
                ));
            }
        }

        if (bytes.len() as u64) != first.size {
            return Err(publish_error(
                "mismatch",
                format!("expected {} bytes, got {}", first.size, bytes.len()),
            ));
        }
        if let Some(expected) = expected_sha {
            let actual = sha256_hex(&bytes);
            if actual != expected {
                return Err(publish_error(
                    "mismatch",
                    format!("sha256 mismatch for {trimmed}"),
                ));
            }
        }
        Ok(bytes)
    }

    /// Pull a checkout file and persist it into head's workspace asset store.
    pub(crate) async fn transfer_checkout_file_to_asset(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        path: &str,
        original_name: Option<&str>,
        mime_type: Option<&str>,
        max_bytes: u64,
    ) -> Result<PublishedCheckoutAsset> {
        let root = self
            .assets_root
            .clone()
            .ok_or_else(|| Error::Internal("asset storage is not configured".to_string()))?;
        let explicit_mime = mime_type.map(validate_explicit_mime).transpose()?;
        let bytes = self
            .read_agent_checkout_file(workspace_id, agent_id, path, max_bytes)
            .await?;
        let display_name = sanitize_original_name(original_name, path);
        let resolved_mime = infer_mime_type(path, &bytes, explicit_mime.as_deref())?;
        let ext = safe_extension_for_asset(&display_name, &resolved_mime);
        let size = bytes.len() as u64;
        let ws_id = workspace_id.0.clone();
        let name_for_write = display_name.clone();
        let mime_for_write = resolved_mime.clone();
        let asset_id = tokio::task::spawn_blocking(move || -> Result<String> {
            let dir = note_ops::resolve_asset_dir(&root, &ws_id)?;
            let base_id = note_ops::new_asset_id_with_extension(&bytes, &ext);
            let created_at = now_iso();
            let (id, _path) = note_ops::write_asset_and_metadata(
                &dir,
                &base_id,
                &bytes,
                Some(&name_for_write),
                &mime_for_write,
                &created_at,
            )?;
            Ok(id)
        })
        .await
        .map_err(|e| Error::Internal(format!("file publish write task failed: {e}")))??;
        let url = format!("workspace-asset://{}/{}", workspace_id.0, asset_id);
        let markdown_link = format_markdown_link(&display_name, &url, &resolved_mime);
        Ok(PublishedCheckoutAsset {
            asset_id,
            url,
            original_name: display_name,
            mime_type: resolved_mime,
            size,
            markdown_link,
        })
    }

    /// MCP `ws.file.publish` implementation on head.
    pub(crate) async fn file_publish_here(
        &self,
        workspace_id: WorkspaceId,
        caller_agent_id: Option<AgentId>,
        path: String,
        original_name: Option<String>,
        mime_type: Option<String>,
    ) -> Result<Value> {
        self.require_member(&workspace_id).await?;
        let Some(agent_id) = caller_agent_id else {
            return Err(publish_error(
                "missing-caller",
                "ws.file.publish needs an agent caller",
            ));
        };
        let saved = self
            .transfer_checkout_file_to_asset(
                &workspace_id,
                &agent_id,
                &path,
                original_name.as_deref(),
                mime_type.as_deref(),
                MAX_PUBLISH_ASSET_BYTES,
            )
            .await?;
        Ok(json!({
            "assetId": saved.asset_id,
            "url": saved.url,
            "originalName": saved.original_name,
            "mimeType": saved.mime_type,
            "size": saved.size,
            "markdownLink": saved.markdown_link,
        }))
    }

    /// Returns the agent ID when automatic remote-artifact transfer applies to
    /// `caller_agent_id` in `workspace_id`.
    pub(crate) async fn auto_transfer_remote_agent(
        &self,
        workspace_id: &WorkspaceId,
        caller_agent_id: Option<&AgentId>,
    ) -> Option<AgentId> {
        let agent_id = caller_agent_id?;
        self.assets_root.as_ref()?;
        self.is_isolated_remote_agent(workspace_id, agent_id)
            .await
            .then(|| agent_id.clone())
    }

    /// Rewrite local artifact links in markdown text written by an isolated
    /// remote agent (fail-soft). No-op for local agents, workspace-home agents,
    /// or when asset storage is unconfigured.
    pub(crate) async fn rewrite_remote_artifact_links_in_text(
        &self,
        workspace_id: &WorkspaceId,
        caller_agent_id: Option<&AgentId>,
        text: String,
    ) -> String {
        if text.is_empty() {
            return text;
        }
        let Some(agent_id) = self
            .auto_transfer_remote_agent(workspace_id, caller_agent_id)
            .await
        else {
            return text;
        };
        let mut session = TransferSession::new(self, workspace_id, &agent_id);
        session.rewrite_text(&text).await
    }

    /// Rewrite local artifact links across persisted assistant content blocks
    /// emitted by an isolated remote agent (fail-soft).
    pub(crate) async fn rewrite_remote_artifact_links_in_blocks(
        &self,
        workspace_id: &WorkspaceId,
        agent_id: &AgentId,
        blocks: &mut [Value],
    ) {
        if self.assets_root.is_none() || blocks.is_empty() {
            return;
        }
        if !self.is_isolated_remote_agent(workspace_id, agent_id).await {
            return;
        }
        let mut session = TransferSession::new(self, workspace_id, agent_id);
        session.rewrite_blocks(blocks).await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use intent_core::node_link::{CheckoutEntryKind, CheckoutPiece};
    use intent_core::remote_launch::{RemoteAgentRecord, RemotePlacementView};
    use intent_core::{AgentId, BoxFuture, Error, Result, WorkspaceApi, WorkspaceId};
    use intent_store::Store;
    use serde_json::json;

    use super::*;
    use crate::feature_ports::RemoteLaunchPort;

    struct FakeRemoteCheckout {
        files: HashMap<String, Vec<u8>>,
        reads: Mutex<Vec<String>>,
    }

    impl FakeRemoteCheckout {
        fn new(files: Vec<(&str, Vec<u8>)>) -> Arc<Self> {
            Arc::new(Self {
                files: files.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
                reads: Mutex::new(Vec::new()),
            })
        }
    }

    impl RemoteLaunchPort for FakeRemoteCheckout {
        fn placements<'a>(
            &'a self,
            _svc: &'a Services,
        ) -> BoxFuture<'a, Result<intent_core::placement::PlatformAvailability>> {
            Box::pin(async {
                Ok(intent_core::placement::PlatformAvailability::none(
                    String::new(),
                ))
            })
        }

        fn placement_help<'a>(
            &'a self,
            _svc: &'a Services,
            _workspace_id: &'a WorkspaceId,
            _render: intent_core::machine_selection::PlacementHelpRenderer,
        ) -> BoxFuture<'a, Option<String>> {
            Box::pin(async { None })
        }

        fn admit<'a>(
            &'a self,
            _svc: &'a Services,
            _workspace_id: &'a WorkspaceId,
            _placement: &'a intent_core::placement::AgentPlacement,
            _needs: &'a intent_core::remote_launch::RemoteLaunchNeeds,
        ) -> BoxFuture<'a, Result<RemotePlacementView>> {
            Box::pin(async { Err(Error::Internal("unused in test".into())) })
        }

        fn launch<'a>(
            &'a self,
            _svc: &'a Services,
            _request: intent_core::remote_launch::RemoteLaunchRequest,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn runtime<'a>(
            &'a self,
            _svc: &'a Services,
            _agent_id: &'a AgentId,
        ) -> BoxFuture<'a, Result<Arc<crate::feature_ports::RemoteRuntime>>> {
            Box::pin(async { Err(Error::Internal("unused in test".into())) })
        }

        fn checkout_piece<'a>(
            &'a self,
            _services: &'a Services,
            _agent_id: &'a AgentId,
            read: PieceRequest,
        ) -> BoxFuture<'a, Result<CheckoutPiece>> {
            Box::pin(async move {
                self.reads.lock().unwrap().push(read.path.clone());
                let Some(bytes) = self.files.get(&read.path) else {
                    return Err(Error::InvalidParams(format!(
                        "file-pull-not-found: {}",
                        read.path
                    )));
                };
                let size = bytes.len() as u64;
                let offset = usize::try_from(read.offset).unwrap_or(bytes.len());
                let len = usize::try_from(read.length).unwrap_or(0);
                let end = offset.saturating_add(len).min(bytes.len());
                let chunk = &bytes[offset..end];
                Ok(CheckoutPiece {
                    transfer_id: read
                        .transfer_id
                        .unwrap_or_else(|| format!("tx-{}", read.path)),
                    kind: CheckoutEntryKind::File,
                    size,
                    sha256: (read.offset == 0).then(|| sha256_hex(bytes)),
                    offset: read.offset,
                    data: base64::engine::general_purpose::STANDARD.encode(chunk),
                    skipped: Some(0),
                })
            })
        }
    }

    fn test_remote_view(home_checkout: Option<intent_core::HomeId>) -> RemotePlacementView {
        RemotePlacementView {
            node_id: "node-1".to_string(),
            lease_id: "lease-1".to_string(),
            node_name: "Sandbox".to_string(),
            placement: intent_core::placement::AgentPlacement::default(),
            effective_isolation: intent_core::remote_launch::EffectiveIsolation::Isolated,
            placement_error: None,
            base_commit: "base".to_string(),
            submodules: None,
            setup: None,
            setup_script: None,
            skills: None,
            shared_checkout_of: None,
            parent_work: None,
            launched_on: None,
            launched_machine_sign_in: None,
            cloud_start: None,
            home_checkout,
        }
    }

    async fn setup_remote_services(
        files: Vec<(&str, Vec<u8>)>,
    ) -> (
        tempfile::TempDir,
        Services,
        WorkspaceId,
        AgentId,
        Arc<FakeRemoteCheckout>,
    ) {
        let dir = crate::tests::test_tempdir("intentd-remote-artifacts-");
        let store = Store::open_in_memory().await.unwrap();
        let ws = WorkspaceId::from("ws-remote-art");
        let agent = AgentId::from("agent-remote-art");
        let now = now_iso();
        store
            .insert_workspace(&intent_core::Workspace {
                id: ws.clone(),
                title: "Remote Art".to_string(),
                path: Some(dir.path().join("repo").to_string_lossy().into_owned()),
                worktree_path: Some(dir.path().join("wt").to_string_lossy().into_owned()),
                branch: "main".to_string(),
                repository_name: Some("repo".to_string()),
                status: intent_core::WorkspaceStatus::Active,
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let view = test_remote_view(None);
        store
            .insert_agent_session(&intent_core::AgentSession {
                id: agent.clone(),
                workspace_id: ws.clone(),
                name: "Remote".to_string(),
                created_at: now.clone(),
                updated_at: now.clone(),
                metadata: Some(json!({
                    intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY: view
                })),
                ..Default::default()
            })
            .await
            .unwrap();
        let node = intent_core::nodes::NodeRecord {
            id: "node-1".into(),
            head_id: "head-1".into(),
            node_identity: "identity-1".into(),
            name: "Sandbox".into(),
            kind: intent_core::nodes::NodeKind::Static,
            os: intent_core::nodes::NodeOs::Linux,
            arch: intent_core::nodes::NodeArch::X86_64,
            state: intent_core::nodes::NodeState::Ready,
            draining: false,
            capacity: intent_core::nodes::NodeCapacity {
                max_agents: 4,
                reserved_agents: 0,
                memory_budget_bytes: 1 << 30,
                used_memory_bytes: 0,
                exclusive_reserved: false,
            },
            version: "test".into(),
            endpoint: Some("wss://node.example:443/node".into()),
            certificate_sha256: Some("a".repeat(64)),
            last_seen_at: None,
        };
        let lease = intent_core::nodes::NodeLease {
            owner: intent_core::nodes::LeaseOwner {
                head_id: node.head_id.clone(),
                node_id: node.id.clone(),
                node_identity: node.node_identity.clone(),
                lease_id: "lease-1".into(),
                incarnation: uuid::Uuid::new_v4().to_string(),
            },
            state: intent_core::nodes::LeaseState::Acquiring,
            created_at: now.clone(),
            last_seen_at: None,
            ack_seq: intent_core::nodes::NodeCounter(0),
            link_generation: intent_core::nodes::NodeCounter(0),
            release_requested: false,
            fence: None,
        };
        store.enroll_node(&node, &lease).await.unwrap();
        store
            .record_remote_agent(&RemoteAgentRecord {
                agent_id: agent.clone(),
                workspace_id: ws.clone(),
                node_id: "node-1".to_string(),
                lease_id: "lease-1".to_string(),
                created_at: now,
            })
            .await
            .unwrap();
        let remote = FakeRemoteCheckout::new(files);
        let svc = Services::new_isolated(store)
            .with_orchestrator_mode(true)
            .with_assets_root(dir.path().join("assets"))
            .with_remote_launch_port(remote.clone());
        (dir, svc, ws, agent, remote)
    }

    #[test]
    fn extracts_local_artifact_paths_and_skips_code_and_external_links() {
        assert_eq!(
            extract_local_artifact_path(
                "intent://local/file/.intent/artifacts/Quarterly%20report%20%231.pdf",
                "ws-1"
            ),
            Some(".intent/artifacts/Quarterly report #1.pdf".to_string())
        );
        assert_eq!(
            extract_local_artifact_path("intent://local/ws-1/file/out/shot.png", "ws-1"),
            Some("out/shot.png".to_string())
        );
        assert_eq!(
            extract_local_artifact_path("workspace-file://ws-1/out/demo.mp4", "ws-1"),
            Some("out/demo.mp4".to_string())
        );
        assert_eq!(
            extract_local_artifact_path("./charts/graph.webp", "ws-1"),
            Some("charts/graph.webp".to_string())
        );
        // Skips source code, other workspaces, traversal, external links, and existing assets.
        for ignored in [
            "intent://local/file/src/main.rs",
            "intent://local/file/README.md",
            "intent://local/other-ws/file/out/shot.png",
            "intent://local/file/../secret.pdf",
            "intent://local/file/.git/config.bin",
            "workspace-asset://ws-1/abc.png",
            "https://example.com/chart.png",
            "/etc/passwd.pdf",
            "intent://local/note/spec",
        ] {
            assert_eq!(
                extract_local_artifact_path(ignored, "ws-1"),
                None,
                "expected {ignored} to be ignored"
            );
        }
    }

    #[test]
    fn validates_mime_and_sniffs_signatures() {
        assert_eq!(
            infer_mime_type("report.pdf", b"%PDF-1.7", None).unwrap(),
            "application/pdf"
        );
        assert_eq!(
            infer_mime_type("blob.unknown", b"\x89PNG\r\n\x1a\nrest", None).unwrap(),
            "image/png"
        );
        assert_eq!(
            infer_mime_type("data.parquet", b"PAR1", None).unwrap(),
            "application/octet-stream"
        );
        assert!(validate_explicit_mime("application/pdf; charset=utf-8").is_err());
        assert!(validate_explicit_mime("not-a-mime").is_err());
        assert_eq!(
            safe_extension_for_asset("data.parquet", "application/octet-stream"),
            ".parquet"
        );
        assert_eq!(safe_extension_for_asset("noext", "application/pdf"), ".pdf");
        assert_eq!(safe_extension_for_asset("Q4.2026", "image/png"), ".png");
        assert_eq!(
            safe_extension_for_asset("fake.png", "application/pdf"),
            ".pdf"
        );
        assert_eq!(
            safe_extension_for_asset("photo.jpeg", "image/jpeg"),
            ".jpeg"
        );
        assert!(parse_fence_open("```code``` see [report](out/report.pdf)").is_none());
        assert!(parse_fence_open("```rust").is_some());
    }

    #[tokio::test]
    async fn file_publish_transfers_remote_binary_and_preserves_metadata() {
        let pdf_bytes = b"%PDF-1.7\nhello remote pdf\n".to_vec();
        let (_dir, svc, ws, agent, _remote) =
            setup_remote_services(vec![("reports/q4.pdf", pdf_bytes.clone())]).await;

        let caller = intent_core::Caller::Agent {
            agent_id: agent.clone(),
        };
        let published = intent_core::with_caller(
            caller.clone(),
            svc.file_publish(
                ws.clone(),
                Some(agent),
                "reports/q4.pdf".to_string(),
                None,
                None,
            ),
        )
        .await
        .unwrap();
        let asset_id = published["assetId"].as_str().unwrap().to_string();
        assert!(
            Path::new(&asset_id)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("pdf")),
            "{asset_id}"
        );
        assert_eq!(
            published["url"],
            json!(format!("workspace-asset://{}/{asset_id}", ws.0))
        );
        assert_eq!(published["originalName"], json!("q4.pdf"));
        assert_eq!(published["mimeType"], json!("application/pdf"));
        assert_eq!(published["size"], json!(pdf_bytes.len()));
        assert_eq!(
            published["markdownLink"],
            json!(format!("[q4.pdf](workspace-asset://{}/{asset_id})", ws.0))
        );

        let read =
            intent_core::with_caller(caller.clone(), svc.read_asset(ws.clone(), asset_id.clone()))
                .await
                .unwrap();
        assert_eq!(read.mime_type, "application/pdf");
        assert_eq!(read.original_name.as_deref(), Some("q4.pdf"));
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(read.data.as_bytes())
            .unwrap();
        assert_eq!(decoded, pdf_bytes);

        let chunk = intent_core::with_caller(
            caller.clone(),
            svc.read_asset_chunk(ws.clone(), asset_id.clone(), 0, 1024),
        )
        .await
        .unwrap();
        assert_eq!(chunk["mimeType"], json!("application/pdf"));
        assert_eq!(chunk["originalName"], json!("q4.pdf"));
        assert_eq!(chunk["size"], json!(pdf_bytes.len()));

        let middle = intent_core::with_caller(
            caller.clone(),
            svc.read_asset_chunk(ws.clone(), asset_id.clone(), 5, 6),
        )
        .await
        .unwrap();
        assert_eq!(middle["bytesRead"], json!(6));
        assert_eq!(middle["size"], json!(pdf_bytes.len()));
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(middle["content"].as_str().unwrap().as_bytes())
                .unwrap(),
            &pdf_bytes[5..11]
        );

        let past_eof = intent_core::with_caller(
            caller,
            svc.read_asset_chunk(ws, asset_id, pdf_bytes.len() as u64 + 10, 64),
        )
        .await
        .unwrap();
        assert_eq!(past_eof["bytesRead"], json!(0));
        assert_eq!(past_eof["content"], json!(""));
    }

    #[tokio::test]
    async fn auto_transfer_rewrites_markdown_video_fences_and_deduplicates() {
        let png = b"\x89PNG\r\n\x1a\nfake-png".to_vec();
        let pdf = b"%PDF-1.7\nfake-pdf".to_vec();
        let mp4 = b"\x00\x00\x00\x18ftypmp42".to_vec();
        let (_dir, svc, ws, agent, remote) = setup_remote_services(vec![
            ("out/shot.png", png),
            ("docs/Q4 #1.pdf", pdf),
            ("out/demo.mp4", mp4),
        ])
        .await;

        let mut blocks = vec![
            json!({
                "type": "text",
                "text": concat!(
                    "See ![Shot](intent://local/file/out/shot.png) and again ![Two](out/shot.png).\n",
                    "Report: [Q4](intent://local/file/docs/Q4%20%231.pdf) and code [lib](intent://local/file/src/lib.rs).\n",
                    "Inline code `![ignored](intent://local/file/out/shot.png)` stays.\n",
                    "```code``` and [InlineTick](intent://local/file/docs/Q4%20%231.pdf) transfers.\n",
                    "```\n![fenced](intent://local/file/out/shot.png)\n```\n",
                    "```ws-block:video\n{\"path\":\"out/demo.mp4\",\"poster\":\"intent://local/file/out/shot.png\"}\n```\n",
                    "Missing: [gone](intent://local/file/out/missing.pdf)\n",
                )
            }),
            json!({
                "type": "video",
                "source": {
                    "kind": "workspace",
                    "url": format!("workspace-file://{}/out/demo.mp4", ws.0),
                    "mimeType": "video/mp4"
                },
                "metadata": {
                    "poster": format!("workspace-file://{}/out/shot.png", ws.0)
                }
            }),
        ];

        svc.rewrite_remote_artifact_links_in_blocks(&ws, &agent, &mut blocks)
            .await;

        let text = blocks[0]["text"].as_str().unwrap();
        assert!(!text.contains("See ![Shot](intent://"), "{text}");
        assert!(!text.contains("![Two](out/shot.png)"), "{text}");
        assert!(!text.contains("Report: [Q4](intent://"), "{text}");
        assert!(
            !text.contains("[InlineTick](intent://"),
            "triple-backtick inline code at line start must not open a fence: {text}"
        );
        assert!(
            text.contains("[lib](intent://local/file/src/lib.rs)"),
            "{text}"
        );
        assert!(
            text.contains("`![ignored](intent://local/file/out/shot.png)`"),
            "{text}"
        );
        assert!(
            text.contains("```\n![fenced](intent://local/file/out/shot.png)\n```"),
            "{text}"
        );
        assert!(
            text.contains("[gone](intent://local/file/out/missing.pdf)"),
            "{text}"
        );
        assert!(
            text.contains(&format!("workspace-asset://{}/", ws.0)),
            "{text}"
        );
        let video_url = blocks[1]["source"]["url"].as_str().unwrap();
        assert!(
            video_url.starts_with(&format!("workspace-asset://{}/", ws.0))
                && Path::new(video_url)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("mp4")),
            "{video_url}"
        );
        let poster_url = blocks[1]["metadata"]["poster"].as_str().unwrap();
        assert!(
            poster_url.starts_with(&format!("workspace-asset://{}/", ws.0))
                && Path::new(poster_url)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("png")),
            "{poster_url}"
        );
        // Each distinct path (3 existing + 1 missing) was read only once thanks to deduplication.
        let reads = remote.reads.lock().unwrap().clone();
        assert_eq!(reads.len(), 4, "unexpected read count: {reads:?}");
        assert_eq!(
            reads
                .iter()
                .filter(|p| p.as_str() == "out/shot.png")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn note_writes_by_remote_agent_auto_transfer_artifacts_while_home_agents_skip() {
        let png = b"\x89PNG\r\n\x1a\nfake-png".to_vec();
        let (_dir, svc, ws, agent, remote) =
            setup_remote_services(vec![("out/shot.png", png)]).await;

        let caller = intent_core::Caller::Agent {
            agent_id: agent.clone(),
        };
        let created = intent_core::with_caller(
            caller.clone(),
            svc.create_note(
                ws.clone(),
                intent_core::NoteCreate {
                    title: "Mockups".to_string(),
                    content: Some(
                        "![Screen](intent://local/file/out/shot.png)\n[Code](intent://local/file/src/app.ts)"
                            .to_string(),
                    ),
                    tags: None,
                    parent_id: None,
                },
                None,
                Some(agent.clone()),
            ),
        )
        .await
        .unwrap();
        assert!(
            created
                .note
                .content
                .contains(&format!("workspace-asset://{}/", ws.0)),
            "{}",
            created.note.content
        );
        assert!(
            created
                .note
                .content
                .contains("[Code](intent://local/file/src/app.ts)"),
            "{}",
            created.note.content
        );
        assert_eq!(remote.reads.lock().unwrap().len(), 1);

        // Moving the agent into the workspace's attached machine home skips auto-transfer.
        let home_id = intent_core::HomeId::new();
        let home = intent_core::WorkspaceHome {
            home_id: home_id.clone(),
            node_id: Some("node-1".into()),
            cloud_machine_id: None,
            name: "Mac".into(),
            state: intent_core::HomeState::Attached,
            since: now_iso(),
            last_backup_at: None,
            backup_warning: false,
            setup: None,
        };
        svc.store.set_workspace_home(&ws, &home).await.unwrap();
        let view = test_remote_view(Some(home_id));
        svc.store
            .set_agent_session_metadata_key_json(
                &ws,
                &agent,
                intent_core::remote_launch::REMOTE_PLACEMENT_METADATA_KEY,
                &serde_json::to_string(&view).unwrap(),
                &now_iso(),
            )
            .await
            .unwrap();
        let added = intent_core::with_caller(
            caller,
            svc.add_to_note(
                ws.clone(),
                created.note.id,
                intent_core::NoteAddInput {
                    content: "![Home](intent://local/file/out/shot.png)".to_string(),
                    heading: None,
                    position: None,
                },
                Some(agent),
            ),
        )
        .await
        .unwrap();
        assert!(
            added
                .new_content
                .contains("![Home](intent://local/file/out/shot.png)"),
            "{}",
            added.new_content
        );
        assert_eq!(remote.reads.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn partial_note_edits_respect_surrounding_markdown_context_and_scope() {
        let pdf_new = b"%PDF-1.7\nnew-report".to_vec();
        let pdf_other = b"%PDF-1.7\nunrelated".to_vec();
        let png = b"\x89PNG\r\n\x1a\nfence-shot".to_vec();
        let (_dir, svc, ws, agent, remote) = setup_remote_services(vec![
            ("out/new.pdf", pdf_new),
            ("out/unrelated.pdf", pdf_other),
            ("out/shot.png", png),
        ])
        .await;

        // Create initial note as a human/local writer so unrelated.pdf stays a raw local link.
        let initial = concat!(
            "Unrelated: [Other](intent://local/file/out/unrelated.pdf)\n",
            "Current: [Report](intent://local/file/out/old.pdf)\n",
            "```markdown\n",
            "Example: ![Before](intent://local/file/out/placeholder.png)\n",
            "```\n",
        );
        let created = intent_core::with_caller(
            intent_core::Caller::Daemon,
            svc.create_note(
                ws.clone(),
                intent_core::NoteCreate {
                    title: "Context".to_string(),
                    content: Some(initial.to_string()),
                    tags: None,
                    parent_id: None,
                },
                None,
                None,
            ),
        )
        .await
        .unwrap();

        let caller = intent_core::Caller::Agent {
            agent_id: agent.clone(),
        };

        // 1. Editing inside an existing fenced code block must NOT transfer or rewrite links.
        let fenced_edit = intent_core::with_caller(
            caller.clone(),
            svc.edit_note(
                ws.clone(),
                created.note.id.clone(),
                intent_core::NoteEditInput {
                    old: "Example: ![Before](intent://local/file/out/placeholder.png)".to_string(),
                    new: "Example: ![After](intent://local/file/out/shot.png)".to_string(),
                },
                Some(agent.clone()),
            ),
        )
        .await
        .unwrap();
        assert!(
            fenced_edit
                .new_content
                .contains("Example: ![After](intent://local/file/out/shot.png)"),
            "{}",
            fenced_edit.new_content
        );
        assert!(remote.reads.lock().unwrap().is_empty());

        // 2. Replacing only a link destination via edit_note must transfer & rewrite that link
        // while leaving the unrelated link elsewhere in the note untouched.
        let dest_edit = intent_core::with_caller(
            caller.clone(),
            svc.edit_note(
                ws.clone(),
                created.note.id.clone(),
                intent_core::NoteEditInput {
                    old: "old.pdf".to_string(),
                    new: "new.pdf".to_string(),
                },
                Some(agent.clone()),
            ),
        )
        .await
        .unwrap();
        assert!(
            dest_edit
                .new_content
                .contains(&format!("Current: [Report](workspace-asset://{}/", ws.0)),
            "{}",
            dest_edit.new_content
        );
        assert!(
            dest_edit
                .new_content
                .contains("Unrelated: [Other](intent://local/file/out/unrelated.pdf)"),
            "{}",
            dest_edit.new_content
        );
        assert_eq!(remote.reads.lock().unwrap().as_slice(), &["out/new.pdf"]);

        // 3. edit_note_lines inside an existing fenced code block must NOT transfer or rewrite.
        let fenced_lines = intent_core::with_caller(
            caller.clone(),
            svc.edit_note_lines(
                ws.clone(),
                created.note.id.clone(),
                intent_core::NoteEditLinesInput {
                    start: 4,
                    end: 4,
                    content: "Example: ![LineEdit](intent://local/file/out/shot.png)".to_string(),
                },
                Some(agent.clone()),
            ),
        )
        .await
        .unwrap();
        assert!(
            fenced_lines
                .new_content
                .contains("Example: ![LineEdit](intent://local/file/out/shot.png)"),
            "{}",
            fenced_lines.new_content
        );
        assert_eq!(remote.reads.lock().unwrap().as_slice(), &["out/new.pdf"]);

        // 4. edit_note_lines outside fences transfers the edited link without touching unrelated.pdf.
        let outside_lines = intent_core::with_caller(
            caller,
            svc.edit_note_lines(
                ws.clone(),
                created.note.id,
                intent_core::NoteEditLinesInput {
                    start: 2,
                    end: 2,
                    content: "Updated: ![Shot](intent://local/file/out/shot.png)".to_string(),
                },
                Some(agent),
            ),
        )
        .await
        .unwrap();
        assert!(
            outside_lines
                .new_content
                .contains(&format!("Updated: ![Shot](workspace-asset://{}/", ws.0)),
            "{}",
            outside_lines.new_content
        );
        assert!(
            outside_lines
                .new_content
                .contains("Unrelated: [Other](intent://local/file/out/unrelated.pdf)"),
            "{}",
            outside_lines.new_content
        );
        assert_eq!(
            remote.reads.lock().unwrap().as_slice(),
            &["out/new.pdf", "out/shot.png"]
        );
    }
}
