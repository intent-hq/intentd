//! Native binary HTTP `Range` media streaming domain types and security
//! predicates (PROTOCOL §1.5, §2.8, §5.9; `mediaStream: 1`).

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::Result;

/// Maximum byte size served by binary media streaming (2 GiB).
/// Decoupled from buffered RPC limits because bytes stream in bounded chunks.
pub const MAX_MEDIA_STREAM_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Default media ticket lifetime in seconds (15 minutes).
pub const MEDIA_TICKET_TTL_SECS: u64 = 15 * 60;

/// Structured JSON-RPC `error.data.code` for disallowed MIME types.
pub const UNSUPPORTED_MEDIA_TYPE_CODE: &str = "unsupported-media-type";

/// Strict safe-media MIME allowlist served by `/media/<ticket>` and `/node/media`.
/// Active formats (`image/svg+xml`, `text/html`, `application/xhtml+xml`, etc.)
/// are deliberately excluded.
pub const ALLOWED_MEDIA_MIME_TYPES: &[&str] = &[
    "image/png",
    "image/jpeg",
    "image/gif",
    "image/webp",
    "video/mp4",
    "video/webm",
];

/// Domain tag mixed into keyring-derived HMAC keys for media tickets.
pub const MEDIA_TICKET_KEY_DOMAIN: &str = "intent-media-ticket-v1";

/// Whether `mime` (trimmed, ASCII-lowercased, parameters stripped) is in
/// [`ALLOWED_MEDIA_MIME_TYPES`].
#[must_use]
pub fn is_allowed_media_mime(mime: &str) -> bool {
    let base = mime.split(';').next().unwrap_or(mime).trim();
    ALLOWED_MEDIA_MIME_TYPES
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(base))
}

/// Canonical allowlisted MIME type inferred from a filename/path extension, or
/// `None` when the extension is not an allowlisted safe media format.
#[must_use]
pub fn media_mime_from_extension(path: &str) -> Option<&'static str> {
    let ext = path.rsplit('.').next()?;
    if ext.len() == path.len() {
        return None;
    }
    match ext.to_ascii_lowercase().as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "mp4" => Some("video/mp4"),
        "webm" => Some("video/webm"),
        _ => None,
    }
}

/// Guard against active HTML/SVG/XML documents disguised with a safe extension
/// (e.g. an SVG renamed to `.png` or `.mp4`). Inspects leading bytes after
/// stripping an optional UTF-8 BOM and ASCII whitespace.
#[must_use]
pub fn has_active_content_signature(prefix: &[u8]) -> bool {
    const SIGNATURES: &[&[u8]] = &[
        b"<svg",
        b"<!doctype",
        b"<html",
        b"<?xml",
        b"<script",
        b"<iframe",
        b"<head",
        b"<body",
    ];
    let bytes = prefix.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(prefix);
    let trimmed = match bytes.iter().position(|b| !b.is_ascii_whitespace()) {
        Some(idx) => &bytes[idx..],
        None => return false,
    };
    SIGNATURES.iter().any(|sig| {
        trimmed
            .get(..sig.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(sig))
    })
}

/// Resource selector accepted by `media.mintTicket`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum MediaSource {
    File {
        path: String,
        #[serde(rename = "gitRootId", default, skip_serializing_if = "Option::is_none")]
        git_root_id: Option<String>,
    },
    Asset {
        #[serde(rename = "assetId")]
        asset_id: String,
    },
}

/// Inclusive byte range `[start, end_inclusive]` requested from a media source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaStreamRange {
    pub start: u64,
    pub end_inclusive: u64,
}

impl MediaStreamRange {
    #[must_use]
    pub const fn len(self) -> u64 {
        self.end_inclusive
            .saturating_sub(self.start)
            .saturating_add(1)
    }

    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.end_inclusive < self.start
    }
}

/// Validated metadata for a streamable workspace file or note asset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaStreamMeta {
    pub mime_type: String,
    pub size: u64,
    pub etag: String,
    pub immutable: bool,
    pub canonical_resource: String,
}

/// Opened media stream backing an HTTP `GET`/`HEAD /media/<ticket>` reply.
pub enum MediaOpen {
    /// Local regular file ready for async seek + bounded-chunk disk streaming.
    LocalFile {
        path: PathBuf,
        meta: MediaStreamMeta,
    },
    /// Streaming byte source (S3 `get_range`, remote executor `/node/media`, or
    /// `homeCall` fallback). `stream` is `None` for `HEAD` or 0-byte bodies.
    Stream {
        meta: MediaStreamMeta,
        stream: Option<mpsc::Receiver<Result<Vec<u8>>>>,
    },
}

impl MediaOpen {
    #[must_use]
    pub fn meta(&self) -> &MediaStreamMeta {
        match self {
            Self::LocalFile { meta, .. } | Self::Stream { meta, .. } => meta,
        }
    }
}

/// Construct a deterministic quoted `ETag` for a mutable file from its mtime
/// (Unix seconds + nanos) and byte length.
#[must_use]
pub fn file_etag(mtime_secs: u64, mtime_nanos: u32, size: u64) -> String {
    format!("\"{mtime_secs:x}-{mtime_nanos:x}-{size:x}\"")
}

/// Construct a deterministic quoted `ETag` for an immutable saved note asset.
#[must_use]
pub fn asset_etag(asset_id: &str, size: u64) -> String {
    format!("\"asset-{asset_id}-{size:x}\"")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mime_allowlist_accepts_safe_media_and_rejects_active_types() {
        for ok in [
            "image/png",
            "IMAGE/JPEG",
            "image/gif; charset=binary",
            "image/webp",
            "video/mp4",
            "video/webm",
        ] {
            assert!(is_allowed_media_mime(ok), "expected allowed: {ok}");
        }
        for bad in [
            "image/svg+xml",
            "text/html",
            "application/xhtml+xml",
            "application/javascript",
            "application/pdf",
            "application/octet-stream",
            "",
        ] {
            assert!(!is_allowed_media_mime(bad), "expected rejected: {bad}");
        }
    }

    #[test]
    fn active_content_signature_catches_disguised_html_and_svg() {
        assert!(has_active_content_signature(b"<svg xmlns='...'>"));
        assert!(has_active_content_signature(b"  \n\t<!DOCTYPE html>"));
        assert!(has_active_content_signature(
            b"\xEF\xBB\xBF<?xml version=\"1.0\"?><svg/>"
        ));
        assert!(has_active_content_signature(b"<SCRIPT>alert(1)</SCRIPT>"));
        assert!(!has_active_content_signature(b"\x89PNG\r\n\x1a\n"));
        assert!(!has_active_content_signature(b"\x00\x00\x00\x18ftypmp42"));
        assert!(!has_active_content_signature(b"\x1A\x45\xDF\xA3"));
    }
}
