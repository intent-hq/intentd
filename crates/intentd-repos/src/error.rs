//! Typed API errors and structured JSON error responses matching
//! `docs/protocol/09-error-codes.md` (R1).

use hyper::StatusCode;
use serde::Serialize;
use serde_json::{json, Value};
use thiserror::Error;

/// Which tenant quota was exceeded (`"bytes"` or `"count"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum QuotaLimitKind {
    Bytes,
    Count,
}

/// Which forge operation timed out (`"fetch"` or `"push"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ForgeOperation {
    Fetch,
    Push,
}

/// Errors returned by the `intentd-repos` internal HTTP/2 API.
#[derive(Debug, Error)]
pub enum ApiError {
    /// Repository or resource not found in the requested tenant's scope.
    #[error("not found: {0}")]
    NotFound(String),

    /// Caller's tenant lease epoch is stale (holder lost the tenant lease).
    #[error("fenced: {0}")]
    Fenced(String),

    /// Compare-and-swap precondition failed on one ref.
    #[error("ref conflict on {name}")]
    RefConflict {
        name: String,
        expected: Option<String>,
        actual: Option<String>,
    },

    /// Repository exceeds the per-repository size limit at registration (5 GiB default).
    #[error("repository size {size_bytes} bytes exceeds limit {limit_bytes} bytes")]
    RepositoryTooLarge { size_bytes: u64, limit_bytes: u64 },

    /// Tenant exceeded stored-bytes or repository-count quota.
    #[error("repository quota ({limit:?}) exceeded: {current} / {max}")]
    RepositoryQuota {
        limit: QuotaLimitKind,
        current: u64,
        max: u64,
    },

    /// Initial clone exceeded the clone timeout (10 min default).
    #[error("repository clone timed out after {timeout_seconds}s")]
    RepositoryCloneTimeout { timeout_seconds: u64 },

    /// Forge fetch or push exceeded the operation timeout (5 min default).
    #[error("repository {operation:?} timed out after {timeout_seconds}s")]
    RepositoryTimeout {
        operation: ForgeOperation,
        timeout_seconds: u64,
    },

    /// Per-tenant concurrent git operation limit reached and wait bound expired.
    #[error("repository busy: tenant limit {limit} reached after waiting {waited_ms}ms")]
    RepositoryBusy { limit: usize, waited_ms: u64 },

    /// Backing object storage (S3) or service dependency is transiently unavailable.
    #[error("repository unavailable: {0}")]
    RepositoryUnavailable(String),

    /// Clone URL policy refusal or cloud-managed policy refusal.
    #[error("cloud-managed policy refusal: {0}")]
    CloudManaged(String),

    /// Malformed request parameters, headers, or JSON body.
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// Unexpected internal error.
    #[error("internal error: {0}")]
    Internal(String),
}

impl ApiError {
    /// HTTP status code for this error.
    #[must_use]
    pub const fn status_code(&self) -> StatusCode {
        match self {
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::Fenced(_) | Self::RefConflict { .. } => StatusCode::CONFLICT,
            Self::RepositoryTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            Self::RepositoryQuota { .. } | Self::CloudManaged(_) => StatusCode::FORBIDDEN,
            Self::RepositoryCloneTimeout { .. } | Self::RepositoryTimeout { .. } => {
                StatusCode::GATEWAY_TIMEOUT
            }
            Self::RepositoryBusy { .. } => StatusCode::TOO_MANY_REQUESTS,
            Self::RepositoryUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::InvalidInput(_) => StatusCode::BAD_REQUEST,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Canonical wire error code string (`docs/protocol/09-error-codes.md`).
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::NotFound(_) => "not-found",
            Self::Fenced(_) => "fenced",
            Self::RefConflict { .. } => "ref-conflict",
            Self::RepositoryTooLarge { .. } => "repository-too-large",
            Self::RepositoryQuota { .. } => "repository-quota",
            Self::RepositoryCloneTimeout { .. } => "repository-clone-timeout",
            Self::RepositoryTimeout { .. } => "repository-timeout",
            Self::RepositoryBusy { .. } => "repository-busy",
            Self::RepositoryUnavailable(_) => "repository-unavailable",
            Self::CloudManaged(_) => "cloud-managed",
            Self::InvalidInput(_) => "invalid-input",
            Self::Internal(_) => "internal",
        }
    }

    /// Structured `data` payload matching `docs/protocol/09-error-codes.md`.
    #[must_use]
    pub fn data(&self) -> Value {
        match self {
            Self::RepositoryTooLarge {
                size_bytes,
                limit_bytes,
            } => json!({
                "code": self.code(),
                "sizeBytes": size_bytes,
                "limitBytes": limit_bytes,
            }),
            Self::RepositoryQuota {
                limit,
                current,
                max,
            } => json!({
                "code": self.code(),
                "limit": limit,
                "current": current,
                "max": max,
            }),
            Self::RepositoryCloneTimeout { timeout_seconds } => json!({
                "code": self.code(),
                "timeoutSeconds": timeout_seconds,
            }),
            Self::RepositoryTimeout {
                operation,
                timeout_seconds,
            } => json!({
                "code": self.code(),
                "operation": operation,
                "timeoutSeconds": timeout_seconds,
            }),
            Self::RepositoryBusy { limit, waited_ms } => json!({
                "code": self.code(),
                "limit": limit,
                "waitedMs": waited_ms,
                "retryable": true,
            }),
            Self::RepositoryUnavailable(_) => json!({
                "code": self.code(),
                "retryable": true,
            }),
            Self::CloudManaged(detail) => json!({
                "code": self.code(),
                "detail": detail,
            }),
            Self::RefConflict {
                name,
                expected,
                actual,
            } => json!({
                "code": self.code(),
                "name": name,
                "expected": expected,
                "actual": actual,
            }),
            Self::NotFound(_) | Self::Fenced(_) | Self::InvalidInput(_) | Self::Internal(_) => {
                json!({
                    "code": self.code(),
                })
            }
        }
    }

    /// Full JSON error envelope returned in HTTP responses.
    #[must_use]
    pub fn to_json_body(&self) -> Value {
        // Never leak internal error details to callers.
        let message = match self {
            Self::Internal(_) => "internal error".to_owned(),
            other => other.to_string(),
        };
        json!({
            "error": self.code(),
            "message": message,
            "data": self.data(),
        })
    }
}
