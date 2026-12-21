//! Errors returned by [`crate::ObjectStore`] implementations, [`crate::TenantStore`],
//! and key builders.

use thiserror::Error;

/// Result alias using [`ObjectStoreError`].
pub type Result<T> = std::result::Result<T, ObjectStoreError>;

/// Errors from object store operations.
#[derive(Debug, Error)]
pub enum ObjectStoreError {
    /// A tenant ID, segment, or key failed safety validation.
    #[error("invalid object key component: {0}")]
    InvalidKey(String),

    /// A [`crate::TenantStore`] was asked to operate on a key or prefix belonging
    /// to a different tenant.
    #[error("cross-tenant access refused: handle is bound to {expected}, got key for {actual}")]
    CrossTenantAccess {
        /// Tenant bound to the [`crate::TenantStore`] handle.
        expected: String,
        /// Tenant present in the rejected key or prefix.
        actual: String,
    },

    /// The requested object does not exist.
    #[error("object not found: {key}")]
    NotFound {
        /// The validated object key that was not found.
        key: String,
    },

    /// A conditional put (`If-None-Match: *` or `If-Match: <etag>`) failed its precondition.
    #[error("precondition failed for {key}: {message}")]
    PreconditionFailed {
        /// Object key.
        key: String,
        /// Backend failure reason.
        message: String,
    },

    /// A requested byte range is invalid or unsatisfiable for the object size.
    #[error("invalid byte range for {key}: {message}")]
    InvalidRange {
        /// Object key.
        key: String,
        /// Reason the range is invalid.
        message: String,
    },

    /// The operation is not supported by this backend (for example `presign_get`
    /// on [`crate::FsObjectStore`]).
    #[error("unsupported object store operation: {0}")]
    Unsupported(String),

    /// A SHA-256 checksum or content-length mismatch was detected.
    #[error("checksum mismatch for {key}: expected {expected}, got {actual}")]
    ChecksumMismatch {
        /// Object key.
        key: String,
        /// Expected digest or length.
        expected: String,
        /// Observed digest or length.
        actual: String,
    },

    /// Per-tenant STS `AssumeRole` failed.
    #[error("STS AssumeRole failed for tenant {tenant}: {message}")]
    Sts {
        /// Tenant whose scoped session could not be assumed.
        tenant: String,
        /// Underlying failure message.
        message: String,
    },

    /// The backing object store is temporarily unreachable or returned a 5xx error.
    #[error("object store unavailable: {0}")]
    Unavailable(String),

    /// Local I/O error reading a payload file or writing a destination file.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Any other backend error.
    #[error("object store error: {0}")]
    Backend(String),
}
