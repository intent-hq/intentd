//! Typed errors for the repository engine.

use intent_object_store::ObjectStoreError;
use thiserror::Error;

use crate::ref_store::RefConflict;

/// Result alias using [`EngineError`].
pub type Result<T> = std::result::Result<T, EngineError>;

/// Which tenant repository quota was exceeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaKind {
    /// Repository count per tenant.
    Count,
    /// Stored pack bytes across all repositories for the tenant.
    Bytes,
}

impl std::fmt::Display for QuotaKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Count => f.write_str("count"),
            Self::Bytes => f.write_str("bytes"),
        }
    }
}

/// Errors returned by [`crate::RepoEngine`], [`crate::RepoCache`], and [`crate::RefStore`].
#[derive(Debug, Error)]
pub enum EngineError {
    /// Repository or object was not found in the tenant's scope.
    #[error("not found: {0}")]
    NotFound(String),

    /// Caller's tenant-lease epoch is stale (holder lost the tenant lease).
    #[error("fenced: {0}")]
    Fenced(String),

    /// Maintenance lease was lost before committing metadata.
    #[error("lease lost: {0}")]
    LeaseLost(String),

    /// Tenant repository count or stored-bytes quota exceeded.
    #[error("repository {kind} quota exceeded (current: {current})")]
    QuotaExceeded { kind: QuotaKind, current: u64 },

    /// One or more refs failed their compare-and-swap precondition.
    #[error("ref conflict on {}: expected {:?}, actual {:?}", .0.name, .0.expected, .0.actual)]
    RefConflict(RefConflict),

    /// A ref update was rejected by the session's [`intent_git::node_git::ReceiveRefPolicy`].
    #[error("ref policy refused {ref_name}: {reason}")]
    PolicyRefused { ref_name: String, reason: String },

    /// `git clone --mirror` exceeded the configured clone time limit.
    #[error("repository clone timed out: {0}")]
    CloneTimeout(String),

    /// `git fetch` or `git push` to the forge exceeded the configured forge timeout.
    #[error("repository forge operation timed out: {0}")]
    ForgeTimeout(String),

    /// Invalid parameters or ref/URL validation failure.
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// A git subprocess exited with an error.
    #[error("git failed: {0}")]
    GitFailed(String),

    /// Underlying object store error.
    #[error("object store: {0}")]
    ObjectStore(#[from] ObjectStoreError),

    /// Local filesystem I/O error.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    /// Unexpected internal error.
    #[error("internal: {0}")]
    Internal(String),
}
