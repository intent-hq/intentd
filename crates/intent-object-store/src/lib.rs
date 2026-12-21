//! General per-tenant object store with filesystem and S3 backends.
//!
//! Used by the cloud repository service (`intentd-repos`) for Git packfiles
//! (see [`packs`]) and by cloud server features (attachments, note assets, etc.).
//!
//! Server-only: the desktop `intentd` binary must never link this crate
//! (enforced by `tests/desktop_isolation.rs`).

pub mod error;
pub mod fs;
pub mod key;
pub mod packs;
pub mod s3;
pub mod store;

pub use error::{ObjectStoreError, Result};
pub use fs::FsObjectStore;
pub use key::{KeyPrefix, ObjectKey, ObjectKind, TenantId, TenantKeyBuilder};
pub use s3::{S3ObjectStore, S3ObjectStoreConfig, StaticCredentials, TenantRoleConfig};
pub use store::{
    download_parallel_bytes, download_parallel_stream, download_parallel_to_file, BoxByteStream,
    ByteRange, GetResponse, ListOptions, ListPage, ListedObject, ObjectMeta, ObjectStore,
    ParallelDownloadConfig, PresignedUrl, PutBody, PutCondition, PutOptions, PutResult,
    TenantStore,
};
