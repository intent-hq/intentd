//! Central repository service git engine (A3d-R5).
//!
//! Runs git operations for cloud tenants against immutable packfiles stored in
//! [`intent_object_store`] and refs/pack metadata stored behind [`RefStore`]:
//! - Local replica pack cache with LRU eviction under a disk budget ([`RepoCache`]).
//! - Per-session scratch repositories with `objects/info/alternates` pointing at
//!   the cache and only the session's visible refs populated.
//! - `upload_pack` and `receive_pack` with the typed [`ReceiveRefPolicy`] from
//!   `intent-git` and an atomic `pre-receive` step that packs quarantined objects,
//!   uploads them to the object store, and commits refs + pack metadata in one
//!   fenced transaction.
//! - `ensure` (`git clone --mirror` under a clone timeout), `fetch` (5 s
//!   per-repository coalescing), and `push_to_forge` (with expected remote head),
//!   passing tokens only through the env-backed credential helper.

pub mod cache;
pub mod engine;
pub mod error;
pub mod git_exec;
#[cfg(feature = "postgres")]
pub mod postgres_store;
pub mod pre_receive;
pub mod ref_store;
pub mod scratch;

pub use cache::{CacheLease, RepoCache};
pub use engine::{
    EngineConfig, EnsureRequest, EnsureResponse, ExpectedRemoteHead, FetchRequest, FetchResult,
    PushToForgeRequest, PushToForgeResult, ReceivePackRequest, ReceivePackResult, RepoEngine,
    UploadPackRequest,
};
pub use error::{EngineError, QuotaKind, Result};
pub use intent_git::node_git::{ReceiveRefAllow, ReceiveRefPolicy, MAX_RECEIVE_BYTES};
#[cfg(feature = "postgres")]
pub use postgres_store::PostgresRefStore;
pub use ref_store::{
    CommitPushOutcome, CreateRepoWithStateOutcome, EnsureRepository, EnsureRepositoryOutcome,
    InMemoryRefStore, InsertPackOutcome, NewRepositoryPack, RefConflict, RefExpectation, RefStore,
    RefUpdate, RefUpdateOutcome, RepositoryPackRecord, RepositoryRecord, RepositoryState,
};
