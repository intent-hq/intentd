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
pub mod jobs;
pub mod maintenance;
#[cfg(feature = "postgres")]
pub mod postgres_store;
pub mod pre_receive;
pub mod ref_store;
pub mod remote_url;
pub mod scratch;

pub use cache::{CacheLease, RepoCache};
pub use engine::{
    EngineConfig, EnsureRequest, EnsureResponse, ExpectedRemoteHead, FetchRequest, FetchResult,
    ImportBundleRequest, ImportBundleResponse, PushToForgeRequest, PushToForgeResult,
    ReceivePackRequest, ReceivePackResult, RepoEngine, TenantEgressPolicyResolver,
    UploadPackRequest,
};
pub use error::{EngineError, QuotaKind, Result};
pub use intent_git::node_git::{ReceiveRefAllow, ReceiveRefPolicy, MAX_RECEIVE_BYTES};
pub use intent_git::RefName;
pub use maintenance::{
    needs_full_repack, needs_full_repack_now, needs_geometric_compaction, parse_repo_pack_key,
    select_packs_for_geometric_compaction, CompactionConfig, CompactionReport, FullRepackReport,
    RetentionConfig, TenantDeletionReport, DEFAULT_FULL_REPACK_INTERVAL, DEFAULT_GEOMETRIC_FACTOR,
    DEFAULT_MAX_LIVE_PACKS, DEFAULT_ORPHAN_MIN_AGE, DEFAULT_RETIRED_PACK_BATCH_LIMIT,
    DEFAULT_RETIRED_PACK_RETENTION, DEFAULT_SMALL_PACK_BUDGET_BYTES,
    DEFAULT_SMALL_PACK_THRESHOLD_BYTES, DEFAULT_UNUSED_REPO_RETENTION,
};
#[cfg(feature = "postgres")]
pub use postgres_store::PostgresRefStore;
pub use ref_store::{
    CommitPushOutcome, CreateRepoWithStateOutcome, EnsureRepository, EnsureRepositoryOutcome,
    InMemoryRefStore, InsertPackOutcome, NewRepositoryPack, PlacedTenant, RefConflict,
    RefExpectation, RefStore, RefUpdate, RefUpdateOutcome, RepoLease, RepositoryPackRecord,
    RepositoryRecord, RepositoryState,
};
pub use remote_url::{ImportRemoteUrl, RemoteUrlError, ValidatedRemoteUrl};
