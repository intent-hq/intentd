//! Two-component end-to-end tests for A3d-R7a (`intentd-server` + `intentd-repos`
//! + Postgres + MinIO):
//!
//! 1. Cloud tenant without `INTENTD_REPOS_URL` refuses repository workspaces
//!    with `cloud-managed` (fail closed, no local fallback).
//! 2. `DoD` test: cloud tenant with a home creates a workspace (registers repo in
//!    `intentd-repos`, no clone/mirror on server), home fetches & pushes a new
//!    commit, an agent fetches its base, discard sink works in memory, delete
//!    prunes workspace refs, and nothing under the server's `workspaces_root`
//!    holds repository data.
//! 3. Stale tenant-lease epoch is fenced by `intentd-repos`.
//! 4. Self-hosted tenant keeps `LocalRepositoryHost` (`holds_local_mirror() == true`).
//!
//! Needs `--features postgres` and `INTENT_STORE_TEST_PG_URL`; skipped without
//! the URL unless `INTENT_STORE_REQUIRE_PG=1`. S3/MinIO skips only when `minio`
//! is absent and `INTENTD_REQUIRE_MINIO != 1`.

#![cfg(all(unix, feature = "postgres"))]

mod common;
mod lease_timing;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use intent_core::placement::{AgentPlacement, PlatformAvailability};
use intent_core::remote_launch::{RemoteLaunchNeeds, RemoteLaunchRequest, RemotePlacementView};
use intent_core::{
    with_caller, BoxFuture, Caller, Error, HomeId, HomeState, Result, SecretStore as _, TenantKind,
    WorkspaceApi as _, WorkspaceCreate, WorkspaceHome, WorkspaceId,
};
use intent_git::node_git::{cloud_repo_path, is_cloud_sink_path, AgentRemote, GitServiceSession};
use intent_git::ref_storage::RefExpect;
use intent_object_store::{
    FsObjectStore, ListOptions, ObjectKind, ObjectStore, S3ObjectStore, S3ObjectStoreConfig,
    StaticCredentials, TenantId as ObjTenantId, TenantKeyBuilder,
};
use intent_repo_engine::ref_store::{OffsetDateTime, RepositoryRefRecord};
use intent_repo_engine::{
    CommitPushOutcome, CreateRepoWithStateOutcome, EngineConfig, EngineError, EnsureRepository,
    EnsureRepositoryOutcome, InsertPackOutcome, NewRepositoryPack, PlacedTenant, RefConflict,
    RefExpectation, RefStore, RefUpdate, RefUpdateOutcome, RepoEngine, RepoLease,
    RepositoryPackRecord, RepositoryRecord, RepositoryState,
};
use intent_services::feature_api::feature_ports::{RemoteLaunchPort, RemoteRuntime};
use intent_services::feature_api::RepositoryHost as _;
use intent_services::retention::TenantSweepTiming;
use intent_services::Services;
use intent_store::postgres::{
    self as pg, add_tenant_placement, PgPool, PlacementKind, RepositoryStore, SecretKeyring,
    TenantId as PgTenantId, LEASE_TTL,
};
use intent_store::OrchestratorOnly;
use intentd_repos::api::{serve_internal_h2, ReposApiState, ReposBackend};
use intentd_repos::backend::EngineBackend;
use intentd_repos::config::LimitsConfig;
use intentd_repos::metrics::ReposMetrics;
use intentd_repos::tls::{repos_tls_config, PEER_ROLE_REPOS, PEER_ROLE_SERVER};
use intentd_server::listen::{
    INTERNAL_CA_ENV, INTERNAL_CERT_ENV, INTERNAL_KEY_ENV, INTERNAL_PORT_ENV,
};
use intentd_server::repos::{
    InProcessReposConfig, InProcessReposTransport, ReposServiceClient, ReposServiceHost,
    ReposTransport, REPOS_URL_ENV,
};
use intentd_server::serve::{
    serve_replica_with_kind_and_repos_transport, serve_tenant_with_kind_and_repos,
    serve_tenant_with_kind_and_repos_transport, ReplicaTiming,
};
use lease_timing::{lease_timing, short_lease};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;

/// Thin Postgres [`RefStore`] adapter over [`RepositoryStore`] so this test
/// compiles under `cargo nextest run -p intentd-server --features postgres`
/// without requiring `intent-repo-engine/postgres` on the CLI.
#[derive(Clone)]
struct PgRefStore(RepositoryStore);

impl PgRefStore {
    fn tenant(t: &ObjTenantId) -> intent_repo_engine::Result<PgTenantId> {
        PgTenantId::new(t.as_str()).map_err(|e| EngineError::InvalidInput(e.to_string()))
    }
    fn map_err(e: Error) -> EngineError {
        match e {
            Error::NotFound(m) => EngineError::NotFound(m),
            Error::NotOwner(m) => EngineError::Fenced(m),
            Error::InvalidParams(m) => EngineError::InvalidInput(m),
            other => EngineError::Internal(other.to_string()),
        }
    }
    fn map_repo(r: pg::RepositoryRecord) -> RepositoryRecord {
        RepositoryRecord {
            tenant_id: r.tenant_id,
            repo_id: r.repo_id,
            provider: r.provider,
            host: r.host,
            owner: r.owner,
            name: r.name,
            hub_key: r.hub_key,
            remote_url: r.remote_url,
            default_branch: r.default_branch,
            bytes_stored: r.bytes_stored,
            state: match r.state {
                pg::RepositoryState::Ready => RepositoryState::Ready,
                pg::RepositoryState::Deleting => RepositoryState::Deleting,
            },
            created_at: r.created_at,
            last_full_repack_at: r.last_full_repack_at,
            unused_since: r.unused_since,
        }
    }
    fn map_lease(l: pg::RepoLease) -> RepoLease {
        RepoLease {
            lease_id: l.lease_id,
            tenant_id: l.tenant_id,
            scope: l.scope,
            key: l.key,
            holder: l.holder,
            token: l.token,
        }
    }
    fn to_pg_lease(l: &RepoLease) -> pg::RepoLease {
        pg::RepoLease {
            lease_id: l.lease_id.clone(),
            tenant_id: l.tenant_id.clone(),
            scope: l.scope.clone(),
            key: l.key.clone(),
            holder: l.holder.clone(),
            token: l.token,
        }
    }
    fn map_pack(p: pg::RepositoryPackRecord) -> RepositoryPackRecord {
        RepositoryPackRecord {
            tenant_id: p.tenant_id,
            repo_id: p.repo_id,
            pack_sha: p.pack_sha,
            bytes: p.bytes,
            objects: p.objects,
            generation: p.generation,
            created_at: p.created_at,
            retired_at: p.retired_at,
        }
    }
    fn map_ref(r: pg::RepositoryRefRecord) -> RepositoryRefRecord {
        RepositoryRefRecord {
            tenant_id: r.tenant_id,
            repo_id: r.repo_id,
            name: r.name,
            target: r.target,
            updated_at: r.updated_at,
        }
    }
    fn to_pg_ensure(i: &EnsureRepository) -> pg::EnsureRepository {
        pg::EnsureRepository {
            repo_id: i.repo_id.clone(),
            provider: i.provider.clone(),
            host: i.host.clone(),
            owner: i.owner.clone(),
            name: i.name.clone(),
            hub_key: i.hub_key.clone(),
            remote_url: i.remote_url.clone(),
            default_branch: i.default_branch.clone(),
        }
    }
    fn to_pg_pack(p: &NewRepositoryPack) -> pg::NewRepositoryPack {
        pg::NewRepositoryPack {
            pack_sha: p.pack_sha.clone(),
            bytes: p.bytes,
            objects: p.objects,
            generation: p.generation,
        }
    }
    fn to_pg_update(u: &RefUpdate) -> pg::RefUpdate {
        pg::RefUpdate {
            name: u.name.clone(),
            expected: match &u.expected {
                RefExpectation::Absent => pg::RefExpectation::Absent,
                RefExpectation::Exact(v) => pg::RefExpectation::Exact(v.clone()),
                RefExpectation::Any => pg::RefExpectation::Any,
            },
            new_target: u.new_target.clone(),
        }
    }
    fn map_conflict(c: pg::RefConflict) -> RefConflict {
        RefConflict {
            name: c.name,
            expected: match c.expected {
                pg::RefExpectation::Absent => RefExpectation::Absent,
                pg::RefExpectation::Exact(v) => RefExpectation::Exact(v),
                pg::RefExpectation::Any => RefExpectation::Any,
            },
            actual: c.actual,
        }
    }
}

#[async_trait]
impl RefStore for PgRefStore {
    async fn ensure_repository(
        &self,
        tenant: &ObjTenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
    ) -> intent_repo_engine::Result<EnsureRepositoryOutcome> {
        let t = Self::tenant(tenant)?;
        match self
            .0
            .ensure_repository(&t, &Self::to_pg_ensure(input), max_repos)
            .await
            .map_err(Self::map_err)?
        {
            pg::EnsureRepositoryOutcome::Created(r) => {
                Ok(EnsureRepositoryOutcome::Created(Self::map_repo(r)))
            }
            pg::EnsureRepositoryOutcome::Existing(r) => {
                Ok(EnsureRepositoryOutcome::Existing(Self::map_repo(r)))
            }
            pg::EnsureRepositoryOutcome::QuotaExceeded { active_repos } => {
                Ok(EnsureRepositoryOutcome::QuotaExceeded { active_repos })
            }
        }
    }

    async fn get_repository(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
    ) -> intent_repo_engine::Result<Option<RepositoryRecord>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .get_repository(&t, repo_id)
            .await
            .map_err(Self::map_err)?
            .map(Self::map_repo))
    }

    async fn get_repository_by_hub_key(
        &self,
        tenant: &ObjTenantId,
        hub_key: &str,
    ) -> intent_repo_engine::Result<Option<RepositoryRecord>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .get_repository_by_hub_key(&t, hub_key)
            .await
            .map_err(Self::map_err)?
            .map(Self::map_repo))
    }

    async fn list_live_packs(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
    ) -> intent_repo_engine::Result<Vec<RepositoryPackRecord>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .list_live_packs(&t, repo_id)
            .await
            .map_err(Self::map_err)?
            .into_iter()
            .map(Self::map_pack)
            .collect())
    }

    async fn insert_pack(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
        pack: &NewRepositoryPack,
        max_bytes: Option<u64>,
    ) -> intent_repo_engine::Result<InsertPackOutcome> {
        let t = Self::tenant(tenant)?;
        match self
            .0
            .insert_pack(&t, repo_id, &Self::to_pg_pack(pack), max_bytes)
            .await
            .map_err(Self::map_err)?
        {
            pg::InsertPackOutcome::Inserted(p) => {
                Ok(InsertPackOutcome::Inserted(Self::map_pack(p)))
            }
            pg::InsertPackOutcome::AlreadyExists(p) => {
                Ok(InsertPackOutcome::AlreadyExists(Self::map_pack(p)))
            }
            pg::InsertPackOutcome::QuotaExceeded { used_bytes } => {
                Ok(InsertPackOutcome::QuotaExceeded { used_bytes })
            }
        }
    }

    async fn list_refs_by_prefix(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
        prefix: &str,
    ) -> intent_repo_engine::Result<Vec<RepositoryRefRecord>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .list_refs_by_prefix(&t, repo_id, prefix)
            .await
            .map_err(Self::map_err)?
            .into_iter()
            .map(Self::map_ref)
            .collect())
    }

    async fn update_refs(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        updates: &[RefUpdate],
    ) -> intent_repo_engine::Result<RefUpdateOutcome> {
        let t = Self::tenant(tenant)?;
        let pg_updates: Vec<pg::RefUpdate> = updates.iter().map(Self::to_pg_update).collect();
        match self
            .0
            .update_refs(&t, repo_id, tenant_lease_epoch, &pg_updates)
            .await
            .map_err(Self::map_err)?
        {
            pg::RefUpdateOutcome::Applied => Ok(RefUpdateOutcome::Applied),
            pg::RefUpdateOutcome::Conflict(c) => {
                Ok(RefUpdateOutcome::Conflict(Self::map_conflict(c)))
            }
        }
    }

    async fn verify_lease(
        &self,
        tenant: &ObjTenantId,
        tenant_lease_epoch: i64,
    ) -> intent_repo_engine::Result<()> {
        let t = Self::tenant(tenant)?;
        self.0
            .verify_lease(&t, tenant_lease_epoch)
            .await
            .map_err(Self::map_err)
    }

    async fn create_repository_with_initial_state(
        &self,
        tenant: &ObjTenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
        tenant_lease_epoch: i64,
        packs: &[NewRepositoryPack],
        max_bytes: Option<u64>,
        initial_refs: &[(String, String)],
    ) -> intent_repo_engine::Result<CreateRepoWithStateOutcome> {
        let t = Self::tenant(tenant)?;
        let pg_packs: Vec<pg::NewRepositoryPack> = packs.iter().map(Self::to_pg_pack).collect();
        match self
            .0
            .create_repository_with_initial_state(
                &t,
                &Self::to_pg_ensure(input),
                max_repos,
                tenant_lease_epoch,
                &pg_packs,
                max_bytes,
                initial_refs,
            )
            .await
            .map_err(Self::map_err)?
        {
            pg::CreateRepoWithStateOutcome::Created(r) => {
                Ok(CreateRepoWithStateOutcome::Created(Self::map_repo(r)))
            }
            pg::CreateRepoWithStateOutcome::Existing(r) => {
                Ok(CreateRepoWithStateOutcome::Existing(Self::map_repo(r)))
            }
            pg::CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos } => {
                Ok(CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos })
            }
            pg::CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes } => {
                Ok(CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes })
            }
        }
    }

    async fn commit_push(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        packs: &[NewRepositoryPack],
        max_bytes: Option<u64>,
        updates: &[RefUpdate],
    ) -> intent_repo_engine::Result<CommitPushOutcome> {
        let t = Self::tenant(tenant)?;
        let pg_packs: Vec<pg::NewRepositoryPack> = packs.iter().map(Self::to_pg_pack).collect();
        let pg_updates: Vec<pg::RefUpdate> = updates.iter().map(Self::to_pg_update).collect();
        match self
            .0
            .commit_push(
                &t,
                repo_id,
                tenant_lease_epoch,
                &pg_packs,
                max_bytes,
                &pg_updates,
            )
            .await
            .map_err(Self::map_err)?
        {
            pg::CommitPushOutcome::Applied => Ok(CommitPushOutcome::Applied),
            pg::CommitPushOutcome::Conflict(c) => {
                Ok(CommitPushOutcome::Conflict(Self::map_conflict(c)))
            }
            pg::CommitPushOutcome::QuotaExceeded { used_bytes } => {
                Ok(CommitPushOutcome::QuotaExceeded { used_bytes })
            }
        }
    }

    async fn delete_refs_by_prefix(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: Option<i64>,
    ) -> intent_repo_engine::Result<u64> {
        let t = Self::tenant(tenant)?;
        self.0
            .delete_refs_by_prefix(&t, repo_id, prefix, tenant_lease_epoch)
            .await
            .map_err(Self::map_err)
    }

    async fn retire_packs(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
        pack_shas: &[String],
        replacement: Option<&NewRepositoryPack>,
        lease: Option<&RepoLease>,
    ) -> intent_repo_engine::Result<u64> {
        let t = Self::tenant(tenant)?;
        let pg_rep = replacement.map(Self::to_pg_pack);
        let pg_lease = lease.map(Self::to_pg_lease);
        self.0
            .retire_packs_guarded(&t, repo_id, pack_shas, pg_rep.as_ref(), pg_lease.as_ref())
            .await
            .map_err(Self::map_err)
    }

    async fn list_placed_tenants(&self) -> intent_repo_engine::Result<Vec<PlacedTenant>> {
        Ok(self
            .0
            .list_placed_tenants()
            .await
            .map_err(Self::map_err)?
            .into_iter()
            .map(|p| PlacedTenant {
                tenant_id: p.tenant_id,
                status: p.status,
            })
            .collect())
    }

    async fn list_repositories(
        &self,
        tenant: &ObjTenantId,
    ) -> intent_repo_engine::Result<Vec<RepositoryRecord>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .list_repositories(&t)
            .await
            .map_err(Self::map_err)?
            .into_iter()
            .map(Self::map_repo)
            .collect())
    }

    async fn list_all_packs(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
    ) -> intent_repo_engine::Result<Vec<RepositoryPackRecord>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .list_all_packs(&t, repo_id)
            .await
            .map_err(Self::map_err)?
            .into_iter()
            .map(Self::map_pack)
            .collect())
    }

    async fn snapshot_refs_and_live_packs(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
    ) -> intent_repo_engine::Result<(Vec<RepositoryRefRecord>, Vec<RepositoryPackRecord>)> {
        let t = Self::tenant(tenant)?;
        let (refs, packs) = self
            .0
            .snapshot_refs_and_live_packs(&t, repo_id)
            .await
            .map_err(Self::map_err)?;
        Ok((
            refs.into_iter().map(Self::map_ref).collect(),
            packs.into_iter().map(Self::map_pack).collect(),
        ))
    }

    async fn list_expired_retired_packs(
        &self,
        tenant: &ObjTenantId,
        older_than: Duration,
        limit: u32,
    ) -> intent_repo_engine::Result<Vec<RepositoryPackRecord>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .list_expired_retired_packs(&t, older_than, limit)
            .await
            .map_err(Self::map_err)?
            .into_iter()
            .map(Self::map_pack)
            .collect())
    }

    async fn delete_retired_pack_row(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
        pack_sha: &str,
    ) -> intent_repo_engine::Result<bool> {
        let t = Self::tenant(tenant)?;
        self.0
            .delete_retired_pack_row(&t, repo_id, pack_sha)
            .await
            .map_err(Self::map_err)
    }

    async fn record_full_repack(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
    ) -> intent_repo_engine::Result<()> {
        let t = Self::tenant(tenant)?;
        self.0
            .record_full_repack(&t, repo_id)
            .await
            .map_err(Self::map_err)
    }

    async fn refresh_unused_status(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
    ) -> intent_repo_engine::Result<Option<OffsetDateTime>> {
        let t = Self::tenant(tenant)?;
        self.0
            .refresh_unused_status(&t, repo_id)
            .await
            .map_err(Self::map_err)
    }

    async fn list_unused_repositories(
        &self,
        tenant: &ObjTenantId,
        unused_for: Duration,
    ) -> intent_repo_engine::Result<Vec<RepositoryRecord>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .list_unused_repositories(&t, unused_for)
            .await
            .map_err(Self::map_err)?
            .into_iter()
            .map(Self::map_repo)
            .collect())
    }

    async fn mark_repository_deleting(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
    ) -> intent_repo_engine::Result<bool> {
        let t = Self::tenant(tenant)?;
        self.0
            .mark_repository_deleting(&t, repo_id)
            .await
            .map_err(Self::map_err)
    }

    async fn delete_repository_row(
        &self,
        tenant: &ObjTenantId,
        repo_id: &str,
    ) -> intent_repo_engine::Result<bool> {
        let t = Self::tenant(tenant)?;
        self.0
            .delete_repository_row(&t, repo_id)
            .await
            .map_err(Self::map_err)
    }

    async fn delete_tenant_repositories(
        &self,
        tenant: &ObjTenantId,
    ) -> intent_repo_engine::Result<u64> {
        let t = Self::tenant(tenant)?;
        self.0
            .delete_tenant_repositories(&t)
            .await
            .map_err(Self::map_err)
    }

    async fn reconcile_quota_counters(
        &self,
        tenant: &ObjTenantId,
    ) -> intent_repo_engine::Result<u64> {
        let t = Self::tenant(tenant)?;
        self.0
            .reconcile_quota_counters(&t)
            .await
            .map_err(Self::map_err)
    }

    async fn acquire_repo_lease(
        &self,
        tenant: &ObjTenantId,
        scope: &str,
        key: &str,
        holder: &str,
        ttl: Duration,
    ) -> intent_repo_engine::Result<Option<RepoLease>> {
        let t = Self::tenant(tenant)?;
        Ok(self
            .0
            .acquire_repo_lease(&t, scope, key, holder, ttl)
            .await
            .map_err(Self::map_err)?
            .map(Self::map_lease))
    }

    async fn renew_repo_lease(
        &self,
        lease: &RepoLease,
        ttl: Duration,
    ) -> intent_repo_engine::Result<bool> {
        self.0
            .renew_repo_lease(&Self::to_pg_lease(lease), ttl)
            .await
            .map_err(Self::map_err)
    }

    async fn release_repo_lease(&self, lease: &RepoLease) -> intent_repo_engine::Result<()> {
        self.0
            .release_repo_lease(&Self::to_pg_lease(lease))
            .await
            .map_err(Self::map_err)
    }
}

async fn pool() -> Option<PgPool> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let pool = pg::connect(&url, 8).await.expect("connect");
    pg::migrate(&pool).await.expect("migrate");
    Some(pool)
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_owned()
}

fn keyring() -> Arc<SecretKeyring> {
    Arc::new(SecretKeyring::new("k1", &[0x55; 32]).unwrap())
}

#[track_caller]
fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn create_bare_origin(root: &Path) -> (PathBuf, String) {
    let bare = root.join("origin.git");
    std::fs::create_dir_all(&bare).unwrap();
    git(&bare, &["init", "--bare", "--initial-branch=main"]);

    let work = root.join("seed-work");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "--initial-branch=main"]);
    std::fs::write(work.join("README.md"), "initial cloud repo\n").unwrap();
    git(&work, &["add", "README.md"]);
    git(&work, &["commit", "-m", "initial"]);
    let sha = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
    git(&work, &["push", "origin", "main"]);
    (bare, sha)
}

fn generate_mtls_certs() -> (String, String, String, String, String) {
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::new(ca_params, ca_key);

    let mut repos_p = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    repos_p
        .subject_alt_names
        .push(rcgen::SanType::URI(PEER_ROLE_REPOS.try_into().unwrap()));
    let repos_key = rcgen::KeyPair::generate().unwrap();
    let repos_cert = repos_p.signed_by(&repos_key, &issuer).unwrap();

    let mut srv_p = rcgen::CertificateParams::new(vec!["server".to_owned()]).unwrap();
    srv_p
        .subject_alt_names
        .push(rcgen::SanType::URI(PEER_ROLE_SERVER.try_into().unwrap()));
    let srv_key = rcgen::KeyPair::generate().unwrap();
    let srv_cert = srv_p.signed_by(&srv_key, &issuer).unwrap();

    (
        ca_cert.pem(),
        repos_cert.pem(),
        repos_key.serialize_pem(),
        srv_cert.pem(),
        srv_key.serialize_pem(),
    )
}

/// Minimal mock `RemoteLaunchPort` that advertises one connected machine home
/// so `workspace.create` on a cloud tenant admits a workspace with a home.
struct OneCloudHome;

impl RemoteLaunchPort for OneCloudHome {
    fn placements<'a>(&'a self, _svc: &'a Services) -> BoxFuture<'a, Result<PlatformAvailability>> {
        Box::pin(async { Ok(PlatformAvailability::none(intent_core::now_iso())) })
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
        _placement: &'a AgentPlacement,
        _needs: &'a RemoteLaunchNeeds,
    ) -> BoxFuture<'a, Result<RemotePlacementView>> {
        Box::pin(async { Err(Error::Internal("not used".into())) })
    }

    fn choose_home<'a>(
        &'a self,
        _svc: &'a Services,
        _initial: Option<&'a RemotePlacementView>,
    ) -> BoxFuture<'a, Result<WorkspaceHome>> {
        Box::pin(async {
            Ok(WorkspaceHome {
                home_id: HomeId::new(),
                node_id: Some("node-home-1".into()),
                cloud_machine_id: None,
                name: "Cloud Home".into(),
                state: HomeState::Attached,
                since: intent_core::now_iso(),
                last_backup_at: None,
                backup_warning: false,
                setup: None,
            })
        })
    }

    fn launch<'a>(
        &'a self,
        _svc: &'a Services,
        _request: RemoteLaunchRequest,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn push_home<'a>(
        &'a self,
        _svc: &'a Services,
        _home: &'a WorkspaceHome,
        _workspace_id: &'a WorkspaceId,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn runtime<'a>(
        &'a self,
        _svc: &'a Services,
        _agent_id: &'a intent_core::AgentId,
    ) -> BoxFuture<'a, Result<Arc<RemoteRuntime>>> {
        Box::pin(async { Err(Error::Internal("not used".into())) })
    }
}

/// Write the tiny TCP-to-stdio Python bridge used to drive real `git fetch` /
/// `git push` against a [`GitServiceSession::Stream`].
fn write_git_bridge(dir: &Path) -> PathBuf {
    let bridge = dir.join("bridge.py");
    let script = r"import os, selectors, socket, sys
port = int(os.environ['INTENT_TEST_GIT_PORT'])
sock = socket.create_connection(('127.0.0.1', port))
sock.setblocking(False)
stdin_fd, stdout_fd = sys.stdin.fileno(), sys.stdout.fileno()
os.set_blocking(stdin_fd, False)
sel = selectors.DefaultSelector()
sel.register(stdin_fd, selectors.EVENT_READ, 'in')
sel.register(sock, selectors.EVENT_READ, 'sock')
sock_open = True
while sock_open:
    for key, _ in sel.select():
        if key.data == 'in':
            try:
                chunk = os.read(stdin_fd, 65536)
            except BlockingIOError:
                continue
            if not chunk:
                sel.unregister(stdin_fd)
                try:
                    sock.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
            else:
                sock.setblocking(True)
                try:
                    sock.sendall(chunk)
                except OSError:
                    sock_open = False
                finally:
                    sock.setblocking(False)
        else:
            try:
                chunk = sock.recv(65536)
            except BlockingIOError:
                continue
            if not chunk:
                sel.unregister(sock)
                sock_open = False
            else:
                v = memoryview(chunk)
                while v:
                    try:
                        n = os.write(stdout_fd, v)
                        v = v[n:]
                    except BlockingIOError:
                        pass
";
    std::fs::write(&bridge, script).expect("write bridge.py");
    bridge
}

/// Drive a real `git` command (`git fetch` or `git push`) over an already-opened
/// [`GitServiceSession::Stream`] via a local TCP bridge.
async fn run_git_over_stream(
    repo_dir: &Path,
    bridge: &Path,
    git_args: &[&str],
    session: GitServiceSession,
) -> std::process::Output {
    let GitServiceSession::Stream(mut stream) = session else {
        panic!("expected GitServiceSession::Stream for cloud repository");
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let pump = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept bridge tcp");
        let (mut tcp_read, mut tcp_write) = tcp.into_split();

        let to_service = tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match tcp_read.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if stream.stdin.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = stream.stdin.shutdown().await;
        });

        let from_service = tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match stream.stdout.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if tcp_write.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = tcp_write.shutdown().await;
        });

        let finish_ok = stream.finish.await.expect("stream finish");
        let _ = to_service.await;
        let _ = from_service.await;
        finish_ok
    });

    let out = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
        tokio::process::Command::new("git")
            .current_dir(repo_dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("INTENT_TEST_GIT_PORT", port.to_string())
            .env("GIT_SSH_VARIANT", "simple")
            .env("GIT_SSH_COMMAND", format!("python3 {}", bridge.display()))
            .args(git_args)
            .output(),
    )
    .await
    .expect("git over stream timeout")
    .expect("run git over bridge");

    assert!(
        out.status.success(),
        "git {git_args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    let finish_ok = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(15)),
        pump,
    )
    .await
    .expect("bridge pump timeout")
    .expect("bridge pump");
    assert!(
        finish_ok,
        "remote git stream reported failure (stderr: {})",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

/// Recursively verify that `dir` contains no git repository data (`.git`,
/// `.repo-cache`, `clones`, `.pack`, `.idx`).
#[track_caller]
fn assert_no_repo_data(dir: &Path) {
    if !dir.exists() {
        return;
    }
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        for entry in std::fs::read_dir(&cur).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let name = entry.file_name();
            let name = name.to_string_lossy();
            assert!(
                name != ".git"
                    && name != ".repo-cache" // repo-cache-path: allow — asserting no repo-cache directory exists on server disk
                    && name != "clones"
                    && !name.ends_with(".pack")
                    && !name.ends_with(".idx"),
                "found repository data on server disk: {}",
                path.display()
            );
            if path.is_dir() {
                stack.push(path);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cloud_tenant_without_repos_url_refuses_repository_workspace_with_cloud_managed() {
    let Some(pool) = pool().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let tenant = format!("t-r7a-unconf-{}", run_id());
    let mut served = serve_tenant_with_kind_and_repos(
        pool,
        &tenant,
        dir.path(),
        "srv-unconf",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        None,
    )
    .await
    .expect("serve cloud tenant");

    let svc = served
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(OneCloudHome))
        .with_allow_test_clone_urls(true);

    assert!(
        !svc.repository_host().holds_local_mirror(),
        "unconfigured cloud tenant must not claim a local mirror"
    );

    let err = with_caller(
        Caller::Daemon,
        svc.create_workspace(
            WorkspaceCreate {
                github_url: Some("https://github.com/intent-hq/example.git".into()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect_err("cloud tenant without INTENTD_REPOS_URL must refuse repository workspace");

    assert!(
        matches!(err, Error::CloudManaged(_)),
        "expected Error::CloudManaged, got {err:?}"
    );
    assert_no_repo_data(&dir.path().join("tenants").join(&tenant).join("workspaces"));

    served.fence().fire("test: done");
    served.stopped().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_hosted_tenant_keeps_local_repository_host() {
    let Some(pool) = pool().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let tenant = format!("t-r7a-self-{}", run_id());
    let mut served = serve_tenant_with_kind_and_repos(
        pool,
        &tenant,
        dir.path(),
        "srv-self",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        None,
    )
    .await
    .expect("serve self-hosted tenant");

    assert!(
        served.services().repository_host().holds_local_mirror(),
        "self-hosted tenant must keep LocalRepositoryHost"
    );
    served.fence().fire("test: done");
    served.stopped().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cloud_home_creates_pushes_agent_fetches_and_server_disk_has_no_repo_data() {
    let Some(pool) = pool().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let origin_root = dir.path().join("fake-github");
    let (bare_origin, initial_sha) = create_bare_origin(&origin_root);
    let origin_url = format!("file://{}", bare_origin.display());

    // Start MinIO (S3) when available; fall back to FsObjectStore only if minio
    // is not installed and INTENTD_REQUIRE_MINIO != 1.
    let minio_guard = intentd_test_support::minio::MinioServer::start().await;
    let object_store: Arc<dyn ObjectStore> = if let Some(ref minio) = minio_guard {
        let mut cfg = S3ObjectStoreConfig::new(format!("intent-r7a-{}", run_id()));
        cfg.region = Some("us-east-2".to_owned());
        cfg.endpoint_url = Some(minio.endpoint_url());
        cfg.force_path_style = true;
        cfg.static_credentials = Some(StaticCredentials {
            access_key_id: minio.access_key().to_owned(),
            secret_access_key: minio.secret_key().to_owned(),
            session_token: None,
        });
        let s3 = S3ObjectStore::new(cfg).await.expect("init S3ObjectStore");
        s3.ensure_bucket().await.expect("create MinIO bucket");
        Arc::new(s3)
    } else {
        Arc::new(FsObjectStore::new(dir.path().join("objects")))
    };

    // Start real `intentd-repos` HTTP/2 mTLS service in-process.
    let (ca_pem, repos_cert, repos_key, srv_cert, srv_key) = generate_mtls_certs();
    let server_tls = repos_tls_config(&repos_cert, &repos_key, &ca_pem).expect("repos tls");
    let ref_store = Arc::new(PgRefStore(RepositoryStore::new(pool.clone())));
    let pre_receive_bin = {
        let sibling = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("intent-repo-pre-receive");
        if sibling.is_file() {
            sibling
        } else {
            let root = intentd_test_support::source_lint::workspace_root();
            let target_dir = dir.path().join("pre-receive-target");
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
            let status = Command::new(cargo)
                .current_dir(&root)
                .args([
                    "build",
                    "--package",
                    "intent-repo-engine",
                    "--bin",
                    "intent-repo-pre-receive",
                    "--target-dir",
                ])
                .arg(&target_dir)
                .status()
                .expect("build intent-repo-pre-receive");
            assert!(
                status.success(),
                "cargo build intent-repo-pre-receive failed"
            );
            target_dir.join("debug").join("intent-repo-pre-receive")
        }
    };
    let mut engine_cfg = EngineConfig::new(dir.path().join("repos-cache"), pre_receive_bin);
    engine_cfg.allow_file_protocol_for_tests = true;
    let engine = Arc::new(RepoEngine::new(ref_store, engine_cfg).expect("init RepoEngine"));
    let backend: Arc<dyn ReposBackend> = Arc::new(EngineBackend::new(
        engine,
        object_store,
        LimitsConfig::default(),
        None,
    ));
    let mut api_state = ReposApiState::new(
        backend,
        LimitsConfig::default(),
        Arc::new(ReposMetrics::new()),
    );
    api_state.allow_file_urls_for_tests = true;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let repos_addr = listener.local_addr().unwrap();
    let (repos_stop_tx, repos_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let repos_task = tokio::spawn(async move {
        serve_internal_h2(listener, server_tls, Arc::new(api_state), async move {
            let _ = repos_stop_rx.await;
        })
        .await;
    });

    // Build `intentd-server`'s mTLS HTTP/2 client presenting `urn:intent:peer:server`.
    let client_tls =
        intent_transport::build_internal_client_tls_config(&srv_cert, &srv_key, &ca_pem)
            .expect("server client tls");
    let repos_url = format!("https://localhost:{}", repos_addr.port());
    let repos_client =
        Arc::new(ReposServiceClient::new(&repos_url, client_tls).expect("ReposServiceClient::new"));

    // Serve the cloud tenant on `intentd-server`.
    let server_data_dir = dir.path().join("server-data");
    let tenant = format!("t-r7a-dod-{}", run_id());
    let mut served = serve_tenant_with_kind_and_repos(
        pool.clone(),
        &tenant,
        &server_data_dir,
        "srv-dod",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        Some(Arc::clone(&repos_client)),
    )
    .await
    .expect("serve cloud tenant");

    let svc = served
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(OneCloudHome))
        .with_allow_test_clone_urls(true);

    // 1. Cloud workspace.create registers the repository in `intentd-repos` with no local clone/mirror.
    let ws = with_caller(
        Caller::Daemon,
        svc.create_workspace(
            WorkspaceCreate {
                github_url: Some(origin_url.clone()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("cloud workspace.create must succeed")
    .workspace;

    let repo_id = ws
        .repo_id
        .clone()
        .expect("cloud workspace must carry repo_id");
    assert!(
        ws.repository_path.is_none(),
        "cloud workspace has no repository_path"
    );
    assert!(
        ws.worktree_path.is_none(),
        "cloud workspace has no worktree_path"
    );
    assert_eq!(ws.base_commit_sha.as_deref(), Some(initial_sha.as_str()));

    // Persisted workspace row in Postgres carries `repo_id` too.
    let reloaded = svc.store().get_workspace(&ws.id).await.unwrap();
    assert_eq!(reloaded.repo_id.as_deref(), Some(repo_id.as_str()));

    let repo_host = svc.repository_host();
    let repo_path = cloud_repo_path(&repo_id);
    assert_eq!(
        repo_host
            .remote_url(&repo_path, "origin")
            .unwrap()
            .as_deref(),
        Some(origin_url.as_str())
    );

    // 2. Seed `home/head` via `git_storage` (same as `home_open_frame`).
    let home_id = HomeId::new();
    let home_remote = AgentRemote::home(ws.id.as_str(), home_id.as_str()).unwrap();
    let home_head_ref = format!("refs/intent/ws/{}/home/head", ws.id.as_str());
    let initial_oid = git2::Oid::from_str(&initial_sha).unwrap();
    {
        let git_store = repo_host.git_storage();
        let rp = repo_path.clone();
        let href = home_head_ref.clone();
        tokio::task::spawn_blocking(move || {
            let repo = git_store.open(&rp).expect("open cloud ref repo");
            repo.update_ref(
                &href,
                RefExpect::Absent,
                Some(initial_oid),
                "seed home head",
            )
            .expect("seed home/head");
        })
        .await
        .unwrap();
    }

    // 3. Home fetches its base via `open_upload_pack_session`, commits `c1`, and pushes `home/head`
    //    via `open_receive_pack_session` (with `pin_rewritten: true`).
    let bridge = write_git_bridge(dir.path());

    let home_checkout = dir.path().join("node-home-checkout");
    std::fs::create_dir_all(&home_checkout).unwrap();
    git(&home_checkout, &["init", "--initial-branch=main"]);

    let upload_session = repo_host
        .open_upload_pack_session(&repo_path, &home_remote)
        .await
        .expect("open home upload-pack");
    let _fetch_out = run_git_over_stream(
        &home_checkout,
        &bridge,
        &[
            "fetch",
            "--no-tags",
            "ssh://dummy/repo",
            &format!("{home_head_ref}:refs/heads/home-work"),
        ],
        upload_session,
    )
    .await;
    git(&home_checkout, &["checkout", "home-work"]);
    assert_eq!(git(&home_checkout, &["rev-parse", "HEAD"]), initial_sha);

    // Home makes a new commit `c1` and pushes `home/head` to `intentd-repos`.
    std::fs::write(home_checkout.join("HOME.txt"), "pushed from cloud home\n").unwrap();
    git(&home_checkout, &["add", "HOME.txt"]);
    git(&home_checkout, &["commit", "-m", "home commit"]);
    let home_commit_sha = git(&home_checkout, &["rev-parse", "HEAD"]);
    assert_ne!(home_commit_sha, initial_sha);

    let policy = home_remote.receive_policy();
    assert!(
        policy.pin_rewritten,
        "superproject home push must set pin_rewritten"
    );
    let receive_session = repo_host
        .open_receive_pack_session(&repo_path, &home_remote, &policy)
        .await
        .expect("open home receive-pack");
    let _push_out = run_git_over_stream(
        &home_checkout,
        &bridge,
        &["push", "ssh://dummy/repo", &format!("HEAD:{home_head_ref}")],
        receive_session,
    )
    .await;

    // Verify `home/head` advanced to `home_commit_sha` in `intentd-repos`.
    let home_commit_oid = git2::Oid::from_str(&home_commit_sha).unwrap();
    {
        let git_store = repo_host.git_storage();
        let rp = repo_path.clone();
        let href = home_head_ref.clone();
        let actual = tokio::task::spawn_blocking(move || {
            let repo = git_store.open(&rp).unwrap();
            repo.find_commit_ref(&href).unwrap()
        })
        .await
        .unwrap();
        assert_eq!(actual, Some(home_commit_oid));
    }

    // 4. An agent launches: server writes `agents/agent-1/base` = `home_commit_sha`
    //    via `git_storage`, and the agent fetches its base via `open_upload_pack_session`.
    let agent_remote = AgentRemote::new(ws.id.as_str(), "agent-1").unwrap();
    let agent_base_ref = format!("refs/intent/ws/{}/agents/agent-1/base", ws.id.as_str());
    {
        let git_store = repo_host.git_storage();
        let rp = repo_path.clone();
        let aref = agent_base_ref.clone();
        tokio::task::spawn_blocking(move || {
            let repo = git_store.open(&rp).unwrap();
            repo.update_ref(&aref, RefExpect::Any, Some(home_commit_oid), "agent base")
                .expect("write agent base ref");
        })
        .await
        .unwrap();
    }

    let agent_checkout = dir.path().join("node-agent-checkout");
    std::fs::create_dir_all(&agent_checkout).unwrap();
    git(&agent_checkout, &["init", "--initial-branch=main"]);
    let agent_upload = repo_host
        .open_upload_pack_session(&repo_path, &agent_remote)
        .await
        .expect("open agent upload-pack");
    let _agent_fetch = run_git_over_stream(
        &agent_checkout,
        &bridge,
        &[
            "fetch",
            "--no-tags",
            "ssh://dummy/repo",
            &format!("{agent_base_ref}:refs/heads/agent-base"),
        ],
        agent_upload,
    )
    .await;
    git(&agent_checkout, &["checkout", "agent-base"]);
    assert_eq!(
        git(&agent_checkout, &["rev-parse", "HEAD"]),
        home_commit_sha
    );
    assert_eq!(
        std::fs::read_to_string(agent_checkout.join("HOME.txt")).unwrap(),
        "pushed from cloud home\n"
    );

    // 4b. R7b hub operations end-to-end through `intentd-repos` (with `repository_path: None`,
    //     `worktree_path: None`, `repo_id: Some(..)` persisted in Postgres).
    let cfg = with_caller(Caller::Daemon, svc.git_get_config(ws.id.clone()))
        .await
        .expect("cloud git.getConfig");
    assert!(
        cfg.contains(&origin_url),
        "expected fixed config view with origin URL {origin_url}, got: {cfg:?}"
    );
    // Regression: a fresh `ReposServiceHost` (empty in-memory URL cache, e.g. after
    // failover) must resolve `read_git_config` asynchronously from Postgres without
    // panicking on `block_on` inside the Tokio runtime.
    let cold_host = ReposServiceHost::new(
        Arc::clone(&repos_client),
        &tenant,
        1,
        tokio::runtime::Handle::current(),
    )
    .with_pg_pool(pool.clone());
    let cold_cfg = cold_host
        .read_git_config(&repo_path)
        .await
        .expect("cold-cache read_git_config must not panic inside Tokio");
    assert!(
        cold_cfg.contains(&origin_url),
        "cold-cache config view must include origin URL {origin_url}, got: {cold_cfg:?}"
    );
    let remote_res = with_caller(
        Caller::Daemon,
        svc.git_get_remote_url(repo_path.to_string_lossy().into_owned(), None),
    )
    .await
    .expect("cloud git.getRemoteUrl");
    assert_eq!(remote_res["url"], origin_url);
    let non_origin = with_caller(
        Caller::Daemon,
        svc.git_get_remote_url(
            repo_path.to_string_lossy().into_owned(),
            Some("upstream".to_owned()),
        ),
    )
    .await
    .expect("cloud git.getRemoteUrl non-origin");
    assert!(non_origin["url"].is_null());

    let lock_res = with_caller(Caller::Daemon, svc.git_remove_lock_file(ws.id.clone()))
        .await
        .expect("cloud git.removeLockFile");
    assert_eq!(lock_res["removed"], false);

    assert!(
        !svc.watches_checkout_here(ws.id.clone()).await,
        "cloud workspace must not be watched on the server"
    );

    // `git.push` pushes `home/head` to the forge via `intentd-repos :pushToForge`,
    // preserving the exact commit SHA.
    let push_res = with_caller(Caller::Daemon, svc.git_push(ws.id.clone(), false))
        .await
        .expect("cloud git.push through intentd-repos");
    assert_eq!(push_res["branch"], ws.branch);
    assert_eq!(push_res["pushedSha"], home_commit_sha);
    assert_eq!(
        git(
            &bare_origin,
            &["rev-parse", &format!("refs/heads/{}", ws.branch)]
        ),
        home_commit_sha,
        "forge branch must point at the exact pushed home commit SHA"
    );

    // `accept-changes.execute` (`undo-push`) rewinds the forge branch with `--force-with-lease`.
    let undo_push = with_caller(
        Caller::Daemon,
        svc.accept_changes_execute(
            ws.id.clone(),
            serde_json::json!({
                "action": "undo-push",
                "upToCommitHash": initial_sha,
            }),
        ),
    )
    .await
    .expect("cloud accept-changes undo-push");
    assert_eq!(undo_push["success"], true, "undo-push failed: {undo_push}");
    assert_eq!(
        git(
            &bare_origin,
            &["rev-parse", &format!("refs/heads/{}", ws.branch)]
        ),
        initial_sha,
        "forge branch must be rewound to initial_sha after undo-push"
    );

    // 5. Entry #11: home-push discard sink works in memory with no local repository.
    let sink_path = repo_host.create_home_push_sink().expect("cloud sink");
    assert!(is_cloud_sink_path(&sink_path));
    assert!(!sink_path.exists());
    let sink_session = repo_host
        .open_receive_pack_session(&sink_path, &home_remote, &policy)
        .await
        .expect("open sink receive-pack");
    let _sink_push = run_git_over_stream(
        &home_checkout,
        &bridge,
        &["push", "ssh://dummy/repo", &format!("HEAD:{home_head_ref}")],
        sink_session,
    )
    .await;

    // 6. Stale tenant-lease epoch is fenced by `intentd-repos`.
    let stale_host = ReposServiceHost::new(
        Arc::clone(&repos_client),
        &tenant,
        0, // stale epoch
        tokio::runtime::Handle::current(),
    );
    {
        let stale_storage = stale_host.git_storage();
        let rp = repo_path.clone();
        let stale_ref = format!("refs/intent/ws/{}/agents/stale/base", ws.id.as_str());
        let err = tokio::task::spawn_blocking(move || {
            let repo = stale_storage.open(&rp).unwrap();
            repo.update_ref(
                &stale_ref,
                RefExpect::Absent,
                Some(home_commit_oid),
                "stale",
            )
        })
        .await
        .unwrap()
        .expect_err("stale lease epoch must be fenced");
        assert!(
            err.message().contains("fenced"),
            "expected fenced error, got: {err}"
        );
    }

    // 7. Entry #10: delete_workspace_refs prunes every `refs/intent/ws/<ws>/*` ref.
    let deleted = {
        let host = Arc::clone(&repo_host);
        let rp = repo_path.clone();
        let ws_id = ws.id.as_str().to_owned();
        tokio::task::spawn_blocking(move || host.delete_workspace_refs(&rp, &ws_id))
            .await
            .unwrap()
            .expect("delete_workspace_refs")
    };
    assert!(
        deleted >= 2,
        "expected at least home/head and agent base deleted, got {deleted}"
    );
    {
        let git_store = repo_host.git_storage();
        let rp = repo_path.clone();
        let href = home_head_ref.clone();
        let after = tokio::task::spawn_blocking(move || {
            let repo = git_store.open(&rp).unwrap();
            repo.find_commit_ref(&href).unwrap()
        })
        .await
        .unwrap();
        assert!(
            after.is_none(),
            "home/head must be gone after delete_workspace_refs"
        );
    }

    // 8. DoD assertion: nothing under the server's workspaces root holds repository data.
    assert_no_repo_data(
        &server_data_dir
            .join("tenants")
            .join(&tenant)
            .join("workspaces"),
    );

    let _ = repos_stop_tx.send(());
    let _ = repos_task.await;
    served.fence().fire("test: done");
    served.stopped().await;
    drop(minio_guard);
}

/// Recorded mock GitHub API calls for the failover PR create + merge test.
#[derive(Debug, Default)]
struct MockGitHubState {
    created_prs: Vec<serde_json::Value>,
    merged_prs: Vec<serde_json::Value>,
    saw_expected_auth: usize,
}

/// Minimal local HTTP/1.1 mock GitHub REST API server handling
/// `POST /repos/{owner}/{repo}/pulls` and `PUT /repos/{owner}/{repo}/pulls/{number}/merge`.
struct MockGitHubServer {
    base_url: String,
    state: Arc<std::sync::Mutex<MockGitHubState>>,
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl MockGitHubServer {
    async fn start(expected_token: String, head_sha: String, merge_sha: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock github");
        let port = listener.local_addr().unwrap().port();
        let base_url = format!("http://127.0.0.1:{port}");
        let state = Arc::new(std::sync::Mutex::new(MockGitHubState::default()));
        let state_bg = Arc::clone(&state);
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

        let task = tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = &mut stop_rx => break,
                    res = listener.accept() => res,
                };
                let Ok((mut stream, _)) = accepted else {
                    break;
                };
                let state = Arc::clone(&state_bg);
                let expected_token = expected_token.clone();
                let head_sha = head_sha.clone();
                let merge_sha = merge_sha.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(4096);
                    let mut tmp = [0u8; 2048];
                    let header_end = loop {
                        let Ok(n) = stream.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                    let mut lines = header_str.lines();
                    let req_line = lines.next().unwrap_or_default();
                    let mut parts = req_line.split_whitespace();
                    let method = parts.next().unwrap_or_default();
                    let path = parts.next().unwrap_or_default();

                    let mut content_length: usize = 0;
                    let mut auth_ok = false;
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            let k_lower = k.trim().to_ascii_lowercase();
                            let v_trim = v.trim();
                            if k_lower == "content-length" {
                                content_length = v_trim.parse().unwrap_or(0);
                            } else if k_lower == "authorization" {
                                auth_ok = v_trim == format!("Bearer {expected_token}")
                                    || v_trim == format!("token {expected_token}");
                            }
                        }
                    }

                    while buf.len() < header_end + content_length {
                        let Ok(n) = stream.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    let body_bytes =
                        &buf[header_end..header_end + content_length.min(buf.len() - header_end)];
                    let body_json: serde_json::Value =
                        serde_json::from_slice(body_bytes).unwrap_or(serde_json::Value::Null);

                    let (status, resp_body) = if !auth_ok {
                        (
                            "401 Unauthorized",
                            serde_json::json!({ "message": "Bad credentials" }),
                        )
                    } else if method == "POST"
                        && path == "/repos/intent-hq/cloud-failover-demo/pulls"
                    {
                        let mut guard = state.lock().unwrap();
                        guard.saw_expected_auth += 1;
                        guard.created_prs.push(body_json.clone());
                        let head = body_json["head"].as_str().unwrap_or_default();
                        let base = body_json["base"].as_str().unwrap_or("main");
                        let title = body_json["title"].as_str().unwrap_or_default();
                        let body = body_json["body"].as_str().unwrap_or_default();
                        let draft = body_json["draft"].as_bool().unwrap_or(false);
                        (
                            "201 Created",
                            serde_json::json!({
                                "number": 42,
                                "state": "open",
                                "merged": false,
                                "draft": draft,
                                "title": title,
                                "body": body,
                                "html_url": "https://github.com/intent-hq/cloud-failover-demo/pull/42",
                                "head": { "ref": head, "sha": head_sha },
                                "base": { "ref": base, "sha": "0000000000000000000000000000000000000000" },
                                "user": { "login": "cloud-user" },
                                "created_at": "2026-12-22T00:00:00Z",
                                "updated_at": "2026-12-22T00:00:00Z"
                            }),
                        )
                    } else if method == "PUT"
                        && path == "/repos/intent-hq/cloud-failover-demo/pulls/42/merge"
                    {
                        let mut guard = state.lock().unwrap();
                        guard.saw_expected_auth += 1;
                        guard.merged_prs.push(body_json);
                        (
                            "200 OK",
                            serde_json::json!({
                                "merged": true,
                                "message": "Pull Request successfully merged",
                                "sha": merge_sha
                            }),
                        )
                    } else {
                        (
                            "404 Not Found",
                            serde_json::json!({ "message": format!("unhandled {method} {path}") }),
                        )
                    };

                    let payload = serde_json::to_vec(&resp_body).unwrap();
                    let header = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&payload).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        Self {
            base_url,
            state,
            stop_tx: Some(stop_tx),
            task: Some(task),
        }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

/// A3d-R10 failover e2e: real `intentd-server` child process (`srv-holder-1`)
/// holds the cloud tenant lease alongside `intentd-repos` + Postgres + `MinIO`.
/// After seeding the cloud workspace and home push, `srv-holder-1` (real OS
/// process) claims the cloud tenant via dynamic placement with
/// `INTENTD_REPOS_URL`, is then killed with `SIGKILL`, and the `intentd-repos`
/// replica cache is wiped. Once the killed holder's unreleased lease expires,
/// Server 2 (`srv-holder-2`) claims the lease with a strictly higher epoch,
/// proves the killed holder's stale epoch is fenced, pushes the branch to the
/// forge (re-hydrating packs from S3 and refs from Postgres), and creates and
/// merges a PR against mock GitHub — with zero clones on either server's disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cloud_failover_kills_holder_and_new_holder_creates_and_merges_pr_with_zero_clones() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let origin_root = dir.path().join("fake-github");
    let (bare_origin, initial_sha) = create_bare_origin(&origin_root);
    let origin_url = format!("file://{}", bare_origin.display());

    // Start MinIO (S3) when available; fails if INTENTD_REQUIRE_MINIO=1 and minio is absent.
    let minio_guard = intentd_test_support::minio::MinioServer::start().await;
    let object_store: Arc<dyn ObjectStore> = if let Some(ref minio) = minio_guard {
        let mut cfg = S3ObjectStoreConfig::new(format!("intent-r10-{}", run_id()));
        cfg.region = Some("us-east-2".to_owned());
        cfg.endpoint_url = Some(minio.endpoint_url());
        cfg.force_path_style = true;
        cfg.static_credentials = Some(StaticCredentials {
            access_key_id: minio.access_key().to_owned(),
            secret_access_key: minio.secret_key().to_owned(),
            session_token: None,
        });
        let s3 = S3ObjectStore::new(cfg).await.expect("init S3ObjectStore");
        s3.ensure_bucket().await.expect("create MinIO bucket");
        Arc::new(s3)
    } else {
        Arc::new(FsObjectStore::new(dir.path().join("objects")))
    };

    // Start real `intentd-repos` HTTP/2 mTLS service backed by Postgres + MinIO.
    let (ca_pem, repos_cert, repos_key, srv_cert, srv_key) = generate_mtls_certs();
    let mtls_dir = dir.path().join("mtls");
    std::fs::create_dir_all(&mtls_dir).unwrap();
    let srv_cert_path = mtls_dir.join("server.crt");
    let srv_key_path = mtls_dir.join("server.key");
    let ca_cert_path = mtls_dir.join("ca.crt");
    std::fs::write(&srv_cert_path, &srv_cert).unwrap();
    std::fs::write(&srv_key_path, &srv_key).unwrap();
    std::fs::write(&ca_cert_path, &ca_pem).unwrap();

    let server_tls = repos_tls_config(&repos_cert, &repos_key, &ca_pem).expect("repos tls");
    let repo_store = RepositoryStore::new(pool.clone());
    let ref_store = Arc::new(PgRefStore(repo_store.clone()));
    let pre_receive_bin = {
        let sibling = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("intent-repo-pre-receive");
        if sibling.is_file() {
            sibling
        } else {
            let root = intentd_test_support::source_lint::workspace_root();
            let target_dir = dir.path().join("pre-receive-target");
            let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
            let status = Command::new(cargo)
                .current_dir(&root)
                .args([
                    "build",
                    "--package",
                    "intent-repo-engine",
                    "--bin",
                    "intent-repo-pre-receive",
                    "--target-dir",
                ])
                .arg(&target_dir)
                .status()
                .expect("build intent-repo-pre-receive");
            assert!(
                status.success(),
                "cargo build intent-repo-pre-receive failed"
            );
            target_dir.join("debug").join("intent-repo-pre-receive")
        }
    };
    let repos_cache_dir = dir.path().join("repos-cache");
    let mut engine_cfg = EngineConfig::new(repos_cache_dir.clone(), pre_receive_bin);
    engine_cfg.allow_file_protocol_for_tests = true;
    let engine = Arc::new(RepoEngine::new(ref_store, engine_cfg).expect("init RepoEngine"));
    let backend: Arc<dyn ReposBackend> = Arc::new(EngineBackend::new(
        engine,
        Arc::clone(&object_store),
        LimitsConfig::default(),
        None,
    ));
    let mut api_state = ReposApiState::new(
        backend,
        LimitsConfig::default(),
        Arc::new(ReposMetrics::new()),
    );
    api_state.allow_file_urls_for_tests = true;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let repos_addr = listener.local_addr().unwrap();
    let (repos_stop_tx, repos_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let repos_task = tokio::spawn(async move {
        serve_internal_h2(listener, server_tls, Arc::new(api_state), async move {
            let _ = repos_stop_rx.await;
        })
        .await;
    });

    let repos_url = format!("https://localhost:{}", repos_addr.port());
    let make_repos_client = || {
        let client_tls =
            intent_transport::build_internal_client_tls_config(&srv_cert, &srv_key, &ca_pem)
                .expect("server client tls");
        Arc::new(ReposServiceClient::new(&repos_url, client_tls).expect("ReposServiceClient::new"))
    };

    let tenant = format!("t-r10-failover-{}", run_id());
    let pg_tenant = PgTenantId::new(&tenant).unwrap();
    let obj_tenant = ObjTenantId::new(&tenant).unwrap();
    let test_github_token = format!("ghp_r10_failover_{}", run_id());

    // -------------------------------------------------------------------------
    // Phase 1: Seed the cloud workspace, home push, and tenant GitHub secret.
    // -------------------------------------------------------------------------
    let seed_data_dir = dir.path().join("seed-data");
    let seed_lease = short_lease(Duration::from_secs(3), Duration::from_secs(1));
    let mut served_seed = serve_tenant_with_kind_and_repos(
        pool.clone(),
        &tenant,
        &seed_data_dir,
        "srv-seed",
        seed_lease,
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        Some(make_repos_client()),
    )
    .await
    .expect("seed holder claims tenant lease");

    // Store the tenant's GitHub PAT in Postgres secrets (shared across holders).
    {
        let secrets = Arc::clone(served_seed.secrets());
        let token = test_github_token.clone();
        tokio::task::spawn_blocking(move || {
            secrets
                .store(intent_sourcecontrol::token::SECRET_ACCOUNT, &token)
                .expect("store tenant github token");
        })
        .await
        .unwrap();
    }

    let svc_seed = served_seed
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(OneCloudHome))
        .with_allow_test_clone_urls(true);

    // Create a cloud workspace (registers repo in intentd-repos; zero clones on disk).
    let ws = with_caller(
        Caller::Daemon,
        svc_seed.create_workspace(
            WorkspaceCreate {
                github_url: Some(origin_url.clone()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("seed cloud workspace.create")
    .workspace;

    let repo_id = ws
        .repo_id
        .clone()
        .expect("cloud workspace must carry repo_id");
    assert!(ws.repository_path.is_none());
    assert!(ws.worktree_path.is_none());
    assert_eq!(ws.base_commit_sha.as_deref(), Some(initial_sha.as_str()));

    let repo_host_seed = svc_seed.repository_host();
    let repo_path = cloud_repo_path(&repo_id);
    let home_id = HomeId::new();
    let home_remote = AgentRemote::home(ws.id.as_str(), home_id.as_str()).unwrap();
    let home_head_ref = format!("refs/intent/ws/{}/home/head", ws.id.as_str());
    let initial_oid = git2::Oid::from_str(&initial_sha).unwrap();
    {
        let git_store = repo_host_seed.git_storage();
        let rp = repo_path.clone();
        let href = home_head_ref.clone();
        tokio::task::spawn_blocking(move || {
            let repo = git_store.open(&rp).expect("open cloud ref repo");
            repo.update_ref(
                &href,
                RefExpect::Absent,
                Some(initial_oid),
                "seed home head",
            )
            .expect("seed home/head");
        })
        .await
        .unwrap();
    }

    // Home fetches base, commits c1, and pushes `home/head` through intentd-repos.
    let bridge = write_git_bridge(dir.path());
    let home_checkout = dir.path().join("node-home-checkout");
    std::fs::create_dir_all(&home_checkout).unwrap();
    git(&home_checkout, &["init", "--initial-branch=main"]);

    let upload_session = repo_host_seed
        .open_upload_pack_session(&repo_path, &home_remote)
        .await
        .expect("open home upload-pack");
    run_git_over_stream(
        &home_checkout,
        &bridge,
        &[
            "fetch",
            "--no-tags",
            "ssh://dummy/repo",
            &format!("{home_head_ref}:refs/heads/home-work"),
        ],
        upload_session,
    )
    .await;
    git(&home_checkout, &["checkout", "home-work"]);

    std::fs::write(
        home_checkout.join("FAILOVER.txt"),
        "pushed before holder kill\n",
    )
    .unwrap();
    git(&home_checkout, &["add", "FAILOVER.txt"]);
    git(&home_checkout, &["commit", "-m", "failover commit"]);
    let home_commit_sha = git(&home_checkout, &["rev-parse", "HEAD"]);
    assert_ne!(home_commit_sha, initial_sha);

    let policy = home_remote.receive_policy();
    let receive_session = repo_host_seed
        .open_receive_pack_session(&repo_path, &home_remote, &policy)
        .await
        .expect("open home receive-pack");
    run_git_over_stream(
        &home_checkout,
        &bridge,
        &["push", "ssh://dummy/repo", &format!("HEAD:{home_head_ref}")],
        receive_session,
    )
    .await;

    // Verify packs live in MinIO / object store and refs live in Postgres.
    let live_packs = repo_store
        .list_live_packs(&pg_tenant, &repo_id)
        .await
        .expect("list live packs");
    assert!(
        !live_packs.is_empty(),
        "expected at least one committed pack in Postgres"
    );
    let pack_prefix = TenantKeyBuilder::new(obj_tenant)
        .prefix(ObjectKind::Repos, &[&repo_id, "packs"])
        .expect("packs key prefix");
    let listed_objects = object_store
        .list(&pack_prefix, ListOptions::default())
        .await
        .expect("list packs in object store");
    for pack in &live_packs {
        assert!(
            listed_objects.objects.iter().any(|e| e
                .key
                .as_str()
                .ends_with(&format!("pack-{}.pack", pack.pack_sha))),
            "missing .pack for {} in object store",
            pack.pack_sha
        );
        assert!(
            listed_objects.objects.iter().any(|e| e
                .key
                .as_str()
                .ends_with(&format!("pack-{}.idx", pack.pack_sha))),
            "missing .idx for {} in object store",
            pack.pack_sha
        );
    }
    assert_no_repo_data(&seed_data_dir);

    let (_, seed_epoch) = common::tenant_lease_row(&pool, &tenant).await;
    served_seed
        .fence()
        .fire("test: hand off to real server process");
    served_seed.stopped().await;

    // -------------------------------------------------------------------------
    // Phase 2: Real `intentd-server` OS child process (`srv-holder-1`) claims
    // the cloud tenant via dynamic placement with `INTENTD_REPOS_URL`, then is
    // killed with `SIGKILL`.
    // -------------------------------------------------------------------------
    add_tenant_placement(&pool, &pg_tenant, PlacementKind::Cloud)
        .await
        .expect("register cloud tenant in tenant_placement");

    let server1_data_dir = dir.path().join("server1-data");
    let server1_log = dir.path().join("srv-holder-1.log");
    let srv_cert_str = srv_cert_path.to_string_lossy().into_owned();
    let srv_key_str = srv_key_path.to_string_lossy().into_owned();
    let ca_cert_str = ca_cert_path.to_string_lossy().into_owned();
    let extra_env = [
        (REPOS_URL_ENV, repos_url.as_str()),
        (INTERNAL_PORT_ENV, "0"),
        (INTERNAL_CERT_ENV, srv_cert_str.as_str()),
        (INTERNAL_KEY_ENV, srv_key_str.as_str()),
        (INTERNAL_CA_ENV, ca_cert_str.as_str()),
    ];
    let mut holder1_child = common::spawn_dynamic_server_child(&common::DynamicServerChildConfig {
        db_url: &db_url,
        instance: "srv-holder-1",
        data_dir: &server1_data_dir,
        log_path: &server1_log,
        secrets_key_b64: "VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVU=",
        extra_env: &extra_env,
    });

    // Wait for the real `intentd-server` child process to claim the cloud tenant lease.
    let epoch1 = common::wait_for_child_lease_claim(
        &pool,
        &tenant,
        "srv-holder-1",
        seed_epoch,
        Duration::from_secs(30),
        &mut holder1_child,
        &server1_log,
    )
    .await;

    let holder1_log_text = std::fs::read_to_string(&server1_log).unwrap_or_default();
    assert!(
        holder1_log_text.contains("cloud repository service client configured"),
        "expected srv-holder-1 to configure intentd-repos client; log:\n{holder1_log_text}"
    );

    // While the real `srv-holder-1` process holds the lease, Server 2 is refused with NotOwner.
    let server2_data_dir = dir.path().join("server2-data");
    let contended = serve_tenant_with_kind_and_repos(
        pool.clone(),
        &tenant,
        &server2_data_dir,
        "srv-holder-2",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::Cloud,
        Some(make_repos_client()),
    )
    .await;
    assert!(
        matches!(contended, Err(Error::NotOwner(_))),
        "server 2 must be refused with NotOwner while real srv-holder-1 process holds the lease"
    );
    assert_no_repo_data(&server1_data_dir);

    // SIGKILL the real `intentd-server` holder process (abrupt crash: lease is NOT released).
    holder1_child
        .kill_tree()
        .expect("SIGKILL real intentd-server holder process");
    let _ = holder1_child.wait();

    // Wipe the intentd-repos local replica cache so Server 2 must hydrate packs from S3
    // and read refs from Postgres.
    if repos_cache_dir.exists() {
        std::fs::remove_dir_all(&repos_cache_dir).expect("wipe repos replica cache");
    }
    std::fs::create_dir_all(&repos_cache_dir).expect("recreate empty repos cache");

    // -------------------------------------------------------------------------
    // Phase 3: Server 2 takes over the expired tenant lease (cold data dir,
    // higher epoch), proves killed holder's epoch is fenced, pushes via
    // intentd-repos, and creates + merges a PR against mock GitHub.
    // -------------------------------------------------------------------------
    let merge_sha = "1111111111111111111111111111111111111111".to_owned();
    let mock_github = MockGitHubServer::start(
        test_github_token.clone(),
        home_commit_sha.clone(),
        merge_sha.clone(),
    )
    .await;

    let mut served2 = tokio::time::timeout(
        intentd_test_support::test_timeout(LEASE_TTL + Duration::from_secs(30)),
        async {
            loop {
                match serve_tenant_with_kind_and_repos(
                    pool.clone(),
                    &tenant,
                    &server2_data_dir,
                    "srv-holder-2",
                    lease_timing(),
                    TenantSweepTiming::default(),
                    keyring(),
                    OrchestratorOnly::for_tests(),
                    TenantKind::Cloud,
                    Some(make_repos_client()),
                )
                .await
                {
                    Ok(served) => break served,
                    Err(Error::NotOwner(_)) => {
                        // timing-guard: poll interval while waiting for SIGKILL'd holder's lease to expire
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    Err(other) => panic!("server 2 unexpected error claiming lease: {other:?}"),
                }
            }
        },
    )
    .await
    .expect("server 2 timed out claiming tenant lease after srv-holder-1 SIGKILL");

    let (holder2, epoch2) = common::tenant_lease_row(&pool, &tenant).await;
    assert_eq!(holder2, "srv-holder-2");
    assert!(
        epoch2 > epoch1,
        "new holder epoch ({epoch2}) must exceed SIGKILL'd holder epoch ({epoch1})"
    );

    // A stale RepositoryHost carrying the SIGKILL'd holder's epoch (epoch1) is fenced by intentd-repos.
    let stale_holder1_host = ReposServiceHost::new(
        make_repos_client(),
        &tenant,
        epoch1,
        tokio::runtime::Handle::current(),
    );
    {
        let stale_storage = stale_holder1_host.git_storage();
        let rp = repo_path.clone();
        let stale_ref = format!("refs/intent/ws/{}/agents/zombie/base", ws.id.as_str());
        let commit_oid = git2::Oid::from_str(&home_commit_sha).unwrap();
        let err = tokio::task::spawn_blocking(move || {
            let repo = stale_storage.open(&rp).unwrap();
            repo.update_ref(&stale_ref, RefExpect::Absent, Some(commit_oid), "zombie")
        })
        .await
        .unwrap()
        .expect_err("SIGKILL'd holder's stale epoch must be fenced");
        assert!(
            err.message().contains("fenced"),
            "expected fenced error for stale holder, got: {err}"
        );
    }

    let svc2 = served2
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(OneCloudHome))
        .with_allow_test_clone_urls(true)
        .with_github_api_base_uri(mock_github.base_url.clone());

    // Server 2 sees the workspace with no local repo/worktree paths, and resolves
    // refs and git config from the service/Postgres.
    let reloaded = svc2
        .store()
        .get_workspace(&ws.id)
        .await
        .expect("get workspace on server 2");
    assert_eq!(reloaded.repo_id.as_deref(), Some(repo_id.as_str()));
    assert!(reloaded.repository_path.is_none());
    assert!(reloaded.worktree_path.is_none());

    let cfg2 = with_caller(Caller::Daemon, svc2.git_get_config(ws.id.clone()))
        .await
        .expect("server 2 git.getConfig from cold cache");
    assert!(cfg2.contains(&origin_url));

    let home_commit_oid = git2::Oid::from_str(&home_commit_sha).unwrap();
    {
        let git_store2 = svc2.repository_host().git_storage();
        let rp = repo_path.clone();
        let href = home_head_ref.clone();
        let actual = tokio::task::spawn_blocking(move || {
            let repo = git_store2.open(&rp).unwrap();
            repo.find_commit_ref(&href).unwrap()
        })
        .await
        .unwrap();
        assert_eq!(
            actual,
            Some(home_commit_oid),
            "server 2 must read home/head ref from intentd-repos / Postgres"
        );
    }

    // Server 2 pushes the branch to the forge via intentd-repos :pushToForge
    // (re-hydrating packs from MinIO S3 after the replica cache wipe).
    let push_res = with_caller(Caller::Daemon, svc2.git_push(ws.id.clone(), false))
        .await
        .expect("server 2 git.push via intentd-repos");
    assert_eq!(push_res["branch"], ws.branch);
    assert_eq!(push_res["pushedSha"], home_commit_sha);
    assert_eq!(
        git(
            &bare_origin,
            &["rev-parse", &format!("refs/heads/{}", ws.branch)]
        ),
        home_commit_sha,
        "forge branch must contain the commit pushed before holder failover"
    );

    // Server 2 creates a PR against mock GitHub using the tenant's secret from Postgres.
    let pr_created = with_caller(
        Caller::Daemon,
        svc2.github_pulls_create(
            "intent-hq".into(),
            "cloud-failover-demo".into(),
            "Cloud failover PR".into(),
            "Created on new holder after failover".into(),
            ws.branch.clone(),
            "main".into(),
            false,
        ),
    )
    .await
    .expect("server 2 github.pullsCreate against mock GitHub");
    assert_eq!(pr_created["pull"]["number"], 42);
    assert_eq!(pr_created["pull"]["state"], "open");
    assert_eq!(pr_created["pull"]["headRef"], ws.branch);
    assert_eq!(pr_created["pull"]["baseRef"], "main");
    assert_eq!(pr_created["pull"]["headSha"], home_commit_sha);

    // Server 2 merges the PR against mock GitHub.
    let pr_merged = with_caller(
        Caller::Daemon,
        svc2.github_pulls_merge(
            "intent-hq".into(),
            "cloud-failover-demo".into(),
            42,
            Some("squash".into()),
            Some("Squash cloud failover PR".into()),
            None,
        ),
    )
    .await
    .expect("server 2 github.pullsMerge against mock GitHub");
    assert_eq!(pr_merged["merged"], true);
    assert_eq!(pr_merged["sha"], merge_sha);

    // Verify mock GitHub saw both authenticated requests.
    {
        let gh_state = mock_github.state.lock().unwrap();
        assert_eq!(gh_state.created_prs.len(), 1);
        assert_eq!(gh_state.created_prs[0]["head"], ws.branch);
        assert_eq!(gh_state.created_prs[0]["base"], "main");
        assert_eq!(gh_state.merged_prs.len(), 1);
        assert_eq!(gh_state.merged_prs[0]["merge_method"], "squash");
        assert_eq!(gh_state.saw_expected_auth, 2);
    }

    // Zero clones / repository data on EITHER server's disk.
    assert_no_repo_data(&server1_data_dir);
    assert_no_repo_data(&server2_data_dir);

    // Verify Postgres still holds the authoritative refs for the repository.
    let refs = repo_store
        .list_refs_by_prefix(&pg_tenant, &repo_id, "refs/intent/ws/")
        .await
        .expect("list refs in Postgres");
    assert!(
        refs.iter()
            .any(|r| r.name == home_head_ref && r.target == home_commit_sha),
        "expected {home_head_ref} -> {home_commit_sha} in Postgres repository_ref"
    );

    mock_github.stop().await;
    let _ = repos_stop_tx.send(());
    let _ = repos_task.await;
    served2.fence().fire("test: done");
    served2.stopped().await;
    drop(minio_guard);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_hosted_orchestrator_in_process_fs_object_store_end_to_end() {
    let Some(pool) = pool().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let origin_root = dir.path().join("fake-github");
    let (bare_origin, initial_sha) = create_bare_origin(&origin_root);
    let origin_url = format!("file://{}", bare_origin.display());

    // Use a Postgres tenant id containing ':' to prove R5 (raw Postgres id vs
    // encoded '=h=<sha256>' object-store & cache key segment) end-to-end.
    let tenant = format!("org:self-e2e-{}", run_id());
    let pg_tenant = PgTenantId::new(&tenant).expect("valid pg tenant id");
    let obj_tenant = ObjTenantId::from_postgres_tenant(&tenant).expect("valid obj tenant id");
    assert!(obj_tenant.key_segment().starts_with("=h="));

    let objects_dir = dir.path().join("objects");
    let object_store: Arc<dyn ObjectStore> = Arc::new(FsObjectStore::new(&objects_dir));

    // Point `pre_receive_bin` directly at the real `intentd-server` binary to
    // prove its argv[0] `"pre-receive"` symlink shim runs without `/bin/sh` or
    // `intent-repo-pre-receive`.
    let mut in_proc_cfg = InProcessReposConfig::from_env(dir.path(), |_| None).unwrap();
    in_proc_cfg.cache_root = dir.path().join("inproc-cache");
    in_proc_cfg.pre_receive_bin = Some(PathBuf::from(env!("CARGO_BIN_EXE_intentd-server")));
    in_proc_cfg.allow_file_urls_for_tests = true;
    let transport: Arc<dyn ReposTransport> = Arc::new(
        InProcessReposTransport::new(pool.clone(), Arc::clone(&object_store), in_proc_cfg)
            .expect("init InProcessReposTransport"),
    );

    let data_dir = dir.path().join("server-data");
    let mut served = serve_tenant_with_kind_and_repos_transport(
        pool.clone(),
        &tenant,
        &data_dir,
        "srv-self-inproc",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&transport)),
    )
    .await
    .expect("serve self-hosted tenant with InProcessReposTransport");

    let svc = served
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(OneCloudHome))
        .with_allow_test_clone_urls(true);
    assert!(
        !svc.repository_host().holds_local_mirror(),
        "object-backed self-hosted tenant must not hold a local mirror"
    );

    // 1. workspace.create registers the repository in-process with zero local clones.
    let ws = with_caller(
        Caller::Daemon,
        svc.create_workspace(
            WorkspaceCreate {
                github_url: Some(origin_url.clone()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("self-hosted workspace.create via in-process RepoEngine")
    .workspace;

    let repo_id = ws.repo_id.clone().expect("workspace must carry repo_id");
    assert!(ws.repository_path.is_none());
    assert!(ws.worktree_path.is_none());
    assert_eq!(ws.base_commit_sha.as_deref(), Some(initial_sha.as_str()));

    let tenant_workspaces_dir = intentd_server::tenant_dir(&data_dir, &tenant).join("workspaces");
    assert!(
        !tenant_workspaces_dir.exists(),
        "object-backed self-hosted tenant must not create <tenant>/workspaces/"
    );

    let repo_host = svc.repository_host();
    let repo_path = cloud_repo_path(&repo_id);

    // 2. Seed home/head, fetch on home checkout, commit, and push via the
    //    `intentd-server` pre-receive symlink shim.
    let home_id = HomeId::new();
    let home_remote = AgentRemote::home(ws.id.as_str(), home_id.as_str()).unwrap();
    let home_head_ref = format!("refs/intent/ws/{}/home/head", ws.id.as_str());
    let initial_oid = git2::Oid::from_str(&initial_sha).unwrap();
    {
        let git_store = repo_host.git_storage();
        let rp = repo_path.clone();
        let href = home_head_ref.clone();
        tokio::task::spawn_blocking(move || {
            let repo = git_store.open(&rp).expect("open managed ref repo");
            repo.update_ref(
                &href,
                RefExpect::Absent,
                Some(initial_oid),
                "seed home head",
            )
            .expect("seed home/head");
        })
        .await
        .unwrap();
    }

    let bridge = write_git_bridge(dir.path());
    let home_checkout = dir.path().join("node-home-checkout");
    std::fs::create_dir_all(&home_checkout).unwrap();
    git(&home_checkout, &["init", "--initial-branch=main"]);

    let upload_session = repo_host
        .open_upload_pack_session(&repo_path, &home_remote)
        .await
        .expect("open home upload-pack");
    let _ = run_git_over_stream(
        &home_checkout,
        &bridge,
        &[
            "fetch",
            "--no-tags",
            "ssh://dummy/repo",
            &format!("{home_head_ref}:refs/heads/home-work"),
        ],
        upload_session,
    )
    .await;
    git(&home_checkout, &["checkout", "home-work"]);
    std::fs::write(
        home_checkout.join("SELF_HOSTED.txt"),
        "from self-hosted home\n",
    )
    .unwrap();
    git(&home_checkout, &["add", "SELF_HOSTED.txt"]);
    git(&home_checkout, &["commit", "-m", "self-hosted home commit"]);
    let home_commit_sha = git(&home_checkout, &["rev-parse", "HEAD"]);
    assert_ne!(home_commit_sha, initial_sha);

    let policy = home_remote.receive_policy();
    let receive_session = repo_host
        .open_receive_pack_session(&repo_path, &home_remote, &policy)
        .await
        .expect("open home receive-pack");
    let _ = run_git_over_stream(
        &home_checkout,
        &bridge,
        &["push", "ssh://dummy/repo", &format!("HEAD:{home_head_ref}")],
        receive_session,
    )
    .await;

    // Verify packs landed in FsObjectStore under the encoded key_segment and
    // refs landed in Postgres under the raw ':' tenant id.
    let packs_prefix = TenantKeyBuilder::new(obj_tenant.clone())
        .prefix(ObjectKind::Repos, &[&repo_id, "packs"])
        .expect("packs prefix");
    let pack_page = object_store
        .list(&packs_prefix, ListOptions::default())
        .await
        .expect("list packs in FsObjectStore");
    assert!(
        pack_page.objects.len() >= 2,
        "expected pack + idx in FsObjectStore, got {}",
        pack_page.objects.len()
    );
    let repo_store = RepositoryStore::new(pool.clone());
    let pg_refs = repo_store
        .list_refs_by_prefix(&pg_tenant, &repo_id, &home_head_ref)
        .await
        .expect("list refs in Postgres");
    assert!(
        pg_refs
            .iter()
            .any(|r| r.name == home_head_ref && r.target == home_commit_sha),
        "Postgres repository_ref must hold pushed home/head under raw tenant id"
    );

    // 3. Replica (`lease_epoch = 0`, `Some(pool)`) reads `remote_url` and refs
    //    but is fenced on ref writes.
    let replica_data_dir = dir.path().join("replica-data");
    let replica = serve_replica_with_kind_and_repos_transport(
        pool.clone(),
        &tenant,
        &replica_data_dir,
        "srv-self-replica",
        keyring(),
        OrchestratorOnly::for_tests(),
        ReplicaTiming::default(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&transport)),
    )
    .await
    .expect("serve self-hosted replica");
    let replica_host = replica.services().repository_host();
    {
        let host = Arc::clone(&replica_host);
        let rp = repo_path.clone();
        let url = tokio::task::spawn_blocking(move || host.remote_url(&rp, "origin"))
            .await
            .unwrap()
            .expect("replica remote_url");
        assert_eq!(url.as_deref(), Some(origin_url.as_str()));
    }
    {
        let r_store = replica_host.git_storage();
        let rp = repo_path.clone();
        let href = home_head_ref.clone();
        let expected_oid = git2::Oid::from_str(&home_commit_sha).unwrap();
        let (found, write_err) = tokio::task::spawn_blocking(move || {
            let repo = r_store.open(&rp).expect("open replica ref repo");
            let found = repo
                .find_commit_ref(&href)
                .expect("replica find_commit_ref");
            let write_err = repo
                .update_ref(
                    "refs/intent/ws/replica-fence/base",
                    RefExpect::Absent,
                    Some(expected_oid),
                    "replica write must be fenced",
                )
                .expect_err("replica lease_epoch=0 write must be fenced");
            (found, write_err)
        })
        .await
        .unwrap();
        assert_eq!(found, Some(expected_oid));
        assert!(
            write_err.message().contains("fenced"),
            "expected fenced error from replica write, got: {write_err}"
        );
    }
    replica.shutdown().await;

    // 4. Tenant-open preflight refuses a self-hosted tenant with unmigrated
    //    legacy files under `<tenant_dir>/workspaces` in object mode.
    let legacy_tenant = format!("t-self-legacy-preflight-{}", run_id());
    let legacy_dir = dir.path().join("legacy-check");
    let legacy_ws_dir = intentd_server::tenant_dir(&legacy_dir, &legacy_tenant)
        .join("workspaces")
        .join("old-hub");
    std::fs::create_dir_all(&legacy_ws_dir).unwrap();
    let preflight_err = serve_tenant_with_kind_and_repos_transport(
        pool.clone(),
        &legacy_tenant,
        &legacy_dir,
        "srv-preflight",
        lease_timing(),
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(Arc::clone(&transport)),
    )
    .await
    .err()
    .expect("tenant with non-empty legacy workspaces dir must be refused in object mode");
    let preflight_msg = preflight_err.to_string();
    assert!(
        preflight_msg.contains("INTENTD_ORCHESTRATOR_STORAGE_MODE=legacy"),
        "preflight error must name INTENTD_ORCHESTRATOR_STORAGE_MODE=legacy, got: {preflight_msg}"
    );

    assert_no_repo_data(&data_dir);
    served.fence().fire("test: done");
    served.stopped().await;
}

/// Two-process `SIGKILL` failover + PR create/merge on `TenantKind::SelfHosted`
/// using the local `FsObjectStore` + `InProcessReposTransport` path (zero S3,
/// zero `intentd-repos`, zero server-side clones).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_hosted_orchestrator_failover_sigkill_creates_and_merges_pr_with_zero_clones() {
    let Some((db_url, pool)) = common::fresh_isolated_db().await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let origin_root = dir.path().join("fake-github");
    let (bare_origin, initial_sha) = create_bare_origin(&origin_root);
    let origin_url = format!("file://{}", bare_origin.display());

    let shared_objects_dir = dir.path().join("shared-objects");
    let object_store: Arc<dyn ObjectStore> = Arc::new(FsObjectStore::new(&shared_objects_dir));
    let tenant = format!("t-self-failover-{}", run_id());
    let pg_tenant = PgTenantId::new(&tenant).unwrap();
    let test_github_token = format!("ghp_self_failover_{}", run_id());

    let make_transport = |cache_dir: PathBuf| -> Arc<dyn ReposTransport> {
        let mut cfg = InProcessReposConfig::from_env(dir.path(), |_| None).unwrap();
        cfg.cache_root = cache_dir;
        cfg.pre_receive_bin = Some(PathBuf::from(env!("CARGO_BIN_EXE_intentd-server")));
        cfg.allow_file_urls_for_tests = true;
        Arc::new(
            InProcessReposTransport::new(pool.clone(), Arc::clone(&object_store), cfg)
                .expect("init InProcessReposTransport"),
        )
    };

    // Phase 1: Seed workspace, home commit push, and GitHub PAT on Holder 0.
    let seed_data_dir = dir.path().join("seed-data");
    let seed_cache = dir.path().join("seed-cache");
    let seed_lease = short_lease(Duration::from_secs(3), Duration::from_secs(1));
    let mut served_seed = serve_tenant_with_kind_and_repos_transport(
        pool.clone(),
        &tenant,
        &seed_data_dir,
        "srv-self-seed",
        seed_lease,
        TenantSweepTiming::default(),
        keyring(),
        OrchestratorOnly::for_tests(),
        TenantKind::SelfHosted,
        Some(make_transport(seed_cache.clone())),
    )
    .await
    .expect("seed self-hosted tenant");

    {
        let secrets = Arc::clone(served_seed.secrets());
        let token = test_github_token.clone();
        tokio::task::spawn_blocking(move || {
            secrets
                .store(intent_sourcecontrol::token::SECRET_ACCOUNT, &token)
                .expect("store tenant github_token");
        })
        .await
        .unwrap();
    }

    let svc_seed = served_seed
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(OneCloudHome))
        .with_allow_test_clone_urls(true);

    let ws = with_caller(
        Caller::Daemon,
        svc_seed.create_workspace(
            WorkspaceCreate {
                github_url: Some(origin_url.clone()),
                ..Default::default()
            },
            None,
        ),
    )
    .await
    .expect("seed self-hosted workspace.create")
    .workspace;
    let repo_id = ws.repo_id.clone().expect("workspace repo_id");
    assert!(ws.repository_path.is_none());
    assert!(ws.worktree_path.is_none());

    let repo_host_seed = svc_seed.repository_host();
    let repo_path = cloud_repo_path(&repo_id);
    let home_id = HomeId::new();
    let home_remote = AgentRemote::home(ws.id.as_str(), home_id.as_str()).unwrap();
    let home_head_ref = format!("refs/intent/ws/{}/home/head", ws.id.as_str());
    let initial_oid = git2::Oid::from_str(&initial_sha).unwrap();
    {
        let git_store = repo_host_seed.git_storage();
        let rp = repo_path.clone();
        let href = home_head_ref.clone();
        tokio::task::spawn_blocking(move || {
            let repo = git_store.open(&rp).unwrap();
            repo.update_ref(
                &href,
                RefExpect::Absent,
                Some(initial_oid),
                "seed home head",
            )
            .unwrap();
        })
        .await
        .unwrap();
    }

    let bridge = write_git_bridge(dir.path());
    let home_checkout = dir.path().join("node-home-checkout");
    std::fs::create_dir_all(&home_checkout).unwrap();
    git(&home_checkout, &["init", "--initial-branch=main"]);
    let upload_session = repo_host_seed
        .open_upload_pack_session(&repo_path, &home_remote)
        .await
        .expect("seed upload-pack");
    let _ = run_git_over_stream(
        &home_checkout,
        &bridge,
        &[
            "fetch",
            "--no-tags",
            "ssh://dummy/repo",
            &format!("{home_head_ref}:refs/heads/home-work"),
        ],
        upload_session,
    )
    .await;
    git(&home_checkout, &["checkout", "home-work"]);
    std::fs::write(home_checkout.join("FAILOVER.txt"), "self-hosted failover\n").unwrap();
    git(&home_checkout, &["add", "FAILOVER.txt"]);
    git(
        &home_checkout,
        &["commit", "-m", "self-hosted failover commit"],
    );
    let home_commit_sha = git(&home_checkout, &["rev-parse", "HEAD"]);
    assert_ne!(home_commit_sha, initial_sha);

    let policy = home_remote.receive_policy();
    let receive_session = repo_host_seed
        .open_receive_pack_session(&repo_path, &home_remote, &policy)
        .await
        .expect("seed receive-pack");
    let _ = run_git_over_stream(
        &home_checkout,
        &bridge,
        &["push", "ssh://dummy/repo", &format!("HEAD:{home_head_ref}")],
        receive_session,
    )
    .await;

    let (_seed_holder, seed_epoch) = common::tenant_lease_row(&pool, &tenant).await;
    served_seed.fence().fire("seed handoff");
    served_seed.stopped().await;
    served_seed
        .lease()
        .release()
        .await
        .expect("release seed lease");

    // Phase 2: Spawn a real `intentd-server` OS process serving this static
    // self-hosted tenant on `INTENTD_OBJECTS_FS_DIR`, then SIGKILL it.
    let server1_data_dir = dir.path().join("server1-data");
    let server1_log = dir.path().join("server1.log");
    std::fs::create_dir_all(&server1_data_dir).unwrap();
    let log_file = std::fs::File::create(&server1_log).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_intentd-server"));
    cmd.env("INTENTD_POSTGRES_URL", &db_url)
        .env("INTENTD_POSTGRES_TENANTS", &tenant)
        .env("INTENTD_SERVER_INSTANCE", "srv-self-holder-1")
        .env("INTENTD_SERVER_WS_PORT", "0")
        .env("INTENTD_DATA_DIR", &server1_data_dir)
        .env(
            intentd_server::object_storage::ORCHESTRATOR_STORAGE_MODE_ENV,
            "object",
        )
        .env(
            intentd_server::object_storage::FS_DIR_ENV,
            &shared_objects_dir,
        )
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env(
            "INTENTD_SECRETS_KEY",
            "VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVU=",
        )
        .env("INTENTD_SECRETS_KEY_ID", "k1")
        .env_remove(intentd_server::placement::PLACEMENT_ENV)
        .env_remove(intentd_server::REPLICA_ENV)
        .env_remove(intentd_server::REQUEST_WRITES_ENV)
        .env_remove(intentd_server::HANDOFF_ENV)
        .env_remove(REPOS_URL_ENV)
        .stdin(std::process::Stdio::null())
        .stdout(log_file.try_clone().unwrap())
        .stderr(log_file);
    let mut holder1_child = intentd_test_support::GuardedChild::spawn(&mut cmd)
        .expect("spawn real intentd-server holder 1");

    let epoch1 = common::wait_for_child_lease_claim(
        &pool,
        &tenant,
        "srv-self-holder-1",
        seed_epoch,
        Duration::from_secs(30),
        &mut holder1_child,
        &server1_log,
    )
    .await;
    assert!(epoch1 > seed_epoch);

    // Abruptly SIGKILL Server 1 without releasing its lease.
    holder1_child.kill().expect("SIGKILL srv-self-holder-1");
    let _ = holder1_child.wait();

    // Wipe seed cache too so Server 2 starts completely cold and must hydrate
    // packs from `FsObjectStore` and refs from Postgres.
    let _ = std::fs::remove_dir_all(&seed_cache);

    // Phase 3: Server 2 claims the expired lease (cold data dir, cold cache,
    // higher epoch), proves epoch1 is fenced, pushes to forge, creates & merges PR.
    let merge_sha = "2222222222222222222222222222222222222222".to_owned();
    let mock_github = MockGitHubServer::start(
        test_github_token.clone(),
        home_commit_sha.clone(),
        merge_sha.clone(),
    )
    .await;

    let server2_data_dir = dir.path().join("server2-data");
    let server2_cache = dir.path().join("server2-cache");
    let server2_transport = make_transport(server2_cache);
    let mut served2 = tokio::time::timeout(
        intentd_test_support::test_timeout(LEASE_TTL + Duration::from_secs(30)),
        async {
            loop {
                match serve_tenant_with_kind_and_repos_transport(
                    pool.clone(),
                    &tenant,
                    &server2_data_dir,
                    "srv-self-holder-2",
                    lease_timing(),
                    TenantSweepTiming::default(),
                    keyring(),
                    OrchestratorOnly::for_tests(),
                    TenantKind::SelfHosted,
                    Some(Arc::clone(&server2_transport)),
                )
                .await
                {
                    Ok(served) => break served,
                    Err(Error::NotOwner(_)) => {
                        // timing-guard: poll interval while waiting for SIGKILL'd holder's lease to expire
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    Err(other) => panic!("server 2 unexpected error claiming lease: {other:?}"),
                }
            }
        },
    )
    .await
    .expect("server 2 timed out claiming lease after srv-self-holder-1 SIGKILL");

    let (holder2, epoch2) = common::tenant_lease_row(&pool, &tenant).await;
    assert_eq!(holder2, "srv-self-holder-2");
    assert!(epoch2 > epoch1);

    // Stale epoch1 from the SIGKILL'd process is fenced.
    let stale_host = ReposServiceHost::from_transport(
        Arc::clone(&server2_transport),
        &tenant,
        epoch1,
        tokio::runtime::Handle::current(),
    )
    .with_is_cloud(false);
    {
        let stale_storage = stale_host.git_storage();
        let rp = repo_path.clone();
        let stale_ref = format!("refs/intent/ws/{}/agents/zombie/base", ws.id.as_str());
        let commit_oid = git2::Oid::from_str(&home_commit_sha).unwrap();
        let err = tokio::task::spawn_blocking(move || {
            let repo = stale_storage.open(&rp).unwrap();
            repo.update_ref(&stale_ref, RefExpect::Absent, Some(commit_oid), "zombie")
        })
        .await
        .unwrap()
        .expect_err("SIGKILL'd holder's stale epoch must be fenced");
        assert!(err.message().contains("fenced"), "got: {err}");
    }

    let svc2 = served2
        .services()
        .clone()
        .with_remote_launch_port(Arc::new(OneCloudHome))
        .with_allow_test_clone_urls(true)
        .with_github_api_base_uri(mock_github.base_url.clone());

    let push_res = with_caller(Caller::Daemon, svc2.git_push(ws.id.clone(), false))
        .await
        .expect("server 2 git.push from cold FsObjectStore hydration");
    assert_eq!(push_res["branch"], ws.branch);
    assert_eq!(push_res["pushedSha"], home_commit_sha);
    assert_eq!(
        git(
            &bare_origin,
            &["rev-parse", &format!("refs/heads/{}", ws.branch)]
        ),
        home_commit_sha
    );

    let pr_created = with_caller(
        Caller::Daemon,
        svc2.github_pulls_create(
            "intent-hq".into(),
            "cloud-failover-demo".into(),
            "Self-hosted failover PR".into(),
            "Created on new holder after SIGKILL failover".into(),
            ws.branch.clone(),
            "main".into(),
            false,
        ),
    )
    .await
    .expect("server 2 github.pullsCreate");
    assert_eq!(pr_created["pull"]["number"], 42);

    let pr_merged = with_caller(
        Caller::Daemon,
        svc2.github_pulls_merge(
            "intent-hq".into(),
            "cloud-failover-demo".into(),
            42,
            Some("squash".into()),
            Some("Squash self-hosted failover PR".into()),
            None,
        ),
    )
    .await
    .expect("server 2 github.pullsMerge");
    assert_eq!(pr_merged["merged"], true);
    assert_eq!(pr_merged["sha"], merge_sha);

    // Zero clones / repository data on EITHER server's disk.
    assert_no_repo_data(&server1_data_dir);
    assert_no_repo_data(&server2_data_dir);

    let repo_store = RepositoryStore::new(pool.clone());
    let refs = repo_store
        .list_refs_by_prefix(&pg_tenant, &repo_id, "refs/intent/ws/")
        .await
        .expect("list refs in Postgres");
    assert!(refs
        .iter()
        .any(|r| r.name == home_head_ref && r.target == home_commit_sha));

    mock_github.stop().await;
    served2.fence().fire("test: done");
    served2.stopped().await;
}
