//! Central repository service metadata, pack inventory, and CAS ref store
//! (Postgres only, tenant-sharded by `tenant_id`).
//!
//! Used by `intentd-repos` through a narrow database role
//! ([`REPOSITORY_SERVICE_GRANTS`]) that has read/write grants on
//! `repository`, `repository_pack`, and `repository_ref`, row-lock grants on
//! `quota_lock`, and read-only access to the tenant lease row in `lease`.

use std::collections::BTreeSet;
use std::time::Duration;

use intent_core::{Error, Result};
use sqlx::Postgres;
use time::OffsetDateTime;

use super::lease::check_tenant_lease_epoch;
use super::{db, PgPool, TenantId};

const REPO_QUOTA_SCOPE: &str = "repository";
const REPO_QUOTA_KEY: &str = "";
const REPOS_LEASE_SCOPE_PREFIX: &str = "repos.";

/// The grants the `intentd-repos` database role needs, and all it needs
/// (with `USAGE` on the schema): `GRANT … TO <role>` each.
///
/// The role has no access to `tenant_writer`, `tenant_secrets`, `workspace`,
/// or any other tenant table, only `SELECT` on the `lease` columns needed to
/// verify a caller-supplied tenant-lease epoch, `SELECT (tenant, status)` on
/// cluster-scoped `tenant_placement` for background sweep discovery, and
/// `EXECUTE` on the `repos.*`-scoped lease helpers.
pub const REPOSITORY_SERVICE_GRANTS: &[&str] = &[
    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE repository",
    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE repository_pack",
    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE repository_ref",
    "GRANT SELECT, INSERT, UPDATE ON TABLE quota_lock",
    "GRANT SELECT (tenant, status) ON TABLE tenant_placement",
    "GRANT SELECT (tenant_id, scope, lease_key, holder, lease_id, token, expires_at) \
     ON TABLE lease",
    "GRANT EXECUTE ON FUNCTION intent_lock_tenant_lease_share(text)",
    "GRANT EXECUTE ON FUNCTION intent_repos_lease_acquire(text, text, text, text, text, bigint)",
    "GRANT EXECUTE ON FUNCTION intent_repos_lease_renew(text, text, text, text, bigint, bigint)",
    "GRANT EXECUTE ON FUNCTION intent_repos_lease_release(text, text, text, text, bigint)",
    "GRANT EXECUTE ON FUNCTION intent_repos_lease_guard(text, text, text, text, bigint)",
];

/// A `repos.*`-scoped lease held on the unified `lease` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoLease {
    pub tenant_id: String,
    pub scope: String,
    pub key: String,
    pub holder: String,
    pub lease_id: String,
    pub token: i64,
}

/// One placed tenant discovered from cluster-scoped `tenant_placement`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacedTenant {
    pub tenant_id: String,
    pub kind: String,
    pub status: String,
}

/// Lifecycle state of a `repository` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepositoryState {
    Ready,
    Deleting,
}

impl RepositoryState {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Deleting => "deleting",
        }
    }
}

impl TryFrom<String> for RepositoryState {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        match value.as_str() {
            "ready" => Ok(Self::Ready),
            "deleting" => Ok(Self::Deleting),
            other => Err(Error::Internal(format!(
                "unknown repository state {other:?}"
            ))),
        }
    }
}

/// A row in `repository`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepositoryRecord {
    pub tenant_id: String,
    pub repo_id: String,
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: String,
    pub default_branch: Option<String>,
    pub bytes_stored: i64,
    pub state: RepositoryState,
    pub created_at: OffsetDateTime,
    pub last_full_repack_at: Option<OffsetDateTime>,
    pub unused_since: Option<OffsetDateTime>,
}

fn timestamp_ms(ms: i64) -> Result<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .map_err(|e| Error::Internal(format!("postgres: timestamp out of range: {e}")))
}

#[derive(sqlx::FromRow)]
struct RepositoryRow {
    tenant_id: String,
    repo_id: String,
    provider: String,
    host: String,
    owner: String,
    name: String,
    hub_key: String,
    remote_url: String,
    default_branch: Option<String>,
    bytes_stored: i64,
    state: String,
    created_at_ms: i64,
    last_full_repack_at_ms: Option<i64>,
    unused_since_ms: Option<i64>,
}

impl TryFrom<RepositoryRow> for RepositoryRecord {
    type Error = Error;

    fn try_from(row: RepositoryRow) -> Result<Self> {
        Ok(Self {
            tenant_id: row.tenant_id,
            repo_id: row.repo_id,
            provider: row.provider,
            host: row.host,
            owner: row.owner,
            name: row.name,
            hub_key: row.hub_key,
            remote_url: row.remote_url,
            default_branch: row.default_branch,
            bytes_stored: row.bytes_stored,
            state: RepositoryState::try_from(row.state)?,
            created_at: timestamp_ms(row.created_at_ms)?,
            last_full_repack_at: row.last_full_repack_at_ms.map(timestamp_ms).transpose()?,
            unused_since: row.unused_since_ms.map(timestamp_ms).transpose()?,
        })
    }
}

/// Input to [`RepositoryStore::ensure_repository`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnsureRepository {
    pub repo_id: String,
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: String,
    pub default_branch: Option<String>,
}

/// Outcome of [`RepositoryStore::ensure_repository`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnsureRepositoryOutcome {
    Created(RepositoryRecord),
    Existing(RepositoryRecord),
    QuotaExceeded { active_repos: u64 },
}

/// A row in `repository_pack`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepositoryPackRecord {
    pub tenant_id: String,
    pub repo_id: String,
    pub pack_sha: String,
    pub bytes: i64,
    pub objects: i64,
    pub generation: i64,
    pub created_at: OffsetDateTime,
    pub retired_at: Option<OffsetDateTime>,
}

#[derive(sqlx::FromRow)]
struct RepositoryPackRow {
    tenant_id: String,
    repo_id: String,
    pack_sha: String,
    bytes: i64,
    objects: i64,
    generation: i64,
    created_at_ms: i64,
    retired_at_ms: Option<i64>,
}

impl TryFrom<RepositoryPackRow> for RepositoryPackRecord {
    type Error = Error;

    fn try_from(row: RepositoryPackRow) -> Result<Self> {
        Ok(Self {
            tenant_id: row.tenant_id,
            repo_id: row.repo_id,
            pack_sha: row.pack_sha,
            bytes: row.bytes,
            objects: row.objects,
            generation: row.generation,
            created_at: timestamp_ms(row.created_at_ms)?,
            retired_at: row.retired_at_ms.map(timestamp_ms).transpose()?,
        })
    }
}

/// Input to [`RepositoryStore::insert_pack`] or [`RepositoryStore::retire_packs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewRepositoryPack {
    pub pack_sha: String,
    pub bytes: i64,
    pub objects: i64,
    pub generation: i64,
}

/// Outcome of [`RepositoryStore::insert_pack`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InsertPackOutcome {
    Inserted(RepositoryPackRecord),
    AlreadyExists(RepositoryPackRecord),
    QuotaExceeded { used_bytes: u64 },
}

/// A row in `repository_ref`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepositoryRefRecord {
    pub tenant_id: String,
    pub repo_id: String,
    pub name: String,
    pub target: String,
    pub updated_at: OffsetDateTime,
}

#[derive(sqlx::FromRow)]
struct RepositoryRefRow {
    tenant_id: String,
    repo_id: String,
    name: String,
    target: String,
    updated_at_ms: i64,
}

impl TryFrom<RepositoryRefRow> for RepositoryRefRecord {
    type Error = Error;

    fn try_from(row: RepositoryRefRow) -> Result<Self> {
        Ok(Self {
            tenant_id: row.tenant_id,
            repo_id: row.repo_id,
            name: row.name,
            target: row.target,
            updated_at: timestamp_ms(row.updated_at_ms)?,
        })
    }
}

/// Precondition on one ref inside [`RepositoryStore::update_refs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefExpectation {
    /// Ref must not exist (create-only). Note: when paired with
    /// `new_target: None`, this check is best-effort under `READ COMMITTED`
    /// because Postgres does not lock absent rows.
    Absent,
    /// Ref must exist with this exact target.
    Exact(String),
    /// Any current state (absent or any target) is accepted.
    Any,
}

/// One ref mutation inside an all-or-nothing [`RepositoryStore::update_refs`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefUpdate {
    pub name: String,
    pub expected: RefExpectation,
    /// `Some(target)` creates or updates the ref; `None` deletes it.
    pub new_target: Option<String>,
}

/// Which ref failed its precondition in [`RepositoryStore::update_refs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefConflict {
    pub name: String,
    pub expected: RefExpectation,
    pub actual: Option<String>,
}

/// Outcome of [`RepositoryStore::update_refs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefUpdateOutcome {
    Applied,
    Conflict(RefConflict),
}

/// Outcome of [`RepositoryStore::commit_push`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitPushOutcome {
    Applied,
    Conflict(RefConflict),
    QuotaExceeded { used_bytes: u64 },
}

/// Outcome of [`RepositoryStore::create_repository_with_initial_state`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateRepoWithStateOutcome {
    Created(RepositoryRecord),
    Existing(RepositoryRecord),
    RepoQuotaExceeded { active_repos: u64 },
    ByteQuotaExceeded { used_bytes: u64 },
}

/// Current repository quota usage for a tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepositoryQuotaUsage {
    pub active_repos: u64,
    pub used_bytes: u64,
}

const SELECT_REPO_BY_ID_SQL: &str = "SELECT tenant_id, repo_id, provider, host, owner, name, \
     hub_key, remote_url, default_branch, bytes_stored, state, \
     (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
     (extract(epoch FROM last_full_repack_at) * 1000)::bigint AS last_full_repack_at_ms, \
     (extract(epoch FROM unused_since) * 1000)::bigint AS unused_since_ms \
     FROM repository WHERE tenant_id = $1 AND repo_id = $2";

const SELECT_REPO_BY_HUB_KEY_SQL: &str = "SELECT tenant_id, repo_id, provider, host, owner, name, \
     hub_key, remote_url, default_branch, bytes_stored, state, \
     (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
     (extract(epoch FROM last_full_repack_at) * 1000)::bigint AS last_full_repack_at_ms, \
     (extract(epoch FROM unused_since) * 1000)::bigint AS unused_since_ms \
     FROM repository WHERE tenant_id = $1 AND hub_key = $2";

const SELECT_REPO_STATE_SQL: &str =
    "SELECT state FROM repository WHERE tenant_id = $1 AND repo_id = $2";

const SELECT_REPO_STATE_FOR_SHARE_SQL: &str =
    "SELECT state FROM repository WHERE tenant_id = $1 AND repo_id = $2 FOR SHARE";

const INSERT_REPO_SQL: &str = "INSERT INTO repository \
     (tenant_id, repo_id, provider, host, owner, name, hub_key, remote_url, default_branch) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
     ON CONFLICT (tenant_id, hub_key) DO NOTHING \
     RETURNING tenant_id, repo_id, provider, host, owner, name, \
     hub_key, remote_url, default_branch, bytes_stored, state, \
     (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
     (extract(epoch FROM last_full_repack_at) * 1000)::bigint AS last_full_repack_at_ms, \
     (extract(epoch FROM unused_since) * 1000)::bigint AS unused_since_ms";

const SELECT_PACK_SQL: &str = "SELECT tenant_id, repo_id, pack_sha, bytes, objects, generation, \
     (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
     (extract(epoch FROM retired_at) * 1000)::bigint AS retired_at_ms \
     FROM repository_pack WHERE tenant_id = $1 AND repo_id = $2 AND pack_sha = $3";

const INSERT_PACK_SQL: &str = "INSERT INTO repository_pack \
     (tenant_id, repo_id, pack_sha, bytes, objects, generation) \
     VALUES ($1, $2, $3, $4, $5, $6) \
     ON CONFLICT (tenant_id, repo_id, pack_sha) DO NOTHING \
     RETURNING tenant_id, repo_id, pack_sha, bytes, objects, generation, \
     (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
     (extract(epoch FROM retired_at) * 1000)::bigint AS retired_at_ms";

const RECOMPUTE_BYTES_STORED_SQL: &str = "UPDATE repository \
     SET bytes_stored = COALESCE(\
       (SELECT SUM(bytes)::bigint FROM repository_pack \
        WHERE tenant_id = $1 AND repo_id = $2 AND retired_at IS NULL), \
       0) \
     WHERE tenant_id = $1 AND repo_id = $2";

async fn lock_repo_quota(tx: &mut sqlx::Transaction<'_, Postgres>, tenant: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO quota_lock (tenant_id, scope, lock_key) VALUES ($1, $2, $3) \
         ON CONFLICT (tenant_id, scope, lock_key) DO NOTHING",
    )
    .bind(tenant)
    .bind(REPO_QUOTA_SCOPE)
    .bind(REPO_QUOTA_KEY)
    .execute(&mut **tx)
    .await
    .map_err(db)?;
    sqlx::query(
        "SELECT 1 FROM quota_lock WHERE tenant_id = $1 AND scope = $2 AND lock_key = $3 \
         FOR UPDATE",
    )
    .bind(tenant)
    .bind(REPO_QUOTA_SCOPE)
    .bind(REPO_QUOTA_KEY)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    Ok(())
}

async fn require_repo_state(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    tenant: &str,
    repo_id: &str,
    require_ready: bool,
) -> Result<()> {
    let sql = if require_ready {
        SELECT_REPO_STATE_FOR_SHARE_SQL
    } else {
        SELECT_REPO_STATE_SQL
    };
    let state: Option<String> = sqlx::query_scalar(sql)
        .bind(tenant)
        .bind(repo_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db)?;
    let Some(state) = state else {
        return Err(Error::NotFound(format!("repository {repo_id} not found")));
    };
    if require_ready && RepositoryState::try_from(state)? != RepositoryState::Ready {
        return Err(Error::InvalidParams(format!(
            "repository {repo_id} is deleting and accepts no new writes"
        )));
    }
    Ok(())
}

async fn apply_ref_updates_in_tx(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    tenant: &str,
    repo_id: &str,
    ordered: &[&RefUpdate],
) -> Result<RefUpdateOutcome> {
    for update in ordered {
        let applied =
            match (&update.expected, &update.new_target) {
                (RefExpectation::Absent, Some(target)) => sqlx::query(
                    "INSERT INTO repository_ref (tenant_id, repo_id, name, target, updated_at) \
                     VALUES ($1, $2, $3, $4, clock_timestamp()) \
                     ON CONFLICT (tenant_id, repo_id, name) DO NOTHING",
                )
                .bind(tenant)
                .bind(repo_id)
                .bind(&update.name)
                .bind(target)
                .execute(&mut **tx)
                .await
                .map_err(db)?
                .rows_affected()
                    == 1,
                (RefExpectation::Absent, None) => {
                    let existing: Option<String> = sqlx::query_scalar(
                        "SELECT target FROM repository_ref \
                     WHERE tenant_id = $1 AND repo_id = $2 AND name = $3 FOR UPDATE",
                    )
                    .bind(tenant)
                    .bind(repo_id)
                    .bind(&update.name)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(db)?;
                    existing.is_none()
                }
                (RefExpectation::Exact(expected), Some(target)) => {
                    sqlx::query(
                        "UPDATE repository_ref SET target = $4, updated_at = clock_timestamp() \
                     WHERE tenant_id = $1 AND repo_id = $2 AND name = $3 AND target = $5",
                    )
                    .bind(tenant)
                    .bind(repo_id)
                    .bind(&update.name)
                    .bind(target)
                    .bind(expected)
                    .execute(&mut **tx)
                    .await
                    .map_err(db)?
                    .rows_affected()
                        == 1
                }
                (RefExpectation::Exact(expected), None) => {
                    sqlx::query(
                        "DELETE FROM repository_ref \
                     WHERE tenant_id = $1 AND repo_id = $2 AND name = $3 AND target = $4",
                    )
                    .bind(tenant)
                    .bind(repo_id)
                    .bind(&update.name)
                    .bind(expected)
                    .execute(&mut **tx)
                    .await
                    .map_err(db)?
                    .rows_affected()
                        == 1
                }
                (RefExpectation::Any, Some(target)) => {
                    sqlx::query(
                    "INSERT INTO repository_ref (tenant_id, repo_id, name, target, updated_at) \
                     VALUES ($1, $2, $3, $4, clock_timestamp()) \
                     ON CONFLICT (tenant_id, repo_id, name) DO UPDATE SET \
                     target = excluded.target, updated_at = excluded.updated_at",
                )
                .bind(tenant)
                .bind(repo_id)
                .bind(&update.name)
                .bind(target)
                .execute(&mut **tx)
                .await
                .map_err(db)?;
                    true
                }
                (RefExpectation::Any, None) => {
                    sqlx::query(
                        "DELETE FROM repository_ref \
                     WHERE tenant_id = $1 AND repo_id = $2 AND name = $3",
                    )
                    .bind(tenant)
                    .bind(repo_id)
                    .bind(&update.name)
                    .execute(&mut **tx)
                    .await
                    .map_err(db)?;
                    true
                }
            };

        if !applied {
            let actual: Option<String> = sqlx::query_scalar(
                "SELECT target FROM repository_ref \
                 WHERE tenant_id = $1 AND repo_id = $2 AND name = $3",
            )
            .bind(tenant)
            .bind(repo_id)
            .bind(&update.name)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db)?;
            return Ok(RefUpdateOutcome::Conflict(RefConflict {
                name: update.name.clone(),
                expected: update.expected.clone(),
                actual,
            }));
        }
    }
    Ok(RefUpdateOutcome::Applied)
}

/// Pool-backed store for `repository`, `repository_pack`, and `repository_ref`.
#[derive(Clone)]
pub struct RepositoryStore {
    pool: PgPool,
}

impl RepositoryStore {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Lightweight database reachability check (`SELECT 1`) for readiness probes.
    ///
    /// # Errors
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal` on
    /// database failure.
    pub async fn ping(&self) -> Result<()> {
        let _: i32 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .map_err(|e| self.pool_err(e))?;
        Ok(())
    }

    fn pool_err(&self, e: sqlx::Error) -> Error {
        match e {
            sqlx::Error::PoolTimedOut => Error::StoreBusy(format!(
                "no postgres connection came free within {} ms",
                self.pool.options().get_acquire_timeout().as_millis()
            )),
            other => db(other),
        }
    }

    /// Ensures a repository row exists for `(tenant, input.hub_key)`,
    /// serializing quota admission with the tenant's `quota_lock` row when
    /// `max_repos` is set.
    ///
    /// # Errors
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal` on
    /// database failure.
    pub async fn ensure_repository(
        &self,
        tenant: &TenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
    ) -> Result<EnsureRepositoryOutcome> {
        if let Some(existing) = self
            .get_repository_by_hub_key(tenant, &input.hub_key)
            .await?
        {
            return Ok(EnsureRepositoryOutcome::Existing(existing));
        }

        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;

        let existing: Option<RepositoryRow> = sqlx::query_as(SELECT_REPO_BY_HUB_KEY_SQL)
            .bind(tenant.as_str())
            .bind(&input.hub_key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;
        if let Some(row) = existing {
            tx.commit().await.map_err(db)?;
            return Ok(EnsureRepositoryOutcome::Existing(row.try_into()?));
        }

        if let Some(cap) = max_repos {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM repository WHERE tenant_id = $1 AND state = 'ready'",
            )
            .bind(tenant.as_str())
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
            let active_repos = u64::try_from(count).unwrap_or_default();
            if active_repos >= cap {
                tx.rollback().await.map_err(db)?;
                return Ok(EnsureRepositoryOutcome::QuotaExceeded { active_repos });
            }
        }

        let inserted: Option<RepositoryRow> = sqlx::query_as(INSERT_REPO_SQL)
            .bind(tenant.as_str())
            .bind(&input.repo_id)
            .bind(&input.provider)
            .bind(&input.host)
            .bind(&input.owner)
            .bind(&input.name)
            .bind(&input.hub_key)
            .bind(&input.remote_url)
            .bind(&input.default_branch)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;

        let outcome = if let Some(row) = inserted {
            EnsureRepositoryOutcome::Created(row.try_into()?)
        } else {
            let row: RepositoryRow = sqlx::query_as(SELECT_REPO_BY_HUB_KEY_SQL)
                .bind(tenant.as_str())
                .bind(&input.hub_key)
                .fetch_one(&mut *tx)
                .await
                .map_err(db)?;
            EnsureRepositoryOutcome::Existing(row.try_into()?)
        };
        tx.commit().await.map_err(db)?;
        Ok(outcome)
    }

    /// Loads one repository by `(tenant, repo_id)`. Returns `None` for another
    /// tenant's repository.
    ///
    /// # Errors
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal` on
    /// database failure.
    pub async fn get_repository(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Option<RepositoryRecord>> {
        let row: Option<RepositoryRow> = sqlx::query_as(SELECT_REPO_BY_ID_SQL)
            .bind(tenant.as_str())
            .bind(repo_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| self.pool_err(e))?;
        row.map(TryInto::try_into).transpose()
    }

    /// Loads one repository by `(tenant, hub_key)`.
    ///
    /// # Errors
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal` on
    /// database failure.
    pub async fn get_repository_by_hub_key(
        &self,
        tenant: &TenantId,
        hub_key: &str,
    ) -> Result<Option<RepositoryRecord>> {
        let row: Option<RepositoryRow> = sqlx::query_as(SELECT_REPO_BY_HUB_KEY_SQL)
            .bind(tenant.as_str())
            .bind(hub_key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| self.pool_err(e))?;
        row.map(TryInto::try_into).transpose()
    }

    /// Lists all unretired packs for `(tenant, repo_id)`, ordered by
    /// `(generation, created_at, pack_sha)`.
    ///
    /// # Errors
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal` on
    /// database failure.
    pub async fn list_live_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let rows: Vec<RepositoryPackRow> = sqlx::query_as(
            "SELECT tenant_id, repo_id, pack_sha, bytes, objects, generation, \
             (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
             (extract(epoch FROM retired_at) * 1000)::bigint AS retired_at_ms \
             FROM repository_pack \
             WHERE tenant_id = $1 AND repo_id = $2 AND retired_at IS NULL \
             ORDER BY generation ASC, created_at ASC, pack_sha ASC",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| self.pool_err(e))?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    /// Inserts a pack row for `(tenant, repo_id)` and updates
    /// `repository.bytes_stored`, serializing byte-quota admission with the
    /// tenant's `quota_lock` row. Idempotent on `(tenant_id, repo_id, pack_sha)`.
    ///
    /// # Errors
    /// `Error::InvalidParams` if pack counts are negative or the repository is
    /// deleting, `Error::NotFound` if the repository does not exist in `tenant`,
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal`.
    pub async fn insert_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack: &NewRepositoryPack,
        max_bytes: Option<u64>,
    ) -> Result<InsertPackOutcome> {
        if pack.bytes < 0 || pack.objects < 0 || pack.generation < 0 {
            return Err(Error::InvalidParams(
                "pack bytes, objects, and generation must be non-negative".to_owned(),
            ));
        }
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;
        require_repo_state(&mut tx, tenant.as_str(), repo_id, true).await?;

        if let Some(existing) = sqlx::query_as::<_, RepositoryPackRow>(SELECT_PACK_SQL)
            .bind(tenant.as_str())
            .bind(repo_id)
            .bind(&pack.pack_sha)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?
        {
            tx.commit().await.map_err(db)?;
            return Ok(InsertPackOutcome::AlreadyExists(existing.try_into()?));
        }

        if let Some(cap) = max_bytes {
            let sum: i64 = sqlx::query_scalar(
                "SELECT COALESCE(SUM(bytes), 0)::bigint FROM repository_pack \
                 WHERE tenant_id = $1 AND retired_at IS NULL",
            )
            .bind(tenant.as_str())
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
            let used_bytes = u64::try_from(sum).unwrap_or_default();
            let add_bytes = u64::try_from(pack.bytes).unwrap_or_default();
            if used_bytes.saturating_add(add_bytes) > cap {
                tx.rollback().await.map_err(db)?;
                return Ok(InsertPackOutcome::QuotaExceeded { used_bytes });
            }
        }

        let inserted: Option<RepositoryPackRow> = sqlx::query_as(INSERT_PACK_SQL)
            .bind(tenant.as_str())
            .bind(repo_id)
            .bind(&pack.pack_sha)
            .bind(pack.bytes)
            .bind(pack.objects)
            .bind(pack.generation)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;

        let outcome = if let Some(row) = inserted {
            sqlx::query(RECOMPUTE_BYTES_STORED_SQL)
                .bind(tenant.as_str())
                .bind(repo_id)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
            InsertPackOutcome::Inserted(row.try_into()?)
        } else {
            let row: RepositoryPackRow = sqlx::query_as(SELECT_PACK_SQL)
                .bind(tenant.as_str())
                .bind(repo_id)
                .bind(&pack.pack_sha)
                .fetch_one(&mut *tx)
                .await
                .map_err(db)?;
            InsertPackOutcome::AlreadyExists(row.try_into()?)
        };
        tx.commit().await.map_err(db)?;
        Ok(outcome)
    }

    /// Atomically retires `pack_shas` (setting `retired_at = clock_timestamp()`),
    /// optionally inserts `replacement` in the same transaction (for compaction),
    /// and recomputes `repository.bytes_stored`. Returns the number of newly
    /// retired packs.
    ///
    /// # Errors
    /// `Error::InvalidParams` if `replacement` has negative fields, appears in
    /// `pack_shas`, already exists in retired state, or the repository is
    /// deleting when `replacement` is `Some`; `Error::NotFound` if the
    /// repository does not exist in `tenant`; `Error::StoreBusy` on pool
    /// checkout timeout; or `Error::Internal`.
    pub async fn retire_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_shas: &[String],
        replacement: Option<&NewRepositoryPack>,
    ) -> Result<u64> {
        self.retire_packs_guarded(tenant, repo_id, pack_shas, replacement, None)
            .await
    }

    /// Like [`Self::retire_packs`], optionally guarding `lease` (`FOR SHARE`)
    /// inside the same transaction so a replica that lost its compaction lease
    /// cannot commit late.
    ///
    /// # Errors
    /// Returns [`Error::LeaseLost`] if `lease` is no longer held, or any error
    /// returned by [`Self::retire_packs`].
    pub async fn retire_packs_guarded(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_shas: &[String],
        replacement: Option<&NewRepositoryPack>,
        lease: Option<&RepoLease>,
    ) -> Result<u64> {
        if let Some(pack) = replacement {
            if pack.bytes < 0 || pack.objects < 0 || pack.generation < 0 {
                return Err(Error::InvalidParams(
                    "pack bytes, objects, and generation must be non-negative".to_owned(),
                ));
            }
            if pack_shas.iter().any(|sha| sha == &pack.pack_sha) {
                return Err(Error::InvalidParams(format!(
                    "replacement pack {} cannot also be in pack_shas to retire",
                    pack.pack_sha
                )));
            }
        }
        if let Some(l) = lease {
            if l.tenant_id != tenant.as_str() {
                return Err(Error::InvalidParams(format!(
                    "lease tenant {} does not match {}",
                    l.tenant_id,
                    tenant.as_str()
                )));
            }
            validate_repos_lease_scope(&l.scope)?;
        }
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;
        if let Some(l) = lease {
            guard_repo_lease_in_tx(&mut tx, l).await?;
        }
        require_repo_state(&mut tx, tenant.as_str(), repo_id, replacement.is_some()).await?;

        if let Some(pack) = replacement {
            let inserted: Option<RepositoryPackRow> = sqlx::query_as(INSERT_PACK_SQL)
                .bind(tenant.as_str())
                .bind(repo_id)
                .bind(&pack.pack_sha)
                .bind(pack.bytes)
                .bind(pack.objects)
                .bind(pack.generation)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
            if inserted.is_none() {
                let existing: RepositoryPackRow = sqlx::query_as(SELECT_PACK_SQL)
                    .bind(tenant.as_str())
                    .bind(repo_id)
                    .bind(&pack.pack_sha)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(db)?;
                if existing.retired_at_ms.is_some() {
                    tx.rollback().await.map_err(db)?;
                    return Err(Error::InvalidParams(format!(
                        "replacement pack {} is already retired",
                        pack.pack_sha
                    )));
                }
            }
        }

        let retired = if pack_shas.is_empty() {
            0
        } else {
            sqlx::query(
                "UPDATE repository_pack SET retired_at = clock_timestamp() \
                 WHERE tenant_id = $1 AND repo_id = $2 AND pack_sha = ANY($3) \
                 AND retired_at IS NULL",
            )
            .bind(tenant.as_str())
            .bind(repo_id)
            .bind(pack_shas)
            .execute(&mut *tx)
            .await
            .map_err(db)?
            .rows_affected()
        };

        sqlx::query(RECOMPUTE_BYTES_STORED_SQL)
            .bind(tenant.as_str())
            .bind(repo_id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;

        tx.commit().await.map_err(db)?;
        Ok(retired)
    }

    /// Reads all refs for `(tenant, repo_id)` whose name starts with `prefix`,
    /// ordered by `name`.
    ///
    /// # Errors
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal` on
    /// database failure.
    pub async fn list_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
    ) -> Result<Vec<RepositoryRefRecord>> {
        let rows: Vec<RepositoryRefRow> = sqlx::query_as(
            "SELECT tenant_id, repo_id, name, target, \
             (extract(epoch FROM updated_at) * 1000)::bigint AS updated_at_ms \
             FROM repository_ref \
             WHERE tenant_id = $1 AND repo_id = $2 AND starts_with(name, $3) \
             ORDER BY name ASC",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .bind(prefix)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| self.pool_err(e))?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    /// Applies `updates` all-or-nothing in one Postgres transaction, checking
    /// `tenant_lease_epoch` against `lease` both before mutating and right
    /// before committing (after all ref row locks are held) so a lock wait
    /// cannot widen the plain-`SELECT` fence window.
    ///
    /// Any ref whose expectation fails rolls back the entire transaction and
    /// returns [`RefUpdateOutcome::Conflict`]. A stale, released, expired, or
    /// missing tenant lease fails with [`Error::NotOwner`].
    ///
    /// # Errors
    /// `Error::InvalidParams` on duplicate ref names in `updates` or a
    /// deleting repository, `Error::NotOwner` on a failed tenant-lease fence,
    /// `Error::NotFound` if `(tenant, repo_id)` does not exist,
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal`.
    pub async fn update_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        updates: &[RefUpdate],
    ) -> Result<RefUpdateOutcome> {
        let mut seen = BTreeSet::new();
        for u in updates {
            if !seen.insert(u.name.as_str()) {
                return Err(Error::InvalidParams(format!(
                    "duplicate ref name in batch: {}",
                    u.name
                )));
            }
        }
        // Deterministic lock order prevents deadlocks across concurrent multi-ref batches.
        let mut ordered: Vec<&RefUpdate> = updates.iter().collect();
        ordered.sort_by(|a, b| a.name.cmp(&b.name));

        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        check_tenant_lease_epoch(&mut tx, tenant.as_str(), tenant_lease_epoch).await?;
        require_repo_state(&mut tx, tenant.as_str(), repo_id, true).await?;

        if let RefUpdateOutcome::Conflict(conflict) =
            apply_ref_updates_in_tx(&mut tx, tenant.as_str(), repo_id, &ordered).await?
        {
            tx.rollback().await.map_err(db)?;
            return Ok(RefUpdateOutcome::Conflict(conflict));
        }

        if ordered.iter().any(|u| {
            u.new_target.is_some()
                && !u.name.starts_with("refs/heads/")
                && !u.name.starts_with("refs/remotes/")
        }) {
            clear_unused_since_in_tx(&mut tx, tenant.as_str(), repo_id).await?;
        }

        // Re-check the lease epoch after all ref row locks are acquired so a
        // lock wait cannot let a stale holder commit after a takeover.
        check_tenant_lease_epoch(&mut tx, tenant.as_str(), tenant_lease_epoch).await?;
        tx.commit().await.map_err(db)?;
        Ok(RefUpdateOutcome::Applied)
    }

    /// Deletes all refs for `(tenant, repo_id)` whose name starts with `prefix`
    /// (passing `""` deletes every ref of the repository; a missing repository
    /// returns `Ok(0)`). Locks matching rows in `name ASC` order first so
    /// concurrent [`Self::update_refs`] batches cannot deadlock.
    ///
    /// When `tenant_lease_epoch` is `Some`, verifies the tenant-lease fence
    /// before and after acquiring the row locks in the same transaction.
    ///
    /// # Errors
    /// `Error::NotOwner` on a failed fence, `Error::StoreBusy` on pool
    /// checkout timeout, or `Error::Internal`.
    pub async fn delete_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: Option<i64>,
    ) -> Result<u64> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        if let Some(epoch) = tenant_lease_epoch {
            check_tenant_lease_epoch(&mut tx, tenant.as_str(), epoch).await?;
        }
        // Lock in `name ASC` order to match `update_refs` and prevent deadlocks.
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM repository_ref \
             WHERE tenant_id = $1 AND repo_id = $2 AND starts_with(name, $3) \
             ORDER BY name ASC FOR UPDATE",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .bind(prefix)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        let deleted = if names.is_empty() {
            0
        } else {
            sqlx::query(
                "DELETE FROM repository_ref \
                 WHERE tenant_id = $1 AND repo_id = $2 AND name = ANY($3)",
            )
            .bind(tenant.as_str())
            .bind(repo_id)
            .bind(&names)
            .execute(&mut *tx)
            .await
            .map_err(db)?
            .rows_affected()
        };
        if let Some(epoch) = tenant_lease_epoch {
            check_tenant_lease_epoch(&mut tx, tenant.as_str(), epoch).await?;
        }
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    /// Verifies that `tenant_lease_epoch` matches the tenant's active lease.
    ///
    /// # Errors
    /// `Error::NotOwner` on a failed tenant-lease fence, `Error::StoreBusy` on
    /// pool checkout timeout, or `Error::Internal`.
    pub async fn verify_lease(&self, tenant: &TenantId, tenant_lease_epoch: i64) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        check_tenant_lease_epoch(&mut tx, tenant.as_str(), tenant_lease_epoch).await?;
        tx.commit().await.map_err(db)?;
        Ok(())
    }

    /// Atomically verifies `tenant_lease_epoch`, inserts `packs` (enforcing
    /// `max_bytes`), and applies `updates` all-or-nothing in one Postgres
    /// transaction.
    ///
    /// # Errors
    /// `Error::InvalidParams` on negative pack counts, duplicate ref names, or
    /// a deleting repository; `Error::NotOwner` on a failed fence;
    /// `Error::NotFound` if `(tenant, repo_id)` does not exist;
    /// `Error::StoreBusy` on pool checkout timeout; or `Error::Internal`.
    pub async fn commit_push(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        tenant_lease_epoch: i64,
        packs: &[NewRepositoryPack],
        max_bytes: Option<u64>,
        updates: &[RefUpdate],
    ) -> Result<CommitPushOutcome> {
        for pack in packs {
            if pack.bytes < 0 || pack.objects < 0 || pack.generation < 0 {
                return Err(Error::InvalidParams(
                    "pack bytes, objects, and generation must be non-negative".to_owned(),
                ));
            }
        }
        let mut seen = BTreeSet::new();
        for u in updates {
            if !seen.insert(u.name.as_str()) {
                return Err(Error::InvalidParams(format!(
                    "duplicate ref name in batch: {}",
                    u.name
                )));
            }
        }
        let mut ordered: Vec<&RefUpdate> = updates.iter().collect();
        ordered.sort_by(|a, b| a.name.cmp(&b.name));

        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        check_tenant_lease_epoch(&mut tx, tenant.as_str(), tenant_lease_epoch).await?;
        if !packs.is_empty() {
            lock_repo_quota(&mut tx, tenant.as_str()).await?;
        }
        require_repo_state(&mut tx, tenant.as_str(), repo_id, true).await?;

        if !packs.is_empty() {
            let mut batch_seen = BTreeSet::new();
            let mut to_insert = Vec::new();
            let mut add_bytes = 0u64;
            for pack in packs {
                if !batch_seen.insert(pack.pack_sha.as_str()) {
                    continue;
                }
                let existing: Option<RepositoryPackRow> = sqlx::query_as(SELECT_PACK_SQL)
                    .bind(tenant.as_str())
                    .bind(repo_id)
                    .bind(&pack.pack_sha)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db)?;
                if existing.is_none() {
                    add_bytes =
                        add_bytes.saturating_add(u64::try_from(pack.bytes).unwrap_or_default());
                    to_insert.push(pack);
                }
            }
            if !to_insert.is_empty() {
                if let Some(cap) = max_bytes {
                    let sum: i64 = sqlx::query_scalar(
                        "SELECT COALESCE(SUM(bytes), 0)::bigint FROM repository_pack \
                         WHERE tenant_id = $1 AND retired_at IS NULL",
                    )
                    .bind(tenant.as_str())
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(db)?;
                    let used_bytes = u64::try_from(sum).unwrap_or_default();
                    if used_bytes.saturating_add(add_bytes) > cap {
                        tx.rollback().await.map_err(db)?;
                        return Ok(CommitPushOutcome::QuotaExceeded { used_bytes });
                    }
                }
                for pack in to_insert {
                    sqlx::query(INSERT_PACK_SQL)
                        .bind(tenant.as_str())
                        .bind(repo_id)
                        .bind(&pack.pack_sha)
                        .bind(pack.bytes)
                        .bind(pack.objects)
                        .bind(pack.generation)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(db)?;
                }
                sqlx::query(RECOMPUTE_BYTES_STORED_SQL)
                    .bind(tenant.as_str())
                    .bind(repo_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
            }
        }

        if let RefUpdateOutcome::Conflict(conflict) =
            apply_ref_updates_in_tx(&mut tx, tenant.as_str(), repo_id, &ordered).await?
        {
            tx.rollback().await.map_err(db)?;
            return Ok(CommitPushOutcome::Conflict(conflict));
        }

        if ordered.iter().any(|u| {
            u.new_target.is_some()
                && !u.name.starts_with("refs/heads/")
                && !u.name.starts_with("refs/remotes/")
        }) {
            clear_unused_since_in_tx(&mut tx, tenant.as_str(), repo_id).await?;
        }

        check_tenant_lease_epoch(&mut tx, tenant.as_str(), tenant_lease_epoch).await?;
        tx.commit().await.map_err(db)?;
        Ok(CommitPushOutcome::Applied)
    }

    /// Atomically creates a repository row together with its initial packs and
    /// refs in one fenced Postgres transaction, so a `Ready` repository is
    /// never published without its packs and refs.
    ///
    /// # Errors
    /// `Error::InvalidParams` on negative pack counts, `Error::NotOwner` on a
    /// failed fence, `Error::StoreBusy` on pool checkout timeout, or
    /// `Error::Internal`.
    #[expect(
        clippy::too_many_arguments,
        reason = "atomic initial repo creation carries repo metadata, quotas, lease fence, packs, and initial refs"
    )]
    pub async fn create_repository_with_initial_state(
        &self,
        tenant: &TenantId,
        input: &EnsureRepository,
        max_repos: Option<u64>,
        tenant_lease_epoch: i64,
        packs: &[NewRepositoryPack],
        max_bytes: Option<u64>,
        initial_refs: &[(String, String)],
    ) -> Result<CreateRepoWithStateOutcome> {
        for pack in packs {
            if pack.bytes < 0 || pack.objects < 0 || pack.generation < 0 {
                return Err(Error::InvalidParams(
                    "pack bytes, objects, and generation must be non-negative".to_owned(),
                ));
            }
        }

        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        check_tenant_lease_epoch(&mut tx, tenant.as_str(), tenant_lease_epoch).await?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;

        let existing: Option<RepositoryRow> = sqlx::query_as(SELECT_REPO_BY_HUB_KEY_SQL)
            .bind(tenant.as_str())
            .bind(&input.hub_key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;
        if let Some(row) = existing {
            tx.commit().await.map_err(db)?;
            return Ok(CreateRepoWithStateOutcome::Existing(row.try_into()?));
        }

        if let Some(cap) = max_repos {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM repository WHERE tenant_id = $1 AND state = 'ready'",
            )
            .bind(tenant.as_str())
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
            let active_repos = u64::try_from(count).unwrap_or_default();
            if active_repos >= cap {
                tx.rollback().await.map_err(db)?;
                return Ok(CreateRepoWithStateOutcome::RepoQuotaExceeded { active_repos });
            }
        }

        let add_bytes: u64 = packs
            .iter()
            .map(|p| u64::try_from(p.bytes).unwrap_or_default())
            .sum();
        if add_bytes > 0 {
            if let Some(cap) = max_bytes {
                let sum: i64 = sqlx::query_scalar(
                    "SELECT COALESCE(SUM(bytes), 0)::bigint FROM repository_pack \
                     WHERE tenant_id = $1 AND retired_at IS NULL",
                )
                .bind(tenant.as_str())
                .fetch_one(&mut *tx)
                .await
                .map_err(db)?;
                let used_bytes = u64::try_from(sum).unwrap_or_default();
                if used_bytes.saturating_add(add_bytes) > cap {
                    tx.rollback().await.map_err(db)?;
                    return Ok(CreateRepoWithStateOutcome::ByteQuotaExceeded { used_bytes });
                }
            }
        }

        let inserted: Option<RepositoryRow> = sqlx::query_as(INSERT_REPO_SQL)
            .bind(tenant.as_str())
            .bind(&input.repo_id)
            .bind(&input.provider)
            .bind(&input.host)
            .bind(&input.owner)
            .bind(&input.name)
            .bind(&input.hub_key)
            .bind(&input.remote_url)
            .bind(&input.default_branch)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;

        let Some(row) = inserted else {
            let existing: RepositoryRow = sqlx::query_as(SELECT_REPO_BY_HUB_KEY_SQL)
                .bind(tenant.as_str())
                .bind(&input.hub_key)
                .fetch_one(&mut *tx)
                .await
                .map_err(db)?;
            tx.commit().await.map_err(db)?;
            return Ok(CreateRepoWithStateOutcome::Existing(existing.try_into()?));
        };

        for pack in packs {
            sqlx::query(INSERT_PACK_SQL)
                .bind(tenant.as_str())
                .bind(&input.repo_id)
                .bind(&pack.pack_sha)
                .bind(pack.bytes)
                .bind(pack.objects)
                .bind(pack.generation)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        }
        if !packs.is_empty() {
            sqlx::query(RECOMPUTE_BYTES_STORED_SQL)
                .bind(tenant.as_str())
                .bind(&input.repo_id)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }

        for (name, target) in initial_refs {
            sqlx::query(
                "INSERT INTO repository_ref (tenant_id, repo_id, name, target, updated_at) \
                 VALUES ($1, $2, $3, $4, clock_timestamp()) \
                 ON CONFLICT (tenant_id, repo_id, name) DO UPDATE SET \
                 target = excluded.target, updated_at = excluded.updated_at",
            )
            .bind(tenant.as_str())
            .bind(&input.repo_id)
            .bind(name)
            .bind(target)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        }

        check_tenant_lease_epoch(&mut tx, tenant.as_str(), tenant_lease_epoch).await?;
        let final_row: RepositoryRow = sqlx::query_as(SELECT_REPO_BY_ID_SQL)
            .bind(tenant.as_str())
            .bind(&row.repo_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(CreateRepoWithStateOutcome::Created(final_row.try_into()?))
    }

    /// Returns the tenant's current active repository count and live pack bytes
    /// from one consistent snapshot.
    ///
    /// # Errors
    /// `Error::StoreBusy` on pool checkout timeout, or `Error::Internal` on
    /// database failure.
    pub async fn quota_usage(&self, tenant: &TenantId) -> Result<RepositoryQuotaUsage> {
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .map_err(|e| self.pool_err(e))?;
        let active_repos: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM repository WHERE tenant_id = $1 AND state = 'ready'",
        )
        .bind(tenant.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        let used_bytes: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(bytes), 0)::bigint FROM repository_pack \
             WHERE tenant_id = $1 AND retired_at IS NULL",
        )
        .bind(tenant.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(RepositoryQuotaUsage {
            active_repos: u64::try_from(active_repos).unwrap_or_default(),
            used_bytes: u64::try_from(used_bytes).unwrap_or_default(),
        })
    }

    // ---- Maintenance leases (unified `lease` table, `repos.*` scopes) --------

    /// Acquires a `repos.*`-scoped lease on the unified `lease` table via the
    /// narrow-role `intent_repos_lease_acquire` SQL function.
    ///
    /// # Errors
    /// `Error::InvalidParams` if `scope` does not start with `"repos."` or
    /// `ttl` is zero/out of range; `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn acquire_repo_lease(
        &self,
        tenant: &TenantId,
        scope: &str,
        key: &str,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<RepoLease>> {
        validate_repos_lease_scope(scope)?;
        let ttl_ms = duration_millis_positive(ttl)?;
        let lease_id = uuid::Uuid::new_v4().to_string();
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        // Pin transaction to the tenant's Neki shard before invoking SECURITY DEFINER.
        pin_tenant_shard(&mut tx, tenant.as_str()).await?;
        let token: Option<i64> =
            sqlx::query_scalar("SELECT intent_repos_lease_acquire($1, $2, $3, $4, $5, $6)")
                .bind(tenant.as_str())
                .bind(scope)
                .bind(key)
                .bind(holder)
                .bind(&lease_id)
                .bind(ttl_ms)
                .fetch_one(&mut *tx)
                .await
                .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(token.map(|token| RepoLease {
            tenant_id: tenant.as_str().to_owned(),
            scope: scope.to_owned(),
            key: key.to_owned(),
            holder: holder.to_owned(),
            lease_id,
            token,
        }))
    }

    /// Renews a held `repos.*` lease while it is still unexpired on the DB clock.
    ///
    /// # Errors
    /// `Error::InvalidParams` on invalid scope/ttl, or DB failure.
    pub async fn renew_repo_lease(&self, lease: &RepoLease, ttl: Duration) -> Result<bool> {
        validate_repos_lease_scope(&lease.scope)?;
        let ttl_ms = duration_millis_positive(ttl)?;
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        pin_tenant_shard(&mut tx, &lease.tenant_id).await?;
        let kept: bool =
            sqlx::query_scalar("SELECT intent_repos_lease_renew($1, $2, $3, $4, $5, $6)")
                .bind(&lease.tenant_id)
                .bind(&lease.scope)
                .bind(&lease.key)
                .bind(&lease.lease_id)
                .bind(lease.token)
                .bind(ttl_ms)
                .fetch_one(&mut *tx)
                .await
                .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(kept)
    }

    /// Releases a `repos.*` lease if it is still held by `lease`.
    ///
    /// # Errors
    /// `Error::InvalidParams` on invalid scope, or DB failure.
    pub async fn release_repo_lease(&self, lease: &RepoLease) -> Result<()> {
        validate_repos_lease_scope(&lease.scope)?;
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        pin_tenant_shard(&mut tx, &lease.tenant_id).await?;
        sqlx::query("SELECT intent_repos_lease_release($1, $2, $3, $4, $5)")
            .bind(&lease.tenant_id)
            .bind(&lease.scope)
            .bind(&lease.key)
            .bind(&lease.lease_id)
            .bind(lease.token)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(())
    }

    // ---- Maintenance queries & mutations (A3d-R8) ----------------------------

    /// Lists all tenants from cluster-scoped `tenant_placement` (Neki default
    /// shard group, single-shard read).
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn list_placed_tenants(&self) -> Result<Vec<PlacedTenant>> {
        let rows: Vec<(String, String, String)> =
            sqlx::query_as("SELECT tenant, kind, status FROM tenant_placement ORDER BY tenant ASC")
                .fetch_all(&self.pool)
                .await
                .map_err(|e| self.pool_err(e))?;
        Ok(rows
            .into_iter()
            .map(|(tenant_id, kind, status)| PlacedTenant {
                tenant_id,
                kind,
                status,
            })
            .collect())
    }

    /// Lists all repositories for `tenant` (both `ready` and `deleting`),
    /// ordered by `repo_id ASC`.
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn list_repositories(&self, tenant: &TenantId) -> Result<Vec<RepositoryRecord>> {
        let rows: Vec<RepositoryRow> = sqlx::query_as(
            "SELECT tenant_id, repo_id, provider, host, owner, name, \
             hub_key, remote_url, default_branch, bytes_stored, state, \
             (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
             (extract(epoch FROM last_full_repack_at) * 1000)::bigint AS last_full_repack_at_ms, \
             (extract(epoch FROM unused_since) * 1000)::bigint AS unused_since_ms \
             FROM repository WHERE tenant_id = $1 ORDER BY repo_id ASC",
        )
        .bind(tenant.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(|e| self.pool_err(e))?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    /// Reads all refs and all live packs for `(tenant, repo_id)` from one
    /// consistent `REPEATABLE READ, READ ONLY` snapshot so a concurrent push
    /// is either in both lists or in neither (required for full repack).
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn snapshot_refs_and_live_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<(Vec<RepositoryRefRecord>, Vec<RepositoryPackRecord>)> {
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .map_err(|e| self.pool_err(e))?;
        let ref_rows: Vec<RepositoryRefRow> = sqlx::query_as(
            "SELECT tenant_id, repo_id, name, target, \
             (extract(epoch FROM updated_at) * 1000)::bigint AS updated_at_ms \
             FROM repository_ref \
             WHERE tenant_id = $1 AND repo_id = $2 \
             ORDER BY name ASC",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        let pack_rows: Vec<RepositoryPackRow> = sqlx::query_as(
            "SELECT tenant_id, repo_id, pack_sha, bytes, objects, generation, \
             (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
             (extract(epoch FROM retired_at) * 1000)::bigint AS retired_at_ms \
             FROM repository_pack \
             WHERE tenant_id = $1 AND repo_id = $2 AND retired_at IS NULL \
             ORDER BY generation ASC, created_at ASC, pack_sha ASC",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        let refs = ref_rows
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<Vec<_>>>()?;
        let packs = pack_rows
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<Vec<_>>>()?;
        Ok((refs, packs))
    }

    /// Lists all packs (both live and retired) for `(tenant, repo_id)`.
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn list_all_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let rows: Vec<RepositoryPackRow> = sqlx::query_as(
            "SELECT tenant_id, repo_id, pack_sha, bytes, objects, generation, \
             (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
             (extract(epoch FROM retired_at) * 1000)::bigint AS retired_at_ms \
             FROM repository_pack \
             WHERE tenant_id = $1 AND repo_id = $2 \
             ORDER BY generation ASC, created_at ASC, pack_sha ASC",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| self.pool_err(e))?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    /// Lists retired packs for `tenant` whose `retired_at` is at least
    /// `older_than` ago on the database clock, oldest first.
    ///
    /// # Errors
    /// `Error::InvalidParams` if `older_than` overflows `i64` millis, or DB failure.
    pub async fn list_expired_retired_packs(
        &self,
        tenant: &TenantId,
        older_than: Duration,
        limit: u32,
    ) -> Result<Vec<RepositoryPackRecord>> {
        let older_ms = i64::try_from(older_than.as_millis())
            .map_err(|_| Error::InvalidParams("retention duration out of range".to_owned()))?;
        let rows: Vec<RepositoryPackRow> = sqlx::query_as(
            "SELECT tenant_id, repo_id, pack_sha, bytes, objects, generation, \
             (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms, \
             (extract(epoch FROM retired_at) * 1000)::bigint AS retired_at_ms \
             FROM repository_pack \
             WHERE tenant_id = $1 AND retired_at IS NOT NULL \
               AND retired_at <= clock_timestamp() - ($2::bigint * interval '1 millisecond') \
             ORDER BY retired_at ASC, repo_id ASC, pack_sha ASC \
             LIMIT $3",
        )
        .bind(tenant.as_str())
        .bind(older_ms)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| self.pool_err(e))?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    /// Deletes a retired `repository_pack` row after its object-store files
    /// have been removed. Refuses to delete a live pack (`retired_at IS NULL`).
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn delete_retired_pack_row(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_sha: &str,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        let deleted = sqlx::query(
            "DELETE FROM repository_pack \
             WHERE tenant_id = $1 AND repo_id = $2 AND pack_sha = $3 \
               AND retired_at IS NOT NULL",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .bind(pack_sha)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            == 1;
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    /// Stamps `last_full_repack_at = clock_timestamp()` on `(tenant, repo_id)`.
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn record_full_repack(&self, tenant: &TenantId, repo_id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        sqlx::query(
            "UPDATE repository SET last_full_repack_at = clock_timestamp() \
             WHERE tenant_id = $1 AND repo_id = $2",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(())
    }

    /// Recomputes `unused_since` for `(tenant, repo_id)`:
    /// - If any ref exists outside `refs/heads/` and `refs/remotes/`, clears
    ///   `unused_since` to `NULL` and returns `None`.
    /// - Otherwise stamps `unused_since = COALESCE(unused_since, clock_timestamp())`
    ///   and returns the timestamp.
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn refresh_unused_status(
        &self,
        tenant: &TenantId,
        repo_id: &str,
    ) -> Result<Option<OffsetDateTime>> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        let exists: Option<String> = sqlx::query_scalar(
            "SELECT state FROM repository WHERE tenant_id = $1 AND repo_id = $2 FOR UPDATE",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        if exists.is_none() {
            tx.commit().await.map_err(db)?;
            return Ok(None);
        }
        let has_active_ref: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM repository_ref \
               WHERE tenant_id = $1 AND repo_id = $2 \
                 AND NOT starts_with(name, 'refs/heads/') \
                 AND NOT starts_with(name, 'refs/remotes/') \
             )",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;

        let stamped_ms: Option<i64> = if has_active_ref {
            sqlx::query(
                "UPDATE repository SET unused_since = NULL \
                 WHERE tenant_id = $1 AND repo_id = $2 AND unused_since IS NOT NULL",
            )
            .bind(tenant.as_str())
            .bind(repo_id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
            None
        } else {
            sqlx::query_scalar(
                "UPDATE repository \
                 SET unused_since = COALESCE(unused_since, clock_timestamp()) \
                 WHERE tenant_id = $1 AND repo_id = $2 \
                 RETURNING (extract(epoch FROM unused_since) * 1000)::bigint",
            )
            .bind(tenant.as_str())
            .bind(repo_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?
            .flatten()
        };
        tx.commit().await.map_err(db)?;
        stamped_ms.map(timestamp_ms).transpose()
    }

    /// Lists repositories eligible for deletion: either already in `deleting`
    /// state, or `ready` with `unused_since` at least `unused_for` ago and no
    /// refs outside `refs/heads/` and `refs/remotes/`.
    ///
    /// # Errors
    /// `Error::InvalidParams` if `unused_for` overflows `i64` millis, or DB failure.
    pub async fn list_unused_repositories(
        &self,
        tenant: &TenantId,
        unused_for: Duration,
    ) -> Result<Vec<RepositoryRecord>> {
        let unused_ms = i64::try_from(unused_for.as_millis()).map_err(|_| {
            Error::InvalidParams("unused retention duration out of range".to_owned())
        })?;
        let rows: Vec<RepositoryRow> = sqlx::query_as(
            "SELECT r.tenant_id, r.repo_id, r.provider, r.host, r.owner, r.name, \
             r.hub_key, r.remote_url, r.default_branch, r.bytes_stored, r.state, \
             (extract(epoch FROM r.created_at) * 1000)::bigint AS created_at_ms, \
             (extract(epoch FROM r.last_full_repack_at) * 1000)::bigint AS last_full_repack_at_ms, \
             (extract(epoch FROM r.unused_since) * 1000)::bigint AS unused_since_ms \
             FROM repository AS r \
             WHERE r.tenant_id = $1 AND ( \
               r.state = 'deleting' OR ( \
                 r.state = 'ready' \
                 AND r.unused_since IS NOT NULL \
                 AND r.unused_since <= clock_timestamp() - ($2::bigint * interval '1 millisecond') \
                 AND NOT EXISTS ( \
                   SELECT 1 FROM repository_ref AS rf \
                   WHERE rf.tenant_id = $1 AND rf.repo_id = r.repo_id \
                     AND NOT starts_with(rf.name, 'refs/heads/') \
                     AND NOT starts_with(rf.name, 'refs/remotes/') \
                 ) \
               ) \
             ) \
             ORDER BY r.repo_id ASC",
        )
        .bind(tenant.as_str())
        .bind(unused_ms)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| self.pool_err(e))?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    /// Transitions `(tenant, repo_id)` to `state = 'deleting'` under
    /// `quota_lock` if it has no refs outside `refs/heads/` and `refs/remotes/`
    /// (or is already `deleting`). Returns `true` if the row is now `deleting`.
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn mark_repository_deleting(&self, tenant: &TenantId, repo_id: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;
        // Lock the repository row FOR UPDATE to serialize against concurrent
        // FOR SHARE ref writers (`update_refs` / `commit_push`) before checking
        // for active refs.
        let state: Option<String> = sqlx::query_scalar(
            "SELECT state FROM repository WHERE tenant_id = $1 AND repo_id = $2 FOR UPDATE",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;
        let Some(state) = state else {
            tx.commit().await.map_err(db)?;
            return Ok(false);
        };
        if state == "deleting" {
            tx.commit().await.map_err(db)?;
            return Ok(true);
        }
        let has_active_ref: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM repository_ref \
               WHERE tenant_id = $1 AND repo_id = $2 \
                 AND NOT starts_with(name, 'refs/heads/') \
                 AND NOT starts_with(name, 'refs/remotes/') \
             )",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        if has_active_ref {
            tx.commit().await.map_err(db)?;
            return Ok(false);
        }
        let marked = sqlx::query(
            "UPDATE repository SET state = 'deleting' \
             WHERE tenant_id = $1 AND repo_id = $2",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            == 1;
        tx.commit().await.map_err(db)?;
        Ok(marked)
    }

    /// Deletes a `repository` row in `state = 'deleting'` (cascading
    /// `repository_pack` and `repository_ref`) under `quota_lock`.
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn delete_repository_row(&self, tenant: &TenantId, repo_id: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;
        let deleted = sqlx::query(
            "DELETE FROM repository \
             WHERE tenant_id = $1 AND repo_id = $2 AND state = 'deleting'",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected()
            == 1;
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    /// Deletes all `repository` rows for `tenant` (cascading `repository_pack`
    /// and `repository_ref`) during tenant deletion, under `quota_lock`.
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn delete_tenant_repositories(&self, tenant: &TenantId) -> Result<u64> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;
        let deleted = sqlx::query("DELETE FROM repository WHERE tenant_id = $1")
            .bind(tenant.as_str())
            .execute(&mut *tx)
            .await
            .map_err(db)?
            .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    /// Recomputes `repository.bytes_stored` from live `repository_pack` rows
    /// for every repository of `tenant` whose cached counter drifted, under
    /// `quota_lock`. Returns the number of repositories updated.
    ///
    /// # Errors
    /// `Error::StoreBusy` / `Error::Internal` on DB failure.
    pub async fn reconcile_quota_counters(&self, tenant: &TenantId) -> Result<u64> {
        let mut tx = self.pool.begin().await.map_err(|e| self.pool_err(e))?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;
        let updated = sqlx::query(
            "UPDATE repository AS r \
             SET bytes_stored = COALESCE(( \
               SELECT SUM(p.bytes)::bigint FROM repository_pack AS p \
               WHERE p.tenant_id = $1 AND p.repo_id = r.repo_id AND p.retired_at IS NULL \
             ), 0) \
             WHERE r.tenant_id = $1 \
               AND r.bytes_stored IS DISTINCT FROM COALESCE(( \
                 SELECT SUM(p.bytes)::bigint FROM repository_pack AS p \
                 WHERE p.tenant_id = $1 AND p.repo_id = r.repo_id AND p.retired_at IS NULL \
               ), 0)",
        )
        .bind(tenant.as_str())
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(updated)
    }
}

fn validate_repos_lease_scope(scope: &str) -> Result<()> {
    if !scope.starts_with(REPOS_LEASE_SCOPE_PREFIX) || scope.len() <= REPOS_LEASE_SCOPE_PREFIX.len()
    {
        return Err(Error::InvalidParams(format!(
            "repository lease scope must start with {REPOS_LEASE_SCOPE_PREFIX:?}, got {scope:?}"
        )));
    }
    Ok(())
}

fn duration_millis_positive(ttl: Duration) -> Result<i64> {
    let ms = i64::try_from(ttl.as_millis())
        .map_err(|_| Error::InvalidParams("lease ttl out of range".to_owned()))?;
    if ms <= 0 {
        return Err(Error::InvalidParams(
            "lease ttl must be at least 1 ms".to_owned(),
        ));
    }
    Ok(ms)
}

async fn pin_tenant_shard(tx: &mut sqlx::Transaction<'_, Postgres>, tenant: &str) -> Result<()> {
    let _: Option<i32> = sqlx::query_scalar("SELECT 1 FROM lease WHERE tenant_id = $1 LIMIT 1")
        .bind(tenant)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

async fn guard_repo_lease_in_tx(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    lease: &RepoLease,
) -> Result<()> {
    let held: bool = sqlx::query_scalar("SELECT intent_repos_lease_guard($1, $2, $3, $4, $5)")
        .bind(&lease.tenant_id)
        .bind(&lease.scope)
        .bind(&lease.key)
        .bind(&lease.lease_id)
        .bind(lease.token)
        .fetch_one(&mut **tx)
        .await
        .map_err(db)?;
    if !held {
        return Err(Error::LeaseLost(format!(
            "repository lease {}/{} (token {}) is no longer held",
            lease.scope, lease.key, lease.token
        )));
    }
    Ok(())
}

async fn clear_unused_since_in_tx(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    tenant: &str,
    repo_id: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE repository SET unused_since = NULL \
         WHERE tenant_id = $1 AND repo_id = $2 AND unused_since IS NOT NULL",
    )
    .bind(tenant)
    .bind(repo_id)
    .execute(&mut **tx)
    .await
    .map_err(db)?;
    Ok(())
}
