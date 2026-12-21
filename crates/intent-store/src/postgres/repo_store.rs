//! Central repository service metadata, pack inventory, and CAS ref store
//! (Postgres only, tenant-sharded by `tenant_id`).
//!
//! Used by `intentd-repos` through a narrow database role
//! ([`REPOSITORY_SERVICE_GRANTS`]) that has read/write grants on
//! `repository`, `repository_pack`, and `repository_ref`, row-lock grants on
//! `quota_lock`, and read-only access to the tenant lease row in `lease`.

use std::collections::BTreeSet;

use intent_core::{Error, Result};
use sqlx::Postgres;
use time::OffsetDateTime;

use super::lease::check_tenant_lease_epoch;
use super::{db, PgPool, TenantId};

const REPO_QUOTA_SCOPE: &str = "repository";
const REPO_QUOTA_KEY: &str = "";

/// The grants the `intentd-repos` database role needs, and all it needs
/// (with `USAGE` on the schema): `GRANT … TO <role>` each.
///
/// The role has no access to `tenant_writer`, `tenant_secret`, `workspace`,
/// or any other tenant table, and only `SELECT` on the `lease` columns
/// needed to verify a caller-supplied tenant-lease epoch.
pub const REPOSITORY_SERVICE_GRANTS: &[&str] = &[
    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE repository",
    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE repository_pack",
    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE repository_ref",
    "GRANT SELECT, INSERT, UPDATE ON TABLE quota_lock",
    "GRANT SELECT (tenant_id, scope, lease_key, holder, lease_id, token, expires_at) \
     ON TABLE lease",
];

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
    /// Ref must not exist (create-only).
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

/// Current repository quota usage for a tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepositoryQuotaUsage {
    pub active_repos: u64,
    pub used_bytes: u64,
}

const SELECT_REPO_BY_ID_SQL: &str = "SELECT tenant_id, repo_id, provider, host, owner, name, \
     hub_key, remote_url, default_branch, bytes_stored, state, \
     (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms \
     FROM repository WHERE tenant_id = $1 AND repo_id = $2";

const SELECT_REPO_BY_HUB_KEY_SQL: &str = "SELECT tenant_id, repo_id, provider, host, owner, name, \
     hub_key, remote_url, default_branch, bytes_stored, state, \
     (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms \
     FROM repository WHERE tenant_id = $1 AND hub_key = $2";

const INSERT_REPO_SQL: &str = "INSERT INTO repository \
     (tenant_id, repo_id, provider, host, owner, name, hub_key, remote_url, default_branch) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
     ON CONFLICT (tenant_id, hub_key) DO NOTHING \
     RETURNING tenant_id, repo_id, provider, host, owner, name, \
     hub_key, remote_url, default_branch, bytes_stored, state, \
     (extract(epoch FROM created_at) * 1000)::bigint AS created_at_ms";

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

    /// Ensures a repository row exists for `(tenant, input.hub_key)`,
    /// serializing quota admission with the tenant's `quota_lock` row when
    /// `max_repos` is set.
    ///
    /// # Errors
    /// `Error::Internal` on database failure.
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

        let mut tx = self.pool.begin().await.map_err(db)?;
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
    /// `Error::Internal` on database failure.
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
            .map_err(db)?;
        row.map(TryInto::try_into).transpose()
    }

    /// Loads one repository by `(tenant, hub_key)`.
    ///
    /// # Errors
    /// `Error::Internal` on database failure.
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
            .map_err(db)?;
        row.map(TryInto::try_into).transpose()
    }

    /// Lists all unretired packs for `(tenant, repo_id)`, ordered by
    /// `(generation, created_at, pack_sha)`.
    ///
    /// # Errors
    /// `Error::Internal` on database failure.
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
        .map_err(db)?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    /// Inserts a pack row for `(tenant, repo_id)` and updates
    /// `repository.bytes_stored`, serializing byte-quota admission with the
    /// tenant's `quota_lock` row. Idempotent on `(tenant_id, repo_id, pack_sha)`.
    ///
    /// # Errors
    /// `Error::InvalidParams` if pack counts are negative, `Error::NotFound`
    /// if the repository does not exist in `tenant`, or `Error::Internal`.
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
        let mut tx = self.pool.begin().await.map_err(db)?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;

        let repo_exists: Option<i32> =
            sqlx::query_scalar("SELECT 1 FROM repository WHERE tenant_id = $1 AND repo_id = $2")
                .bind(tenant.as_str())
                .bind(repo_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        if repo_exists.is_none() {
            tx.rollback().await.map_err(db)?;
            return Err(Error::NotFound(format!("repository {repo_id} not found")));
        }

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
    /// `Error::InvalidParams` if `replacement` has negative fields,
    /// `Error::NotFound` if the repository does not exist in `tenant`, or
    /// `Error::Internal`.
    pub async fn retire_packs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        pack_shas: &[String],
        replacement: Option<&NewRepositoryPack>,
    ) -> Result<u64> {
        if let Some(pack) = replacement {
            if pack.bytes < 0 || pack.objects < 0 || pack.generation < 0 {
                return Err(Error::InvalidParams(
                    "pack bytes, objects, and generation must be non-negative".to_owned(),
                ));
            }
        }
        let mut tx = self.pool.begin().await.map_err(db)?;
        lock_repo_quota(&mut tx, tenant.as_str()).await?;

        let repo_exists: Option<i32> =
            sqlx::query_scalar("SELECT 1 FROM repository WHERE tenant_id = $1 AND repo_id = $2")
                .bind(tenant.as_str())
                .bind(repo_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        if repo_exists.is_none() {
            tx.rollback().await.map_err(db)?;
            return Err(Error::NotFound(format!("repository {repo_id} not found")));
        }

        if let Some(pack) = replacement {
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
    /// `Error::Internal` on database failure.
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
        .map_err(db)?;
        rows.into_iter().map(TryInto::try_into).collect()
    }

    /// Applies `updates` all-or-nothing in one Postgres transaction, checking
    /// `tenant_lease_epoch` against `lease` in the same transaction.
    ///
    /// Any ref whose expectation fails rolls back the entire transaction and
    /// returns [`RefUpdateOutcome::Conflict`]. A stale, released, expired, or
    /// missing tenant lease fails with [`Error::NotOwner`].
    ///
    /// # Errors
    /// `Error::InvalidParams` on duplicate ref names in `updates`,
    /// `Error::NotOwner` on a failed tenant-lease fence, `Error::NotFound` if
    /// `(tenant, repo_id)` does not exist, or `Error::Internal`.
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

        let mut tx = self.pool.begin().await.map_err(db)?;
        check_tenant_lease_epoch(&mut tx, tenant.as_str(), tenant_lease_epoch).await?;

        let repo_exists: Option<i32> =
            sqlx::query_scalar("SELECT 1 FROM repository WHERE tenant_id = $1 AND repo_id = $2")
                .bind(tenant.as_str())
                .bind(repo_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
        if repo_exists.is_none() {
            tx.rollback().await.map_err(db)?;
            return Err(Error::NotFound(format!("repository {repo_id} not found")));
        }

        for update in ordered {
            let applied = match (&update.expected, &update.new_target) {
                (RefExpectation::Absent, Some(target)) => sqlx::query(
                    "INSERT INTO repository_ref (tenant_id, repo_id, name, target, updated_at) \
                         VALUES ($1, $2, $3, $4, clock_timestamp()) \
                         ON CONFLICT (tenant_id, repo_id, name) DO NOTHING",
                )
                .bind(tenant.as_str())
                .bind(repo_id)
                .bind(&update.name)
                .bind(target)
                .execute(&mut *tx)
                .await
                .map_err(db)?
                .rows_affected()
                    == 1,
                (RefExpectation::Absent, None) => {
                    let existing: Option<String> = sqlx::query_scalar(
                        "SELECT target FROM repository_ref \
                         WHERE tenant_id = $1 AND repo_id = $2 AND name = $3 FOR UPDATE",
                    )
                    .bind(tenant.as_str())
                    .bind(repo_id)
                    .bind(&update.name)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db)?;
                    existing.is_none()
                }
                (RefExpectation::Exact(expected), Some(target)) => {
                    sqlx::query(
                        "UPDATE repository_ref SET target = $4, updated_at = clock_timestamp() \
                         WHERE tenant_id = $1 AND repo_id = $2 AND name = $3 AND target = $5",
                    )
                    .bind(tenant.as_str())
                    .bind(repo_id)
                    .bind(&update.name)
                    .bind(target)
                    .bind(expected)
                    .execute(&mut *tx)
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
                    .bind(tenant.as_str())
                    .bind(repo_id)
                    .bind(&update.name)
                    .bind(expected)
                    .execute(&mut *tx)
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
                    .bind(tenant.as_str())
                    .bind(repo_id)
                    .bind(&update.name)
                    .bind(target)
                    .execute(&mut *tx)
                    .await
                    .map_err(db)?;
                    true
                }
                (RefExpectation::Any, None) => {
                    sqlx::query(
                        "DELETE FROM repository_ref \
                         WHERE tenant_id = $1 AND repo_id = $2 AND name = $3",
                    )
                    .bind(tenant.as_str())
                    .bind(repo_id)
                    .bind(&update.name)
                    .execute(&mut *tx)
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
                .bind(tenant.as_str())
                .bind(repo_id)
                .bind(&update.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db)?;
                tx.rollback().await.map_err(db)?;
                return Ok(RefUpdateOutcome::Conflict(RefConflict {
                    name: update.name.clone(),
                    expected: update.expected.clone(),
                    actual,
                }));
            }
        }

        tx.commit().await.map_err(db)?;
        Ok(RefUpdateOutcome::Applied)
    }

    /// Deletes all refs for `(tenant, repo_id)` whose name starts with `prefix`.
    /// When `tenant_lease_epoch` is `Some`, verifies the tenant-lease fence in
    /// the same transaction.
    ///
    /// # Errors
    /// `Error::NotOwner` on a failed fence, or `Error::Internal`.
    pub async fn delete_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: Option<i64>,
    ) -> Result<u64> {
        let mut tx = self.pool.begin().await.map_err(db)?;
        if let Some(epoch) = tenant_lease_epoch {
            check_tenant_lease_epoch(&mut tx, tenant.as_str(), epoch).await?;
        }
        let deleted = sqlx::query(
            "DELETE FROM repository_ref \
             WHERE tenant_id = $1 AND repo_id = $2 AND starts_with(name, $3)",
        )
        .bind(tenant.as_str())
        .bind(repo_id)
        .bind(prefix)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(deleted)
    }

    /// Returns the tenant's current active repository count and live pack bytes
    /// from one consistent snapshot.
    ///
    /// # Errors
    /// `Error::Internal` on database failure.
    pub async fn quota_usage(&self, tenant: &TenantId) -> Result<RepositoryQuotaUsage> {
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .await
            .map_err(db)?;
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
}
