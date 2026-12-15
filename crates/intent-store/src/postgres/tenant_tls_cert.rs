//! Per-tenant self-signed TLS certificate store (`tenant_tls_cert`, Postgres only).
//!
//! `intentd-router` terminates TLS per tenant via SNI so each tenant keeps one
//! stable SHA-256 certificate fingerprint across all router replicas and
//! `intentd-server` holder failovers (matching `cloudlands-fe`'s fingerprint
//! pinning). The private key is sealed with [`SecretKeyring`] before reaching
//! Postgres; no plaintext private key is stored.
//!
//! Creation is race-safe across concurrent routers or servers:
//! `ensure_tenant_tls_cert` inserts with `ON CONFLICT (tenant_id) DO NOTHING`
//! and then always re-reads the winning row.

use intent_core::{now_iso, Error, Result};
use zeroize::Zeroizing;

use super::secrets::Sealed;
use super::{db, PgPool, SecretKeyring, TenantId};

/// Domain-separation account label used in the AEAD associated data for
/// `tenant_tls_cert` private keys.
const CERT_KEY_ACCOUNT: &str = "tenant_tls_cert";

/// One tenant's persisted TLS certificate and decrypted private key.
#[derive(Clone)]
pub struct TenantTlsCert {
    pub tenant_id: String,
    pub cert_pem: String,
    pub key_pem: Zeroizing<String>,
    pub fingerprint256: String,
    pub created_at: String,
}

impl std::fmt::Debug for TenantTlsCert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantTlsCert")
            .field("tenant_id", &self.tenant_id)
            .field("fingerprint256", &self.fingerprint256)
            .field("created_at", &self.created_at)
            .finish_non_exhaustive()
    }
}

#[derive(sqlx::FromRow)]
struct CertRow {
    cert_pem: String,
    key_id: String,
    nonce: Vec<u8>,
    ciphertext: Vec<u8>,
    fingerprint256: String,
    created_at: String,
}

fn pool_err(pool: &PgPool, err: sqlx::Error) -> Error {
    match err {
        sqlx::Error::PoolTimedOut => Error::StoreBusy(format!(
            "no postgres connection came free within {} ms",
            pool.options().get_acquire_timeout().as_millis()
        )),
        other => db(other),
    }
}

/// Whether `tenant` has been provisioned in Postgres (`tenant_writer` row exists).
///
/// Single-shard query on `tenant_id` (Neki-safe).
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn tenant_exists(pool: &PgPool, tenant: &TenantId) -> Result<bool> {
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM tenant_writer WHERE tenant_id = $1)")
            .bind(tenant.as_str())
            .fetch_one(pool)
            .await
            .map_err(|e| pool_err(pool, e))?;
    Ok(exists)
}

/// Read `tenant`'s stored TLS certificate and unseal its private key with
/// `keyring`. Returns `Ok(None)` when no certificate has been stored yet.
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error or if the private key cannot be unsealed under `keyring`.
pub async fn get_tenant_tls_cert(
    pool: &PgPool,
    tenant: &TenantId,
    keyring: &SecretKeyring,
) -> Result<Option<TenantTlsCert>> {
    let row = sqlx::query_as::<_, CertRow>(
        "SELECT cert_pem, key_id, nonce, ciphertext, fingerprint256, created_at \
         FROM tenant_tls_cert WHERE tenant_id = $1",
    )
    .bind(tenant.as_str())
    .fetch_optional(pool)
    .await
    .map_err(|e| pool_err(pool, e))?;

    let Some(row) = row else {
        return Ok(None);
    };
    let sealed = Sealed {
        key_id: row.key_id,
        nonce: row.nonce,
        ciphertext: row.ciphertext,
    };
    let key_pem = keyring.open(tenant.as_str(), CERT_KEY_ACCOUNT, &sealed)?;
    Ok(Some(TenantTlsCert {
        tenant_id: tenant.as_str().to_owned(),
        cert_pem: row.cert_pem,
        key_pem,
        fingerprint256: row.fingerprint256,
        created_at: row.created_at,
    }))
}

/// Read only `tenant`'s stored SHA-256 certificate fingerprint without
/// unsealing the private key.
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn get_tenant_tls_cert_fingerprint(
    pool: &PgPool,
    tenant: &TenantId,
) -> Result<Option<String>> {
    sqlx::query_scalar("SELECT fingerprint256 FROM tenant_tls_cert WHERE tenant_id = $1")
        .bind(tenant.as_str())
        .fetch_optional(pool)
        .await
        .map_err(|e| pool_err(pool, e))
}

async fn insert_tenant_tls_cert_if_absent(
    pool: &PgPool,
    tenant: &str,
    cert_pem: &str,
    sealed: &Sealed,
    fingerprint256: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO tenant_tls_cert \
         (tenant_id, cert_pem, key_id, nonce, ciphertext, fingerprint256, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (tenant_id) DO NOTHING",
    )
    .bind(tenant)
    .bind(cert_pem)
    .bind(&sealed.key_id)
    .bind(&sealed.nonce)
    .bind(&sealed.ciphertext)
    .bind(fingerprint256)
    .bind(now_iso())
    .execute(pool)
    .await
    .map_err(|e| pool_err(pool, e))?;
    Ok(())
}

/// Return `tenant`'s stored TLS certificate, or generate and atomically store
/// one if absent.
///
/// `generate` returns `(cert_pem, key_pem, fingerprint256)`. Creation is
/// race-safe: when two routers (or a router and a server) call this at the
/// same time for a tenant with no certificate yet, both run
/// `INSERT ... ON CONFLICT (tenant_id) DO NOTHING` and then re-read the single
/// winning row so both end up with the exact same certificate and fingerprint.
///
/// # Errors
/// Propagates `generate` errors, `Error::StoreBusy`, or `Error::Internal` on
/// database/keyring failure.
pub async fn ensure_tenant_tls_cert<F>(
    pool: &PgPool,
    tenant: &TenantId,
    keyring: &SecretKeyring,
    generate: F,
) -> Result<TenantTlsCert>
where
    F: FnOnce() -> Result<(String, String, String)>,
{
    if let Some(existing) = get_tenant_tls_cert(pool, tenant, keyring).await? {
        return Ok(existing);
    }
    let (cert_pem, key_pem, fingerprint256) = generate()?;
    let key_pem = Zeroizing::new(key_pem);
    let sealed = keyring.seal(tenant.as_str(), CERT_KEY_ACCOUNT, &key_pem)?;
    insert_tenant_tls_cert_if_absent(pool, tenant.as_str(), &cert_pem, &sealed, &fingerprint256)
        .await?;
    get_tenant_tls_cert(pool, tenant, keyring)
        .await?
        .ok_or_else(|| {
            Error::Internal(format!(
                "tenant_tls_cert row for tenant {:?} vanished immediately after insert",
                tenant.as_str()
            ))
        })
}
