//! Per-tenant SNI TLS certificate manager backed by Postgres (`tenant_tls_cert`).
//!
//! Each known tenant receives one self-signed EC P-256 certificate persisted in
//! `tenant_tls_cert` (private key sealed with `SecretKeyring`) and cached in
//! memory. Unknown or invalid SNI hostnames never write to `tenant_tls_cert`;
//! they receive an ephemeral fallback certificate so the router can complete
//! the TLS handshake and return HTTP `404 Not Found` / `421 Misdirected Request`
//! cleanly (and serve `GET /health` / `GET /ready` over HTTPS).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use intent_core::{Error, Result};
use intent_store::postgres::{
    ensure_tenant_tls_cert, tenant_exists, tenant_placement, PgPool, PlacementKind, SecretKeyring,
    TenantId,
};
use intent_transport::http_head::{extract_tenant_from_host_with_bare, HostTenant};
use intent_transport::{
    build_server_tls_config, generate_certificate, load_or_generate_cert, TlsCertificate,
};

/// How an existing tenant is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantClass {
    /// Through the public domain, public hosts or the default tenant, with
    /// its own `tenant_tls_cert`.
    SelfHosted,
    /// Only as `<tenant>.<cloud domain>` with a bearer, under the wildcard
    /// certificate. It never gets a `tenant_tls_cert` row.
    Cloud,
}

/// `tenant`'s class, or `None` when it does not exist.
///
/// The provisioner writes a cloud tenant's placement row before the row
/// that makes it exist, and a placement's kind never changes, so a `Some`
/// answer holds for the tenant's life and may be cached.
///
/// # Errors
/// Postgres errors.
pub async fn tenant_class(pool: &PgPool, tenant: &TenantId) -> Result<Option<TenantClass>> {
    if !tenant_exists(pool, tenant).await? {
        return Ok(None);
    }
    let cloud = tenant_placement(pool, tenant)
        .await?
        .is_some_and(|p| p.kind == PlacementKind::Cloud);
    Ok(Some(if cloud {
        TenantClass::Cloud
    } else {
        TenantClass::SelfHosted
    }))
}

/// Cached TLS server configuration and pinned fingerprint for one tenant.
#[derive(Clone)]
pub struct CachedTenantCert {
    pub server_config: Arc<rustls::ServerConfig>,
    pub fingerprint256: String,
}

/// Resolves a TLS [`rustls::ServerConfig`] for each incoming TLS `ClientHello`
/// asynchronously (used with `tokio_rustls::LazyConfigAcceptor`).
pub struct TenantCertManager {
    pool: PgPool,
    keyring: Arc<SecretKeyring>,
    public_domain: Option<String>,
    public_hosts: Vec<String>,
    default_tenant: Option<String>,
    single_tenant_tls_dir: Option<PathBuf>,
    cache: RwLock<HashMap<String, CachedTenantCert>>,
    single_tenant_file_cert: RwLock<Option<CachedTenantCert>>,
    fallback: Arc<rustls::ServerConfig>,
}

impl TenantCertManager {
    /// Construct a new [`TenantCertManager`] with an ephemeral fallback cert
    /// for unknown hostnames and health probes.
    ///
    /// # Errors
    /// When generating or parsing the fallback TLS certificate fails.
    pub fn new(
        pool: PgPool,
        keyring: Arc<SecretKeyring>,
        public_domain: Option<String>,
        public_hosts: Vec<String>,
        default_tenant: Option<String>,
        single_tenant_tls_dir: Option<PathBuf>,
    ) -> Result<Self> {
        let mut fallback_sans = vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
            "::1".to_owned(),
        ];
        if let Some(domain) = &public_domain {
            fallback_sans.push(domain.clone());
        }
        let fallback_cert = generate_certificate(fallback_sans)?;
        let fallback = build_server_tls_config(&fallback_cert)?;
        Ok(Self {
            pool,
            keyring,
            public_domain,
            public_hosts,
            default_tenant,
            single_tenant_tls_dir,
            cache: RwLock::new(HashMap::new()),
            single_tenant_file_cert: RwLock::new(None),
            fallback,
        })
    }

    /// Resolve the [`rustls::ServerConfig`] for a connection's TLS SNI value.
    ///
    /// - Known tenant `<tenant>.<domain>`: loads or atomically creates its
    ///   certificate in `tenant_tls_cert` and caches it in memory.
    /// - Bare IP / `localhost` / bare domain with `default_tenant` configured:
    ///   uses the single-tenant file cert (`single_tenant_tls_dir`) when no
    ///   `public_domain` is set, otherwise resolves `default_tenant` via
    ///   `tenant_tls_cert`.
    /// - Unknown or invalid hostname: returns the ephemeral fallback cert
    ///   without writing to Postgres.
    ///
    /// # Errors
    /// Propagates Postgres, keyring, or TLS config errors for known tenants.
    pub async fn resolve_for_sni(&self, sni: Option<&str>) -> Result<Arc<rustls::ServerConfig>> {
        let candidate = match sni {
            Some(raw) if !raw.trim().is_empty() => extract_tenant_from_host_with_bare(
                raw,
                self.public_domain.as_deref(),
                &self.public_hosts,
            ),
            _ => HostTenant::Bare,
        };

        match candidate {
            HostTenant::Tenant(tenant) => self.resolve_known_tenant_or_fallback(&tenant).await,
            HostTenant::Bare => {
                if self.public_domain.is_none() {
                    if let Some(dir) = &self.single_tenant_tls_dir {
                        return Ok(self.resolve_single_tenant_file(dir)?.server_config);
                    }
                }
                if let Some(default_tenant) = &self.default_tenant {
                    self.resolve_known_tenant_or_fallback(default_tenant).await
                } else {
                    Ok(self.fallback.clone())
                }
            }
            HostTenant::Invalid => Ok(self.fallback.clone()),
        }
    }

    /// Return the cached or persisted SHA-256 fingerprint for `tenant`,
    /// creating the certificate in `tenant_tls_cert` if `tenant` exists and
    /// does not have one yet.
    ///
    /// # Errors
    /// Propagates Postgres, keyring, or certificate generation errors.
    pub async fn ensure_tenant_cert(&self, tenant: &str) -> Result<CachedTenantCert> {
        let cached = self
            .cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(tenant)
            .cloned();
        if let Some(cached) = cached {
            return Ok(cached);
        }

        let tid = TenantId::new(tenant)?;
        if tenant_class(&self.pool, &tid).await? == Some(TenantClass::Cloud) {
            return Err(Error::InvalidInput(format!(
                "tenant {tenant} is a cloud tenant: it is served under the wildcard certificate"
            )));
        }
        let domain = self.public_domain.clone();
        let tenant_owned = tenant.to_owned();
        let stored = ensure_tenant_tls_cert(&self.pool, &tid, &self.keyring, move || {
            let san = match &domain {
                Some(d) => format!("{tenant_owned}.{d}"),
                None => tenant_owned.clone(),
            };
            let generated = generate_certificate(vec![san])?;
            Ok((generated.cert, generated.key, generated.fingerprint256))
        })
        .await?;

        let tls = TlsCertificate {
            cert: stored.cert_pem,
            key: stored.key_pem.as_str().to_owned(),
            fingerprint256: stored.fingerprint256,
        };
        let server_config = build_server_tls_config(&tls)?;
        let entry = CachedTenantCert {
            server_config,
            fingerprint256: tls.fingerprint256,
        };
        self.cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(tenant.to_owned(), entry.clone());
        Ok(entry)
    }

    async fn resolve_known_tenant_or_fallback(
        &self,
        tenant: &str,
    ) -> Result<Arc<rustls::ServerConfig>> {
        let cached = self
            .cache
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(tenant)
            .cloned();
        if let Some(cached) = cached {
            return Ok(cached.server_config);
        }

        let Ok(tid) = TenantId::new(tenant) else {
            return Ok(self.fallback.clone());
        };
        // Unknown tenants and cloud tenants (reached here through a
        // non-cloud name) get the fallback: nothing is minted for them.
        if tenant_class(&self.pool, &tid).await? != Some(TenantClass::SelfHosted) {
            return Ok(self.fallback.clone());
        }
        Ok(self.ensure_tenant_cert(tenant).await?.server_config)
    }

    fn resolve_single_tenant_file(&self, dir: &Path) -> Result<CachedTenantCert> {
        let cached = self
            .single_tenant_file_cert
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(cached) = cached {
            return Ok(cached);
        }
        let tls = load_or_generate_cert(dir)?;
        let server_config = build_server_tls_config(&tls)?;
        let entry = CachedTenantCert {
            server_config,
            fingerprint256: tls.fingerprint256,
        };
        *self
            .single_tenant_file_cert
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(entry.clone());
        Ok(entry)
    }
}

/// Parse a hostname or IP string into a rustls [`rustls_pki_types::ServerName`].
///
/// # Errors
/// Returns `Error::InvalidParams` when `host` is not a valid DNS name or IP.
pub fn parse_server_name(host: &str) -> Result<rustls_pki_types::ServerName<'static>> {
    rustls_pki_types::ServerName::try_from(host.to_owned())
        .map_err(|e| Error::InvalidParams(format!("invalid TLS server name {host:?}: {e}")))
}
