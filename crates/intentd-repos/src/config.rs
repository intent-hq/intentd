//! Environment-driven configuration for `intentd-repos`.
//!
//! Matches the env variable names wired in `infra/server/helm/intentd/templates/repos/deployment.yaml`.

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use intent_object_store::{S3ObjectStoreConfig, StaticCredentials, TenantRoleConfig};
use zeroize::Zeroizing;

/// Postgres connection URL (secret; removed from env after reading).
pub const POSTGRES_URL_ENV: &str = "INTENTD_POSTGRES_URL";
/// Internal HTTP/2 mTLS listen address (`host:port`).
pub const LISTEN_ENV: &str = "INTENTD_REPOS_LISTEN";
/// Pod-local HTTP health/metrics listen address (`host:port`).
pub const HEALTH_LISTEN_ENV: &str = "INTENTD_REPOS_HEALTH_LISTEN";
/// Path to server TLS certificate PEM (presenting `urn:intent:peer:repos`).
pub const TLS_CERT_ENV: &str = "INTENTD_REPOS_TLS_CERT";
/// Path to server TLS private key PEM.
pub const TLS_KEY_ENV: &str = "INTENTD_REPOS_TLS_KEY";
/// Path to cluster CA PEM verifying `urn:intent:peer:server` clients.
pub const TLS_CA_ENV: &str = "INTENTD_REPOS_TLS_CA";
/// Local ephemeral pack cache directory.
pub const CACHE_DIR_ENV: &str = "INTENTD_REPOS_CACHE_DIR";
/// Local pack cache disk budget in bytes (default 10 GiB).
pub const CACHE_BUDGET_BYTES_ENV: &str = "INTENTD_REPOS_CACHE_BUDGET_BYTES";
/// S3 bucket name (`intent-<env>-objects`).
pub const S3_BUCKET_ENV: &str = "INTENTD_REPOS_S3_BUCKET";
/// Optional AWS region override.
pub const S3_REGION_ENV: &str = "INTENTD_REPOS_S3_REGION";
/// Optional S3 endpoint URL override (for `MinIO` / local tests).
pub const S3_ENDPOINT_ENV: &str = "INTENTD_REPOS_S3_ENDPOINT";
/// Force S3 path-style addressing (`true` / `1`, for `MinIO`).
pub const S3_FORCE_PATH_STYLE_ENV: &str = "INTENTD_REPOS_S3_FORCE_PATH_STYLE";
/// Optional static S3 access key (for `MinIO` / local tests).
pub const S3_ACCESS_KEY_ENV: &str = "INTENTD_REPOS_S3_ACCESS_KEY_ID";
/// Optional static S3 secret key (for `MinIO` / local tests; secret).
pub const S3_SECRET_KEY_ENV: &str = "INTENTD_REPOS_S3_SECRET_ACCESS_KEY";
/// Optional per-tenant STS role ARN (`repos-tenant`).
pub const TENANT_ROLE_ARN_ENV: &str = "INTENTD_REPOS_TENANT_ROLE_ARN";
/// Optional STS endpoint URL override (for tests).
pub const STS_ENDPOINT_ENV: &str = "INTENTD_REPOS_STS_ENDPOINT";
/// Optional SSE-KMS key ARN.
pub const KMS_KEY_ARN_ENV: &str = "INTENTD_REPOS_KMS_KEY_ARN";
/// Optional local filesystem object store root (used when `INTENTD_REPOS_S3_BUCKET` is unset).
pub const FS_DIR_ENV: &str = "INTENTD_REPOS_FS_DIR";
/// Optional path to `intent-repo-pre-receive` binary.
pub const PRE_RECEIVE_BIN_ENV: &str = "INTENTD_REPOS_PRE_RECEIVE_BIN";

/// Limit overrides (all default to A3d design §8).
pub const MAX_REPO_BYTES_ENV: &str = "INTENTD_REPOS_MAX_REPO_BYTES";
pub const MAX_TENANT_BYTES_ENV: &str = "INTENTD_REPOS_MAX_TENANT_BYTES";
pub const MAX_REPOS_PER_TENANT_ENV: &str = "INTENTD_REPOS_MAX_REPOS_PER_TENANT";
pub const CLONE_TIMEOUT_SECS_ENV: &str = "INTENTD_REPOS_CLONE_TIMEOUT_SECS";
pub const FORGE_TIMEOUT_SECS_ENV: &str = "INTENTD_REPOS_FORGE_TIMEOUT_SECS";
pub const MAX_CONCURRENT_PER_TENANT_ENV: &str = "INTENTD_REPOS_MAX_CONCURRENT_PER_TENANT";
pub const BUSY_WAIT_MS_ENV: &str = "INTENTD_REPOS_BUSY_WAIT_MS";
pub const ALLOWED_FORGE_HOSTS_ENV: &str = "INTENTD_REPOS_ALLOWED_FORGE_HOSTS";

/// Default internal mTLS port (matches Helm `values.yaml`).
pub const DEFAULT_LISTEN: &str = "0.0.0.0:8444";
/// Default health/metrics port (matches Helm `values.yaml`).
pub const DEFAULT_HEALTH_LISTEN: &str = "0.0.0.0:8081";
/// Default local pack cache directory.
pub const DEFAULT_CACHE_DIR: &str = "/var/cache/intentd-repos";
/// Default cache budget (10 GiB, matching Helm `cacheSizeLimit: 10Gi`).
pub const DEFAULT_CACHE_BUDGET_BYTES: u64 = 10 * 1024 * 1024 * 1024;
/// Default maximum repository size at registration (5 GiB, design §8).
pub const DEFAULT_MAX_REPO_BYTES: u64 = 5 * 1024 * 1024 * 1024;
/// Default maximum stored pack bytes per tenant (20 GiB, design §8).
pub const DEFAULT_MAX_TENANT_BYTES: u64 = 20 * 1024 * 1024 * 1024;
/// Default maximum repositories per tenant (100, design §8).
pub const DEFAULT_MAX_REPOS_PER_TENANT: u64 = 100;
/// Default clone timeout (10 minutes, design §8).
pub const DEFAULT_CLONE_TIMEOUT_SECS: u64 = 600;
/// Default forge fetch/push timeout (5 minutes, design §8).
pub const DEFAULT_FORGE_TIMEOUT_SECS: u64 = 300;
/// Default concurrent git operations per tenant per replica (4, design §8).
pub const DEFAULT_MAX_CONCURRENT_PER_TENANT: usize = 4;
/// Default wait bound when a tenant hits the concurrency cap (30 s, design §8).
pub const DEFAULT_BUSY_WAIT_MS: u64 = 30_000;

/// Environment variables holding secrets that `main` removes immediately after reading.
#[must_use]
pub const fn secret_vars() -> &'static [&'static str] {
    &[POSTGRES_URL_ENV, S3_SECRET_KEY_ENV]
}

pub use intent_git::egress_proxy::{EgressAllowlist, EgressPolicy, EGRESS_ALLOWLIST_ENV};

/// Per-tenant operational limits (A3d design §8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitsConfig {
    pub max_repo_bytes: u64,
    pub max_tenant_bytes: u64,
    pub max_repos_per_tenant: u64,
    pub clone_timeout: Duration,
    pub forge_timeout: Duration,
    pub max_concurrent_per_tenant: usize,
    pub busy_wait: Duration,
    pub allowed_forge_hosts: Vec<String>,
    pub egress_allowlist: EgressAllowlist,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_repo_bytes: DEFAULT_MAX_REPO_BYTES,
            max_tenant_bytes: DEFAULT_MAX_TENANT_BYTES,
            max_repos_per_tenant: DEFAULT_MAX_REPOS_PER_TENANT,
            clone_timeout: Duration::from_secs(DEFAULT_CLONE_TIMEOUT_SECS),
            forge_timeout: Duration::from_secs(DEFAULT_FORGE_TIMEOUT_SECS),
            max_concurrent_per_tenant: DEFAULT_MAX_CONCURRENT_PER_TENANT,
            busy_wait: Duration::from_millis(DEFAULT_BUSY_WAIT_MS),
            allowed_forge_hosts: vec!["github.com".to_owned()],
            egress_allowlist: EgressAllowlist::default(),
        }
    }
}

/// Object-storage backend selection.
#[derive(Debug, Clone)]
pub enum StorageConfig {
    /// S3 bucket (optionally with per-tenant STS `AssumeRole`).
    S3 {
        config: Box<S3ObjectStoreConfig>,
        kms_key_arn: Option<String>,
    },
    /// Local filesystem store (for dev/smoke without S3).
    Fs { root: PathBuf },
}

/// Complete service configuration parsed from the environment.
pub struct ReposConfig {
    pub postgres_url: Zeroizing<String>,
    pub listen: SocketAddr,
    pub health_listen: SocketAddr,
    pub tls_cert: PathBuf,
    pub tls_key: PathBuf,
    pub tls_ca: PathBuf,
    pub cache_dir: PathBuf,
    pub cache_budget_bytes: u64,
    pub pre_receive_bin: Option<PathBuf>,
    pub storage: StorageConfig,
    pub limits: LimitsConfig,
}

impl fmt::Debug for ReposConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReposConfig")
            .field("postgres_url", &"<redacted>")
            .field("listen", &self.listen)
            .field("health_listen", &self.health_listen)
            .field("tls_cert", &self.tls_cert)
            .field("tls_key", &self.tls_key)
            .field("tls_ca", &self.tls_ca)
            .field("cache_dir", &self.cache_dir)
            .field("cache_budget_bytes", &self.cache_budget_bytes)
            .field("pre_receive_bin", &self.pre_receive_bin)
            .field("storage", &self.storage)
            .field("limits", &self.limits)
            .finish()
    }
}

fn non_empty(get: &impl Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    get(key)
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

fn parse_u64(
    get: &impl Fn(&str) -> Option<String>,
    key: &str,
    default: u64,
) -> Result<u64, String> {
    match non_empty(get, key) {
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|e| format!("{key}={raw:?}: invalid integer: {e}")),
        None => Ok(default),
    }
}

fn parse_usize(
    get: &impl Fn(&str) -> Option<String>,
    key: &str,
    default: usize,
) -> Result<usize, String> {
    match non_empty(get, key) {
        Some(raw) => {
            let val = raw
                .parse::<usize>()
                .map_err(|e| format!("{key}={raw:?}: invalid integer: {e}"))?;
            if val == 0 {
                return Err(format!("{key} must be at least 1"));
            }
            Ok(val)
        }
        None => Ok(default),
    }
}

fn parse_bool(get: &impl Fn(&str) -> Option<String>, key: &str) -> Result<bool, String> {
    match non_empty(get, key) {
        None => Ok(false),
        Some(raw) => match raw.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" => Ok(true),
            "0" | "false" | "no" => Ok(false),
            _ => Err(format!("{key}={raw:?}: expected true/false or 1/0")),
        },
    }
}

impl ReposConfig {
    /// Parse configuration from an environment lookup closure.
    ///
    /// # Errors
    /// Returns a human-readable error naming any missing or invalid variable.
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let postgres_url = Zeroizing::new(
            non_empty(&get, POSTGRES_URL_ENV)
                .ok_or_else(|| format!("{POSTGRES_URL_ENV} is required"))?,
        );
        let listen_raw = non_empty(&get, LISTEN_ENV).unwrap_or_else(|| DEFAULT_LISTEN.to_owned());
        let listen: SocketAddr = listen_raw
            .parse()
            .map_err(|e| format!("{LISTEN_ENV}={listen_raw:?}: invalid socket address: {e}"))?;

        let health_raw =
            non_empty(&get, HEALTH_LISTEN_ENV).unwrap_or_else(|| DEFAULT_HEALTH_LISTEN.to_owned());
        let health_listen: SocketAddr = health_raw.parse().map_err(|e| {
            format!("{HEALTH_LISTEN_ENV}={health_raw:?}: invalid socket address: {e}")
        })?;

        let tls_cert = PathBuf::from(
            non_empty(&get, TLS_CERT_ENV).ok_or_else(|| format!("{TLS_CERT_ENV} is required"))?,
        );
        let tls_key = PathBuf::from(
            non_empty(&get, TLS_KEY_ENV).ok_or_else(|| format!("{TLS_KEY_ENV} is required"))?,
        );
        let tls_ca = PathBuf::from(
            non_empty(&get, TLS_CA_ENV).ok_or_else(|| format!("{TLS_CA_ENV} is required"))?,
        );

        let cache_dir = PathBuf::from(
            non_empty(&get, CACHE_DIR_ENV).unwrap_or_else(|| DEFAULT_CACHE_DIR.to_owned()),
        );
        let cache_budget_bytes =
            parse_u64(&get, CACHE_BUDGET_BYTES_ENV, DEFAULT_CACHE_BUDGET_BYTES)?;
        let pre_receive_bin = non_empty(&get, PRE_RECEIVE_BIN_ENV).map(PathBuf::from);

        let storage = if let Some(bucket) = non_empty(&get, S3_BUCKET_ENV) {
            let mut s3 = S3ObjectStoreConfig::new(bucket);
            s3.region = non_empty(&get, S3_REGION_ENV);
            s3.endpoint_url = non_empty(&get, S3_ENDPOINT_ENV);
            s3.force_path_style = parse_bool(&get, S3_FORCE_PATH_STYLE_ENV)?;
            let access = non_empty(&get, S3_ACCESS_KEY_ENV);
            let secret = non_empty(&get, S3_SECRET_KEY_ENV);
            match (access, secret) {
                (Some(access_key_id), Some(secret_access_key)) => {
                    s3.static_credentials = Some(StaticCredentials {
                        access_key_id,
                        secret_access_key,
                        session_token: None,
                    });
                }
                (None, None) => {}
                _ => {
                    return Err(format!(
                        "{S3_ACCESS_KEY_ENV} and {S3_SECRET_KEY_ENV} must be set together"
                    ));
                }
            }
            if let Some(role_arn) = non_empty(&get, TENANT_ROLE_ARN_ENV) {
                let mut role =
                    TenantRoleConfig::new(role_arn).with_session_name_prefix("intentd-repos");
                role.sts_endpoint_url = non_empty(&get, STS_ENDPOINT_ENV);
                s3.tenant_role = Some(role);
            }
            StorageConfig::S3 {
                config: Box::new(s3),
                kms_key_arn: non_empty(&get, KMS_KEY_ARN_ENV),
            }
        } else if let Some(root) = non_empty(&get, FS_DIR_ENV) {
            StorageConfig::Fs {
                root: PathBuf::from(root),
            }
        } else {
            return Err(format!(
                "set {S3_BUCKET_ENV} (production S3) or {FS_DIR_ENV} (local filesystem store)"
            ));
        };

        let allowed_forge_hosts = match non_empty(&get, ALLOWED_FORGE_HOSTS_ENV) {
            Some(raw) => raw
                .split(',')
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect(),
            None => vec!["github.com".to_owned()],
        };
        let egress_allowlist = EgressAllowlist::parse(get(EGRESS_ALLOWLIST_ENV).as_deref())?;

        let limits = LimitsConfig {
            max_repo_bytes: parse_u64(&get, MAX_REPO_BYTES_ENV, DEFAULT_MAX_REPO_BYTES)?,
            max_tenant_bytes: parse_u64(&get, MAX_TENANT_BYTES_ENV, DEFAULT_MAX_TENANT_BYTES)?,
            max_repos_per_tenant: parse_u64(
                &get,
                MAX_REPOS_PER_TENANT_ENV,
                DEFAULT_MAX_REPOS_PER_TENANT,
            )?,
            clone_timeout: Duration::from_secs(parse_u64(
                &get,
                CLONE_TIMEOUT_SECS_ENV,
                DEFAULT_CLONE_TIMEOUT_SECS,
            )?),
            forge_timeout: Duration::from_secs(parse_u64(
                &get,
                FORGE_TIMEOUT_SECS_ENV,
                DEFAULT_FORGE_TIMEOUT_SECS,
            )?),
            max_concurrent_per_tenant: parse_usize(
                &get,
                MAX_CONCURRENT_PER_TENANT_ENV,
                DEFAULT_MAX_CONCURRENT_PER_TENANT,
            )?,
            busy_wait: Duration::from_millis(parse_u64(
                &get,
                BUSY_WAIT_MS_ENV,
                DEFAULT_BUSY_WAIT_MS,
            )?),
            allowed_forge_hosts,
            egress_allowlist,
        };

        Ok(Self {
            postgres_url,
            listen,
            health_listen,
            tls_cert,
            tls_key,
            tls_ca,
            cache_dir,
            cache_budget_bytes,
            pre_receive_bin,
            storage,
            limits,
        })
    }
}
