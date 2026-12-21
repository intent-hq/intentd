//! Environment and runtime configuration for `intentd-router`.

use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use base64::Engine as _;
use intent_store::postgres::SecretKeyring;
use intent_transport::parse_bind;
use zeroize::Zeroizing;

/// Postgres connection URL (`postgres://...`).
pub const POSTGRES_URL_ENV: &str = "INTENTD_POSTGRES_URL";

/// Comma-separated bind addresses for the public router listener; defaults to
/// `127.0.0.1`.
pub const BIND_ENV: &str = "INTENTD_ROUTER_BIND";

/// Port for the public router listener; defaults to `5191`.
pub const PORT_ENV: &str = "INTENTD_ROUTER_PORT";

/// Public router domain (`<tenant>.<domain>`); unset in single-tenant dev mode.
pub const PUBLIC_DOMAIN_ENV: &str = "INTENTD_ROUTER_PUBLIC_DOMAIN";

/// Comma-separated extra bare public hostnames routed to `default_tenant`.
pub const PUBLIC_HOSTS_ENV: &str = "INTENTD_ROUTER_PUBLIC_HOSTS";

/// Default tenant selected on bare IP / `localhost` / bare configured domain.
pub const DEFAULT_TENANT_ENV: &str = "INTENTD_ROUTER_DEFAULT_TENANT";

/// Directory holding `ws-cert.pem` / `ws-key.pem` for single-tenant dev mode
/// when `INTENTD_ROUTER_PUBLIC_DOMAIN` is unset.
pub const TLS_DIR_ENV: &str = "INTENTD_ROUTER_TLS_DIR";

/// Set to `1` to accept plain WS on the public listener (dev/test only).
pub const INSECURE_ENV: &str = "INTENTD_ROUTER_INSECURE";

/// Set to `1` (or pass `--insecure-internal`) to connect to `intentd-server`
/// over plain TCP instead of mTLS (local dev/e2e only).
pub const INSECURE_INTERNAL_ENV: &str = "INTENTD_ROUTER_INSECURE_INTERNAL";

/// Path to the PEM client certificate for the internal router → server mTLS hop.
/// Must carry the positive role URI SAN `urn:intent:peer:router`.
pub const INTERNAL_CERT_ENV: &str = "INTENTD_ROUTER_INTERNAL_CERT";

/// Path to the PEM client private key for the internal router → server mTLS hop.
pub const INTERNAL_KEY_ENV: &str = "INTENTD_ROUTER_INTERNAL_KEY";

/// Path to the PEM cluster CA certificate used to verify `intentd-server` on
/// the internal mTLS hop.
pub const INTERNAL_CA_ENV: &str = "INTENTD_ROUTER_INTERNAL_CA";

/// Optional TLS server name (SNI) used when verifying `intentd-server`'s
/// internal certificate (defaults to `"localhost"` or the host part of
/// `internal_addr`).
pub const INTERNAL_SERVER_NAME_ENV: &str = "INTENTD_ROUTER_INTERNAL_SERVER_NAME";

/// Router upgrade policy: `holder-sticky` (default) or `spread`.
pub const MODE_ENV: &str = "INTENTD_ROUTER_MODE";

/// Cloud tenant domain (`<tenant>.<cloud domain>`, e.g.
/// [`intent_cloud_auth::DEFAULT_CLOUD_DOMAIN`]). Upgrades to hosts under it
/// need a tenant access token; unset: no cloud hosts. When the shared
/// [`intent_cloud_auth::CLOUD_DOMAIN_ENV`] is also set, the two must agree, and
/// setting only the shared one is refused.
/// Tokens must carry the issuer from [`intent_cloud_auth::ISSUER_ENV`].
pub const CLOUD_DOMAIN_ENV: &str = "INTENTD_ROUTER_CLOUD_DOMAIN";

/// PEM file of the public wildcard certificate (`*.<cloud domain>`, chain
/// included), reloaded when it changes.
pub const CLOUD_CERT_ENV: &str = "INTENTD_ROUTER_CLOUD_CERT";

/// PEM file of the wildcard certificate's private key.
pub const CLOUD_KEY_ENV: &str = "INTENTD_ROUTER_CLOUD_KEY";

/// Base URL of the account API's internal listener (keys and revocation
/// catch-up), reached with the internal mTLS client certificate.
pub const ACCOUNTS_INTERNAL_URL_ENV: &str = "INTENTD_ROUTER_ACCOUNTS_INTERNAL_URL";

/// Comma-separated NATS servers for revocations (`tls://`, or `nats://` on
/// loopback). Unset: revocations arrive by timed catch-up only.
pub const NATS_URL_ENV: &str = "INTENTD_ROUTER_NATS_URL";

/// Optional `.creds` file for [`NATS_URL_ENV`].
pub const NATS_CREDS_ENV: &str = "INTENTD_ROUTER_NATS_CREDS";

/// Keyring environment variables (same contract as `intentd-server`).
pub const KEYS_FILE_ENV: &str = "INTENTD_SECRETS_KEYS_FILE";
pub const ACTIVE_KEY_ENV: &str = "INTENTD_SECRETS_ACTIVE_KEY";
pub const KEY_ENV: &str = "INTENTD_SECRETS_KEY";
pub const KEY_ID_ENV: &str = "INTENTD_SECRETS_KEY_ID";

/// Default public listener port.
pub const DEFAULT_PORT: u16 = 5191;

/// Default interval for polling active tenants' lease holders.
pub const DEFAULT_HOLDER_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Default short-lived route cache TTL.
pub const DEFAULT_ROUTE_CACHE_TTL: Duration = Duration::from_secs(2);

/// Default timeout for `/ready` DB health probes.
pub const DEFAULT_DB_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Default grace before spread mode drains a process that lost NATS: the
/// process must report `nats_healthy = false` continuously for this long
/// (as observed by the router's poll), so a brief NATS blip disconnects
/// nobody. New upgrades skip the process at once.
pub const DEFAULT_NATS_UNHEALTHY_GRACE: Duration = Duration::from_secs(5);

/// Default lifetime of a spread-mode negative route entry for
/// `(tenant, instance_id)` after a `421` or failed dial.
pub const DEFAULT_NEGATIVE_ROUTE_TTL: Duration = Duration::from_secs(5);

/// How the router picks an upstream process for a new upgrade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RouterMode {
    /// Every client of a tenant goes to the tenant's lease holder, and is
    /// closed with `1001` when the holder changes (Phase 1).
    #[default]
    HolderSticky,
    /// Clients spread over the holder and every live, NATS-healthy replica
    /// that forwards to the holder, by least connections. Falls back to
    /// holder-sticky for a tenant whose holder lost NATS (and so during a
    /// cluster-wide NATS outage).
    Spread,
}

impl RouterMode {
    /// Parse an `INTENTD_ROUTER_MODE` value (unset or empty: holder-sticky).
    ///
    /// # Errors
    /// On any other value than `holder-sticky` or `spread`.
    pub fn parse(raw: Option<&str>) -> Result<Self, String> {
        match raw.map(str::trim) {
            None | Some("" | "holder-sticky") => Ok(Self::HolderSticky),
            Some("spread") => Ok(Self::Spread),
            Some(other) => Err(format!(
                "{MODE_ENV}={other:?}: expected holder-sticky or spread"
            )),
        }
    }

    /// The setting's value as written in `INTENTD_ROUTER_MODE`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HolderSticky => "holder-sticky",
            Self::Spread => "spread",
        }
    }
}

/// Internal router → `intentd-server` transport security.
#[derive(Clone, PartialEq, Eq)]
pub enum InternalHopTls {
    /// Mutual TLS authenticated against the cluster CA (production default).
    Mtls {
        client_cert_pem: String,
        client_key_pem: String,
        server_ca_pem: String,
        /// Optional explicit TLS server name for verifying the server's leaf
        /// certificate; when `None`, derived from `internal_addr`'s host.
        server_name: Option<String>,
    },
    /// Plain TCP internal hop (`--insecure-internal` / dev & e2e only).
    Insecure,
}

impl std::fmt::Debug for InternalHopTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Mtls { server_name, .. } => f
                .debug_struct("Mtls")
                .field("client_cert_pem", &"<present>")
                .field("client_key_pem", &"<redacted>")
                .field("server_ca_pem", &"<present>")
                .field("server_name", server_name)
                .finish(),
            Self::Insecure => f.write_str("Insecure"),
        }
    }
}

/// NATS servers the router reads revocations from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NatsSettings {
    /// Server URLs, each `tls://` or loopback `nats://`.
    pub servers: Vec<String>,
    /// The `.creds` file, when the servers need one.
    pub creds: Option<PathBuf>,
    /// Whether any server is `tls://` (then every connection must be TLS).
    pub require_tls: bool,
}

impl NatsSettings {
    /// Parses [`NATS_URL_ENV`] and [`NATS_CREDS_ENV`]; `None` without a URL.
    ///
    /// # Errors
    /// A malformed server, plain `nats://` off loopback, or credentials
    /// without a URL.
    pub fn parse(url: Option<&str>, creds: Option<&str>) -> Result<Option<Self>, String> {
        let Some(url) = url.map(str::trim).filter(|u| !u.is_empty()) else {
            return match creds {
                Some(_) => Err(format!(
                    "{NATS_CREDS_ENV} is set, but {NATS_URL_ENV} is not"
                )),
                None => Ok(None),
            };
        };
        let mut servers = Vec::new();
        let mut require_tls = false;
        for raw in url.split(',').map(str::trim) {
            let full = if raw.contains("://") {
                raw.to_owned()
            } else {
                format!("nats://{raw}")
            };
            let parsed = url::Url::parse(&full)
                .map_err(|e| format!("{NATS_URL_ENV}: {raw:?} is not a server URL: {e}"))?;
            let host = parsed
                .host_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(|| format!("{NATS_URL_ENV}: {raw:?} has no host"))?;
            let loopback = host == "localhost"
                || host
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            match parsed.scheme() {
                "tls" => require_tls = true,
                "nats" if loopback => {}
                "nats" => {
                    return Err(format!(
                        "{NATS_URL_ENV}: {raw:?} is not on loopback, so it needs tls://"
                    ))
                }
                other => {
                    return Err(format!(
                        "{NATS_URL_ENV}: {raw:?}: scheme {other:?} is not nats or tls"
                    ))
                }
            }
            servers.push(full);
        }
        let creds = creds
            .map(str::trim)
            .filter(|c| !c.is_empty())
            .map(PathBuf::from);
        Ok(Some(Self {
            servers,
            creds,
            require_tls,
        }))
    }
}

/// Cloud tenant hosts (see [`crate::cloud`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudSettings {
    /// The cloud domain, lowercase, without dots at the ends.
    pub domain: String,
    /// The issuer cloud tokens must carry.
    pub issuer: String,
    /// The wildcard certificate PEM file.
    pub cert_path: PathBuf,
    /// The wildcard key PEM file.
    pub key_path: PathBuf,
    /// The account API's internal base URL.
    pub accounts_url: String,
    /// NATS for revocations, when set.
    pub nats: Option<NatsSettings>,
}

/// Full runtime configuration for [`crate::Router`].
#[derive(Debug, Clone)]
pub struct RouterConfig {
    pub bind_addresses: Vec<IpAddr>,
    pub port: u16,
    pub public_domain: Option<String>,
    pub public_hosts: Vec<String>,
    pub default_tenant: Option<String>,
    pub single_tenant_tls_dir: Option<PathBuf>,
    pub insecure_public: bool,
    pub internal_tls: InternalHopTls,
    pub holder_poll_interval: Duration,
    pub route_cache_ttl: Duration,
    pub db_probe_timeout: Duration,
    pub build_commit: Option<String>,
    pub mode: RouterMode,
    pub nats_unhealthy_grace: Duration,
    pub negative_route_ttl: Duration,
    /// Cloud tenant hosts, when [`CLOUD_DOMAIN_ENV`] is set. The binary
    /// builds the [`crate::CloudAuth`] from it.
    pub cloud: Option<CloudSettings>,
}

impl RouterConfig {
    /// Construct a [`RouterConfig`] with explicit internal hop TLS settings.
    ///
    /// There is intentionally no `Default` impl so callers cannot accidentally
    /// obtain [`InternalHopTls::Insecure`]; production deployments must pass
    /// [`InternalHopTls::Mtls`].
    #[must_use]
    pub fn new(internal_tls: InternalHopTls) -> Self {
        Self {
            bind_addresses: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
            port: DEFAULT_PORT,
            public_domain: None,
            public_hosts: Vec::new(),
            default_tenant: None,
            single_tenant_tls_dir: None,
            insecure_public: false,
            internal_tls,
            holder_poll_interval: DEFAULT_HOLDER_POLL_INTERVAL,
            route_cache_ttl: DEFAULT_ROUTE_CACHE_TTL,
            db_probe_timeout: DEFAULT_DB_PROBE_TIMEOUT,
            build_commit: None,
            mode: RouterMode::HolderSticky,
            nats_unhealthy_grace: DEFAULT_NATS_UNHEALTHY_GRACE,
            negative_route_ttl: DEFAULT_NEGATIVE_ROUTE_TTL,
            cloud: None,
        }
    }

    /// Validate security invariants before binding listeners.
    ///
    /// Both `INTENTD_ROUTER_INSECURE` (plain public WS) and
    /// `--insecure-internal` / `INTENTD_ROUTER_INSECURE_INTERNAL` (plain
    /// internal hop) are strictly restricted to loopback bind addresses.
    ///
    /// # Errors
    /// Returns a human-readable error if either insecure mode is enabled with
    /// any non-loopback bind address.
    pub fn validate(&self) -> Result<(), String> {
        let non_loopback: Vec<String> = self
            .bind_addresses
            .iter()
            .filter(|ip| !ip.is_loopback())
            .map(ToString::to_string)
            .collect();
        if !non_loopback.is_empty() {
            if self.insecure_public {
                return Err(format!(
                    "{INSECURE_ENV}=1 is only allowed on loopback bind addresses; \
                     refusing non-loopback bind: {}",
                    non_loopback.join(", ")
                ));
            }
            if matches!(self.internal_tls, InternalHopTls::Insecure) {
                return Err(format!(
                    "--insecure-internal / {INSECURE_INTERNAL_ENV}=1 is only allowed on \
                     loopback bind addresses; refusing non-loopback bind: {}",
                    non_loopback.join(", ")
                ));
            }
        }
        if let InternalHopTls::Mtls {
            client_cert_pem, ..
        } = &self.internal_tls
        {
            if intent_transport::classify_internal_peer_cert_pem(client_cert_pem)
                != Some(intent_transport::InternalPeerRole::Router)
            {
                return Err(format!(
                    "{INTERNAL_CERT_ENV} must carry the positive router role URI SAN ({})",
                    intent_transport::PEER_ROLE_ROUTER_URI
                ));
            }
        }
        Ok(())
    }

    /// Parse router configuration from environment variables and CLI flags.
    ///
    /// # Errors
    /// Returns a human-readable message when any variable is malformed or
    /// required internal mTLS files are missing when `insecure_internal` is
    /// false.
    pub fn from_env(
        get: impl Fn(&str) -> Option<String>,
        cli_insecure_internal: bool,
    ) -> Result<Self, String> {
        let non_empty = |name: &str| {
            get(name)
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty())
        };

        let mode = RouterMode::parse(get(MODE_ENV).as_deref())?;

        let bind_addresses = match non_empty(BIND_ENV) {
            Some(raw) => parse_bind(&raw, BIND_ENV)?,
            None => vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        };

        let port = match non_empty(PORT_ENV) {
            Some(raw) => raw
                .parse::<u16>()
                .map_err(|e| format!("{PORT_ENV}={raw:?}: {e}"))?,
            None => DEFAULT_PORT,
        };

        let public_domain = non_empty(PUBLIC_DOMAIN_ENV)
            .map(|d| d.trim_matches('.').to_ascii_lowercase())
            .filter(|d| !d.is_empty());
        let public_hosts = non_empty(PUBLIC_HOSTS_ENV)
            .map(|raw| {
                raw.split(',')
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let default_tenant = non_empty(DEFAULT_TENANT_ENV);
        let single_tenant_tls_dir = non_empty(TLS_DIR_ENV).map(PathBuf::from);
        let insecure_public = parse_bool_flag(&get, INSECURE_ENV)?;
        let env_insecure_internal = parse_bool_flag(&get, INSECURE_INTERNAL_ENV)?;
        let insecure_internal = cli_insecure_internal || env_insecure_internal;

        let internal_tls = if insecure_internal {
            InternalHopTls::Insecure
        } else {
            let cert_path = non_empty(INTERNAL_CERT_ENV).ok_or_else(|| {
                format!(
                    "{INTERNAL_CERT_ENV} is required for the internal mTLS hop \
                     (or opt in to {INSECURE_INTERNAL_ENV}=1 / --insecure-internal for local dev)"
                )
            })?;
            let key_path = non_empty(INTERNAL_KEY_ENV).ok_or_else(|| {
                format!("{INTERNAL_KEY_ENV} is required for the internal mTLS hop")
            })?;
            let ca_path = non_empty(INTERNAL_CA_ENV).ok_or_else(|| {
                format!("{INTERNAL_CA_ENV} is required for the internal mTLS hop")
            })?;
            let client_cert_pem = std::fs::read_to_string(&cert_path)
                .map_err(|e| format!("{INTERNAL_CERT_ENV} {cert_path}: {e}"))?;
            let client_key_pem = std::fs::read_to_string(&key_path)
                .map_err(|e| format!("{INTERNAL_KEY_ENV} {key_path}: {e}"))?;
            let server_ca_pem = std::fs::read_to_string(&ca_path)
                .map_err(|e| format!("{INTERNAL_CA_ENV} {ca_path}: {e}"))?;
            let server_name = non_empty(INTERNAL_SERVER_NAME_ENV);
            InternalHopTls::Mtls {
                client_cert_pem,
                client_key_pem,
                server_ca_pem,
                server_name,
            }
        };

        let cloud = match non_empty(CLOUD_DOMAIN_ENV) {
            // The shared name alone would leave cloud hosts off unnoticed.
            None if non_empty(intent_cloud_auth::CLOUD_DOMAIN_ENV).is_some() => {
                return Err(format!(
                    "{} is set but {CLOUD_DOMAIN_ENV} is not: set both to serve cloud hosts",
                    intent_cloud_auth::CLOUD_DOMAIN_ENV
                ));
            }
            None => None,
            Some(raw) => {
                if insecure_public {
                    return Err(format!(
                        "{CLOUD_DOMAIN_ENV} needs TLS: unset {INSECURE_ENV} (cloud bearers never cross plain WS)"
                    ));
                }
                let domain = intent_cloud_auth::names::parse_cloud_domain(CLOUD_DOMAIN_ENV, &raw)?;
                if let Some(shared) = intent_cloud_auth::names::cloud_domain_from_env(non_empty)? {
                    if shared != domain {
                        return Err(format!(
                            "{CLOUD_DOMAIN_ENV} ({domain:?}) and {} ({shared:?}) disagree",
                            intent_cloud_auth::CLOUD_DOMAIN_ENV
                        ));
                    }
                }
                if public_domain.as_deref().is_some_and(|p| {
                    p == domain
                        || p.ends_with(&format!(".{domain}"))
                        || domain.ends_with(&format!(".{p}"))
                }) {
                    return Err(format!(
                        "{CLOUD_DOMAIN_ENV} and {PUBLIC_DOMAIN_ENV} must not overlap"
                    ));
                }
                let need = |name: &str| {
                    non_empty(name)
                        .ok_or_else(|| format!("{name} is required when {CLOUD_DOMAIN_ENV} is set"))
                };
                Some(CloudSettings {
                    domain,
                    issuer: intent_cloud_auth::names::issuer_from_env(non_empty)?,
                    cert_path: PathBuf::from(need(CLOUD_CERT_ENV)?),
                    key_path: PathBuf::from(need(CLOUD_KEY_ENV)?),
                    accounts_url: need(ACCOUNTS_INTERNAL_URL_ENV)?,
                    nats: NatsSettings::parse(
                        non_empty(NATS_URL_ENV).as_deref(),
                        non_empty(NATS_CREDS_ENV).as_deref(),
                    )?,
                })
            }
        };
        if cloud.is_none()
            && (non_empty(NATS_URL_ENV).is_some() || non_empty(ACCOUNTS_INTERNAL_URL_ENV).is_some())
        {
            return Err(format!(
                "{NATS_URL_ENV} and {ACCOUNTS_INTERNAL_URL_ENV} are for cloud hosts: set {CLOUD_DOMAIN_ENV} too"
            ));
        }

        let config = Self {
            bind_addresses,
            port,
            public_domain,
            public_hosts,
            default_tenant,
            single_tenant_tls_dir,
            insecure_public,
            internal_tls,
            holder_poll_interval: DEFAULT_HOLDER_POLL_INTERVAL,
            route_cache_ttl: DEFAULT_ROUTE_CACHE_TTL,
            db_probe_timeout: DEFAULT_DB_PROBE_TIMEOUT,
            build_commit: option_env!("INTENTD_EMBEDDED_BUILD_COMMIT").map(str::to_owned),
            mode,
            nats_unhealthy_grace: DEFAULT_NATS_UNHEALTHY_GRACE,
            negative_route_ttl: DEFAULT_NEGATIVE_ROUTE_TTL,
            cloud,
        };
        config.validate()?;
        Ok(config)
    }
}

/// Whether `addr` (e.g. `"127.0.0.1:5191"`, `"[::1]:5191"`, `"localhost:5191"`)
/// targets a loopback host. Used to guard `--insecure-internal` so plain TCP
/// internal hops can never dial a non-loopback address.
#[must_use]
pub fn is_loopback_target(addr: &str) -> bool {
    let host = intent_transport::http_head::strip_host_port(addr)
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if host == "localhost" {
        return true;
    }
    host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn parse_bool_flag(get: &impl Fn(&str) -> Option<String>, name: &str) -> Result<bool, String> {
    let Some(raw) = get(name) else {
        return Ok(false);
    };
    match raw.trim() {
        "" | "0" | "false" | "FALSE" => Ok(false),
        "1" | "true" | "TRUE" => Ok(true),
        other => Err(format!("{name}={other:?}: expected 0 or 1")),
    }
}

/// Make this process non-dumpable on Linux so same-uid processes cannot read
/// `/proc/<pid>/environ` or process memory holding the keyring.
///
/// # Errors
/// When the kernel refuses `prctl(PR_SET_DUMPABLE, 0)`.
pub fn harden_process() -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        nix::sys::prctl::set_dumpable(false)
            .map_err(|e| format!("prctl(PR_SET_DUMPABLE, 0): {e}"))?;
    }
    Ok(())
}

/// Load the [`SecretKeyring`] from the environment (same contract as
/// `intentd-server`). Errors name variables and paths, never a key.
///
/// # Errors
/// When no key source is set, both are, one is incomplete, the key file is
/// unreadable or group/world-readable, or a key is malformed.
pub fn keyring_from_env(get: impl Fn(&str) -> Option<String>) -> Result<SecretKeyring, String> {
    let set = |name: &str| get(name).filter(|v| !v.trim().is_empty());
    let file = set(KEYS_FILE_ENV);
    let active = set(ACTIVE_KEY_ENV);
    let key = set(KEY_ENV).map(Zeroizing::new);
    let key_id = set(KEY_ID_ENV);
    if (file.is_some() || active.is_some()) && (key.is_some() || key_id.is_some()) {
        return Err(format!(
            "set either {KEYS_FILE_ENV} and {ACTIVE_KEY_ENV}, or {KEY_ENV} and {KEY_ID_ENV}, not both"
        ));
    }
    match (file, active, key, key_id) {
        (Some(file), Some(active), None, None) => {
            keyring_from_file(Path::new(&file), active.trim())
        }
        (None, None, Some(key), Some(key_id)) => {
            let bytes = Zeroizing::new(
                base64::engine::general_purpose::STANDARD
                    .decode(key.trim())
                    .map_err(|_| format!("{KEY_ENV} is not valid base64"))?,
            );
            SecretKeyring::new(key_id.trim(), &bytes).map_err(|e| format!("{KEY_ENV}: {e}"))
        }
        (Some(_), None, ..) => Err(format!(
            "{KEYS_FILE_ENV} is set but {ACTIVE_KEY_ENV} is not"
        )),
        (None, Some(_), ..) => Err(format!(
            "{ACTIVE_KEY_ENV} is set but {KEYS_FILE_ENV} is not"
        )),
        (.., Some(_), None) => Err(format!("{KEY_ENV} is set but {KEY_ID_ENV} is not")),
        (.., None, Some(_)) => Err(format!("{KEY_ID_ENV} is set but {KEY_ENV} is not")),
        _ => Err(format!(
            "tenant TLS certs need a keyring: set {KEYS_FILE_ENV} and {ACTIVE_KEY_ENV}, \
             or {KEY_ENV} and {KEY_ID_ENV}"
        )),
    }
}

fn keyring_from_file(path: &Path, active: &str) -> Result<SecretKeyring, String> {
    let shown = path.display();
    let metadata = std::fs::metadata(path).map_err(|e| format!("{KEYS_FILE_ENV} {shown}: {e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = metadata.permissions().mode();
        if mode & 0o077 != 0 {
            return Err(format!(
                "{KEYS_FILE_ENV} {shown} is readable by group or others (mode {:o}); chmod 600 it",
                mode & 0o777
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = metadata;
    let text = Zeroizing::new(
        std::fs::read_to_string(path).map_err(|e| format!("{KEYS_FILE_ENV} {shown}: {e}"))?,
    );
    SecretKeyring::parse(&text, active).map_err(|e| format!("{KEYS_FILE_ENV} {shown}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn router_config_requires_mtls_unless_insecure_internal() {
        let err = RouterConfig::from_env(|_| None, false).unwrap_err();
        assert!(err.contains(INTERNAL_CERT_ENV), "unexpected: {err}");

        let cfg = RouterConfig::from_env(|_| None, true).unwrap();
        assert_eq!(cfg.internal_tls, InternalHopTls::Insecure);
        assert_eq!(cfg.port, DEFAULT_PORT);
    }

    #[test]
    fn router_mode_defaults_to_holder_sticky_and_rejects_unknown_values() {
        let cfg = RouterConfig::from_env(|_| None, true).unwrap();
        assert_eq!(cfg.mode, RouterMode::HolderSticky);
        for (raw, want) in [
            ("", RouterMode::HolderSticky),
            ("holder-sticky", RouterMode::HolderSticky),
            (" spread ", RouterMode::Spread),
        ] {
            let cfg =
                RouterConfig::from_env(|name| (name == MODE_ENV).then(|| raw.to_owned()), true)
                    .unwrap();
            assert_eq!(cfg.mode, want, "{raw:?}");
        }
        for bad in ["Spread", "round-robin", "sticky", "1"] {
            let err =
                RouterConfig::from_env(|name| (name == MODE_ENV).then(|| bad.to_owned()), true)
                    .unwrap_err();
            assert!(err.contains(MODE_ENV), "{bad:?}: {err}");
        }
    }

    #[test]
    fn insecure_modes_reject_non_loopback_bind_and_targets() {
        let err = RouterConfig::from_env(
            |name| match name {
                BIND_ENV => Some("0.0.0.0".to_owned()),
                INSECURE_ENV => Some("1".to_owned()),
                _ => None,
            },
            true,
        )
        .unwrap_err();
        assert!(err.contains(INSECURE_ENV), "unexpected: {err}");

        let err = RouterConfig::from_env(
            |name| match name {
                BIND_ENV => Some("192.0.2.5".to_owned()),
                _ => None,
            },
            true,
        )
        .unwrap_err();
        assert!(err.contains("insecure-internal"), "unexpected: {err}");

        assert!(is_loopback_target("127.0.0.1:5191"));
        assert!(is_loopback_target("[::1]:5191"));
        assert!(is_loopback_target("localhost:5191"));
        assert!(!is_loopback_target("198.51.100.10:5191"));
        assert!(!is_loopback_target("server.internal:5191"));
        assert!(!is_loopback_target("0.0.0.0:5191"));
    }

    #[test]
    fn keyring_from_file_enforces_mode_and_parses_active_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("keys.txt");
        let b64 = base64::engine::general_purpose::STANDARD.encode([0xABu8; 32]);
        std::fs::write(&path, format!("k1={b64}\n")).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
            let err = keyring_from_env(|name| match name {
                KEYS_FILE_ENV => Some(path.display().to_string()),
                ACTIVE_KEY_ENV => Some("k1".to_owned()),
                _ => None,
            })
            .unwrap_err();
            assert!(err.contains("chmod 600"), "unexpected: {err}");

            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        let ring = keyring_from_env(|name| match name {
            KEYS_FILE_ENV => Some(path.display().to_string()),
            ACTIVE_KEY_ENV => Some("k1".to_owned()),
            _ => None,
        })
        .unwrap();
        assert_eq!(ring.active_key_id(), "k1");
    }

    #[test]
    fn cloud_settings_need_cert_key_and_accounts_url() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| *k == name)
                    .map(|(_, v)| (*v).to_owned())
            }
        };
        let cfg = RouterConfig::from_env(|_| None, true).unwrap();
        assert_eq!(cfg.cloud, None, "self-hosted by default");

        let err = RouterConfig::from_env(env(&[(CLOUD_DOMAIN_ENV, "cloud.example.com")]), true)
            .unwrap_err();
        assert!(err.contains(CLOUD_CERT_ENV), "{err}");

        let full: &'static [(&'static str, &'static str)] = &[
            (CLOUD_DOMAIN_ENV, ".Cloud.Example.com."),
            (CLOUD_CERT_ENV, "/certs/tls.crt"),
            (CLOUD_KEY_ENV, "/certs/tls.key"),
            (ACCOUNTS_INTERNAL_URL_ENV, "https://accounts-internal:8443"),
            (NATS_URL_ENV, "tls://nats:4222"),
        ];
        let cloud = RouterConfig::from_env(env(full), true)
            .unwrap()
            .cloud
            .unwrap();
        assert_eq!(cloud.domain, "cloud.example.com");
        assert_eq!(cloud.accounts_url, "https://accounts-internal:8443");
        assert!(cloud.nats.unwrap().require_tls);

        let overlap: &'static [(&'static str, &'static str)] = &[
            (CLOUD_DOMAIN_ENV, "cloud.example.com"),
            (PUBLIC_DOMAIN_ENV, "example.com"),
            (CLOUD_CERT_ENV, "/c"),
            (CLOUD_KEY_ENV, "/k"),
            (ACCOUNTS_INTERNAL_URL_ENV, "https://a"),
        ];
        assert!(RouterConfig::from_env(env(overlap), true).is_err());

        let plain_nats: &'static [(&'static str, &'static str)] = &[
            (CLOUD_DOMAIN_ENV, "cloud.example.com"),
            (CLOUD_CERT_ENV, "/c"),
            (CLOUD_KEY_ENV, "/k"),
            (ACCOUNTS_INTERNAL_URL_ENV, "https://a"),
            (NATS_URL_ENV, "nats://nats.internal:4222"),
        ];
        assert!(RouterConfig::from_env(env(plain_nats), true).is_err());
        assert!(RouterConfig::from_env(env(&[(NATS_URL_ENV, "tls://n:4222")]), true).is_err());

        // Cloud hosts are TLS only: their bearer must never cross plain WS.
        let plain_ws: &'static [(&'static str, &'static str)] = &[
            (CLOUD_DOMAIN_ENV, "cloud.example.com"),
            (CLOUD_CERT_ENV, "/c"),
            (CLOUD_KEY_ENV, "/k"),
            (ACCOUNTS_INTERNAL_URL_ENV, "https://a"),
            (INSECURE_ENV, "1"),
        ];
        let err = RouterConfig::from_env(env(plain_ws), true).unwrap_err();
        assert!(err.contains(INSECURE_ENV), "{err}");
    }

    #[test]
    fn cloud_issuer_and_shared_domain_come_from_the_environment() {
        let env = |pairs: Vec<(&'static str, &'static str)>| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| *k == name)
                    .map(|(_, v)| (*v).to_owned())
            }
        };
        let base = vec![
            (CLOUD_DOMAIN_ENV, "cloud.staging.example"),
            (CLOUD_CERT_ENV, "/c"),
            (CLOUD_KEY_ENV, "/k"),
            (ACCOUNTS_INTERNAL_URL_ENV, "https://a"),
        ];
        let with = |extra: &[(&'static str, &'static str)]| {
            let mut pairs = base.clone();
            pairs.extend_from_slice(extra);
            RouterConfig::from_env(env(pairs), true)
        };

        let cloud = with(&[]).unwrap().cloud.unwrap();
        assert_eq!(cloud.issuer, intent_cloud_auth::DEFAULT_ISSUER);

        let cloud = with(&[
            (
                intent_cloud_auth::ISSUER_ENV,
                "https://accounts.staging.example/",
            ),
            (intent_cloud_auth::CLOUD_DOMAIN_ENV, "Cloud.Staging.Example"),
        ])
        .unwrap()
        .cloud
        .unwrap();
        assert_eq!(cloud.issuer, "https://accounts.staging.example");
        assert_eq!(cloud.domain, "cloud.staging.example");

        let err = with(&[(intent_cloud_auth::CLOUD_DOMAIN_ENV, "cloud.example.com")]).unwrap_err();
        assert!(
            err.contains(CLOUD_DOMAIN_ENV) && err.contains(intent_cloud_auth::CLOUD_DOMAIN_ENV),
            "{err}"
        );
        let err = with(&[(intent_cloud_auth::ISSUER_ENV, "accounts.staging.example")]).unwrap_err();
        assert!(err.contains(intent_cloud_auth::ISSUER_ENV), "{err}");

        // The shared name alone is refused, not silently ignored.
        let err = RouterConfig::from_env(
            env(vec![(
                intent_cloud_auth::CLOUD_DOMAIN_ENV,
                "cloud.staging.example",
            )]),
            true,
        )
        .unwrap_err();
        assert!(err.contains(CLOUD_DOMAIN_ENV), "{err}");
    }

    #[test]
    fn router_config_validates_positive_router_role_san() {
        let bundle = intentd_test_support::mtls::generate_mtls_bundle();
        let make_cfg = |cert: String| {
            RouterConfig::new(InternalHopTls::Mtls {
                client_cert_pem: cert,
                client_key_pem: bundle.client_key.clone(),
                server_ca_pem: bundle.ca.clone(),
                server_name: None,
            })
        };
        assert!(make_cfg(bundle.client_cert.clone()).validate().is_ok());
        assert!(make_cfg(bundle.unlabelled_cert.clone()).validate().is_err());
        assert!(make_cfg(bundle.server_cert.clone()).validate().is_err());
    }
}
