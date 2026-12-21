//! `intentd-accounts` settings from the environment.

use std::net::SocketAddr;
use std::path::PathBuf;

use zeroize::Zeroizing;

use std::net::{Ipv4Addr, Ipv6Addr};

use url::{Host, Url};

use std::time::Duration;

use crate::{AccountsConfig, ConnLimits, OAuthApp, Provider};

/// The account database URL (secret; cleared after reading).
pub const DATABASE_URL_ENV: &str = "INTENTD_ACCOUNTS_DATABASE_URL";
/// Listen address; default [`DEFAULT_LISTEN`].
pub const LISTEN_ENV: &str = "INTENTD_ACCOUNTS_LISTEN";
/// Public base URL; default [`DEFAULT_PUBLIC_URL`].
pub const PUBLIC_URL_ENV: &str = "INTENTD_ACCOUNTS_PUBLIC_URL";
/// Comma-separated client redirect URIs accepted besides loopback.
pub const EXTRA_REDIRECTS_ENV: &str = "INTENTD_ACCOUNTS_EXTRA_REDIRECT_URIS";
/// Seconds an idle keep-alive connection stays open; default 75. Keep it
/// above the load balancer's idle timeout (60 s on the AWS ALB).
pub const KEEP_ALIVE_IDLE_ENV: &str = "INTENTD_ACCOUNTS_KEEP_ALIVE_IDLE_SECS";
/// The largest [`KEEP_ALIVE_IDLE_ENV`] accepted: a day.
pub const MAX_KEEP_ALIVE_IDLE_SECS: u64 = 24 * 3600;

/// The key file sealing the signing keys: `key_id=<base64 of 32 bytes>`
/// lines, the server's key-file format; mode 600.
pub const KEYS_FILE_ENV: &str = "INTENTD_ACCOUNTS_KEYS_FILE";
/// The id, in [`KEYS_FILE_ENV`], of the key that seals new signing keys.
pub const ACTIVE_KEY_ENV: &str = "INTENTD_ACCOUNTS_ACTIVE_KEY";
/// One base64 key of 32 bytes, instead of a key file (secret; cleared
/// after reading). For local runs and the image smoke test only: one key
/// cannot rotate, so production uses [`KEYS_FILE_ENV`] with
/// [`ACTIVE_KEY_ENV`] (a key file mounted from the secret store).
pub const KEY_ENV: &str = "INTENTD_ACCOUNTS_KEY";
/// The id of the key in [`KEY_ENV`].
pub const KEY_ID_ENV: &str = "INTENTD_ACCOUNTS_KEY_ID";

/// Comma-separated NATS servers the revocation outbox publishes to
/// (`tls://host:port`; plain `nats://` only on loopback). Unset: revocations
/// are recorded and served for catch-up, but not published.
pub const NATS_URL_ENV: &str = "INTENTD_ACCOUNTS_NATS_URL";
/// Optional path to the `.creds` file (JWT and `NKey`) for [`NATS_URL_ENV`].
pub const NATS_CREDS_ENV: &str = "INTENTD_ACCOUNTS_NATS_CREDS";

/// The internal listener (A0 §2): `host:port` for routers and servers,
/// never behind the public load balancer. Set it with
/// [`INTERNAL_CERT_ENV`], [`INTERNAL_KEY_ENV`] and [`INTERNAL_CA_ENV`], or
/// none of them (no internal listener).
pub const INTERNAL_LISTEN_ENV: &str = "INTENTD_ACCOUNTS_INTERNAL_LISTEN";
/// PEM certificate chain the internal listener presents.
pub const INTERNAL_CERT_ENV: &str = "INTENTD_ACCOUNTS_INTERNAL_CERT";
/// PEM private key for [`INTERNAL_CERT_ENV`].
pub const INTERNAL_KEY_ENV: &str = "INTENTD_ACCOUNTS_INTERNAL_KEY";
/// PEM cluster CA that issues router and server client certificates.
pub const INTERNAL_CA_ENV: &str = "INTENTD_ACCOUNTS_INTERNAL_CA";
/// The tenant database (the intentd store's Postgres) the provisioner
/// seeds new tenants in, as a role with only
/// `intent_store::postgres::PROVISIONER_GRANTS` (secret; cleared after
/// reading). Unset: new tenants stay `provisioning`.
pub const TENANT_DATABASE_URL_ENV: &str = "INTENTD_ACCOUNTS_TENANT_DATABASE_URL";

/// Loopback by default; a deployment sets `0.0.0.0:<port>` behind its
/// load balancer.
pub const DEFAULT_LISTEN: &str = "127.0.0.1:8080";
/// The production host.
pub const DEFAULT_PUBLIC_URL: &str = intent_cloud_auth::DEFAULT_ACCOUNTS_PUBLIC_URL;

/// The tenant domain: tenant hosts are `<tenant id>.<domain>`, never
/// containing the account API host. Default
/// [`intent_cloud_auth::DEFAULT_CLOUD_DOMAIN`].
pub use intent_cloud_auth::CLOUD_DOMAIN_ENV;
/// The token issuer, shared with the router and the server; it must be the
/// origin of [`PUBLIC_URL_ENV`]. Default [`intent_cloud_auth::DEFAULT_ISSUER`].
pub use intent_cloud_auth::ISSUER_ENV;

/// `INTENTD_ACCOUNTS_<PROVIDER>_CLIENT_ID`.
#[must_use]
pub fn client_id_env(provider: Provider) -> String {
    format!(
        "INTENTD_ACCOUNTS_{}_CLIENT_ID",
        provider.as_str().to_ascii_uppercase()
    )
}

/// `INTENTD_ACCOUNTS_<PROVIDER>_CLIENT_SECRET` (secret; cleared after
/// reading).
#[must_use]
pub fn client_secret_env(provider: Provider) -> String {
    format!(
        "INTENTD_ACCOUNTS_{}_CLIENT_SECRET",
        provider.as_str().to_ascii_uppercase()
    )
}

/// Every variable holding a secret, for the caller to clear.
#[must_use]
pub fn secret_vars() -> Vec<String> {
    let mut vars = vec![
        DATABASE_URL_ENV.to_owned(),
        KEY_ENV.to_owned(),
        TENANT_DATABASE_URL_ENV.to_owned(),
    ];
    vars.extend(Provider::ALL.into_iter().map(client_secret_env));
    vars
}

/// Settings for `intentd-accounts serve`. `Debug` never prints secrets.
#[derive(Debug, Clone)]
pub struct ServeSettings {
    /// Where to listen.
    pub listen: SocketAddr,
    /// API settings.
    pub config: AccountsConfig,
    /// Connection timeouts.
    pub limits: ConnLimits,
    /// Configured providers; a provider with no client id is off.
    pub providers: Vec<(Provider, OAuthApp)>,
    /// Where the keyring comes from.
    pub keys: KeySource,
    /// Where revocations are published, if anywhere.
    pub nats: Option<NatsSettings>,
    /// The tenant database new tenants are provisioned in, if set.
    pub tenant_database: Option<SecretUrl>,
    /// The internal listener, if any.
    pub internal: Option<InternalSettings>,
}

/// The internal listener's address and mTLS files (read at start; a
/// renewed certificate takes a restart).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalSettings {
    /// Where to listen.
    pub listen: SocketAddr,
    /// PEM certificate chain.
    pub cert: PathBuf,
    /// PEM private key.
    pub key: PathBuf,
    /// PEM CA for client certificates.
    pub ca: PathBuf,
}

impl InternalSettings {
    fn from_env(
        nonempty: impl Fn(&str) -> Option<String>,
        public: SocketAddr,
    ) -> Result<Option<Self>, String> {
        let names = [
            INTERNAL_LISTEN_ENV,
            INTERNAL_CERT_ENV,
            INTERNAL_KEY_ENV,
            INTERNAL_CA_ENV,
        ];
        let values = names.map(nonempty);
        if values.iter().all(Option::is_none) {
            return Ok(None);
        }
        if let Some(missing) = names.iter().zip(&values).find(|(_, v)| v.is_none()) {
            return Err(format!(
                "{} is unset: set all of {} or none",
                missing.0,
                names.join(", ")
            ));
        }
        let [Some(listen), Some(cert), Some(key), Some(ca)] = values else {
            unreachable!("every value is set");
        };
        let listen: SocketAddr = listen
            .parse()
            .map_err(|e| format!("{INTERNAL_LISTEN_ENV}: {listen:?} is not host:port: {e}"))?;
        if listen.port() == public.port() {
            return Err(format!(
                "{INTERNAL_LISTEN_ENV}: port {} is the public listener's",
                listen.port()
            ));
        }
        Ok(Some(Self {
            listen,
            cert: cert.into(),
            key: key.into(),
            ca: ca.into(),
        }))
    }
}

/// A database URL holding a password: zeroized on drop, never printed.
#[derive(Clone)]
pub struct SecretUrl(Zeroizing<String>);

impl SecretUrl {
    /// The URL.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for SecretUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretUrl(..)")
    }
}

/// The NATS servers the revocation outbox publishes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NatsSettings {
    /// Server URLs, each `nats://` (loopback only) or `tls://`.
    pub servers: Vec<String>,
    /// The `.creds` file, when the servers need one.
    pub creds: Option<PathBuf>,
    /// Whether any server is `tls://` (then every connection must be TLS).
    pub require_tls: bool,
}

impl NatsSettings {
    /// Parses [`NATS_URL_ENV`] and [`NATS_CREDS_ENV`]'s values; `None` for
    /// no URL.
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
            let parsed = Url::parse(&full)
                .map_err(|e| format!("{NATS_URL_ENV}: {raw:?} is not a server URL: {e}"))?;
            // `nats` and `tls` are not special schemes, so the URL parser
            // keeps an IP host as text.
            let host = parsed
                .host_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(|| format!("{NATS_URL_ENV}: {raw:?} has no host"))?;
            let loopback = host == "localhost"
                || host
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<std::net::IpAddr>()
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
        let creds = match creds.map(str::trim) {
            None => None,
            Some("") => return Err(format!("{NATS_CREDS_ENV} is blank")),
            Some(path) => Some(PathBuf::from(path)),
        };
        Ok(Some(Self {
            servers,
            creds,
            require_tls,
        }))
    }
}

/// Where the keyring sealing the signing keys comes from: exactly one of
/// [`KEYS_FILE_ENV`] with [`ACTIVE_KEY_ENV`], or [`KEY_ENV`] with
/// [`KEY_ID_ENV`]. `Debug` never prints a key.
#[derive(Clone)]
pub enum KeySource {
    /// A key file and the id of its active key.
    File {
        /// The key file.
        path: PathBuf,
        /// The id of the key that seals new signing keys.
        active: String,
    },
    /// One key from the environment.
    Inline {
        /// Its id.
        id: String,
        /// The base64 key.
        key: Zeroizing<String>,
    },
}

impl std::fmt::Debug for KeySource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File { path, active } => f
                .debug_struct("File")
                .field("path", path)
                .field("active", active)
                .finish(),
            Self::Inline { id, .. } => f
                .debug_struct("Inline")
                .field("id", id)
                .finish_non_exhaustive(),
        }
    }
}

impl KeySource {
    /// Loads the keyring. A key file must not be readable by group or
    /// others. Errors name the variable or path, never a key.
    ///
    /// # Errors
    /// An unreadable or too-open key file, or a malformed key.
    #[cfg(feature = "postgres")]
    pub fn load(&self) -> Result<crate::keys::Keyring, String> {
        use crate::keys::Keyring;
        use base64::Engine as _;
        match self {
            Self::File { path, active } => {
                let shown = path.display();
                let metadata =
                    std::fs::metadata(path).map_err(|e| format!("{KEYS_FILE_ENV} {shown}: {e}"))?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    let mode = metadata.permissions().mode();
                    if mode & 0o077 != 0 {
                        return Err(format!(
                            "{KEYS_FILE_ENV} {shown} is readable by group or others \
                             (mode {:o}); chmod 600 it",
                            mode & 0o777
                        ));
                    }
                }
                #[cfg(not(unix))]
                let _ = metadata;
                let text = Zeroizing::new(
                    std::fs::read_to_string(path)
                        .map_err(|e| format!("{KEYS_FILE_ENV} {shown}: {e}"))?,
                );
                Keyring::parse(&text, active).map_err(|e| format!("{KEYS_FILE_ENV} {shown}: {e}"))
            }
            Self::Inline { id, key } => {
                let bytes = Zeroizing::new(
                    base64::engine::general_purpose::STANDARD
                        .decode(key.as_bytes())
                        .map_err(|_| format!("{KEY_ENV} is not valid base64"))?,
                );
                Keyring::new(id, &bytes).map_err(|e| format!("{KEY_ENV}: {e}"))
            }
        }
    }

    fn from_env(nonempty: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let file = nonempty(KEYS_FILE_ENV);
        let active = nonempty(ACTIVE_KEY_ENV);
        let key = nonempty(KEY_ENV).map(Zeroizing::new);
        let id = nonempty(KEY_ID_ENV);
        if (file.is_some() || active.is_some()) && (key.is_some() || id.is_some()) {
            return Err(format!(
                "set either {KEYS_FILE_ENV} and {ACTIVE_KEY_ENV}, or {KEY_ENV} and {KEY_ID_ENV}, \
                 not both"
            ));
        }
        match (file, active, key, id) {
            (Some(path), Some(active), None, None) => Ok(Self::File {
                path: PathBuf::from(path),
                active: active.trim().to_owned(),
            }),
            (None, None, Some(key), Some(id)) => Ok(Self::Inline {
                id: id.trim().to_owned(),
                key: Zeroizing::new(key.trim().to_owned()),
            }),
            (Some(_), None, ..) => Err(format!("{ACTIVE_KEY_ENV} is unset")),
            (None, Some(_), ..) => Err(format!("{KEYS_FILE_ENV} is unset")),
            (.., Some(_), None) => Err(format!("{KEY_ID_ENV} is unset")),
            (.., None, Some(_)) => Err(format!("{KEY_ENV} is unset")),
            _ => Err(format!(
                "signing keys need a keyring: set {KEYS_FILE_ENV} and {ACTIVE_KEY_ENV}, \
                 or {KEY_ENV} and {KEY_ID_ENV}"
            )),
        }
    }
}

impl ServeSettings {
    /// Reads the settings through `get`.
    ///
    /// # Errors
    /// A message naming the variable for a malformed value, a provider with
    /// only one of id and secret, or no provider at all.
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let nonempty = |name: &str| get(name).filter(|v| !v.trim().is_empty());
        let listen = nonempty(LISTEN_ENV).unwrap_or_else(|| DEFAULT_LISTEN.into());
        let listen = listen
            .parse()
            .map_err(|e| format!("{LISTEN_ENV}: {listen:?} is not host:port: {e}"))?;
        let public_url = nonempty(PUBLIC_URL_ENV).unwrap_or_else(|| DEFAULT_PUBLIC_URL.into());
        let public_url = Url::parse(&public_url)
            .ok()
            .filter(public_url_ok)
            .ok_or_else(|| {
                format!(
                    "{PUBLIC_URL_ENV}: must be an https URL (http only on a loopback host, \
                     for local runs) with no user, query or fragment"
                )
            })?;
        let mut config = AccountsConfig::new(public_url);
        config.issuer = intent_cloud_auth::names::issuer_from_env(&get)?;
        if let Some(domain) = intent_cloud_auth::names::cloud_domain_from_env(&get)? {
            config.cloud_domain = domain;
        }
        check_names(&config)?;
        config.extra_redirect_uris = nonempty(EXTRA_REDIRECTS_ENV)
            .map(|v| {
                v.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|uri| {
                        Url::parse(uri)
                            .ok()
                            .filter(|u| {
                                u.scheme() == "https"
                                    && u.as_str() == uri
                                    && u.fragment().is_none()
                                    && u.username().is_empty()
                                    && u.password().is_none()
                            })
                            .map(|_| uri.to_owned())
                            .ok_or_else(|| {
                                format!(
                                    "{EXTRA_REDIRECTS_ENV}: {uri:?} is not a canonical https URL \
                                     without a fragment"
                                )
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?
            .unwrap_or_default();
        let mut limits = ConnLimits::default();
        if let Some(secs) = nonempty(KEEP_ALIVE_IDLE_ENV) {
            limits.keep_alive_idle = secs
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|s| (1..=MAX_KEEP_ALIVE_IDLE_SECS).contains(s))
                .map(Duration::from_secs)
                .ok_or_else(|| {
                    format!(
                        "{KEEP_ALIVE_IDLE_ENV}: {secs:?} is not a number of seconds \
                         from 1 to {MAX_KEEP_ALIVE_IDLE_SECS}"
                    )
                })?;
        }
        let mut providers = Vec::new();
        for provider in Provider::ALL {
            let (id_var, secret_var) = (client_id_env(provider), client_secret_env(provider));
            match (nonempty(&id_var), nonempty(&secret_var)) {
                (Some(client_id), Some(client_secret)) => providers.push((
                    provider,
                    OAuthApp {
                        client_id,
                        client_secret,
                    },
                )),
                (None, None) => {}
                _ => return Err(format!("set both {id_var} and {secret_var}, or neither")),
            }
        }
        if providers.is_empty() {
            return Err("no sign-in provider is configured".into());
        }
        let internal = InternalSettings::from_env(nonempty, listen)?;
        let keys = KeySource::from_env(nonempty)?;
        let tenant_database =
            nonempty(TENANT_DATABASE_URL_ENV).map(|v| SecretUrl(Zeroizing::new(v)));
        let nats = NatsSettings::parse(
            nonempty(NATS_URL_ENV).as_deref(),
            get(NATS_CREDS_ENV).as_deref(),
        )?;
        Ok(Self {
            listen,
            config,
            limits,
            providers,
            keys,
            nats,
            tenant_database,
            internal,
        })
    }
}

/// Refuses names that cannot work together: an issuer that is not the
/// public URL's origin (tokens the API signs would name another API), or an
/// account host under the cloud domain (where every label is a tenant).
fn check_names(config: &AccountsConfig) -> Result<(), String> {
    let origin = config.public_url.origin().ascii_serialization();
    if config.issuer != origin {
        return Err(format!(
            "{ISSUER_ENV} ({:?}) must be the origin of {PUBLIC_URL_ENV} ({origin:?}): \
             set both for a non-production account API",
            config.issuer
        ));
    }
    let host = config.public_url.host_str().unwrap_or_default();
    if intent_cloud_auth::names::is_under(host, &config.cloud_domain) {
        return Err(format!(
            "{PUBLIC_URL_ENV} host {host:?} is under {CLOUD_DOMAIN_ENV} ({:?}), \
             where every name is a tenant",
            config.cloud_domain
        ));
    }
    Ok(())
}

/// https, or http on a loopback host (local runs); no user, query or
/// fragment, which the callback URLs built from it would drop.
fn public_url_ok(url: &Url) -> bool {
    let loopback = match url.host() {
        Some(Host::Ipv4(ip)) => ip == Ipv4Addr::LOCALHOST,
        Some(Host::Ipv6(ip)) => ip == Ipv6Addr::LOCALHOST,
        Some(Host::Domain(name)) => name == "localhost",
        None => false,
    };
    (url.scheme() == "https" || (url.scheme() == "http" && loopback))
        && url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn read(vars: &[(&str, &str)]) -> Result<ServeSettings, String> {
        let mut map: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        if !vars.iter().any(|(k, _)| [KEY_ENV, KEY_ID_ENV].contains(k)) {
            map.entry(KEYS_FILE_ENV.into())
                .or_insert_with(|| "/etc/intent/accounts.keys".into());
            map.entry(ACTIVE_KEY_ENV.into())
                .or_insert_with(|| "k1".into());
        }
        ServeSettings::from_env(|name| map.get(name).cloned())
    }

    #[test]
    fn defaults_and_one_provider() {
        let settings = read(&[
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id"),
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s3cret"),
        ])
        .unwrap();
        assert_eq!(settings.listen.to_string(), DEFAULT_LISTEN);
        assert_eq!(settings.config.public_url.as_str(), DEFAULT_PUBLIC_URL);
        assert_eq!(settings.config.issuer, intent_cloud_auth::DEFAULT_ISSUER);
        assert_eq!(
            settings.config.cloud_domain,
            intent_cloud_auth::DEFAULT_CLOUD_DOMAIN
        );
        assert_eq!(settings.providers.len(), 1);
        assert_eq!(settings.limits, ConnLimits::default());
        assert!(!format!("{settings:?}").contains("s3cret"));
        assert!(
            matches!(&settings.keys, KeySource::File { path, active }
                if path.as_os_str() == "/etc/intent/accounts.keys" && active == "k1"),
            "{:?}",
            settings.keys
        );
    }

    const GITHUB: [(&str, &str); 2] = [
        ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id"),
        ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s"),
    ];

    #[test]
    fn the_keyring_can_come_from_the_environment() {
        let mut vars = GITHUB.to_vec();
        vars.extend([
            (KEY_ENV, " c2VjcmV0LWtleS1ieXRlcw== "),
            (KEY_ID_ENV, " k9 "),
        ]);
        let settings = read(&vars).unwrap();
        match &settings.keys {
            KeySource::Inline { id, key } => {
                assert_eq!(id, "k9");
                assert_eq!(key.as_str(), "c2VjcmV0LWtleS1ieXRlcw==");
            }
            other @ KeySource::File { .. } => panic!("{other:?}"),
        }
        assert!(!format!("{settings:?}").contains("c2VjcmV0"));
    }

    #[test]
    fn a_keyring_from_both_places_or_half_of_one_is_refused() {
        let both = [
            (KEYS_FILE_ENV, "/etc/intent/accounts.keys"),
            (ACTIVE_KEY_ENV, "k1"),
            (KEY_ENV, "a2V5"),
            (KEY_ID_ENV, "k9"),
        ];
        let mut vars = GITHUB.to_vec();
        vars.extend(both);
        let error = read(&vars).unwrap_err();
        assert!(error.contains("not both"), "{error}");
        for (missing, present) in [(KEY_ID_ENV, KEY_ENV), (KEY_ENV, KEY_ID_ENV)] {
            let mut vars = GITHUB.to_vec();
            vars.push((present, "x"));
            let error = read(&vars).unwrap_err();
            assert!(error.contains(missing), "{error}");
        }
        let none = ServeSettings::from_env(|name| {
            GITHUB
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| (*v).to_owned())
        })
        .unwrap_err();
        assert!(
            none.contains(KEYS_FILE_ENV) && none.contains(KEY_ENV),
            "{none}"
        );
    }

    #[test]
    fn serve_needs_a_keyring() {
        let base = [
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id"),
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s"),
        ];
        for blank in [KEYS_FILE_ENV, ACTIVE_KEY_ENV] {
            let mut vars = base.to_vec();
            vars.push((blank, " "));
            let error = read(&vars).unwrap_err();
            assert!(error.contains(blank), "{error}");
        }
    }

    #[test]
    fn refuses_half_configured_or_no_provider_and_bad_values() {
        assert!(read(&[]).is_err());
        assert!(read(&[("INTENTD_ACCOUNTS_GOOGLE_CLIENT_ID", "id")]).is_err());
        let both = [
            ("INTENTD_ACCOUNTS_GOOGLE_CLIENT_ID", "id"),
            ("INTENTD_ACCOUNTS_GOOGLE_CLIENT_SECRET", "s"),
        ];
        let mut keep_alive = both.to_vec();
        keep_alive.push((KEEP_ALIVE_IDLE_ENV, "90"));
        assert_eq!(
            read(&keep_alive).unwrap().limits.keep_alive_idle,
            Duration::from_secs(90)
        );
        for bad in ["0", "-1", "1m", "18446744073709551615", "86401"] {
            let mut keep_alive = both.to_vec();
            keep_alive.push((KEEP_ALIVE_IDLE_ENV, bad));
            assert!(read(&keep_alive).is_err(), "{bad}");
        }
        let mut bad_listen = both.to_vec();
        bad_listen.push((LISTEN_ENV, "nope"));
        assert!(read(&bad_listen).is_err());
        let mut http = both.to_vec();
        http.push((PUBLIC_URL_ENV, "http://accounts.example/"));
        assert!(read(&http).is_err());
        let mut extra = both.to_vec();
        extra.push((EXTRA_REDIRECTS_ENV, " https://a/cb , ,https://b/cb"));
        assert_eq!(
            read(&extra).unwrap().config.extra_redirect_uris,
            vec!["https://a/cb", "https://b/cb"]
        );
    }

    #[test]
    fn public_url_is_https_or_loopback_http_without_query() {
        let with = |url: &str| {
            read(&[
                ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id"),
                ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s"),
                (PUBLIC_URL_ENV, url),
                (ISSUER_ENV, url),
            ])
        };
        for good in [
            "https://accounts.example/",
            "http://127.0.0.1:8080/",
            "http://[::1]:8080/",
            "http://localhost:8080/",
        ] {
            assert!(with(good).is_ok(), "{good}");
        }
        for bad in [
            "http://accounts.example/",
            "ftp://127.0.0.1/",
            "https://accounts.example/?x=1",
            "https://accounts.example/#f",
            "https://user@accounts.example/",
        ] {
            assert!(with(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn staging_names_come_from_the_environment() {
        let mut vars = GITHUB.to_vec();
        vars.extend([
            (PUBLIC_URL_ENV, "https://accounts.staging.example/"),
            (ISSUER_ENV, "https://accounts.staging.example"),
            (CLOUD_DOMAIN_ENV, "Cloud.Staging.Example."),
        ]);
        let config = read(&vars).unwrap().config;
        assert_eq!(config.issuer, "https://accounts.staging.example");
        assert_eq!(config.cloud_domain, "cloud.staging.example");
    }

    #[test]
    fn an_explicit_default_port_names_the_same_origin() {
        let mut vars = GITHUB.to_vec();
        vars.extend([
            (PUBLIC_URL_ENV, "https://accounts.staging.example:443/"),
            (ISSUER_ENV, "https://accounts.staging.example:443"),
        ]);
        let config = read(&vars).unwrap().config;
        assert_eq!(config.issuer, "https://accounts.staging.example");
    }

    #[test]
    fn inconsistent_names_are_refused_at_start() {
        let with = |extra: &[(&'static str, &'static str)]| {
            let mut vars = GITHUB.to_vec();
            vars.extend_from_slice(extra);
            read(&vars)
        };
        // A staging URL with the production issuer: every token would
        // name the production API.
        let err = with(&[(PUBLIC_URL_ENV, "https://accounts.staging.example/")]).unwrap_err();
        assert!(
            err.contains(ISSUER_ENV) && err.contains(PUBLIC_URL_ENV),
            "{err}"
        );
        // The staging issuer on the production URL.
        let err = with(&[(ISSUER_ENV, "https://accounts.staging.example")]).unwrap_err();
        assert!(err.contains(ISSUER_ENV), "{err}");
        // A malformed issuer or domain.
        assert!(with(&[(ISSUER_ENV, "https://accounts.staging.example/v1")]).is_err());
        assert!(with(&[(CLOUD_DOMAIN_ENV, "localhost")]).is_err());
        // The account host inside the tenant wildcard.
        let err = with(&[
            (PUBLIC_URL_ENV, "https://accounts.staging.example/"),
            (ISSUER_ENV, "https://accounts.staging.example"),
            (CLOUD_DOMAIN_ENV, "staging.example"),
        ])
        .unwrap_err();
        assert!(err.contains(CLOUD_DOMAIN_ENV), "{err}");
    }

    #[test]
    fn extra_redirect_uris_must_be_canonical_https() {
        let with = |uris: &str| {
            read(&[
                ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id"),
                ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s"),
                (EXTRA_REDIRECTS_ENV, uris),
            ])
        };
        assert!(with("https://app.example/callback").is_ok());
        for bad in [
            "http://app.example/callback",
            "javascript:alert(1)",
            "https://app.example/callback#x",
            "https://app.example/a/../callback",
            "HTTPS://app.example/callback",
            "not a url",
        ] {
            let error = with(bad).unwrap_err();
            assert!(error.contains(EXTRA_REDIRECTS_ENV), "{bad}: {error}");
        }
    }

    #[test]
    fn nats_needs_tls_off_loopback_and_a_url_for_its_credentials() {
        assert_eq!(NatsSettings::parse(None, None), Ok(None));
        assert_eq!(NatsSettings::parse(Some("  "), None), Ok(None));
        let local = NatsSettings::parse(
            Some("127.0.0.1:4222, nats://localhost:4223, nats://[::1]:4224"),
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            local.servers,
            [
                "nats://127.0.0.1:4222",
                "nats://localhost:4223",
                "nats://[::1]:4224"
            ]
        );
        assert!(!local.require_tls);
        let remote =
            NatsSettings::parse(Some("tls://nats.internal:4222"), Some("/etc/nats/a.creds"))
                .unwrap()
                .unwrap();
        assert!(remote.require_tls);
        assert_eq!(remote.creds, Some(PathBuf::from("/etc/nats/a.creds")));
        for bad in [
            "nats://nats.internal:4222",
            "http://127.0.0.1:4222",
            "tls://",
            "127.0.0.1:4222,",
        ] {
            assert!(NatsSettings::parse(Some(bad), None).is_err(), "{bad}");
        }
        let creds_only = NatsSettings::parse(None, Some("/x.creds")).unwrap_err();
        assert!(creds_only.contains(NATS_URL_ENV), "{creds_only}");
        let with = read(&[
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id"),
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s"),
            (NATS_URL_ENV, "nats://127.0.0.1:4222"),
        ])
        .unwrap();
        assert_eq!(with.nats.unwrap().servers, ["nats://127.0.0.1:4222"]);
    }

    #[test]
    fn the_internal_listener_needs_all_four_settings_or_none() {
        let base = [
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id"),
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s"),
        ];
        assert!(read(&base).unwrap().internal.is_none());
        let all = [
            (INTERNAL_LISTEN_ENV, "0.0.0.0:8081"),
            (INTERNAL_CERT_ENV, "/tls/tls.crt"),
            (INTERNAL_KEY_ENV, "/tls/tls.key"),
            (INTERNAL_CA_ENV, "/tls/ca.crt"),
        ];
        let with: Vec<_> = base.iter().chain(&all).copied().collect();
        let internal = read(&with).unwrap().internal.unwrap();
        assert_eq!(internal.listen, "0.0.0.0:8081".parse().unwrap());
        assert_eq!(internal.cert, PathBuf::from("/tls/tls.crt"));
        assert_eq!(internal.key, PathBuf::from("/tls/tls.key"));
        assert_eq!(internal.ca, PathBuf::from("/tls/ca.crt"));
        for missing in 0..all.len() {
            let some: Vec<_> = base
                .iter()
                .chain(
                    all.iter()
                        .enumerate()
                        .filter(|(i, _)| *i != missing)
                        .map(|(_, v)| v),
                )
                .copied()
                .collect();
            let error = read(&some).unwrap_err();
            assert!(error.contains(all[missing].0), "{error}");
        }
        let bad: Vec<_> = with
            .iter()
            .map(|&(k, v)| {
                if k == INTERNAL_LISTEN_ENV {
                    (k, "nope")
                } else {
                    (k, v)
                }
            })
            .collect();
        assert!(read(&bad).unwrap_err().contains(INTERNAL_LISTEN_ENV));
        let same: Vec<_> = with
            .iter()
            .map(|&(k, v)| {
                if k == INTERNAL_LISTEN_ENV {
                    (k, DEFAULT_LISTEN)
                } else {
                    (k, v)
                }
            })
            .collect();
        assert!(read(&same).unwrap_err().contains(INTERNAL_LISTEN_ENV));
    }

    #[test]
    fn the_tenant_database_url_is_read_but_never_printed() {
        let base = [
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_ID", "id"),
            ("INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET", "s"),
        ];
        assert!(read(&base).unwrap().tenant_database.is_none());
        let url = "postgres://provisioner:hunter2@db.internal/tenants";
        let with: Vec<_> = base
            .iter()
            .copied()
            .chain([(TENANT_DATABASE_URL_ENV, url)])
            .collect();
        let settings = read(&with).unwrap();
        assert_eq!(settings.tenant_database.as_ref().unwrap().expose(), url);
        assert!(!format!("{settings:?}").contains("hunter2"));
    }

    #[test]
    fn secret_vars_cover_database_and_client_secrets() {
        let vars = secret_vars();
        assert!(vars.contains(&DATABASE_URL_ENV.to_owned()));
        assert!(vars.contains(&KEY_ENV.to_owned()));
        assert!(vars.contains(&TENANT_DATABASE_URL_ENV.to_owned()));
        assert!(vars.contains(&"INTENTD_ACCOUNTS_GOOGLE_CLIENT_SECRET".to_owned()));
        assert!(vars.contains(&"INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET".to_owned()));
    }
}
