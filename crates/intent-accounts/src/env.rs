//! `intentd-accounts` settings from the environment.

use std::net::SocketAddr;
use std::path::PathBuf;

use std::net::{Ipv4Addr, Ipv6Addr};

use url::{Host, Url};

use crate::{AccountsConfig, OAuthApp, Provider};

/// The account database URL (secret; cleared after reading).
pub const DATABASE_URL_ENV: &str = "INTENTD_ACCOUNTS_DATABASE_URL";
/// Listen address; default [`DEFAULT_LISTEN`].
pub const LISTEN_ENV: &str = "INTENTD_ACCOUNTS_LISTEN";
/// Public base URL; default [`DEFAULT_PUBLIC_URL`].
pub const PUBLIC_URL_ENV: &str = "INTENTD_ACCOUNTS_PUBLIC_URL";
/// Comma-separated client redirect URIs accepted besides loopback.
pub const EXTRA_REDIRECTS_ENV: &str = "INTENTD_ACCOUNTS_EXTRA_REDIRECT_URIS";

/// The key file sealing the signing keys: `key_id=<base64 of 32 bytes>`
/// lines, the server's key-file format; mode 600.
pub const KEYS_FILE_ENV: &str = "INTENTD_ACCOUNTS_KEYS_FILE";
/// The id, in [`KEYS_FILE_ENV`], of the key that seals new signing keys.
pub const ACTIVE_KEY_ENV: &str = "INTENTD_ACCOUNTS_ACTIVE_KEY";

/// Loopback by default; a deployment sets `0.0.0.0:<port>` behind its
/// load balancer.
pub const DEFAULT_LISTEN: &str = "127.0.0.1:8080";
/// The production host.
pub const DEFAULT_PUBLIC_URL: &str = "https://accounts.intentapp.dev/";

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
    let mut vars = vec![DATABASE_URL_ENV.to_owned()];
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
    /// Configured providers; a provider with no client id is off.
    pub providers: Vec<(Provider, OAuthApp)>,
    /// The keyring file ([`KEYS_FILE_ENV`]).
    pub keys_file: PathBuf,
    /// Its active key id ([`ACTIVE_KEY_ENV`]).
    pub active_key: String,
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
        let keys_file = nonempty(KEYS_FILE_ENV)
            .ok_or_else(|| format!("{KEYS_FILE_ENV} is unset: signing keys need a keyring"))?;
        let active_key =
            nonempty(ACTIVE_KEY_ENV).ok_or_else(|| format!("{ACTIVE_KEY_ENV} is unset"))?;
        Ok(Self {
            listen,
            config,
            providers,
            keys_file: PathBuf::from(keys_file),
            active_key: active_key.trim().to_owned(),
        })
    }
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
        map.entry(KEYS_FILE_ENV.into())
            .or_insert_with(|| "/etc/intent/accounts.keys".into());
        map.entry(ACTIVE_KEY_ENV.into())
            .or_insert_with(|| "k1".into());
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
        assert_eq!(settings.providers.len(), 1);
        assert!(!format!("{settings:?}").contains("s3cret"));
        assert_eq!(settings.active_key, "k1");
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
    fn secret_vars_cover_database_and_client_secrets() {
        let vars = secret_vars();
        assert!(vars.contains(&DATABASE_URL_ENV.to_owned()));
        assert!(vars.contains(&"INTENTD_ACCOUNTS_GOOGLE_CLIENT_SECRET".to_owned()));
        assert!(vars.contains(&"INTENTD_ACCOUNTS_GITHUB_CLIENT_SECRET".to_owned()));
    }
}
