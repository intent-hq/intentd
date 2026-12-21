//! The public names of Intent cloud: the token issuer and the tenant
//! domain, with their production defaults.
//!
//! This is the one place server code may spell an `intentapp.dev` name
//! (`tests/cloud_names_lint.rs` enforces it). Staging runs the same
//! binaries with the variables below set:
//!
//! | Variable | Read by | Default |
//! |---|---|---|
//! | [`ISSUER_ENV`] | `intentd-accounts`, `intentd-router`, `intentd-server` | [`DEFAULT_ISSUER`] |
//! | [`CLOUD_DOMAIN_ENV`] | `intentd-accounts` (tenant hosts); `intentd-router` refuses to start when it differs from, or is set without, its own cloud domain | [`DEFAULT_CLOUD_DOMAIN`] |
//!
//! The account API also refuses an issuer that is not the origin of its
//! public URL, and an account host under the cloud domain.

/// The `iss` every cloud token carries and every verifier expects.
pub const ISSUER_ENV: &str = "INTENTD_ACCOUNTS_ISSUER";
/// The domain tenants are served under (`<tenant id>.<cloud domain>`).
pub const CLOUD_DOMAIN_ENV: &str = "INTENTD_CLOUD_DOMAIN";

/// The production issuer: the account API's origin.
pub const DEFAULT_ISSUER: &str = "https://accounts.intentapp.dev";
/// The production tenant domain.
pub const DEFAULT_CLOUD_DOMAIN: &str = "cloud.intentapp.dev";
/// The production account API base URL.
pub const DEFAULT_ACCOUNTS_PUBLIC_URL: &str = "https://accounts.intentapp.dev/";

/// Normalizes an issuer: an `https://` origin (`http://` only on a loopback
/// host, for local runs), lowercase, with no path, query, fragment or user.
///
/// # Errors
/// A message naming [`ISSUER_ENV`].
pub fn parse_issuer(raw: &str) -> Result<String, String> {
    let bad = || {
        format!(
            "{ISSUER_ENV}={raw:?}: expected an https origin such as {DEFAULT_ISSUER} \
             (no path; http only on a loopback host)"
        )
    };
    let url = url::Url::parse(raw.trim()).map_err(|_| bad())?;
    let dns_ok = |name: &str| {
        name.split('.').all(|label| {
            !label.is_empty()
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    };
    if matches!(url.host(), Some(url::Host::Domain(name)) if !dns_ok(name)) {
        return Err(bad());
    }
    let loopback = match url.host() {
        Some(url::Host::Domain(name)) => name == "localhost",
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    };
    let scheme_ok = url.scheme() == "https" || (url.scheme() == "http" && loopback);
    let bare = matches!(url.path(), "" | "/")
        && url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none();
    if !scheme_ok || !bare {
        return Err(bad());
    }
    // The origin, serialized as a URL parser would (default port dropped),
    // so it compares equal to the account API's public URL origin.
    Ok(url.origin().ascii_serialization())
}

/// Normalizes a cloud domain: lowercase, no dots at the ends, at least two
/// DNS labels of letters, digits and `-`.
///
/// # Errors
/// A message naming `var`.
pub fn parse_cloud_domain(var: &str, raw: &str) -> Result<String, String> {
    let domain = raw.trim().trim_matches('.').to_ascii_lowercase();
    let labels_ok = domain.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    });
    if !labels_ok || !domain.contains('.') || domain.len() > 253 {
        return Err(format!(
            "{var}={raw:?}: expected a domain such as {DEFAULT_CLOUD_DOMAIN}"
        ));
    }
    Ok(domain)
}

/// The issuer from [`ISSUER_ENV`], or [`DEFAULT_ISSUER`] when unset.
///
/// # Errors
/// As [`parse_issuer`].
pub fn issuer_from_env(var: impl Fn(&str) -> Option<String>) -> Result<String, String> {
    match var(ISSUER_ENV).filter(|v| !v.trim().is_empty()) {
        Some(raw) => parse_issuer(&raw),
        None => Ok(DEFAULT_ISSUER.to_owned()),
    }
}

/// The cloud domain from [`CLOUD_DOMAIN_ENV`], or `None` when unset.
///
/// # Errors
/// As [`parse_cloud_domain`].
pub fn cloud_domain_from_env(
    var: impl Fn(&str) -> Option<String>,
) -> Result<Option<String>, String> {
    var(CLOUD_DOMAIN_ENV)
        .filter(|v| !v.trim().is_empty())
        .map(|raw| parse_cloud_domain(CLOUD_DOMAIN_ENV, &raw))
        .transpose()
}

/// Whether `host` is `domain` or a name under it.
#[must_use]
pub fn is_under(host: &str, domain: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    host == domain || host.ends_with(&format!(".{domain}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_defaults_are_unchanged() {
        assert_eq!(DEFAULT_ISSUER, "https://accounts.intentapp.dev");
        assert_eq!(DEFAULT_CLOUD_DOMAIN, "cloud.intentapp.dev");
        assert_eq!(
            DEFAULT_ACCOUNTS_PUBLIC_URL,
            "https://accounts.intentapp.dev/"
        );
        assert_eq!(issuer_from_env(|_| None).unwrap(), DEFAULT_ISSUER);
        assert_eq!(cloud_domain_from_env(|_| None).unwrap(), None);
        assert_eq!(
            parse_issuer(DEFAULT_ACCOUNTS_PUBLIC_URL).unwrap(),
            DEFAULT_ISSUER
        );
    }

    #[test]
    fn issuers_are_https_origins() {
        for (raw, want) in [
            (
                "https://accounts.staging.intentapp.dev",
                "https://accounts.staging.intentapp.dev",
            ),
            (
                " HTTPS://Accounts.Staging.IntentApp.dev/ ",
                "https://accounts.staging.intentapp.dev",
            ),
            ("https://a.example:8443", "https://a.example:8443"),
            ("http://127.0.0.1:8080/", "http://127.0.0.1:8080"),
            ("http://[::1]:8080", "http://[::1]:8080"),
            ("http://localhost:1", "http://localhost:1"),
            ("https://a.example:443", "https://a.example"),
            ("http://127.0.0.1:80/", "http://127.0.0.1"),
            ("https://a.example:", "https://a.example"),
        ] {
            assert_eq!(parse_issuer(raw).unwrap(), want, "{raw}");
        }
        for bad in [
            "accounts.intentapp.dev",
            "http://accounts.intentapp.dev",
            "https://accounts.intentapp.dev/v1",
            "https://accounts.intentapp.dev?x",
            "https://accounts.intentapp.dev#f",
            "https://user@accounts.intentapp.dev",
            "https://",
            "https://a b",
            "ftp://accounts.intentapp.dev",
            "https://a.example:x",
            "http://[::1]x",
            "https://-",
            "https://a.example/?",
        ] {
            let err = parse_issuer(bad).unwrap_err();
            assert!(err.contains(ISSUER_ENV), "{err}");
        }
    }

    #[test]
    fn cloud_domains_are_lowercase_dns_names() {
        assert_eq!(
            parse_cloud_domain(CLOUD_DOMAIN_ENV, ".Cloud.Staging.IntentApp.dev.").unwrap(),
            "cloud.staging.intentapp.dev"
        );
        for bad in [
            "",
            "localhost",
            "a..b",
            "-a.b",
            "a_b.c",
            "*.cloud.x",
            "a.b/c",
        ] {
            assert!(parse_cloud_domain(CLOUD_DOMAIN_ENV, bad).is_err(), "{bad}");
        }
        let env = |name: &str| {
            (name == CLOUD_DOMAIN_ENV).then(|| "cloud.staging.intentapp.dev".to_owned())
        };
        assert_eq!(
            cloud_domain_from_env(env).unwrap().as_deref(),
            Some("cloud.staging.intentapp.dev")
        );
    }

    #[test]
    fn under_matches_the_domain_and_its_subdomains_only() {
        assert!(is_under("cloud.intentapp.dev", "cloud.intentapp.dev"));
        assert!(is_under("T1.cloud.intentapp.dev.", "cloud.intentapp.dev"));
        assert!(!is_under("xcloud.intentapp.dev", "cloud.intentapp.dev"));
        assert!(!is_under("accounts.intentapp.dev", "cloud.intentapp.dev"));
    }
}
