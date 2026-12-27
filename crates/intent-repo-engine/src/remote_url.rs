//! Policy-validated remote repository URLs for [`crate::RepoEngine`].
//!
//! [`ValidatedRemoteUrl`] and [`ImportRemoteUrl`] cannot be constructed from an
//! arbitrary string: callers at every transport edge must validate candidate
//! URLs through [`ValidatedRemoteUrl::parse`] (or [`ImportRemoteUrl::parse`])
//! before building [`crate::EnsureRequest`], [`crate::ImportBundleRequest`],
//! [`crate::FetchRequest`], or [`crate::PushToForgeRequest`].

use std::fmt;
use std::net::IpAddr;

use intent_git::egress_proxy::{EgressBlockReason, EgressPolicy};
use thiserror::Error;
use url::Url;

/// Why a candidate remote URL failed scheme, authority, forge-host, or egress
/// policy validation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RemoteUrlError {
    /// Empty URL, leading `-` option injection, control/whitespace characters,
    /// or URL syntax error.
    #[error("invalid clone URL: {0}")]
    InvalidSyntax(String),

    /// Scheme is not `https` (or `file` in [`ValidatedRemoteUrl::parse_file_for_tests`]).
    #[error("clone URL scheme '{0}' is not allowed; only https is permitted")]
    DisallowedScheme(String),

    /// Embedded `user[:pass]@` credentials in the URL authority.
    #[error("clone URL must not embed credentials")]
    EmbeddedCredentials,

    /// URL has no host component.
    #[error("clone URL has no host")]
    MissingHost,

    /// Non-standard port (anything other than 443) without an explicit egress
    /// allowlist entry.
    #[error("non-standard port is not allowed in clone URL")]
    NonStandardPort,

    /// `localhost` or `*.localhost` without an explicit egress allowlist entry.
    #[error("loopback host is not allowed")]
    LoopbackHost,

    /// Literal IP address refused by [`EgressPolicy`].
    #[error("{0}")]
    BlockedEgress(EgressBlockReason),

    /// Host is not in `allowed_hosts` and not explicitly allowlisted by
    /// [`EgressPolicy`].
    #[error("clone host '{0}' is not permitted")]
    DisallowedHost(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ValidatedRemoteUrlInner {
    Https(String),
    FileForTests(String),
}

/// Policy-validated remote repository URL required at the [`crate::RepoEngine`]
/// boundary.
///
/// The inner representation is private, and no `From<String>`, `From<&str>`, or
/// `Deserialize` implementation is provided, so callers cannot bypass URL
/// validation:
///
/// ```compile_fail
/// use intent_repo_engine::EnsureRequest;
///
/// let _req = EnsureRequest {
///     provider: "github".into(),
///     host: "github.com".into(),
///     owner: "acme".into(),
///     name: "demo".into(),
///     hub_key: "github.com/acme/demo".into(),
///     remote_url: "https://github.com/acme/demo.git".to_owned(),
///     tenant_lease_epoch: 1,
/// };
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ValidatedRemoteUrl(ValidatedRemoteUrlInner);

fn authority_has_userinfo(raw: &str) -> bool {
    let Some((_, rest)) = raw.split_once("://") else {
        return false;
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    rest[..authority_end].contains('@')
}

fn check_raw_syntax(raw: &str) -> Result<(), RemoteUrlError> {
    if raw.is_empty() {
        return Err(RemoteUrlError::InvalidSyntax(
            "URL must not be empty".into(),
        ));
    }
    if raw.starts_with('-') {
        return Err(RemoteUrlError::InvalidSyntax(
            "URL must not start with '-'".into(),
        ));
    }
    if raw.chars().any(char::is_control) {
        return Err(RemoteUrlError::InvalidSyntax(
            "URL must not contain control characters".into(),
        ));
    }
    if raw.trim() != raw {
        return Err(RemoteUrlError::InvalidSyntax(
            "URL must not have leading or trailing whitespace".into(),
        ));
    }
    Ok(())
}

impl ValidatedRemoteUrl {
    /// Validate a candidate remote URL against `allowed_hosts` and `policy`.
    ///
    /// Enforces:
    /// - no empty input, leading `-`, control characters, or outer whitespace,
    /// - `https://` scheme only,
    /// - no embedded credentials (`user:pass@`, `user@`, or bare `@` in authority),
    /// - no non-standard port unless explicitly allowlisted by `policy`,
    /// - no `localhost` / `*.localhost` unless explicitly allowlisted by `policy`,
    /// - no literal IP blocked by `policy` (loopback, private, link-local,
    ///   CGNAT, cloud metadata, and special-use ranges),
    /// - host must match `allowed_hosts` or an explicit `policy` allowlist entry.
    ///
    /// # Errors
    /// Returns [`RemoteUrlError`] on any syntax, scheme, credential, host, or
    /// egress policy violation.
    pub fn parse(
        raw: &str,
        allowed_hosts: &[String],
        policy: &EgressPolicy,
    ) -> Result<Self, RemoteUrlError> {
        check_raw_syntax(raw)?;
        let url = Url::parse(raw).map_err(|e| RemoteUrlError::InvalidSyntax(e.to_string()))?;
        if url.scheme() != "https" {
            return Err(RemoteUrlError::DisallowedScheme(url.scheme().to_owned()));
        }
        if !url.username().is_empty() || url.password().is_some() || authority_has_userinfo(raw) {
            return Err(RemoteUrlError::EmbeddedCredentials);
        }
        let host = url
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or(RemoteUrlError::MissingHost)?;
        let host_lower = host.trim_end_matches('.').to_ascii_lowercase();
        let host_unbracketed = host_lower.trim_start_matches('[').trim_end_matches(']');
        let port = url.port_or_known_default().unwrap_or(443);
        let allowlist = policy.allowlist();
        let explicitly_allowlisted = allowlist.is_some_and(|a| {
            a.allows_host_port(host_unbracketed, Some(port))
                || host_unbracketed
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| a.allows_ip_port(ip, Some(port)))
        });
        if url.port().is_some_and(|p| p != 443) && !explicitly_allowlisted {
            return Err(RemoteUrlError::NonStandardPort);
        }
        if (host_lower == "localhost" || host_lower.ends_with(".localhost"))
            && !allowlist.is_some_and(|a| a.allows_host_port(&host_lower, Some(port)))
        {
            return Err(RemoteUrlError::LoopbackHost);
        }
        if let Ok(ip) = host_unbracketed.parse::<IpAddr>() {
            policy
                .check_ip_port(Some(host_unbracketed), ip, Some(port))
                .map_err(RemoteUrlError::BlockedEgress)?;
        }
        if !explicitly_allowlisted
            && !allowed_hosts
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(&host_lower))
        {
            return Err(RemoteUrlError::DisallowedHost(host_lower));
        }
        Ok(Self(ValidatedRemoteUrlInner::Https(url.into())))
    }

    /// Validate a candidate remote URL against `allowed_hosts` using
    /// [`EgressPolicy::restricted_default`].
    ///
    /// # Errors
    /// Returns [`RemoteUrlError`] on any policy violation.
    pub fn parse_with_default_policy(
        raw: &str,
        allowed_hosts: &[String],
    ) -> Result<Self, RemoteUrlError> {
        Self::parse(raw, allowed_hosts, &EgressPolicy::restricted_default())
    }

    /// Construct a test-only `file://` remote URL for offline integration tests.
    ///
    /// [`crate::RepoEngine`] still refuses values constructed here unless
    /// [`crate::EngineConfig::allow_file_protocol_for_tests`] is explicitly
    /// enabled.
    ///
    /// # Errors
    /// Returns [`RemoteUrlError`] if `raw` is not a well-formed,
    /// credential-free `file://` URL.
    pub fn parse_file_for_tests(raw: &str) -> Result<Self, RemoteUrlError> {
        check_raw_syntax(raw)?;
        let Some(rest) = raw.strip_prefix("file://") else {
            let scheme =
                Url::parse(raw).map_or_else(|_| "unknown".to_owned(), |u| u.scheme().to_owned());
            return Err(RemoteUrlError::DisallowedScheme(scheme));
        };
        if rest.is_empty() {
            return Err(RemoteUrlError::InvalidSyntax(
                "file:// URL must specify a path".into(),
            ));
        }
        if authority_has_userinfo(raw) {
            return Err(RemoteUrlError::EmbeddedCredentials);
        }
        Ok(Self(ValidatedRemoteUrlInner::FileForTests(raw.to_owned())))
    }

    /// Borrow the validated URL string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match &self.0 {
            ValidatedRemoteUrlInner::Https(s) | ValidatedRemoteUrlInner::FileForTests(s) => {
                s.as_str()
            }
        }
    }

    /// Consume this wrapper and return the validated URL string.
    #[must_use]
    pub fn into_string(self) -> String {
        match self.0 {
            ValidatedRemoteUrlInner::Https(s) | ValidatedRemoteUrlInner::FileForTests(s) => s,
        }
    }

    /// Returns `true` if constructed via [`Self::parse_file_for_tests`].
    #[must_use]
    pub const fn is_file_for_tests(&self) -> bool {
        matches!(self.0, ValidatedRemoteUrlInner::FileForTests(_))
    }
}

impl AsRef<str> for ValidatedRemoteUrl {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for ValidatedRemoteUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Remote address for [`crate::ImportBundleRequest`]: either a policy-validated
/// remote URL or an explicit local-only repository with no remote.
///
/// ```compile_fail
/// use intent_repo_engine::{ImportBundleRequest, RefName};
///
/// let _req = ImportBundleRequest {
///     provider: "github".into(),
///     host: "github.com".into(),
///     owner: "acme".into(),
///     name: "demo".into(),
///     hub_key: "github.com/acme/demo".into(),
///     remote_url: "https://github.com/acme/demo.git".to_owned(),
///     default_branch: None,
///     workspace_id: "ws-1".into(),
///     workspace_branch: RefName::branch("main").unwrap(),
///     workspace_head_sha: "a".repeat(40),
///     workspace_wip_commit_sha: None,
///     base_ref: None,
///     base_sha: None,
///     tracking_refs: vec![],
///     tenant_lease_epoch: 1,
///     max_pack_bytes: 1024,
/// };
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ImportRemoteUrl {
    /// A remote URL validated against scheme, credential, forge-host, and
    /// egress policy rules.
    Remote(ValidatedRemoteUrl),
    /// Explicit local-only repository with no upstream remote (persisted as `""`).
    LocalOnly,
}

impl ImportRemoteUrl {
    /// Parse an optional remote URL from a transfer bundle: an empty string
    /// produces [`Self::LocalOnly`]; any non-empty string must pass
    /// [`ValidatedRemoteUrl::parse`].
    ///
    /// # Errors
    /// Returns [`RemoteUrlError`] when a non-empty `raw` violates policy.
    pub fn parse(
        raw: &str,
        allowed_hosts: &[String],
        policy: &EgressPolicy,
    ) -> Result<Self, RemoteUrlError> {
        if raw.is_empty() {
            return Ok(Self::LocalOnly);
        }
        ValidatedRemoteUrl::parse(raw, allowed_hosts, policy).map(Self::Remote)
    }

    /// Test-only parser allowing `""` ([`Self::LocalOnly`]) or `file://` URLs.
    ///
    /// # Errors
    /// Returns [`RemoteUrlError`] when a non-empty `raw` is not a valid `file://` URL.
    pub fn parse_file_for_tests(raw: &str) -> Result<Self, RemoteUrlError> {
        if raw.is_empty() {
            return Ok(Self::LocalOnly);
        }
        ValidatedRemoteUrl::parse_file_for_tests(raw).map(Self::Remote)
    }

    /// Borrow the underlying [`ValidatedRemoteUrl`] when present.
    #[must_use]
    pub const fn remote(&self) -> Option<&ValidatedRemoteUrl> {
        match self {
            Self::Remote(url) => Some(url),
            Self::LocalOnly => None,
        }
    }

    /// Returns `true` when this represents a local-only repository with no remote.
    #[must_use]
    pub const fn is_local_only(&self) -> bool {
        matches!(self, Self::LocalOnly)
    }

    /// Borrow the persisted string representation (`""` for [`Self::LocalOnly`]).
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Remote(url) => url.as_str(),
            Self::LocalOnly => "",
        }
    }

    /// Consume this wrapper and return the persisted string (`""` for [`Self::LocalOnly`]).
    #[must_use]
    pub fn into_string(self) -> String {
        match self {
            Self::Remote(url) => url.into_string(),
            Self::LocalOnly => String::new(),
        }
    }
}

impl From<ValidatedRemoteUrl> for ImportRemoteUrl {
    fn from(url: ValidatedRemoteUrl) -> Self {
        Self::Remote(url)
    }
}

impl fmt::Display for ImportRemoteUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use intent_git::egress_proxy::{EgressAllowlist, EgressPolicy};

    use super::*;

    fn github_hosts() -> Vec<String> {
        vec!["github.com".to_owned()]
    }

    #[test]
    fn accepts_valid_https_urls_on_allowed_hosts() {
        let hosts = github_hosts();
        let url = ValidatedRemoteUrl::parse_with_default_policy(
            "https://github.com/acme/widget.git",
            &hosts,
        )
        .expect("valid GitHub HTTPS URL");
        assert_eq!(url.as_str(), "https://github.com/acme/widget.git");
        assert!(!url.is_file_for_tests());

        // Case-insensitive host + trailing dot + explicit default port 443.
        let normalized = ValidatedRemoteUrl::parse_with_default_policy(
            "HTTPS://GitHub.COM.:443/acme/widget.git",
            &hosts,
        )
        .expect("case-insensitive host with explicit 443");
        assert!(normalized.as_str().starts_with("https://github.com."));
    }

    #[test]
    fn rejects_credentialed_urls() {
        let hosts = github_hosts();
        for bad in [
            "https://user:secret@github.com/acme/widget.git",
            "https://token@github.com/acme/widget.git",
            "https://user:@github.com/acme/widget.git",
            "https://:secret@github.com/acme/widget.git",
            "https://@github.com/acme/widget.git",
        ] {
            let Err(err) = ValidatedRemoteUrl::parse_with_default_policy(bad, &hosts) else {
                panic!("expected credential rejection for {bad:?}");
            };
            assert_eq!(
                err,
                RemoteUrlError::EmbeddedCredentials,
                "unexpected error for {bad:?}"
            );
        }
    }

    #[test]
    fn rejects_non_https_schemes_and_invalid_syntax() {
        let hosts = github_hosts();
        for bad in [
            "http://github.com/acme/widget.git",
            "ssh://git@github.com/acme/widget.git",
            "git://github.com/acme/widget.git",
            "file:///tmp/repo.git",
            "ftp://github.com/acme/widget.git",
        ] {
            let Err(err) = ValidatedRemoteUrl::parse_with_default_policy(bad, &hosts) else {
                panic!("expected scheme rejection for {bad:?}");
            };
            assert!(
                matches!(err, RemoteUrlError::DisallowedScheme(_)),
                "expected DisallowedScheme for {bad:?}, got {err:?}"
            );
        }

        for bad_syntax in [
            "",
            "-oProxyCommand=evil",
            "ext::sh -c id",
            "git@github.com:acme/widget.git",
            "https://github.com/acme/widget.git\n",
            "https://github.com/acme/widget.git\r\n",
            " https://github.com/acme/widget.git",
            "https://github.com/acme/widget.git ",
        ] {
            let Err(err) = ValidatedRemoteUrl::parse_with_default_policy(bad_syntax, &hosts) else {
                panic!("expected rejection for {bad_syntax:?}");
            };
            assert!(
                matches!(
                    err,
                    RemoteUrlError::InvalidSyntax(_) | RemoteUrlError::DisallowedScheme(_)
                ),
                "unexpected error for {bad_syntax:?}: {err:?}"
            );
        }
    }

    #[test]
    fn rejects_disallowed_hosts_ports_and_ssrf_ips() {
        let hosts = github_hosts();
        for bad_host in [
            "https://gitlab.com/acme/widget.git",
            "https://evil.example/acme/widget.git",
            "https://github.com.evil.example/acme/widget.git",
        ] {
            let Err(err) = ValidatedRemoteUrl::parse_with_default_policy(bad_host, &hosts) else {
                panic!("expected host rejection for {bad_host:?}");
            };
            assert!(
                matches!(err, RemoteUrlError::DisallowedHost(_)),
                "expected DisallowedHost for {bad_host:?}, got {err:?}"
            );
        }

        assert_eq!(
            ValidatedRemoteUrl::parse_with_default_policy(
                "https://github.com:8444/acme/widget.git",
                &hosts,
            )
            .unwrap_err(),
            RemoteUrlError::NonStandardPort
        );

        for loopback in [
            "https://localhost/acme/widget.git",
            "https://api.localhost/acme/widget.git",
        ] {
            assert_eq!(
                ValidatedRemoteUrl::parse_with_default_policy(loopback, &hosts).unwrap_err(),
                RemoteUrlError::LoopbackHost,
                "expected LoopbackHost for {loopback:?}"
            );
        }

        for ip_url in [
            "https://127.0.0.1/acme/widget.git",
            "https://[::1]/acme/widget.git",
            "https://[::ffff:127.0.0.1]/acme/widget.git",
            "https://10.0.0.5/acme/widget.git",
            "https://169.254.169.254/latest/meta-data",
            "https://[fd00:ec2::254]/latest/meta-data",
        ] {
            let Err(err) = ValidatedRemoteUrl::parse_with_default_policy(ip_url, &hosts) else {
                panic!("expected BlockedEgress for {ip_url:?}");
            };
            assert!(
                matches!(err, RemoteUrlError::BlockedEgress(_)),
                "expected BlockedEgress for {ip_url:?}, got {err:?}"
            );
        }
    }

    #[test]
    fn honors_egress_allowlist_while_hard_blocking_cloud_metadata() {
        let hosts = github_hosts();
        let allowlist = EgressAllowlist::parse(Some(
            "ghe.corp.internal:8443,10.20.0.5:8443,169.254.0.0/16,fc00::/7",
        ))
        .expect("parse allowlist");
        let policy = EgressPolicy::restricted_with_allowlist(allowlist);

        let allowed_host = ValidatedRemoteUrl::parse(
            "https://ghe.corp.internal:8443/acme/widget.git",
            &hosts,
            &policy,
        )
        .expect("allowlisted host:port should succeed");
        assert_eq!(
            allowed_host.as_str(),
            "https://ghe.corp.internal:8443/acme/widget.git"
        );

        let allowed_ip =
            ValidatedRemoteUrl::parse("https://10.20.0.5:8443/acme/widget.git", &hosts, &policy)
                .expect("allowlisted IP:port should succeed");
        assert_eq!(
            allowed_ip.as_str(),
            "https://10.20.0.5:8443/acme/widget.git"
        );

        // Wrong port on allowlisted IP is still rejected.
        assert_eq!(
            ValidatedRemoteUrl::parse("https://10.20.0.5:9443/acme/widget.git", &hosts, &policy)
                .unwrap_err(),
            RemoteUrlError::NonStandardPort
        );

        // Cloud metadata endpoints stay blocked even when covered by CIDR allowlist.
        for metadata_url in [
            "https://169.254.169.254/latest/meta-data",
            "https://[fd00:ec2::254]/latest/meta-data",
        ] {
            let err = ValidatedRemoteUrl::parse(metadata_url, &hosts, &policy)
                .expect_err("metadata endpoint must remain blocked");
            assert!(matches!(err, RemoteUrlError::BlockedEgress(_)));
        }
    }

    #[test]
    fn import_remote_url_supports_local_only_and_rejects_bad_urls() {
        let hosts = github_hosts();
        let policy = EgressPolicy::restricted_default();

        let local = ImportRemoteUrl::parse("", &hosts, &policy).expect("empty -> LocalOnly");
        assert_eq!(local, ImportRemoteUrl::LocalOnly);
        assert!(local.is_local_only());
        assert_eq!(local.as_str(), "");
        assert!(local.remote().is_none());

        let remote = ImportRemoteUrl::parse("https://github.com/acme/widget.git", &hosts, &policy)
            .expect("valid remote");
        assert!(!remote.is_local_only());
        assert_eq!(remote.as_str(), "https://github.com/acme/widget.git");
        assert!(remote.remote().is_some());

        for bad in [
            "https://user:secret@github.com/acme/widget.git",
            "http://github.com/acme/widget.git",
            "https://evil.example/acme/widget.git",
            "file:///tmp/repo.git",
        ] {
            assert!(
                ImportRemoteUrl::parse(bad, &hosts, &policy).is_err(),
                "expected ImportRemoteUrl::parse to reject {bad:?}"
            );
        }
    }

    #[test]
    fn parse_file_for_tests_accepts_only_clean_file_urls() {
        let file = ValidatedRemoteUrl::parse_file_for_tests("file:///tmp/repo.git")
            .expect("valid file:// URL");
        assert!(file.is_file_for_tests());
        assert_eq!(file.as_str(), "file:///tmp/repo.git");

        for bad in [
            "",
            "file://",
            "-u/tmp/repo.git",
            "file:///tmp/repo.git\n",
            "file://user:pass@localhost/tmp/repo.git",
            "https://github.com/acme/widget.git",
            "http://github.com/acme/widget.git",
        ] {
            assert!(
                ValidatedRemoteUrl::parse_file_for_tests(bad).is_err(),
                "expected parse_file_for_tests to reject {bad:?}"
            );
        }
    }
}
