//! Validated, credential-free Git remote URL newtype.
//!
//! [`RemoteUrl`] consolidates remote URL sanitization (from workspace transfer)
//! and scheme/safety validation (from the repository engine) into one parser so
//! embedded credentials and disallowed schemes cannot slip past a caller.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Recognized remote URL scheme.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RemoteUrlScheme {
    Https,
    Http,
    Ssh,
    Git,
    Scp,
    File,
}

/// Value-free reason a candidate remote URL was rejected.
///
/// Deliberately never echoes the input string so credentials cannot leak into
/// error messages or logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteUrlError {
    /// URL contains `?` or `#`, which may carry credentials or ambiguous routing.
    Ambiguous,
    /// URL contains embedded userinfo where credentials are forbidden.
    EmbeddedCredentials,
    /// URL scheme is not allowed by the selected policy.
    DisallowedScheme,
    /// URL is empty, malformed, local/unportable, or contains unsafe characters.
    Invalid,
}

impl fmt::Display for RemoteUrlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ambiguous => "remote URL query or fragment is not allowed",
            Self::EmbeddedCredentials => "remote URL must not contain embedded credentials",
            Self::DisallowedScheme => "remote URL scheme is not allowed",
            Self::Invalid => "remote URL is not a valid portable remote address",
        })
    }
}

impl std::error::Error for RemoteUrlError {}

#[derive(Clone, Copy)]
enum SchemePolicy {
    Portable,
    HttpsOnly,
    HttpsOrFile,
}

#[derive(Clone, Copy)]
enum CredentialPolicy {
    Strip,
    Reject,
}

/// A validated, credential-free Git remote URL.
///
/// Can only be constructed through [`RemoteUrl::parse`],
/// [`RemoteUrl::parse_https`], [`RemoteUrl::parse_engine`], or validated
/// deserialization.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RemoteUrl {
    url: String,
    scheme: RemoteUrlScheme,
}

impl RemoteUrl {
    /// Validate and sanitize a portable Git remote URL (`https://`, `http://`,
    /// `ssh://`, `git://`, or scp-like `[user@]host:path`).
    ///
    /// `http(s)` userinfo is stripped completely; `ssh` and `git` keep the
    /// username and strip any password. Local paths, `file://`, remote helpers
    /// (`<helper>::...`), query/fragment URLs, and encoded authority bytes are
    /// rejected.
    ///
    /// # Errors
    /// Returns [`RemoteUrlError`] if `raw` cannot be reduced to a safe portable URL.
    pub fn parse(raw: &str) -> std::result::Result<Self, RemoteUrlError> {
        parse_inner(raw, SchemePolicy::Portable, CredentialPolicy::Strip)
    }

    /// Validate and sanitize an `https://` Git remote URL, stripping any
    /// embedded userinfo.
    ///
    /// # Errors
    /// Returns [`RemoteUrlError`] if `raw` is not a valid `https://` URL.
    pub fn parse_https(raw: &str) -> std::result::Result<Self, RemoteUrlError> {
        parse_inner(raw, SchemePolicy::HttpsOnly, CredentialPolicy::Strip)
    }

    /// Validate a remote URL for the repository engine: rejects embedded
    /// credentials outright and accepts only `https://` (plus `file://` when
    /// `allow_file_protocol` is enabled for tests).
    ///
    /// # Errors
    /// Returns [`RemoteUrlError`] if `raw` is malformed, carries embedded
    /// credentials, or uses a disallowed scheme.
    pub fn parse_engine(
        raw: &str,
        allow_file_protocol: bool,
    ) -> std::result::Result<Self, RemoteUrlError> {
        let schemes = if allow_file_protocol {
            SchemePolicy::HttpsOrFile
        } else {
            SchemePolicy::HttpsOnly
        };
        parse_inner(raw, schemes, CredentialPolicy::Reject)
    }

    /// The validated, credential-free URL string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.url
    }

    /// Consume and return the underlying validated URL string.
    #[must_use]
    pub fn into_string(self) -> String {
        self.url
    }

    /// The parsed scheme of this remote URL.
    #[must_use]
    pub fn scheme(&self) -> RemoteUrlScheme {
        self.scheme
    }
}

fn parse_inner(
    raw: &str,
    schemes: SchemePolicy,
    credentials: CredentialPolicy,
) -> std::result::Result<RemoteUrl, RemoteUrlError> {
    if raw.is_empty() || raw.starts_with('-') || raw.chars().any(char::is_control) {
        return Err(RemoteUrlError::Invalid);
    }
    if matches!(schemes, SchemePolicy::HttpsOrFile) {
        if let Some(rest) = raw.strip_prefix("file://") {
            if rest.is_empty() {
                return Err(RemoteUrlError::Invalid);
            }
            return Ok(RemoteUrl {
                url: raw.to_owned(),
                scheme: RemoteUrlScheme::File,
            });
        }
    }
    if raw.contains(['?', '#']) {
        return Err(RemoteUrlError::Ambiguous);
    }
    if raw.chars().any(|c| c.is_whitespace() || c == '\\') {
        return Err(RemoteUrlError::Invalid);
    }
    // git's remote-helper detection: a leading run of URL-scheme characters
    // followed by `::` selects `git-remote-<helper>` (ext, fd, …).
    let scheme_end = raw
        .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-')))
        .unwrap_or(raw.len());
    if raw[scheme_end..].starts_with("::") {
        return Err(RemoteUrlError::Invalid);
    }
    if let Some(rest) = raw[scheme_end..].strip_prefix("://") {
        let scheme_str = raw[..scheme_end].to_ascii_lowercase();
        let scheme = match scheme_str.as_str() {
            "https" => RemoteUrlScheme::Https,
            "http" => RemoteUrlScheme::Http,
            "ssh" => RemoteUrlScheme::Ssh,
            "git" => RemoteUrlScheme::Git,
            _ => return Err(RemoteUrlError::DisallowedScheme),
        };
        match schemes {
            SchemePolicy::Portable => {}
            SchemePolicy::HttpsOnly | SchemePolicy::HttpsOrFile => {
                if scheme != RemoteUrlScheme::Https {
                    return Err(RemoteUrlError::DisallowedScheme);
                }
            }
        }
        let parsed = reqwest::Url::parse(raw).map_err(|_| RemoteUrlError::Invalid)?;
        if parsed.host_str().is_none() || parsed.cannot_be_a_base() {
            return Err(RemoteUrlError::Invalid);
        }
        let (authority, path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, ""),
        };
        let (userinfo, host) = match authority.rsplit_once('@') {
            Some((u, h)) => (Some(u), h),
            None => (None, authority),
        };
        // Reject encoded authority outright: URL parsers and Git/SSH differ
        // in when they decode it. In particular, encoded controls, separators
        // and leading options must not acquire meaning on the target.
        if authority.contains('%') || authority.matches('@').count() > 1 || !safe_host_port(host) {
            return Err(RemoteUrlError::Invalid);
        }
        if userinfo.is_some() && matches!(credentials, CredentialPolicy::Reject) {
            return Err(RemoteUrlError::EmbeddedCredentials);
        }
        if userinfo.is_some_and(|u| !safe_user(u.split(':').next().unwrap_or(""))) {
            return Err(RemoteUrlError::Invalid);
        }
        let cleaned = match scheme {
            RemoteUrlScheme::Https | RemoteUrlScheme::Http => {
                format!("{scheme_str}://{host}{path}")
            }
            RemoteUrlScheme::Ssh | RemoteUrlScheme::Git => {
                match userinfo.map(|u| u.split_once(':').map_or(u, |(user, _)| user)) {
                    Some("") => return Err(RemoteUrlError::Invalid),
                    Some(user) => format!("{scheme_str}://{user}@{host}{path}"),
                    None => format!("{scheme_str}://{host}{path}"),
                }
            }
            RemoteUrlScheme::Scp | RemoteUrlScheme::File => {
                return Err(RemoteUrlError::DisallowedScheme);
            }
        };
        return Ok(RemoteUrl {
            url: cleaned,
            scheme,
        });
    }

    if !matches!(schemes, SchemePolicy::Portable) {
        return Err(RemoteUrlError::DisallowedScheme);
    }

    // scp-like: `[user@]host:path`, where no `/` precedes the first `:`
    // (otherwise git reads it as a local path). A single-letter prefix is a
    // Windows drive, i.e. local.
    let Some((prefix, path)) = raw.split_once(':') else {
        return Err(RemoteUrlError::Invalid);
    };
    let (user, host) = prefix
        .rsplit_once('@')
        .map_or((None, prefix), |(u, h)| (Some(u), h));
    if prefix.contains('/')
        || prefix.len() < 2
        || !safe_host_port(host)
        || prefix.contains('%')
        || user.is_some_and(|u| !safe_user(u))
        || prefix.starts_with('@')
        || path.is_empty()
    {
        return Err(RemoteUrlError::Invalid);
    }
    Ok(RemoteUrl {
        url: raw.to_owned(),
        scheme: RemoteUrlScheme::Scp,
    })
}

fn safe_user(user: &str) -> bool {
    !user.is_empty()
        && !user.starts_with('-')
        && user
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'+' | b'~'))
}

fn safe_host_port(host: &str) -> bool {
    let (host, port) = if let Some(ipv6) = host.strip_prefix('[') {
        let Some((address, tail)) = ipv6.split_once(']') else {
            return false;
        };
        if address.parse::<std::net::Ipv6Addr>().is_err() {
            return false;
        }
        (
            address,
            if tail.is_empty() {
                None
            } else {
                let Some(port) = tail.strip_prefix(':') else {
                    return false;
                };
                Some(port)
            },
        )
    } else {
        let (host, port) = host
            .split_once(':')
            .map_or((host, None), |(h, p)| (h, Some(p)));
        if host.is_empty()
            || host.starts_with('-')
            || !host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            return false;
        }
        (host, port)
    };
    !host.is_empty() && port.is_none_or(|p| !p.is_empty() && p.parse::<u16>().is_ok())
}

impl AsRef<str> for RemoteUrl {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for RemoteUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.url)
    }
}

impl FromStr for RemoteUrl {
    type Err = RemoteUrlError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<&str> for RemoteUrl {
    type Error = RemoteUrlError;

    fn try_from(value: &str) -> std::result::Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl Serialize for RemoteUrl {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.url)
    }
}

impl<'de> Deserialize<'de> for RemoteUrl {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_strips_credentials_and_preserves_portable_urls() {
        for (input, expected, scheme) in [
            (
                "https://github.com/org/repo.git",
                "https://github.com/org/repo.git",
                RemoteUrlScheme::Https,
            ),
            (
                "https://alice:tok3n@github.com/org/repo.git",
                "https://github.com/org/repo.git",
                RemoteUrlScheme::Https,
            ),
            (
                "HTTPS://ghp_tok3n@github.com/org/repo.git",
                "https://github.com/org/repo.git",
                RemoteUrlScheme::Https,
            ),
            (
                "http://git.example.com/repo",
                "http://git.example.com/repo",
                RemoteUrlScheme::Http,
            ),
            (
                "ssh://git:pw@host/repo.git",
                "ssh://git@host/repo.git",
                RemoteUrlScheme::Ssh,
            ),
            (
                "git://u:pw@host:9418/repo.git",
                "git://u@host:9418/repo.git",
                RemoteUrlScheme::Git,
            ),
            (
                "git@github.com:org/repo.git",
                "git@github.com:org/repo.git",
                RemoteUrlScheme::Scp,
            ),
            (
                "ssh://[::1]/repo.git",
                "ssh://[::1]/repo.git",
                RemoteUrlScheme::Ssh,
            ),
        ] {
            let parsed = RemoteUrl::parse(input).unwrap_or_else(|e| panic!("accept {input}: {e}"));
            assert_eq!(parsed.as_str(), expected, "{input}");
            assert_eq!(parsed.scheme(), scheme, "{input}");
        }
    }

    #[test]
    fn parse_engine_enforces_https_and_no_embedded_credentials() {
        let ok = RemoteUrl::parse_engine("https://github.com/acme/demo.git", false).unwrap();
        assert_eq!(ok.as_str(), "https://github.com/acme/demo.git");
        assert_eq!(ok.scheme(), RemoteUrlScheme::Https);

        assert_eq!(
            RemoteUrl::parse_engine("https://user:secret@github.com/acme/widget.git", false),
            Err(RemoteUrlError::EmbeddedCredentials)
        );
        assert_eq!(
            RemoteUrl::parse_engine("https://token@github.com/acme/widget.git", false),
            Err(RemoteUrlError::EmbeddedCredentials)
        );
        for bad in [
            "http://github.com/acme/widget.git",
            "ssh://git@github.com/acme/widget.git",
            "git@github.com:acme/widget.git",
            "file:///tmp/repo",
            "ext::sh -c id",
            "-oProxyCommand=evil",
            "https://github.com/acme/demo.git\n",
            "",
        ] {
            assert!(
                RemoteUrl::parse_engine(bad, false).is_err(),
                "expected rejection for {bad:?}"
            );
        }

        let file = RemoteUrl::parse_engine("file:///tmp/test.git", true).unwrap();
        assert_eq!(file.as_str(), "file:///tmp/test.git");
        assert_eq!(file.scheme(), RemoteUrlScheme::File);
        assert!(RemoteUrl::parse_engine("file://", true).is_err());
    }

    #[test]
    fn serde_deserialize_sanitizes_and_rejects_unsafe_urls() {
        let url: RemoteUrl =
            serde_json::from_str("\"https://tok@github.com/org/repo.git\"").unwrap();
        assert_eq!(url.as_str(), "https://github.com/org/repo.git");
        assert!(serde_json::from_str::<RemoteUrl>("\"file:///etc/passwd\"").is_err());
        assert!(serde_json::from_str::<RemoteUrl>("\"-oProxyCommand=id\"").is_err());
    }
}
