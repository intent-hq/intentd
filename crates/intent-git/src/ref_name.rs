//! Validated Git reference name newtype.
//!
//! [`RefName`] is the single entry point for validating Git reference names in
//! `intentd`. Every constructor funnels through one [`git2::Reference::is_valid_name`]
//! check plus leading-dash and cross-platform segment hardening so callers cannot
//! drift onto weaker ad-hoc checks.

use std::borrow::Borrow;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Reason a candidate Git reference name was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefNameError {
    /// The reference name failed Git ref-format or leading-dash / segment validation.
    Invalid,
    /// The reference name did not start with the required namespace prefix.
    PrefixMismatch,
}

impl fmt::Display for RefNameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Invalid => "invalid git reference name",
            Self::PrefixMismatch => "git reference name does not match required prefix",
        })
    }
}

impl std::error::Error for RefNameError {}

/// A validated Git reference name (e.g. `refs/heads/main`,
/// `refs/remotes/origin/main`, `refs/intent/ws/w1/home/head`).
///
/// Can only be constructed through [`RefName::parse`], [`RefName::branch`],
/// [`RefName::under`], [`RefName::parse_under`], or validated deserialization.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RefName(String);

impl RefName {
    /// Validate a full Git reference name.
    ///
    /// Accepts only names that pass [`git2::Reference::is_valid_name`], have no
    /// leading `-` (including on the branch/tag part under `refs/heads/` or
    /// `refs/tags/`), contain no control or whitespace characters, and have no
    /// `@`, trailing `.`, or case-insensitive `.lock` path segments.
    ///
    /// # Errors
    /// Returns [`RefNameError::Invalid`] if `raw` is not a valid reference name.
    pub fn parse(raw: &str) -> std::result::Result<Self, RefNameError> {
        if raw.is_empty()
            || raw.starts_with('-')
            || raw.chars().any(|c| c.is_control() || c.is_whitespace())
            || !git2::Reference::is_valid_name(raw)
        {
            return Err(RefNameError::Invalid);
        }
        if raw
            .strip_prefix("refs/heads/")
            .or_else(|| raw.strip_prefix("refs/tags/"))
            .is_some_and(|suffix| suffix.starts_with('-'))
        {
            return Err(RefNameError::Invalid);
        }
        if let Some(rest) = raw.strip_prefix("refs/remotes/") {
            let (remote, branch) = rest.split_once('/').unwrap_or((rest, ""));
            if remote.starts_with('-') || branch.starts_with('-') {
                return Err(RefNameError::Invalid);
            }
        }
        if raw
            .split('/')
            .any(|seg| seg.is_empty() || seg == "@" || seg.ends_with('.') || has_lock_suffix(seg))
        {
            return Err(RefNameError::Invalid);
        }
        Ok(Self(raw.to_owned()))
    }

    /// Validate a branch name (without the `refs/heads/` prefix) and return its
    /// full `refs/heads/<branch>` [`RefName`].
    ///
    /// # Errors
    /// Returns [`RefNameError::Invalid`] if `branch` is empty, starts with `-`
    /// or `/`, or does not form a valid `refs/heads/<branch>` reference.
    pub fn branch(branch: &str) -> std::result::Result<Self, RefNameError> {
        Self::under("refs/heads/", branch)
    }

    /// Join a fixed namespace `prefix` (ending with `/`) and untrusted `suffix`,
    /// rejecting empty suffixes and leading `-` or `/`.
    ///
    /// # Errors
    /// Returns [`RefNameError::Invalid`] if `prefix` does not end with `/`,
    /// `suffix` is empty or starts with `-`/`/`, or the combined name is invalid.
    pub fn under(prefix: &str, suffix: &str) -> std::result::Result<Self, RefNameError> {
        if !prefix.ends_with('/')
            || suffix.is_empty()
            || suffix.starts_with('-')
            || suffix.starts_with('/')
        {
            return Err(RefNameError::Invalid);
        }
        Self::parse(&format!("{prefix}{suffix}"))
    }

    /// Validate a full reference name that must live under `prefix` (ending with `/`).
    ///
    /// # Errors
    /// Returns [`RefNameError::PrefixMismatch`] if `full` does not start with
    /// `prefix`, or [`RefNameError::Invalid`] if the suffix is empty, starts with
    /// `-`/`/`, or fails full reference validation.
    pub fn parse_under(full: &str, prefix: &str) -> std::result::Result<Self, RefNameError> {
        if !prefix.ends_with('/') {
            return Err(RefNameError::Invalid);
        }
        let Some(suffix) = full.strip_prefix(prefix) else {
            return Err(RefNameError::PrefixMismatch);
        };
        if suffix.is_empty() || suffix.starts_with('-') || suffix.starts_with('/') {
            return Err(RefNameError::Invalid);
        }
        Self::parse(full)
    }

    /// Full validated reference name (e.g. `refs/heads/main`).
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consume and return the underlying validated string.
    #[must_use]
    pub fn into_string(self) -> String {
        self.0
    }

    /// Return the suffix after `prefix`, if this reference lives under `prefix`.
    #[must_use]
    pub fn strip_prefix(&self, prefix: &str) -> Option<&str> {
        self.0.strip_prefix(prefix)
    }

    /// Short branch name if this reference is under `refs/heads/`.
    #[must_use]
    pub fn branch_name(&self) -> Option<&str> {
        self.strip_prefix("refs/heads/")
    }
}

fn has_lock_suffix(seg: &str) -> bool {
    seg.get(seg.len().saturating_sub(5)..)
        .is_some_and(|tail| tail.eq_ignore_ascii_case(".lock"))
}

impl AsRef<str> for RefName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Borrow<str> for RefName {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for RefName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for RefName {
    type Err = RefNameError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<&str> for RefName {
    type Error = RefNameError;

    fn try_from(value: &str) -> std::result::Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl TryFrom<String> for RefName {
    type Error = RefNameError;

    fn try_from(value: String) -> std::result::Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl Serialize for RefName {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for RefName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn branch_accepts_valid_names_and_rejects_invalid_ones() {
        for good in ["main", "feat/demo", "release/v1.2.3", "ws_1-a.b", "a/b/c"] {
            let parsed = RefName::branch(good).unwrap_or_else(|e| panic!("accept {good:?}: {e}"));
            assert_eq!(parsed.as_str(), format!("refs/heads/{good}"));
            assert_eq!(parsed.branch_name(), Some(good));
        }
        for bad in [
            "",
            "@",
            "-leading",
            "/leading",
            "trailing/",
            "a//b",
            "a..b",
            "a@{b}",
            "foo.lock",
            "foo.lock/bar",
            "foo.LOCK/bar",
            "a/bar.lock",
            ".hidden",
            "a/.hidden",
            "trailing.",
            "a./b",
            "a b",
            "a~1",
            "a^1",
            "a:b",
            "a?b",
            "a*b",
            "a[b",
            "a\\b",
            "a\x00b",
            "a\x7fb",
            "a\nb",
        ] {
            assert!(RefName::branch(bad).is_err(), "should reject {bad:?}");
            assert!(
                RefName::parse(&format!("refs/heads/{bad}")).is_err(),
                "parse should reject refs/heads/{bad}"
            );
        }
    }

    #[test]
    fn parse_rejects_leading_dash_and_bare_non_top_level_names() {
        assert!(RefName::parse("-HEAD").is_err());
        assert!(RefName::parse("main").is_err());
        assert!(RefName::parse("HEAD").is_ok());
        assert!(RefName::parse("refs/heads/main").is_ok());
        assert!(RefName::parse("refs/heads/-flag").is_err());
        assert!(RefName::parse("refs/tags/-flag").is_err());
        assert!(RefName::parse("refs/remotes/origin/main").is_ok());
        assert!(RefName::parse("refs/remotes/origin/feat/ok").is_ok());
        assert!(RefName::parse("refs/remotes/origin/-flag").is_err());
        assert!(RefName::parse("refs/remotes/-origin/main").is_err());
    }

    #[test]
    fn parse_under_enforces_prefix_and_ref_format() {
        let p = "refs/remotes/origin/";
        assert_eq!(
            RefName::parse_under("refs/remotes/origin/main", p)
                .unwrap()
                .strip_prefix(p),
            Some("main")
        );
        assert!(RefName::parse_under("refs/remotes/origin/feat/x-1.2", p).is_ok());
        assert_eq!(
            RefName::parse_under("refs/heads/main", p),
            Err(RefNameError::PrefixMismatch)
        );
        assert_eq!(
            RefName::parse_under("refs/remotes/origin/-flag", p),
            Err(RefNameError::Invalid)
        );
        assert_eq!(
            RefName::parse_under("refs/remotes/origin/", p),
            Err(RefNameError::Invalid)
        );
        assert_eq!(
            RefName::parse_under("refs/remotes/origin/@", p),
            Err(RefNameError::Invalid)
        );
    }

    #[test]
    fn serde_round_trip_validates_on_deserialize() {
        let good = RefName::branch("feat/demo").unwrap();
        let json = serde_json::to_string(&good).unwrap();
        assert_eq!(json, "\"refs/heads/feat/demo\"");
        let back: RefName = serde_json::from_str(&json).unwrap();
        assert_eq!(back, good);

        assert!(serde_json::from_str::<RefName>("\"refs/heads/-evil\"").is_err());
        assert!(serde_json::from_str::<RefName>("\"refs/remotes/origin/-flag\"").is_err());
        assert!(serde_json::from_str::<RefName>("\"refs/heads/a..b\"").is_err());
    }
}
