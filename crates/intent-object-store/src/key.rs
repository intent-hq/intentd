//! Validated per-tenant object keys and key prefixes.
//!
//! Layout:
//! ```text
//! tenants/<tenant id>/<kind>/<segments...>
//! ```
//!
//! Keys are built only through [`TenantKeyBuilder`] (or [`crate::TenantStore`]),
//! so the tenant always comes from the bound session handle rather than
//! caller-constructed strings.

use std::fmt;

use sha2::{Digest as _, Sha256};

use crate::error::{ObjectStoreError, Result};

const MAX_TENANT_LEN: usize = 128;
const MAX_SEGMENT_LEN: usize = 255;
const ENCODED_TENANT_PREFIX: &str = "=h=";
const ENCODED_TENANT_LEN: usize = ENCODED_TENANT_PREFIX.len() + 64;

/// Validate a single safe path segment.
///
/// Refuses empty strings, `.`, `..`, leading `.`, `..` anywhere, `/`, `\`,
/// NUL, whitespace, query/fragment/percent characters, and non-ASCII bytes.
pub(crate) fn validate_segment(kind: &str, value: &str, max_len: usize) -> Result<()> {
    if value.is_empty() {
        return Err(ObjectStoreError::InvalidKey(format!(
            "{kind} must not be empty"
        )));
    }
    if value.len() > max_len {
        return Err(ObjectStoreError::InvalidKey(format!(
            "{kind} exceeds maximum length of {max_len} bytes"
        )));
    }
    if value == "." || value == ".." || value.starts_with('.') || value.contains("..") {
        return Err(ObjectStoreError::InvalidKey(format!(
            "{kind} contains unsafe dot segment: {value:?}"
        )));
    }
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(ObjectStoreError::InvalidKey(format!(
            "{kind} contains disallowed characters: {value:?}"
        )));
    }
    Ok(())
}

/// Validate a tenant segment appearing in an object key (`tenants/<seg>/...`).
/// Accepts either a plain segment ([`validate_segment`]) or the canonical
/// encoded form `=h=<64-lowercase-hex>` produced by [`TenantId::from_postgres_tenant`].
fn validate_tenant_key_segment(value: &str) -> Result<()> {
    if let Some(hex) = value.strip_prefix(ENCODED_TENANT_PREFIX) {
        if value.len() == ENCODED_TENANT_LEN
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Ok(());
        }
        return Err(ObjectStoreError::InvalidKey(format!(
            "tenant contains malformed encoded segment: {value:?}"
        )));
    }
    validate_segment("tenant", value, MAX_TENANT_LEN)
}

fn encode_postgres_tenant_segment(raw: &str) -> String {
    let digest = Sha256::digest(raw.as_bytes());
    let mut out = String::with_capacity(ENCODED_TENANT_LEN);
    out.push_str(ENCODED_TENANT_PREFIX);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Validated tenant identifier used to scope a [`crate::TenantStore`].
///
/// Carries both the raw Postgres tenant identifier ([`Self::raw_id`], used for
/// Postgres rows and lease fencing) and the safe object-key path segment
/// ([`Self::key_segment`], used under `tenants/<key_segment>/<kind>/...`).
/// For every tenant accepted by [`Self::new`], both are identical.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TenantId {
    raw: String,
    key_segment: String,
}

impl TenantId {
    /// Validate and wrap a strict tenant identifier (`[A-Za-z0-9-_.]`, no
    /// leading `.`, no `..`).
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::InvalidKey`] if `value` is empty or contains
    /// unsafe characters.
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_segment("tenant", &value, MAX_TENANT_LEN)?;
        Ok(Self {
            key_segment: value.clone(),
            raw: value,
        })
    }

    /// Wrap any valid Postgres tenant identifier (`1..=128` bytes of
    /// `[A-Za-z0-9-_.:]`), keeping the raw identifier for Postgres/lease calls
    /// while encoding only the object-store key segment (`=h=<sha256>`) when
    /// `raw` contains `:`, leading `.`, or `..`.
    ///
    /// Because Postgres `TenantId` forbids `=`, the `=h=` encoding is
    /// mathematically collision-free with all verbatim tenant IDs.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::InvalidKey`] if `value` is not a valid
    /// Postgres tenant identifier.
    pub fn from_postgres_tenant(value: impl Into<String>) -> Result<Self> {
        let raw = value.into();
        let pg_valid = (1..=MAX_TENANT_LEN).contains(&raw.len())
            && raw
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'));
        if !pg_valid {
            return Err(ObjectStoreError::InvalidKey(format!(
                "tenant is not a valid Postgres tenant id: {raw:?}"
            )));
        }
        let key_segment = if validate_segment("tenant", &raw, MAX_TENANT_LEN).is_ok() {
            raw.clone()
        } else {
            encode_postgres_tenant_segment(&raw)
        };
        Ok(Self { raw, key_segment })
    }

    /// Borrow the raw tenant identifier string (matches Postgres `tenant_id`).
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Borrow the raw Postgres tenant identifier (alias for [`Self::as_str`]).
    #[must_use]
    pub fn raw_id(&self) -> &str {
        &self.raw
    }

    /// Borrow the safe path segment used in `tenants/<key_segment>/<kind>/...`
    /// and STS session tags. Identical to [`Self::raw_id`] for all tenants
    /// accepted by [`Self::new`].
    #[must_use]
    pub fn key_segment(&self) -> &str {
        &self.key_segment
    }
}

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

/// Top-level object category under `tenants/<tenant id>/<kind>/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum ObjectKind {
    /// Git repository packfiles and indices (`repos`).
    Repos,
    /// Workspace and chat file attachments (`attachments`).
    Attachments,
    /// Note image/media assets (`note-assets`).
    NoteAssets,
    /// Installed Intent app library bundles (`apps`).
    Apps,
    /// Script output log snapshots (`script-output`).
    ScriptOutput,
}

impl ObjectKind {
    /// Canonical path segment for this kind.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Repos => "repos",
            Self::Attachments => "attachments",
            Self::NoteAssets => "note-assets",
            Self::Apps => "apps",
            Self::ScriptOutput => "script-output",
        }
    }

    /// Parse a canonical path segment into an [`ObjectKind`].
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::InvalidKey`] for unknown kind segments.
    pub fn parse(segment: &str) -> Result<Self> {
        match segment {
            "repos" => Ok(Self::Repos),
            "attachments" => Ok(Self::Attachments),
            "note-assets" => Ok(Self::NoteAssets),
            "apps" => Ok(Self::Apps),
            "script-output" => Ok(Self::ScriptOutput),
            other => Err(ObjectStoreError::InvalidKey(format!(
                "unknown object kind: {other:?}"
            ))),
        }
    }
}

impl fmt::Display for ObjectKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Key and prefix builder bound to a single [`TenantId`].
///
/// Guarantees that callers can only construct keys and prefixes under their
/// bound tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantKeyBuilder {
    tenant: TenantId,
}

impl TenantKeyBuilder {
    /// Create a key builder bound to `tenant`.
    #[must_use]
    pub fn new(tenant: TenantId) -> Self {
        Self { tenant }
    }

    /// The bound tenant identifier.
    #[must_use]
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    /// Build a validated [`ObjectKey`] under `tenants/<tenant>/<kind>/<segments...>`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::InvalidKey`] if `segments` is empty or any
    /// segment fails safety validation.
    pub fn key(&self, kind: ObjectKind, segments: &[&str]) -> Result<ObjectKey> {
        if segments.is_empty() {
            return Err(ObjectStoreError::InvalidKey(
                "object key requires at least one segment after kind".to_owned(),
            ));
        }
        let mut validated = Vec::with_capacity(segments.len());
        for seg in segments {
            validate_segment("segment", seg, MAX_SEGMENT_LEN)?;
            validated.push((*seg).to_owned());
        }
        let full = format!(
            "tenants/{}/{}/{}",
            self.tenant.key_segment(),
            kind.as_str(),
            validated.join("/")
        );
        Ok(ObjectKey {
            tenant: self.tenant.clone(),
            kind,
            segments: validated,
            key: full,
        })
    }

    /// Build a validated [`KeyPrefix`] under `tenants/<tenant>/<kind>/[segments.../]`.
    ///
    /// # Errors
    ///
    /// Returns [`ObjectStoreError::InvalidKey`] if any segment fails safety validation.
    pub fn prefix(&self, kind: ObjectKind, segments: &[&str]) -> Result<KeyPrefix> {
        let mut validated = Vec::with_capacity(segments.len());
        for seg in segments {
            validate_segment("segment", seg, MAX_SEGMENT_LEN)?;
            validated.push((*seg).to_owned());
        }
        let full = if validated.is_empty() {
            format!("tenants/{}/{}/", self.tenant.key_segment(), kind.as_str())
        } else {
            format!(
                "tenants/{}/{}/{}/",
                self.tenant.key_segment(),
                kind.as_str(),
                validated.join("/")
            )
        };
        Ok(KeyPrefix {
            tenant: self.tenant.clone(),
            kind,
            segments: validated,
            prefix: full,
        })
    }
}

/// Validated object key: `tenants/<tenant id>/<kind>/<segments...>`.
///
/// Can only be constructed through [`TenantKeyBuilder`] / [`crate::TenantStore`]
/// or parsed by a backend listing within the expected tenant.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectKey {
    tenant: TenantId,
    kind: ObjectKind,
    segments: Vec<String>,
    key: String,
}

impl ObjectKey {
    /// Parse a raw backend key string and verify it belongs to `expected_tenant`.
    pub(crate) fn parse_for_tenant(expected_tenant: &TenantId, raw: &str) -> Result<Self> {
        let mut parts = raw.split('/');
        let Some("tenants") = parts.next() else {
            return Err(ObjectStoreError::InvalidKey(format!(
                "key must start with 'tenants/': {raw:?}"
            )));
        };
        let Some(tenant_str) = parts.next() else {
            return Err(ObjectStoreError::InvalidKey(format!(
                "missing tenant in key: {raw:?}"
            )));
        };
        validate_tenant_key_segment(tenant_str)?;
        if tenant_str != expected_tenant.key_segment() {
            return Err(ObjectStoreError::CrossTenantAccess {
                expected: expected_tenant.key_segment().to_owned(),
                actual: tenant_str.to_owned(),
            });
        }
        let Some(kind_str) = parts.next() else {
            return Err(ObjectStoreError::InvalidKey(format!(
                "missing kind in key: {raw:?}"
            )));
        };
        let kind = ObjectKind::parse(kind_str)?;
        let segments: Vec<&str> = parts.collect();
        TenantKeyBuilder::new(expected_tenant.clone()).key(kind, &segments)
    }

    /// Bound tenant identifier.
    #[must_use]
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    /// Object category.
    #[must_use]
    pub const fn kind(&self) -> ObjectKind {
        self.kind
    }

    /// Validated segments after `<kind>`.
    #[must_use]
    pub fn segments(&self) -> &[String] {
        &self.segments
    }

    /// Full canonical object key string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.key
    }
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.key)
    }
}

/// Validated key prefix ending with `/`: `tenants/<tenant id>/<kind>/[segments.../]`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct KeyPrefix {
    tenant: TenantId,
    kind: ObjectKind,
    segments: Vec<String>,
    prefix: String,
}

impl KeyPrefix {
    /// Bound tenant identifier.
    #[must_use]
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    /// Object category.
    #[must_use]
    pub const fn kind(&self) -> ObjectKind {
        self.kind
    }

    /// Validated segments after `<kind>`.
    #[must_use]
    pub fn segments(&self) -> &[String] {
        &self.segments
    }

    /// Full canonical prefix string ending with `/`.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.prefix
    }
}

impl fmt::Display for KeyPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_valid_keys_and_prefixes() {
        let tenant = TenantId::new("tenant-1").expect("valid tenant");
        let builder = TenantKeyBuilder::new(tenant.clone());

        let key = builder
            .key(ObjectKind::Attachments, &["ws-42", "file_1.png"])
            .expect("valid key");
        assert_eq!(
            key.as_str(),
            "tenants/tenant-1/attachments/ws-42/file_1.png"
        );
        assert_eq!(key.tenant(), &tenant);
        assert_eq!(key.kind(), ObjectKind::Attachments);
        assert_eq!(key.segments(), &["ws-42", "file_1.png"]);

        let parsed = ObjectKey::parse_for_tenant(&tenant, key.as_str()).expect("round-trip");
        assert_eq!(parsed, key);

        let kind_prefix = builder.prefix(ObjectKind::NoteAssets, &[]).expect("prefix");
        assert_eq!(kind_prefix.as_str(), "tenants/tenant-1/note-assets/");

        let sub_prefix = builder
            .prefix(ObjectKind::Repos, &["repo-1", "packs"])
            .expect("sub prefix");
        assert_eq!(sub_prefix.as_str(), "tenants/tenant-1/repos/repo-1/packs/");
    }

    #[test]
    fn refuses_unsafe_tenant_and_segments() {
        let bad = [
            "", ".", "..", "../other", "a/b", "a\\b", "a\0b", "a b", "a\nb", "a?b", "a#b", "a%2fb",
            ".hidden", "a..b", "café",
        ];
        for sample in bad {
            assert!(
                matches!(TenantId::new(sample), Err(ObjectStoreError::InvalidKey(_))),
                "tenant {sample:?} should be rejected"
            );
        }

        let builder = TenantKeyBuilder::new(TenantId::new("tenant-1").unwrap());
        assert!(matches!(
            builder.key(ObjectKind::Attachments, &[]),
            Err(ObjectStoreError::InvalidKey(_))
        ));
        for sample in bad {
            assert!(
                matches!(
                    builder.key(ObjectKind::Attachments, &[sample]),
                    Err(ObjectStoreError::InvalidKey(_))
                ),
                "key segment {sample:?} should be rejected"
            );
            assert!(
                matches!(
                    builder.prefix(ObjectKind::Attachments, &[sample]),
                    Err(ObjectStoreError::InvalidKey(_))
                ),
                "prefix segment {sample:?} should be rejected"
            );
        }
    }

    #[test]
    fn parse_for_tenant_refuses_other_tenant() {
        let t1 = TenantId::new("tenant-1").unwrap();
        let t2 = TenantId::new("tenant-2").unwrap();
        let key_t2 = TenantKeyBuilder::new(t2)
            .key(ObjectKind::Attachments, &["doc.pdf"])
            .unwrap();
        assert!(matches!(
            ObjectKey::parse_for_tenant(&t1, key_t2.as_str()),
            Err(ObjectStoreError::CrossTenantAccess { .. })
        ));
    }

    #[test]
    fn builds_and_parses_apps_and_script_output_kinds() {
        let tenant = TenantId::new("tenant-a7").expect("valid tenant");
        let builder = TenantKeyBuilder::new(tenant.clone());

        let app_key = builder
            .key(ObjectKind::Apps, &["app-1", "hash123", "deadbeef"])
            .expect("valid app key");
        assert_eq!(
            app_key.as_str(),
            "tenants/tenant-a7/apps/app-1/hash123/deadbeef"
        );
        assert_eq!(app_key.kind(), ObjectKind::Apps);
        assert_eq!(ObjectKind::parse("apps").unwrap(), ObjectKind::Apps);
        assert_eq!(
            ObjectKey::parse_for_tenant(&tenant, app_key.as_str()).unwrap(),
            app_key
        );

        let log_key = builder
            .key(
                ObjectKind::ScriptOutput,
                &["ws-1", "script-1", "run-1", "0001.log"],
            )
            .expect("valid script-output key");
        assert_eq!(
            log_key.as_str(),
            "tenants/tenant-a7/script-output/ws-1/script-1/run-1/0001.log"
        );
        assert_eq!(log_key.kind(), ObjectKind::ScriptOutput);
        assert_eq!(
            ObjectKind::parse("script-output").unwrap(),
            ObjectKind::ScriptOutput
        );
        assert_eq!(
            ObjectKey::parse_for_tenant(&tenant, log_key.as_str()).unwrap(),
            log_key
        );
    }

    #[test]
    fn from_postgres_tenant_preserves_raw_id_and_encodes_only_unsafe_segments() {
        let plain = TenantId::from_postgres_tenant("acme-prod").expect("plain pg tenant");
        assert_eq!(plain.raw_id(), "acme-prod");
        assert_eq!(plain.key_segment(), "acme-prod");

        for raw in ["org:team", ".leading", "a..b", "org:a..b"] {
            let tenant = TenantId::from_postgres_tenant(raw).expect("valid pg tenant");
            assert_eq!(tenant.raw_id(), raw);
            assert!(tenant.key_segment().starts_with("=h="));
            assert_eq!(tenant.key_segment().len(), ENCODED_TENANT_LEN);

            let builder = TenantKeyBuilder::new(tenant.clone());
            let key = builder
                .key(ObjectKind::Repos, &["repo-1", "packs", "abc.pack"])
                .expect("build key");
            assert!(key
                .as_str()
                .starts_with(&format!("tenants/{}/repos/", tenant.key_segment())));
            let parsed = ObjectKey::parse_for_tenant(&tenant, key.as_str()).expect("round-trip");
            assert_eq!(parsed, key);
            assert_eq!(parsed.tenant().raw_id(), raw);

            let other = TenantId::from_postgres_tenant("other:team").unwrap();
            assert!(matches!(
                ObjectKey::parse_for_tenant(&other, key.as_str()),
                Err(ObjectStoreError::CrossTenantAccess { .. })
            ));
        }

        // Non-tenant segments must still reject `=h=...`
        let builder = TenantKeyBuilder::new(plain);
        assert!(matches!(
            builder.key(
                ObjectKind::Repos,
                &["=h=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"]
            ),
            Err(ObjectStoreError::InvalidKey(_))
        ));
    }
}
