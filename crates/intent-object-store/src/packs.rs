//! Thin Git packfile helper module on top of [`TenantStore`].
//!
//! Maps repository packs to the canonical layout:
//! ```text
//! tenants/<tenant id>/repos/<repo id>/packs/pack-<sha>.pack
//! tenants/<tenant id>/repos/<repo id>/packs/pack-<sha>.idx
//! ```

use crate::error::{ObjectStoreError, Result};
use crate::key::{KeyPrefix, ObjectKey, ObjectKind};
use crate::store::{PutBody, PutOptions, PutResult, TenantStore};

/// Packfile object suffix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PackKind {
    /// Git packfile (`.pack`).
    Pack,
    /// Git packfile index (`.idx`).
    Idx,
}

impl PackKind {
    /// File extension without the leading dot.
    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Pack => "pack",
            Self::Idx => "idx",
        }
    }
}

/// Result of uploading a `.pack` and `.idx` pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutPackResult {
    /// Upload result for the `.pack` object.
    pub pack: PutResult,
    /// Upload result for the `.idx` object.
    pub idx: PutResult,
}

fn validate_pack_sha(sha: &str) -> Result<()> {
    if !matches!(sha.len(), 40 | 64) {
        return Err(ObjectStoreError::InvalidKey(format!(
            "pack_sha must be 40 or 64 lowercase hex characters, got length {}",
            sha.len()
        )));
    }
    if !sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Err(ObjectStoreError::InvalidKey(format!(
            "pack_sha must be lowercase hex: {sha:?}"
        )));
    }
    Ok(())
}

/// Build the validated [`KeyPrefix`] for a repository's packs:
/// `tenants/<tenant>/repos/<repo_id>/packs/`.
///
/// # Errors
///
/// Returns [`ObjectStoreError::InvalidKey`] if `repo_id` is invalid.
pub fn repo_packs_prefix(store: &TenantStore, repo_id: &str) -> Result<KeyPrefix> {
    store.prefix(ObjectKind::Repos, &[repo_id, "packs"])
}

/// Build the validated [`ObjectKey`] for a pack or index file:
/// `tenants/<tenant>/repos/<repo_id>/packs/pack-<sha>.{pack,idx}`.
///
/// # Errors
///
/// Returns [`ObjectStoreError::InvalidKey`] if `repo_id` or `pack_sha` is invalid.
pub fn pack_key(
    store: &TenantStore,
    repo_id: &str,
    pack_sha: &str,
    kind: PackKind,
) -> Result<ObjectKey> {
    validate_pack_sha(pack_sha)?;
    let filename = format!("pack-{pack_sha}.{}", kind.extension());
    store.key(ObjectKind::Repos, &[repo_id, "packs", &filename])
}

/// Upload a `.pack` and its `.idx` together under `tenants/<t>/repos/<repo_id>/packs/`.
///
/// # Errors
///
/// Returns [`ObjectStoreError::InvalidKey`] on invalid inputs or propagates backend errors.
pub async fn put_pack(
    store: &TenantStore,
    repo_id: &str,
    pack_sha: &str,
    pack: PutBody,
    idx: PutBody,
) -> Result<PutPackResult> {
    let p_key = pack_key(store, repo_id, pack_sha, PackKind::Pack)?;
    let i_key = pack_key(store, repo_id, pack_sha, PackKind::Idx)?;
    let pack_res = store.put(&p_key, pack, PutOptions::default()).await?;
    let idx_res = store.put(&i_key, idx, PutOptions::default()).await?;
    Ok(PutPackResult {
        pack: pack_res,
        idx: idx_res,
    })
}

/// Delete both `.pack` and `.idx` for `pack_sha`. Idempotent.
///
/// # Errors
///
/// Returns [`ObjectStoreError::InvalidKey`] on invalid inputs or propagates backend errors.
pub async fn delete_pack(store: &TenantStore, repo_id: &str, pack_sha: &str) -> Result<()> {
    let p_key = pack_key(store, repo_id, pack_sha, PackKind::Pack)?;
    let i_key = pack_key(store, repo_id, pack_sha, PackKind::Idx)?;
    store.delete(&p_key).await?;
    store.delete(&i_key).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::fs::FsObjectStore;
    use crate::key::TenantId;

    const SHA1: &str = "0123456789abcdef0123456789abcdef01234567";

    #[test]
    fn builds_canonical_pack_keys_and_refuses_bad_shas() {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(FsObjectStore::new(dir.path()));
        let tenant = TenantStore::new(backend, TenantId::new("t1").unwrap());

        assert_eq!(
            repo_packs_prefix(&tenant, "r1").unwrap().as_str(),
            "tenants/t1/repos/r1/packs/"
        );
        assert_eq!(
            pack_key(&tenant, "r1", SHA1, PackKind::Pack)
                .unwrap()
                .as_str(),
            format!("tenants/t1/repos/r1/packs/pack-{SHA1}.pack")
        );
        assert!(matches!(
            pack_key(&tenant, "r1", "not-a-sha", PackKind::Pack),
            Err(ObjectStoreError::InvalidKey(_))
        ));
    }
}
