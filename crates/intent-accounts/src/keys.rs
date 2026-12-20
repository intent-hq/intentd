//! Access-token signing keys: generated here, stored in `signing_key` with
//! the private half sealed, rotated on a schedule, published as a JWKS.
//!
//! Rotation ([`rotate`]), under one advisory lock so two replicas never
//! both act:
//! - With no `active` key (first start), a new key becomes `active` at
//!   once: no verifier has a cached key set yet, and an unknown `kid`
//!   makes them refetch.
//! - [`KeyPolicy::next_lead`] before the active key is due, a `next` key is
//!   generated and published, so every cached JWKS knows it before it signs.
//! - Once the active key is [`KeyPolicy::rotation`] old and `next` has been
//!   published for [`KeyPolicy::next_lead`], `next` becomes `active` and the
//!   old key `retired`.
//! - A `retired` key stays published for [`KeyPolicy::retired_keep`] (the
//!   longest token life plus a margin), then is deleted.
//!
//! The private key is a PKCS#8 document sealed with XChaCha20-Poly1305
//! under the account API's [`Keyring`] (`key_id=<base64 of 32 bytes>` lines,
//! the server's key-file format). The associated data binds the `kid` and
//! the keyring key id, so a row cannot be swapped onto another `kid`. The
//! published public key is derived from the opened private key, never
//! read from the row: someone who can write the account database but does
//! not hold the keyring cannot publish a key of their own.
//!
//! The keyring is this crate's own small copy of intent-store's
//! `SecretKeyring` file format. That type's sealing is crate-private and its
//! associated data binds a tenant and account, and this crate does not link
//! intent-store. A keyring key can leave the file once no `signing_key` row
//! names it (`SELECT DISTINCT key_id FROM signing_key`): rows are never
//! re-sealed, and a key is deleted about 31 days after it was created (30
//! days signing plus [`KeyPolicy::retired_keep`]), so that is at most 32
//! days after the active keyring key changed.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use base64::Engine as _;
use chacha20poly1305::aead::{Aead, Generate, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use chrono::{DateTime, TimeDelta, Utc};
use intent_cloud_auth::{Es256Signer, Jwk, Jwks, KeySet};
use sqlx::{PgConnection, Row as _};
use zeroize::Zeroizing;

use crate::error::{AccountError, Result};
use crate::{ids, KeyPolicy};

/// Size of a keyring key.
pub const KEYRING_KEY_LEN: usize = 32;
const NONCE_LEN: usize = 24;
const KEY_ID_MAX: usize = 64;
const AAD_VERSION: &[u8] = b"intent-accounts-signing-key/v1";
/// Advisory lock class of key rotation (see `store`'s lock classes).
const LOCK_KEYS: i32 = 4;

type KeyBytes = Arc<Zeroizing<[u8; KEYRING_KEY_LEN]>>;

// Guard against a dependency bump dropping `chacha20poly1305`'s opt-in
// `zeroize` feature.
const _: () = {
    const fn assert_zeroize_on_drop<T: zeroize::ZeroizeOnDrop>() {}
    assert_zeroize_on_drop::<XChaCha20Poly1305>();
};

/// How long the cached verify key set is trusted before a reload, so a
/// deleted key stops verifying.
const VERIFY_CACHE_TTL: TimeDelta = TimeDelta::seconds(60);
/// Least time between reloads caused by an unknown `kid`, so random kids
/// in bearer tokens cannot cost a database query each.
const UNKNOWN_KID_RELOAD: TimeDelta = TimeDelta::seconds(30);

/// The keys that seal signing keys: one active key for new rows, older
/// ones for reading rows sealed before a keyring rotation. `Debug` never
/// prints a key.
#[derive(Clone)]
pub struct Keyring {
    active: String,
    keys: BTreeMap<String, KeyBytes>,
}

impl fmt::Debug for Keyring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keyring")
            .field("active", &self.active)
            .field("key_ids", &self.keys.keys().collect::<Vec<_>>())
            .finish()
    }
}

fn valid_key_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= KEY_ID_MAX
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn key_bytes(key: &[u8]) -> Option<KeyBytes> {
    let bytes: [u8; KEYRING_KEY_LEN] = key.try_into().ok()?;
    Some(Arc::new(Zeroizing::new(bytes)))
}

impl Keyring {
    /// A keyring of one key.
    ///
    /// # Errors
    /// A message (never quoting the key) for a bad id or key length.
    pub fn new(key_id: &str, key: &[u8]) -> std::result::Result<Self, String> {
        if !valid_key_id(key_id) {
            return Err(format!(
                "invalid key id: use 1-{KEY_ID_MAX} characters from A-Z a-z 0-9 . _ -"
            ));
        }
        let key = key_bytes(key).ok_or_else(|| {
            format!(
                "the key is {} bytes; it must be exactly {KEYRING_KEY_LEN}",
                key.len()
            )
        })?;
        Ok(Self {
            active: key_id.to_owned(),
            keys: BTreeMap::from([(key_id.to_owned(), key)]),
        })
    }

    /// Parses a key file: one `key_id=<base64 of 32 bytes>` per line; blank
    /// lines and `#` lines are skipped. `active` must be in the file.
    ///
    /// # Errors
    /// A message naming the line (never an id or key).
    pub fn parse(text: &str, active: &str) -> std::result::Result<Self, String> {
        let mut keys = BTreeMap::new();
        for (i, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let n = i + 1;
            let (id, encoded) = line
                .split_once('=')
                .ok_or_else(|| format!("line {n}: expected key_id=<base64 key>"))?;
            let (id, encoded) = (id.trim(), encoded.trim());
            if !valid_key_id(id) {
                return Err(format!("line {n}: invalid key id"));
            }
            let decoded = Zeroizing::new(
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|_| format!("line {n}: the key is not valid base64"))?,
            );
            let key = key_bytes(&decoded)
                .ok_or_else(|| format!("line {n}: the key must be {KEYRING_KEY_LEN} bytes"))?;
            if keys.insert(id.to_owned(), key).is_some() {
                return Err(format!("line {n}: duplicate key id"));
            }
        }
        if !keys.contains_key(active) {
            return Err("the active key id is not in the key file".into());
        }
        Ok(Self {
            active: active.to_owned(),
            keys,
        })
    }

    /// A keyring with one random key, for tests and local runs.
    ///
    /// # Panics
    /// When the system random source fails, or `key_id` is not a valid id.
    #[must_use]
    pub fn random(key_id: &str) -> Self {
        let mut key = Zeroizing::new([0u8; KEYRING_KEY_LEN]);
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), key.as_mut())
            .expect("system random source");
        Self::new(key_id, key.as_ref()).expect("valid id and length")
    }

    fn cipher(&self, key_id: &str) -> Option<XChaCha20Poly1305> {
        self.keys.get(key_id).map(|key| {
            let key: &[u8; KEYRING_KEY_LEN] = key;
            XChaCha20Poly1305::new(key.into())
        })
    }

    fn seal(&self, kid: &str, plain: &[u8]) -> Result<Sealed> {
        let cipher = self
            .cipher(&self.active)
            .ok_or_else(|| AccountError::Internal("keyring: active key missing".into()))?;
        let nonce = XNonce::try_generate()
            .map_err(|_| AccountError::Internal("keyring: nonce generation failed".into()))?;
        let ciphertext = cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: plain,
                    aad: &associated_data(kid, &self.active),
                },
            )
            .map_err(|_| AccountError::Internal("keyring: encryption failed".into()))?;
        Ok(Sealed {
            key_id: self.active.clone(),
            nonce: nonce.to_vec(),
            ciphertext,
        })
    }

    fn open(&self, kid: &str, sealed: &Sealed) -> Result<Zeroizing<Vec<u8>>> {
        let fail = |why: &str| {
            AccountError::Internal(format!(
                "signing key {kid:?} (keyring key {:?}) cannot be opened: {why}",
                sealed.key_id
            ))
        };
        let cipher = self
            .cipher(&sealed.key_id)
            .ok_or_else(|| fail("the keyring has no such key"))?;
        let nonce: &[u8; NONCE_LEN] = sealed
            .nonce
            .as_slice()
            .try_into()
            .map_err(|_| fail("malformed nonce"))?;
        cipher
            .decrypt(
                nonce.into(),
                Payload {
                    msg: &sealed.ciphertext,
                    aad: &associated_data(kid, &sealed.key_id),
                },
            )
            .map(Zeroizing::new)
            .map_err(|_| fail("wrong key or altered row"))
    }
}

/// `version || len(kid) || kid || len(key_id) || key_id`, lengths 4-byte
/// big-endian.
fn associated_data(kid: &str, key_id: &str) -> Vec<u8> {
    let mut aad = AAD_VERSION.to_vec();
    for part in [kid, key_id] {
        aad.extend_from_slice(&u32::try_from(part.len()).unwrap_or(u32::MAX).to_be_bytes());
        aad.extend_from_slice(part.as_bytes());
    }
    aad
}

struct Sealed {
    key_id: String,
    nonce: Vec<u8>,
    ciphertext: Vec<u8>,
}

/// What [`rotate`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rotation {
    /// A key created as `active` (first start).
    pub bootstrapped: Option<String>,
    /// A key created as `next`.
    pub published_next: Option<String>,
    /// A `next` key that became `active`.
    pub activated: Option<String>,
    /// Retired keys deleted.
    pub deleted: Vec<String>,
}

impl Rotation {
    /// Whether anything changed.
    #[must_use]
    pub fn changed(&self) -> bool {
        *self != Self::default()
    }
}

struct KeyRow {
    kid: String,
    state: String,
    created_at: DateTime<Utc>,
    activated_at: Option<DateTime<Utc>>,
}

/// A new `kid`: a ULID, so keys sort by creation.
fn new_kid() -> String {
    ids::new_ulid()
}

async fn insert_key(
    conn: &mut PgConnection,
    keyring: &Keyring,
    state: &str,
    now: DateTime<Utc>,
) -> Result<String> {
    let kid = new_kid();
    let pkcs8 = Zeroizing::new(
        Es256Signer::generate_pkcs8()
            .map_err(|e| AccountError::Internal(format!("generate a signing key: {e}")))?,
    );
    Es256Signer::from_pkcs8(&kid, &pkcs8)
        .map_err(|e| AccountError::Internal(format!("load a new signing key: {e}")))?;
    let sealed = keyring.seal(&kid, &pkcs8)?;
    sqlx::query(
        "INSERT INTO signing_key (kid, key_id, nonce, ciphertext, state, \
         created_at, activated_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(&kid)
    .bind(&sealed.key_id)
    .bind(&sealed.nonce)
    .bind(&sealed.ciphertext)
    .bind(state)
    .bind(now)
    .bind((state == "active").then_some(now))
    .execute(conn)
    .await?;
    Ok(kid)
}

/// Runs one rotation step at `now` (see the module docs).
///
/// # Errors
/// Database or sealing failures.
pub async fn rotate(
    conn: &mut PgConnection,
    keyring: &Keyring,
    policy: &KeyPolicy,
    now: DateTime<Utc>,
) -> Result<Rotation> {
    let mut done = Rotation::default();
    sqlx::query("SELECT pg_advisory_xact_lock($1, 0)")
        .bind(LOCK_KEYS)
        .execute(&mut *conn)
        .await?;
    done.deleted = sqlx::query_scalar(
        "DELETE FROM signing_key WHERE state = 'retired' AND retired_at <= $1 RETURNING kid",
    )
    .bind(now - policy.retired_keep)
    .fetch_all(&mut *conn)
    .await?;
    let rows: Vec<KeyRow> = sqlx::query(
        "SELECT kid, state, created_at, activated_at FROM signing_key \
         WHERE state IN ('active', 'next') ORDER BY created_at",
    )
    .fetch_all(&mut *conn)
    .await?
    .iter()
    .map(|r| KeyRow {
        kid: r.get("kid"),
        state: r.get("state"),
        created_at: r.get("created_at"),
        activated_at: r.get("activated_at"),
    })
    .collect();
    let active = rows.iter().find(|r| r.state == "active");
    let next = rows.iter().find(|r| r.state == "next");
    match (active, next) {
        (None, None) => {
            done.bootstrapped = Some(insert_key(conn, keyring, "active", now).await?);
        }
        (None, Some(next)) => {
            activate(conn, None, &next.kid, now).await?;
            done.activated = Some(next.kid.clone());
        }
        (Some(active), next) => {
            let since = active.activated_at.unwrap_or(active.created_at);
            let due = since + policy.rotation;
            match next {
                None if now >= due - policy.next_lead => {
                    done.published_next = Some(insert_key(conn, keyring, "next", now).await?);
                }
                Some(next) if now >= due && now >= next.created_at + policy.next_lead => {
                    activate(conn, Some(&active.kid), &next.kid, now).await?;
                    done.activated = Some(next.kid.clone());
                }
                _ => {}
            }
        }
    }
    Ok(done)
}

async fn activate(
    conn: &mut PgConnection,
    old: Option<&str>,
    new: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    if let Some(old) = old {
        sqlx::query("UPDATE signing_key SET state = 'retired', retired_at = $2 WHERE kid = $1")
            .bind(old)
            .bind(now)
            .execute(&mut *conn)
            .await?;
    }
    sqlx::query("UPDATE signing_key SET state = 'active', activated_at = $2 WHERE kid = $1")
        .bind(new)
        .bind(now)
        .execute(conn)
        .await?;
    Ok(())
}

/// Opens one stored key.
fn open_signer(keyring: &Keyring, row: &sqlx::postgres::PgRow) -> Result<Es256Signer> {
    let kid: String = row.get("kid");
    let sealed = Sealed {
        key_id: row.get("key_id"),
        nonce: row.get("nonce"),
        ciphertext: row.get("ciphertext"),
    };
    let pkcs8 = keyring.open(&kid, &sealed)?;
    Es256Signer::from_pkcs8(&kid, &pkcs8)
        .map_err(|e| AccountError::Internal(format!("signing key {kid:?}: {e}")))
}

/// The verify cache: the key set and when it was loaded.
#[derive(Debug, Default)]
struct VerifyCache {
    keys: Option<Arc<KeySet>>,
    loaded_at: Option<DateTime<Utc>>,
}

/// The account API's own view of its keys: the signer of the active key,
/// and the published key set for verifying account tokens. Both are cached.
#[derive(Debug)]
pub struct SigningKeys {
    keyring: Keyring,
    signer: Mutex<Option<Arc<Es256Signer>>>,
    verify: Mutex<VerifyCache>,
    /// Held across a verify-key reload, so concurrent callers share one
    /// load and none answers from a cache that load is still filling.
    reloading: tokio::sync::Mutex<()>,
}

impl SigningKeys {
    /// Keys sealed under `keyring`.
    #[must_use]
    pub fn new(keyring: Keyring) -> Self {
        Self {
            keyring,
            signer: Mutex::new(None),
            verify: Mutex::new(VerifyCache::default()),
            reloading: tokio::sync::Mutex::new(()),
        }
    }

    /// The keyring.
    #[must_use]
    pub fn keyring(&self) -> &Keyring {
        &self.keyring
    }

    /// Every published key (`next`, `active`, and `retired` keys still
    /// kept), each derived from its opened private key.
    ///
    /// # Errors
    /// Database failures, or a stored key that does not open under the
    /// keyring (an altered or foreign row): one bad row fails the whole set
    /// rather than being skipped unseen.
    pub async fn jwks(&self, conn: &mut PgConnection) -> Result<Jwks> {
        let rows = sqlx::query(
            "SELECT kid, key_id, nonce, ciphertext FROM signing_key ORDER BY created_at, kid",
        )
        .fetch_all(conn)
        .await?;
        let keys = rows
            .iter()
            .map(|row| open_signer(&self.keyring, row).map(|s| s.public_jwk()))
            .collect::<Result<Vec<Jwk>>>()?;
        Ok(Jwks { keys })
    }

    /// The active key's signer.
    ///
    /// # Errors
    /// [`AccountError::Internal`] when there is no active key (rotation has
    /// not run) or it cannot be opened.
    pub async fn signer(&self, conn: &mut PgConnection) -> Result<Arc<Es256Signer>> {
        let kid: Option<String> =
            sqlx::query_scalar("SELECT kid FROM signing_key WHERE state = 'active'")
                .fetch_optional(&mut *conn)
                .await?;
        let kid = kid.ok_or_else(|| AccountError::Internal("no active signing key".into()))?;
        if let Some(signer) = self
            .signer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .filter(|s| s.kid() == kid)
        {
            return Ok(Arc::clone(signer));
        }
        let row =
            sqlx::query("SELECT kid, key_id, nonce, ciphertext FROM signing_key WHERE kid = $1")
                .bind(&kid)
                .fetch_one(conn)
                .await?;
        let signer = Arc::new(open_signer(&self.keyring, &row)?);
        *self.signer.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&signer));
        Ok(signer)
    }

    /// The published keys, for verifying account tokens naming `kid`.
    /// Loaded while nothing is cached; reloaded when the cached set is over
    /// [`VERIFY_CACHE_TTL`] old, or when it lacks `kid` and the last reload
    /// attempt was at least [`UNKNOWN_KID_RELOAD`] ago; otherwise the
    /// cached set answers, even for an unknown `kid` (the caller then
    /// refuses the token). A `next` key is published a day before it
    /// signs, so a fresh `kid` is known long before any token carries it.
    /// Callers arriving during a load wait for it.
    ///
    /// # Errors
    /// Database failures and unusable keys while nothing is cached; a
    /// failed reload of a cached set keeps that set.
    pub async fn verify_keys(
        &self,
        conn: &mut PgConnection,
        kid: &str,
        now: DateTime<Utc>,
    ) -> Result<Arc<KeySet>> {
        if let Some(keys) = self.cached_keys(kid, now) {
            return Ok(keys);
        }
        let _reloading = self.reloading.lock().await;
        // Another caller may have loaded while this one waited.
        if let Some(keys) = self.cached_keys(kid, now) {
            return Ok(keys);
        }
        let loaded = match self.jwks(conn).await {
            Ok(jwks) => KeySet::from_jwks(&jwks).map_err(|e| {
                AccountError::Internal(format!("published signing keys are unusable: {e}"))
            }),
            Err(error) => Err(error),
        };
        let mut cache = self.verify.lock().unwrap_or_else(PoisonError::into_inner);
        // The attempt time, so unknown `kid`s cannot force a reload per
        // request while the database fails.
        cache.loaded_at = Some(now);
        match (loaded, cache.keys.clone()) {
            (Ok(keys), _) => {
                let keys = Arc::new(keys);
                cache.keys = Some(Arc::clone(&keys));
                Ok(keys)
            }
            (Err(error), Some(kept)) => {
                tracing::error!(%error, "reloading signing keys failed; keeping the last set");
                Ok(kept)
            }
            (Err(error), None) => Err(error),
        }
    }

    /// The cached set when it may answer for `kid` without a reload.
    fn cached_keys(&self, kid: &str, now: DateTime<Utc>) -> Option<Arc<KeySet>> {
        let cache = self.verify.lock().unwrap_or_else(PoisonError::into_inner);
        let keys = cache.keys.as_ref()?;
        let age = cache.loaded_at.map(|at| now - at);
        let stale = age.is_none_or(|age| age >= VERIFY_CACHE_TTL || age < TimeDelta::zero());
        let may_reload_unknown = age.is_none_or(|age| age >= UNKNOWN_KID_RELOAD);
        let reload = stale || (!keys.contains(kid) && may_reload_unknown);
        (!reload).then(|| Arc::clone(keys))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyring_parse_rejects_bad_files_without_quoting_keys() {
        let key = base64::engine::general_purpose::STANDARD.encode([7u8; 32]);
        let ring = Keyring::parse(&format!("# c\n\nk1={key}\nk2={key}\n"), "k2").unwrap();
        assert_eq!(ring.active, "k2");
        assert!(!format!("{ring:?}").contains(&key));
        for (text, active) in [
            (format!("k1={key}"), "k9"),
            (format!("k1={key}\nk1={key}"), "k1"),
            ("k1=short".to_owned(), "k1"),
            (key.clone(), "k1"),
            (format!("bad id={key}"), "bad id"),
        ] {
            let error = Keyring::parse(&text, active).unwrap_err();
            assert!(!error.contains(&key), "{error}");
        }
    }

    #[test]
    fn sealed_keys_open_only_under_their_kid_and_key() {
        let ring = Keyring::random("k1");
        let sealed = ring.seal("kid-a", b"secret pkcs8").unwrap();
        assert_eq!(&*ring.open("kid-a", &sealed).unwrap(), b"secret pkcs8");
        assert!(ring.open("kid-b", &sealed).is_err(), "bound to its kid");
        assert!(Keyring::random("k1").open("kid-a", &sealed).is_err());
        let mut altered = Sealed {
            key_id: sealed.key_id.clone(),
            nonce: sealed.nonce.clone(),
            ciphertext: sealed.ciphertext.clone(),
        };
        altered.ciphertext[0] ^= 1;
        assert!(ring.open("kid-a", &altered).is_err());
    }
}
