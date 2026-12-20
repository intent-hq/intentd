//! JSON Web Keys (RFC 7517) for ES256, and the verifier's key set.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{b64, ALG};

/// Length of one P-256 coordinate.
const COORD_LEN: usize = 32;

/// One public key as published in the JWKS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Jwk {
    /// Key type; `EC` for the keys this crate uses.
    pub kty: String,
    /// Curve; `P-256`.
    #[serde(default)]
    pub crv: String,
    /// Key id, matched against the token header `kid`.
    #[serde(default)]
    pub kid: String,
    /// Algorithm; `ES256` (optional in RFC 7517).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alg: Option<String>,
    /// Public key use; `sig`.
    #[serde(default, rename = "use", skip_serializing_if = "Option::is_none")]
    pub use_: Option<String>,
    /// X coordinate, base64url.
    #[serde(default)]
    pub x: String,
    /// Y coordinate, base64url.
    #[serde(default)]
    pub y: String,
}

impl Jwk {
    /// The JWK of an uncompressed P-256 public key (`0x04 || x || y`).
    ///
    /// # Panics
    /// When `point` is not 65 bytes starting with `0x04`; ring always
    /// returns that shape for P-256.
    #[must_use]
    pub fn from_uncompressed_point(kid: &str, point: &[u8]) -> Self {
        assert!(
            point.len() == 1 + 2 * COORD_LEN && point[0] == 0x04,
            "not an uncompressed P-256 point"
        );
        Self {
            kty: "EC".into(),
            crv: "P-256".into(),
            kid: kid.into(),
            alg: Some(ALG.into()),
            use_: Some("sig".into()),
            x: b64::encode(&point[1..=COORD_LEN]),
            y: b64::encode(&point[1 + COORD_LEN..]),
        }
    }
}

/// A JWK set, as served at `/.well-known/jwks.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Jwks {
    /// The keys.
    pub keys: Vec<Jwk>,
}

/// Why a JWKS could not become a [`KeySet`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeySetError {
    /// An EC key is not a usable ES256 key.
    #[error("key {kid:?} is not a usable ES256 key: {reason}")]
    BadKey {
        /// The key's `kid` (may be empty).
        kid: String,
        /// What is wrong.
        reason: &'static str,
    },
    /// The set has no usable key. Never installed: an empty answer from a
    /// misconfigured or half-deployed account API would otherwise lock
    /// every client out.
    #[error("no usable ES256 key")]
    Empty,
    /// Two keys share a `kid`.
    #[error("duplicate kid {0:?}")]
    DuplicateKid(String),
}

/// The public keys a verifier trusts, by `kid`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeySet {
    keys: BTreeMap<String, Vec<u8>>,
}

impl KeySet {
    /// The usable keys of `jwks`. Keys of other types (`kty` other than
    /// `EC`) are skipped, so a later key type does not break older
    /// verifiers; a malformed EC key is an error.
    ///
    /// # Errors
    /// [`KeySetError`] for a malformed EC key, a duplicate `kid`, or no
    /// usable key at all.
    pub fn from_jwks(jwks: &Jwks) -> Result<Self, KeySetError> {
        let mut keys = BTreeMap::new();
        for jwk in &jwks.keys {
            if jwk.kty != "EC" {
                continue;
            }
            let bad = |reason| KeySetError::BadKey {
                kid: jwk.kid.clone(),
                reason,
            };
            if jwk.kid.is_empty() {
                return Err(bad("no kid"));
            }
            if jwk.crv != "P-256" {
                return Err(bad("curve is not P-256"));
            }
            if jwk.alg.as_deref().is_some_and(|alg| alg != ALG) {
                return Err(bad("alg is not ES256"));
            }
            let (Some(x), Some(y)) = (b64::decode(&jwk.x), b64::decode(&jwk.y)) else {
                return Err(bad("coordinates are not base64url"));
            };
            if x.len() != COORD_LEN || y.len() != COORD_LEN {
                return Err(bad("coordinates are not 32 bytes"));
            }
            let mut point = Vec::with_capacity(1 + 2 * COORD_LEN);
            point.push(0x04);
            point.extend_from_slice(&x);
            point.extend_from_slice(&y);
            if keys.insert(jwk.kid.clone(), point).is_some() {
                return Err(KeySetError::DuplicateKid(jwk.kid.clone()));
            }
        }
        if keys.is_empty() {
            return Err(KeySetError::Empty);
        }
        Ok(Self { keys })
    }

    /// The uncompressed public point for `kid`.
    #[must_use]
    pub fn get(&self, kid: &str) -> Option<&[u8]> {
        self.keys.get(kid).map(Vec::as_slice)
    }

    /// Whether the set has `kid`.
    #[must_use]
    pub fn contains(&self, kid: &str) -> bool {
        self.keys.contains_key(kid)
    }

    /// Number of keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    /// Whether the set is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Es256Signer;

    #[test]
    fn round_trips_a_signer_key_and_skips_other_types() {
        let signer = Es256Signer::generate("k1").unwrap();
        let mut jwks = Jwks {
            keys: vec![signer.public_jwk()],
        };
        jwks.keys.push(Jwk {
            kty: "OKP".into(),
            crv: "Ed25519".into(),
            kid: "other".into(),
            alg: None,
            use_: None,
            x: "AA".into(),
            y: String::new(),
        });
        let set = KeySet::from_jwks(&jwks).unwrap();
        assert_eq!(set.len(), 1);
        jwks.keys.remove(0);
        assert_eq!(KeySet::from_jwks(&jwks), Err(KeySetError::Empty));
        assert_eq!(KeySet::from_jwks(&Jwks::default()), Err(KeySetError::Empty));
        assert_eq!(set.get("k1").unwrap(), signer.public_point());
    }

    #[test]
    fn rejects_duplicate_and_malformed_keys() {
        let signer = Es256Signer::generate("k1").unwrap();
        let dup = Jwks {
            keys: vec![signer.public_jwk(), signer.public_jwk()],
        };
        assert_eq!(
            KeySet::from_jwks(&dup),
            Err(KeySetError::DuplicateKid("k1".into()))
        );
        let mut short = signer.public_jwk();
        short.x = "AAAA".into();
        assert!(matches!(
            KeySet::from_jwks(&Jwks { keys: vec![short] }),
            Err(KeySetError::BadKey { .. })
        ));
        let mut wrong_alg = signer.public_jwk();
        wrong_alg.alg = Some("RS256".into());
        assert!(KeySet::from_jwks(&Jwks {
            keys: vec![wrong_alg]
        })
        .is_err());
    }
}
