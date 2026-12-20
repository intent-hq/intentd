//! ES256 signing.

use ring::rand::SystemRandom;
use ring::signature::{EcdsaKeyPair, KeyPair as _, ECDSA_P256_SHA256_FIXED_SIGNING};
use serde::Serialize;

use crate::{b64, AccessClaims, AccountClaims, Jwk, ALG, TYP};

/// Why a key could not be made or used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SignError {
    /// The PKCS#8 document is not a P-256 key.
    #[error("not a P-256 PKCS#8 key")]
    BadKey,
    /// The kid is empty.
    #[error("empty kid")]
    EmptyKid,
    /// The system random source failed.
    #[error("random source failed")]
    Random,
}

/// A P-256 key that signs access tokens under one `kid`. `Debug` never
/// prints the private key.
pub struct Es256Signer {
    kid: String,
    pair: EcdsaKeyPair,
    rng: SystemRandom,
}

impl std::fmt::Debug for Es256Signer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Es256Signer")
            .field("kid", &self.kid)
            .finish_non_exhaustive()
    }
}

#[derive(Serialize)]
struct Header<'a> {
    alg: &'static str,
    typ: &'static str,
    kid: &'a str,
}

impl Es256Signer {
    /// A fresh PKCS#8 document for a new P-256 key. The caller seals and
    /// stores it.
    ///
    /// # Errors
    /// [`SignError::Random`] when the system random source fails.
    pub fn generate_pkcs8() -> Result<Vec<u8>, SignError> {
        let rng = SystemRandom::new();
        EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
            .map(|doc| doc.as_ref().to_vec())
            .map_err(|_| SignError::Random)
    }

    /// A signer for the key in `pkcs8`, named `kid`.
    ///
    /// # Errors
    /// [`SignError::BadKey`] or [`SignError::EmptyKid`].
    pub fn from_pkcs8(kid: &str, pkcs8: &[u8]) -> Result<Self, SignError> {
        if kid.is_empty() {
            return Err(SignError::EmptyKid);
        }
        let rng = SystemRandom::new();
        let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8, &rng)
            .map_err(|_| SignError::BadKey)?;
        Ok(Self {
            kid: kid.into(),
            pair,
            rng,
        })
    }

    /// A signer for a fresh key; for tests and tooling.
    ///
    /// # Errors
    /// As [`Self::generate_pkcs8`] and [`Self::from_pkcs8`].
    pub fn generate(kid: &str) -> Result<Self, SignError> {
        Self::from_pkcs8(kid, &Self::generate_pkcs8()?)
    }

    /// The key id.
    #[must_use]
    pub fn kid(&self) -> &str {
        &self.kid
    }

    /// The uncompressed public point.
    #[must_use]
    pub fn public_point(&self) -> &[u8] {
        self.pair.public_key().as_ref()
    }

    /// The public key as a JWK.
    #[must_use]
    pub fn public_jwk(&self) -> Jwk {
        Jwk::from_uncompressed_point(&self.kid, self.public_point())
    }

    /// Signs a tenant access token.
    ///
    /// # Errors
    /// [`SignError::Random`] when the random source fails.
    pub fn sign(&self, claims: &AccessClaims) -> Result<String, SignError> {
        self.sign_json(claims)
    }

    /// Signs an account access token.
    ///
    /// # Errors
    /// [`SignError::Random`] when the random source fails.
    pub fn sign_account(&self, claims: &AccountClaims) -> Result<String, SignError> {
        self.sign_json(claims)
    }

    fn sign_json(&self, claims: &impl Serialize) -> Result<String, SignError> {
        let header = Header {
            alg: ALG,
            typ: TYP,
            kid: &self.kid,
        };
        let header = serde_json::to_vec(&header).expect("header serializes");
        let claims = serde_json::to_vec(claims).expect("claims serialize");
        let signing_input = format!("{}.{}", b64::encode(header), b64::encode(claims));
        let signature = self
            .pair
            .sign(&self.rng, signing_input.as_bytes())
            .map_err(|_| SignError::Random)?;
        Ok(format!("{signing_input}.{}", b64::encode(signature)))
    }
}
