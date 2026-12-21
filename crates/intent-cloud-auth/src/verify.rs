//! Access-token verification.

use ring::signature::{UnparsedPublicKey, ECDSA_P256_SHA256_FIXED};
use serde::Deserialize;

use crate::{
    b64, tenant_from_audience, AccessClaims, AccountClaims, KeySet, ACCOUNTS_AUDIENCE, ALG, TYP,
};

/// Allowed clock difference, in seconds, for `exp` and `nbf`.
pub const CLOCK_SKEW_SECS: i64 = 60;

/// Longest token accepted, so a huge header cannot cost a big decode.
const MAX_TOKEN_LEN: usize = 8 * 1024;
/// Longest `kid` accepted; a longer one is malformed (and never logged).
const MAX_KID_LEN: usize = 64;

/// Why a token was refused. Callers answer every variant with the same
/// bare `401` / `403`; the variant is for logs and tests.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VerifyError {
    /// Not a well-formed compact JWS with JSON header and claims.
    #[error("malformed token")]
    Malformed,
    /// The header `alg` is not ES256, or `typ` is not [`crate::TYP`], or the
    /// header has `crit` (no extension is understood).
    #[error("unsupported alg")]
    UnsupportedAlg,
    /// The key set has no key for the header `kid`.
    #[error("unknown kid {0:?}")]
    UnknownKid(String),
    /// The signature does not verify.
    #[error("bad signature")]
    BadSignature,
    /// `iss` is not the expected issuer.
    #[error("wrong issuer")]
    WrongIssuer,
    /// `aud` is not the expected audience, or `tid` disagrees with it.
    #[error("wrong audience")]
    WrongAudience,
    /// `exp` has passed (beyond the skew).
    #[error("expired")]
    Expired,
    /// `nbf` is in the future (beyond the skew).
    #[error("not yet valid")]
    NotYetValid,
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    #[serde(default)]
    typ: Option<String>,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    crit: Option<serde_json::Value>,
}

/// The `kid` of `token`'s header, without verifying anything.
///
/// # Errors
/// [`VerifyError::Malformed`] or [`VerifyError::UnsupportedAlg`].
pub(crate) fn header_kid(token: &str) -> Result<String, VerifyError> {
    let header = token.split('.').next().ok_or(VerifyError::Malformed)?;
    let header: Header = b64::decode(header)
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .ok_or(VerifyError::Malformed)?;
    if header.alg != ALG || header.typ.as_deref() != Some(TYP) || header.crit.is_some() {
        return Err(VerifyError::UnsupportedAlg);
    }
    header
        .kid
        .filter(|kid| !kid.is_empty() && kid.len() <= MAX_KID_LEN)
        .ok_or(VerifyError::Malformed)
}

/// Verifies `token` against `keys`, issued by `issuer`, for `expected_aud` (see
/// [`crate::audience_for`]) at `now` (seconds since the Unix epoch).
///
/// # Errors
/// A [`VerifyError`] naming the first check that failed.
pub fn verify(
    token: &str,
    keys: &KeySet,
    issuer: &str,
    expected_aud: &str,
    now: i64,
) -> Result<AccessClaims, VerifyError> {
    let claims: AccessClaims = verified_payload(token, keys)?;
    if claims.iss != issuer {
        return Err(VerifyError::WrongIssuer);
    }
    if claims.aud != expected_aud || tenant_from_audience(&claims.aud) != Some(claims.tid.as_str())
    {
        return Err(VerifyError::WrongAudience);
    }
    check_times(claims.exp, claims.nbf, now)?;
    Ok(claims)
}

/// Checks an account access token: as [`verify`], with the audience
/// [`ACCOUNTS_AUDIENCE`]. A tenant token is refused here, and an account
/// token by [`verify`].
///
/// # Errors
/// A [`VerifyError`] naming the first check that failed.
pub fn verify_account(
    token: &str,
    keys: &KeySet,
    issuer: &str,
    now: i64,
) -> Result<AccountClaims, VerifyError> {
    let claims: AccountClaims = verified_payload(token, keys)?;
    if claims.iss != issuer {
        return Err(VerifyError::WrongIssuer);
    }
    if claims.aud != ACCOUNTS_AUDIENCE {
        return Err(VerifyError::WrongAudience);
    }
    check_times(claims.exp, claims.nbf, now)?;
    Ok(claims)
}

/// The `kid` a token's header names, after the header checks of
/// [`verify`], so a caller can pick or reload its key set.
///
/// # Errors
/// [`VerifyError::Malformed`] or [`VerifyError::UnsupportedAlg`].
pub fn token_kid(token: &str) -> Result<String, VerifyError> {
    header_kid(token)
}

/// The header checks and the signature; returns the decoded payload.
fn verified_payload<T: serde::de::DeserializeOwned>(
    token: &str,
    keys: &KeySet,
) -> Result<T, VerifyError> {
    if token.len() > MAX_TOKEN_LEN {
        return Err(VerifyError::Malformed);
    }
    let mut parts = token.split('.');
    let (Some(header), Some(payload), Some(signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(VerifyError::Malformed);
    };
    let kid = header_kid(token)?;
    let point = keys.get(&kid).ok_or(VerifyError::UnknownKid(kid))?;
    let signature = b64::decode(signature).ok_or(VerifyError::Malformed)?;
    let signing_input_len = header.len() + 1 + payload.len();
    UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, point)
        .verify(&token.as_bytes()[..signing_input_len], &signature)
        .map_err(|_| VerifyError::BadSignature)?;
    b64::decode(payload)
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .ok_or(VerifyError::Malformed)
}

fn check_times(exp: i64, nbf: i64, now: i64) -> Result<(), VerifyError> {
    if exp.saturating_add(CLOCK_SKEW_SECS) <= now {
        return Err(VerifyError::Expired);
    }
    if nbf.saturating_sub(CLOCK_SKEW_SECS) > now {
        return Err(VerifyError::NotYetValid);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{audience_for, Es256Signer, Jwks, TenantRole, DEFAULT_ISSUER};

    const NOW: i64 = 1_800_000_000;

    fn claims(tenant: &str) -> AccessClaims {
        AccessClaims {
            iss: DEFAULT_ISSUER.into(),
            aud: audience_for(tenant),
            sub: "01JUSER".into(),
            tid: tenant.into(),
            role: TenantRole::Member,
            sid: "sess".into(),
            generation: 1,
            iat: NOW,
            nbf: NOW,
            exp: NOW + 24 * 3600,
            jti: "jti".into(),
            name: Some("Ada".into()),
            avatar: None,
        }
    }

    fn keys(signer: &Es256Signer) -> KeySet {
        KeySet::from_jwks(&Jwks {
            keys: vec![signer.public_jwk()],
        })
        .unwrap()
    }

    #[test]
    fn accepts_a_good_token() {
        let signer = Es256Signer::generate("k1").unwrap();
        let token = signer.sign(&claims("t1")).unwrap();
        let got = verify(
            &token,
            &keys(&signer),
            DEFAULT_ISSUER,
            "tenant:t1",
            NOW + 10,
        )
        .unwrap();
        assert_eq!(got, claims("t1"));
    }

    #[test]
    fn the_issuer_is_the_verifiers_not_a_constant() {
        const STAGING: &str = "https://accounts.staging.example";
        let signer = Es256Signer::generate("k1").unwrap();
        let staging = signer
            .sign(&AccessClaims {
                iss: STAGING.into(),
                ..claims("t1")
            })
            .unwrap();
        let production = signer.sign(&claims("t1")).unwrap();
        let keys = keys(&signer);
        assert!(verify(&staging, &keys, STAGING, "tenant:t1", NOW).is_ok());
        assert_eq!(
            verify(&staging, &keys, DEFAULT_ISSUER, "tenant:t1", NOW),
            Err(VerifyError::WrongIssuer)
        );
        assert_eq!(
            verify(&production, &keys, STAGING, "tenant:t1", NOW),
            Err(VerifyError::WrongIssuer)
        );
    }

    #[test]
    fn refuses_another_tenant() {
        let signer = Es256Signer::generate("k1").unwrap();
        let token = signer.sign(&claims("t1")).unwrap();
        assert_eq!(
            verify(&token, &keys(&signer), DEFAULT_ISSUER, "tenant:t2", NOW),
            Err(VerifyError::WrongAudience)
        );
        let mut mismatched = claims("t1");
        mismatched.tid = "t2".into();
        let token = signer.sign(&mismatched).unwrap();
        assert_eq!(
            verify(&token, &keys(&signer), DEFAULT_ISSUER, "tenant:t1", NOW),
            Err(VerifyError::WrongAudience)
        );
    }

    #[test]
    fn checks_time_with_skew() {
        let signer = Es256Signer::generate("k1").unwrap();
        let keys = keys(&signer);
        let token = signer.sign(&claims("t1")).unwrap();
        let exp = NOW + 24 * 3600;
        assert!(verify(
            &token,
            &keys,
            DEFAULT_ISSUER,
            "tenant:t1",
            exp + CLOCK_SKEW_SECS - 1
        )
        .is_ok());
        assert_eq!(
            verify(
                &token,
                &keys,
                DEFAULT_ISSUER,
                "tenant:t1",
                exp + CLOCK_SKEW_SECS
            ),
            Err(VerifyError::Expired)
        );
        assert!(verify(
            &token,
            &keys,
            DEFAULT_ISSUER,
            "tenant:t1",
            NOW - CLOCK_SKEW_SECS
        )
        .is_ok());
        assert_eq!(
            verify(
                &token,
                &keys,
                DEFAULT_ISSUER,
                "tenant:t1",
                NOW - CLOCK_SKEW_SECS - 1
            ),
            Err(VerifyError::NotYetValid)
        );
    }

    #[test]
    fn refuses_unknown_kid_other_key_and_tampering() {
        let signer = Es256Signer::generate("k1").unwrap();
        let other = Es256Signer::generate("k2").unwrap();
        let token = signer.sign(&claims("t1")).unwrap();
        assert_eq!(
            verify(&token, &keys(&other), DEFAULT_ISSUER, "tenant:t1", NOW),
            Err(VerifyError::UnknownKid("k1".into()))
        );
        // Same kid, different key: the signature fails.
        let impostor = Es256Signer::generate("k1").unwrap();
        assert_eq!(
            verify(&token, &keys(&impostor), DEFAULT_ISSUER, "tenant:t1", NOW),
            Err(VerifyError::BadSignature)
        );
        // Swap in another payload under the original signature.
        let mut admin = claims("t1");
        admin.role = TenantRole::Admin;
        let forged_payload = signer.sign(&admin).unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        let forged: Vec<&str> = forged_payload.split('.').collect();
        let tampered = format!("{}.{}.{}", parts[0], forged[1], parts[2]);
        assert_eq!(
            verify(&tampered, &keys(&signer), DEFAULT_ISSUER, "tenant:t1", NOW),
            Err(VerifyError::BadSignature)
        );
    }

    #[test]
    fn refuses_alg_none_wrong_issuer_and_garbage() {
        let signer = Es256Signer::generate("k1").unwrap();
        let keys = keys(&signer);
        let payload = b64::encode(serde_json::to_vec(&claims("t1")).unwrap());
        for header in [
            r#"{"alg":"none","typ":"at+jwt","kid":"k1"}"#,
            r#"{"alg":"ES256","kid":"k1"}"#,
            r#"{"alg":"ES256","typ":"JWT","kid":"k1"}"#,
            r#"{"alg":"ES256","typ":"at+jwt","kid":"k1","crit":["exp"]}"#,
        ] {
            let encoded = b64::encode(header.as_bytes());
            assert_eq!(
                verify(
                    &format!("{encoded}.{payload}.AA"),
                    &keys,
                    DEFAULT_ISSUER,
                    "tenant:t1",
                    NOW
                ),
                Err(VerifyError::UnsupportedAlg),
                "{header}"
            );
        }
        let long_kid = format!(
            r#"{{"alg":"ES256","typ":"at+jwt","kid":"{}"}}"#,
            "k".repeat(65)
        );
        let long_kid = b64::encode(long_kid.as_bytes());
        assert_eq!(
            verify(
                &format!("{long_kid}.{payload}.AA"),
                &keys,
                DEFAULT_ISSUER,
                "tenant:t1",
                NOW
            ),
            Err(VerifyError::Malformed)
        );
        let mut wrong_iss = claims("t1");
        wrong_iss.iss = "https://evil.example".into();
        let token = signer.sign(&wrong_iss).unwrap();
        assert_eq!(
            verify(&token, &keys, DEFAULT_ISSUER, "tenant:t1", NOW),
            Err(VerifyError::WrongIssuer)
        );
        for garbage in ["", "a", "a.b", "a.b.c.d", &"x".repeat(MAX_TOKEN_LEN + 1)] {
            assert_eq!(
                verify(garbage, &keys, DEFAULT_ISSUER, "tenant:t1", NOW),
                Err(VerifyError::Malformed),
                "{garbage:.20}"
            );
        }
    }

    fn account_claims() -> AccountClaims {
        AccountClaims {
            iss: DEFAULT_ISSUER.into(),
            aud: ACCOUNTS_AUDIENCE.into(),
            sub: "01JUSER".into(),
            sid: "sess".into(),
            iat: NOW,
            nbf: NOW,
            exp: NOW + 900,
            jti: "jti".into(),
        }
    }

    #[test]
    fn account_and_tenant_tokens_are_not_interchangeable() {
        let signer = Es256Signer::generate("k1").unwrap();
        let keys = keys(&signer);
        let account = signer.sign_account(&account_claims()).unwrap();
        assert_eq!(
            verify_account(&account, &keys, DEFAULT_ISSUER, NOW + 1).unwrap(),
            account_claims()
        );
        // An account token never opens a tenant: it names no tenant.
        assert!(verify(&account, &keys, DEFAULT_ISSUER, "tenant:t1", NOW + 1).is_err());
        assert!(verify(&account, &keys, DEFAULT_ISSUER, ACCOUNTS_AUDIENCE, NOW + 1).is_err());
        // A tenant token is not an account bearer.
        let tenant = signer.sign(&claims("t1")).unwrap();
        assert_eq!(
            verify_account(&tenant, &keys, DEFAULT_ISSUER, NOW + 1),
            Err(VerifyError::WrongAudience)
        );
        let mut forged = account_claims();
        forged.aud = "tenant:accounts".into();
        let forged = signer.sign_account(&forged).unwrap();
        assert_eq!(
            verify_account(&forged, &keys, DEFAULT_ISSUER, NOW + 1),
            Err(VerifyError::WrongAudience)
        );
        assert_eq!(
            verify_account(&account, &keys, DEFAULT_ISSUER, NOW + 900 + CLOCK_SKEW_SECS),
            Err(VerifyError::Expired)
        );
        let other = Es256Signer::generate("k1").unwrap();
        assert_eq!(
            verify_account(
                &other.sign_account(&account_claims()).unwrap(),
                &keys,
                DEFAULT_ISSUER,
                NOW
            ),
            Err(VerifyError::BadSignature)
        );
        assert_eq!(token_kid(&account).unwrap(), "k1");
    }
}
