//! PKCE (RFC 7636), S256 only.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;

/// Whether `value` is a valid PKCE verifier or challenge: 43 to 128
/// characters of `[A-Z a-z 0-9 - . _ ~]` (RFC 7636 §4.1).
#[must_use]
pub fn is_valid(value: &str) -> bool {
    (43..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
}

/// The S256 challenge of `verifier`.
#[must_use]
pub fn challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

/// Whether `verifier` is valid and its S256 challenge is `challenge`,
/// compared in constant time with [`subtle::ConstantTimeEq`].
#[must_use]
pub fn verify(verifier: &str, challenge: &str) -> bool {
    is_valid(verifier)
        && bool::from(
            self::challenge(verifier)
                .as_bytes()
                .ct_eq(challenge.as_bytes()),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc7636_appendix_b_vector() {
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        assert_eq!(
            challenge(verifier),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
        assert!(verify(
            verifier,
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        ));
        assert!(!verify(
            verifier,
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cX"
        ));
    }

    #[test]
    fn rejects_short_long_and_bad_characters() {
        assert!(!is_valid(&"a".repeat(42)));
        assert!(is_valid(&"a".repeat(43)));
        assert!(is_valid(&"a".repeat(128)));
        assert!(!is_valid(&"a".repeat(129)));
        assert!(!is_valid(&format!("{}+", "a".repeat(43))));
        // A short verifier never verifies, even against its own challenge.
        assert!(!verify("short", &challenge("short")));
    }
}
