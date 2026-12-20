//! PKCE (RFC 7636), S256 only.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use sha2::{Digest as _, Sha256};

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
/// compared in constant time.
#[must_use]
pub fn verify(verifier: &str, challenge: &str) -> bool {
    is_valid(verifier)
        && constant_time_eq(self::challenge(verifier).as_bytes(), challenge.as_bytes())
}

/// Byte equality whose time depends only on the lengths.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    // `black_box` keeps the optimiser from turning the fold into an early
    // exit.
    a.len() == b.len()
        && std::hint::black_box(a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y))) == 0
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
