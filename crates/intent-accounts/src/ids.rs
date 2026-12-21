//! Ids, random secrets and their hashes.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ring::rand::{SecureRandom as _, SystemRandom};
use sha2::{Digest as _, Sha256};

/// Crockford base32, as ULIDs use.
const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// Prefix of refresh tokens, so a leaked one is recognisable in a scan.
pub const REFRESH_TOKEN_PREFIX: &str = "irt_";

/// A new time-ordered id in ULID text form (26 Crockford base32
/// characters). A `UUIDv7` has the ULID layout: a 48-bit millisecond time
/// followed by random bits.
///
/// # Panics
/// Never: each step takes 5 bits.
#[must_use]
pub fn new_ulid() -> String {
    let value = uuid::Uuid::now_v7().as_u128();
    (0..26)
        .map(|i: u32| {
            // The first character carries only the top 3 bits.
            let bits = (value >> (125 - 5 * i)) & 0x1f;
            char::from(CROCKFORD[usize::try_from(bits).expect("5 bits")])
        })
        .collect()
}

/// `len` bytes from the system random source, base64url.
///
/// # Panics
/// When the system random source fails; nothing safe can continue then.
#[must_use]
pub fn random_token(len: usize) -> String {
    let mut bytes = vec![0u8; len];
    SystemRandom::new()
        .fill(&mut bytes)
        .expect("system random source");
    URL_SAFE_NO_PAD.encode(bytes)
}

/// A new refresh token: [`REFRESH_TOKEN_PREFIX`] and 32 random bytes.
#[must_use]
pub fn new_refresh_token() -> String {
    format!("{REFRESH_TOKEN_PREFIX}{}", random_token(32))
}

/// Prefix of org invite codes, so a leaked one is recognisable in a scan.
pub const INVITE_CODE_PREFIX: &str = "iinv_";

/// A new org invite code: [`INVITE_CODE_PREFIX`] and 32 random bytes.
#[must_use]
pub fn new_invite_code() -> String {
    format!("{INVITE_CODE_PREFIX}{}", random_token(32))
}

/// Lowercase RFC 4648 base32, a DNS-label alphabet.
const BASE32_LOWER: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";

/// A new tenant id: `t` and 12 lowercase base32 characters (60 random
/// bits). It is the tenant's DNS label, never derived from a name, and
/// cannot collide with a reserved label (`api`, `www`, `accounts`).
///
/// # Panics
/// When the system random source fails.
#[must_use]
pub fn new_tenant_id() -> String {
    let mut bytes = [0u8; 8];
    SystemRandom::new()
        .fill(&mut bytes)
        .expect("system random source");
    let value = u64::from_be_bytes(bytes);
    let mut id = String::with_capacity(13);
    id.push('t');
    for i in 0..12 {
        let bits = (value >> (5 * i)) & 0x1f;
        id.push(char::from(
            BASE32_LOWER[usize::try_from(bits).expect("5 bits")],
        ));
    }
    id
}

/// SHA-256 of `secret`; the only form a code or token is stored in.
#[must_use]
pub fn hash_secret(secret: &str) -> Vec<u8> {
    Sha256::digest(secret.as_bytes()).to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ulids_are_26_crockford_chars_and_time_ordered() {
        let a = new_ulid();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let b = new_ulid();
        assert_eq!(a.len(), 26);
        assert!(a.bytes().all(|c| CROCKFORD.contains(&c)));
        // 128 bits in 26 characters: the first is at most '7'.
        assert!(a.as_bytes()[0] <= b'7');
        assert!(a < b);
    }

    #[test]
    fn tenant_ids_are_dns_labels() {
        let a = new_tenant_id();
        assert_ne!(a, new_tenant_id());
        assert_eq!(a.len(), 13);
        assert!(a.starts_with('t'));
        assert!(a[1..].bytes().all(|c| BASE32_LOWER.contains(&c)));
    }

    #[test]
    fn tokens_are_random_and_hashes_fixed_length() {
        let a = new_refresh_token();
        let b = new_refresh_token();
        assert_ne!(a, b);
        assert!(a.starts_with(REFRESH_TOKEN_PREFIX));
        assert_eq!(a.len(), REFRESH_TOKEN_PREFIX.len() + 43);
        assert_eq!(hash_secret(&a).len(), 32);
        assert_eq!(hash_secret(&a), hash_secret(&a));
    }
}
