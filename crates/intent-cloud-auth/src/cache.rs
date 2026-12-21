//! A cached JWKS with rate-limited refetch on an unknown `kid`.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::verify::header_kid;
use crate::{verify, AccessClaims, Jwks, KeySet, KeySetError, VerifyError};

/// Shortest time between two refetches triggered by unknown `kid`s.
pub const DEFAULT_REFETCH_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Debug)]
struct State {
    keys: Arc<KeySet>,
    last_refetch: Option<Instant>,
}

/// The last good key set, shared by every connection of a router or server.
///
/// The owner refreshes it on a timer with [`Self::replace`] (a failed fetch
/// simply keeps the old set). [`Self::verify`] also refetches when a token
/// names a `kid` the set lacks, at most once per
/// [`Self::refetch_interval`], so a stream of tokens with made-up `kid`s
/// cannot turn into a stream of fetches.
#[derive(Debug)]
pub struct JwksCache {
    state: Mutex<State>,
    issuer: String,
    refetch_interval: Duration,
}

impl JwksCache {
    /// A cache starting with `keys`, accepting tokens issued by `issuer`
    /// (see [`crate::names::issuer_from_env`]).
    #[must_use]
    pub fn new(keys: KeySet, issuer: impl Into<String>, refetch_interval: Duration) -> Self {
        Self {
            issuer: issuer.into(),
            state: Mutex::new(State {
                keys: Arc::new(keys),
                last_refetch: None,
            }),
            refetch_interval,
        }
    }

    /// The issuer tokens must carry.
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    /// The minimum time between unknown-`kid` refetches.
    #[must_use]
    pub fn refetch_interval(&self) -> Duration {
        self.refetch_interval
    }

    /// The current key set.
    #[must_use]
    pub fn keys(&self) -> Arc<KeySet> {
        Arc::clone(&self.lock().keys)
    }

    /// Replaces the key set with `jwks`. On error (including a set with no
    /// usable key) the old set stays.
    ///
    /// # Errors
    /// [`KeySetError`] when `jwks` is malformed or empty.
    pub fn replace(&self, jwks: &Jwks) -> Result<(), KeySetError> {
        let keys = KeySet::from_jwks(jwks)?;
        self.lock().keys = Arc::new(keys);
        Ok(())
    }

    /// Verifies `token` for `expected_aud` at `now` (Unix seconds). When the
    /// token's `kid` is unknown and no refetch ran within the interval, it
    /// calls `fetch` once, installs a good result, and verifies again.
    ///
    /// `fetch` must bound its own time (for example an HTTP timeout): the
    /// connect that triggered the refetch waits for it.
    ///
    /// # Errors
    /// As [`crate::verify`].
    pub async fn verify<F, Fut, E>(
        &self,
        token: &str,
        expected_aud: &str,
        now: i64,
        fetch: F,
    ) -> Result<AccessClaims, VerifyError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Jwks, E>>,
    {
        let keys = self.keys();
        match verify(token, &keys, &self.issuer, expected_aud, now) {
            Err(VerifyError::UnknownKid(_)) => {}
            other => return other,
        }
        let kid = header_kid(token)?;
        if !self.claim_refetch() {
            return Err(VerifyError::UnknownKid(kid));
        }
        if let Ok(jwks) = fetch().await {
            // A malformed set keeps the last good one.
            let _ = self.replace(&jwks);
        }
        verify(token, &self.keys(), &self.issuer, expected_aud, now)
    }

    /// Whether a refetch may run now; if so, records it.
    fn claim_refetch(&self) -> bool {
        let mut state = self.lock();
        let now = Instant::now();
        let allowed = state
            .last_refetch
            .is_none_or(|last| now.duration_since(last) >= self.refetch_interval);
        if allowed {
            state.last_refetch = Some(now);
        }
        allowed
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::{audience_for, Es256Signer, TenantRole, DEFAULT_ISSUER};

    const NOW: i64 = 1_800_000_000;

    fn token(signer: &Es256Signer) -> String {
        signer
            .sign(&AccessClaims {
                iss: DEFAULT_ISSUER.into(),
                aud: audience_for("t1"),
                sub: "u".into(),
                tid: "t1".into(),
                role: TenantRole::Admin,
                sid: "s".into(),
                generation: 0,
                iat: NOW,
                nbf: NOW,
                exp: NOW + 60,
                jti: "j".into(),
                name: None,
                avatar: None,
            })
            .unwrap()
    }

    fn jwks(signers: &[&Es256Signer]) -> Jwks {
        Jwks {
            keys: signers.iter().map(|s| s.public_jwk()).collect(),
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        // The futures here never wait on I/O, so polling with a no-op
        // waker until ready is enough.
        let mut future = std::pin::pin!(future);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        loop {
            if let std::task::Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                return out;
            }
        }
    }

    #[test]
    fn unknown_kid_refetches_once_then_is_rate_limited() {
        let old = Es256Signer::generate("old").unwrap();
        let new = Es256Signer::generate("new").unwrap();
        let cache = JwksCache::new(
            KeySet::from_jwks(&jwks(&[&old])).unwrap(),
            DEFAULT_ISSUER,
            Duration::from_secs(3600),
        );
        let fetches = Cell::new(0);
        let fetch = || {
            fetches.set(fetches.get() + 1);
            std::future::ready(Ok::<_, ()>(jwks(&[&old, &new])))
        };
        // Known kid: no fetch.
        block_on(cache.verify(&token(&old), "tenant:t1", NOW, fetch)).unwrap();
        assert_eq!(fetches.get(), 0);
        // Unknown kid: one fetch, then accepted.
        block_on(cache.verify(&token(&new), "tenant:t1", NOW, fetch)).unwrap();
        assert_eq!(fetches.get(), 1);
        // A made-up kid within the interval: no second fetch.
        let bogus = Es256Signer::generate("bogus").unwrap();
        assert_eq!(
            block_on(cache.verify(&token(&bogus), "tenant:t1", NOW, fetch)),
            Err(VerifyError::UnknownKid("bogus".into()))
        );
        assert_eq!(fetches.get(), 1);
    }

    #[test]
    fn failed_or_malformed_fetch_keeps_last_good_set() {
        let old = Es256Signer::generate("old").unwrap();
        let new = Es256Signer::generate("new").unwrap();
        let cache = JwksCache::new(
            KeySet::from_jwks(&jwks(&[&old])).unwrap(),
            DEFAULT_ISSUER,
            Duration::ZERO,
        );
        let failed = block_on(cache.verify(&token(&new), "tenant:t1", NOW, || {
            std::future::ready(Err::<Jwks, _>("account api down"))
        }));
        assert_eq!(failed, Err(VerifyError::UnknownKid("new".into())));
        let mut broken = jwks(&[&new]);
        broken.keys[0].crv = "P-384".into();
        let malformed = block_on(cache.verify(&token(&new), "tenant:t1", NOW, || {
            std::future::ready(Ok::<_, ()>(broken))
        }));
        assert_eq!(malformed, Err(VerifyError::UnknownKid("new".into())));
        // The old key still verifies.
        block_on(cache.verify(&token(&old), "tenant:t1", NOW, || {
            std::future::ready(Err::<Jwks, _>(()))
        }))
        .unwrap();
        // An empty set (a 200 with `{"keys":[]}`) is refused, not installed.
        assert_eq!(cache.replace(&Jwks::default()), Err(KeySetError::Empty));
        let empty = block_on(cache.verify(&token(&new), "tenant:t1", NOW, || {
            std::future::ready(Ok::<_, ()>(Jwks::default()))
        }));
        assert_eq!(empty, Err(VerifyError::UnknownKid("new".into())));
        assert_eq!(cache.keys().len(), 1);
        block_on(cache.verify(&token(&old), "tenant:t1", NOW, || {
            std::future::ready(Err::<Jwks, _>(()))
        }))
        .unwrap();
    }
}
