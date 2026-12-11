//! Keeping a store lease (`Store::acquire_lease`) while work runs under it.
//!
//! A [`LeaseKeeper`] owns one held [`Lease`] and renews it in the
//! background once half its TTL has passed. Its fence fires when the lease
//! is lost (renewal finds another holder, or the lease was released) or
//! when renewals keep failing until the lease's TTL ran out by this
//! process's clock (a lower bound of the store's). Each renewal is bounded
//! by the lease's remaining time, so a store call that never returns (a
//! half-open connection) still fires the fence once the lease can no
//! longer be proven held, and frees the lease lock for guarded writes. Work under the lease
//! stops once the fence fired; writes it makes guard the lease in their
//! transaction (`guard_lease`), so a stale holder's writes fail even before
//! it notices.
//!
//! A clean stop calls [`LeaseKeeper::release`], so another process can
//! acquire the key at once; a dropped keeper stops renewing and the lease
//! lapses after its TTL.
//!
//! It lives next to the lease API so every crate above the store can use
//! it (intent-services re-exports it). The first user is the token-usage
//! scan (`intent-services`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{watch, Mutex, MutexGuard};

use crate::lease_write_guard::GuardedLease;
use crate::{Lease, Store};

/// The shortest pause between failed renewals.
const RETRY_MIN: Duration = Duration::from_millis(50);
/// The longest pause between failed renewals.
const RETRY_MAX: Duration = Duration::from_secs(2);

/// A renewal's result: as [`Store::renew_lease`].
pub(crate) type Renewal<'a> = Pin<Box<dyn Future<Output = intent_core::Result<bool>> + Send + 'a>>;

/// What the renewer renews through: the store, the tenant lease
/// (`postgres/lease.rs`), or a test double. A renewer other than the store
/// records a kept renewal on the lease itself (`Lease::renewed`).
pub(crate) trait Renew: Send + Sync + 'static {
    fn renew<'a>(&'a self, lease: &'a mut Lease, ttl: Duration) -> Renewal<'a>;
}

impl Renew for Store {
    fn renew<'a>(&'a self, lease: &'a mut Lease, ttl: Duration) -> Renewal<'a> {
        Box::pin(self.renew_lease(lease, ttl))
    }
}

/// Holds a lease and renews it at half TTL; see the module docs.
pub struct LeaseKeeper {
    scope: String,
    key: String,
    token: u64,
    lease: Arc<Mutex<Option<Lease>>>,
    fence: LeaseFence,
    renewer: tokio::task::JoinHandle<()>,
    /// The lease as [`Self::guard_writes`] guards it.
    guard: Arc<GuardedLease>,
    /// The fence's sender, for [`LeaseLoss::fire`].
    #[cfg(any(test, feature = "test-support"))]
    fire: watch::Sender<Option<String>>,
}

/// Fires once the kept lease is lost; clones share one fence.
#[derive(Clone)]
pub struct LeaseFence(watch::Receiver<Option<String>>);

impl LeaseFence {
    /// Whether the fence fired: stop the work that held the lease.
    #[must_use]
    pub fn is_fired(&self) -> bool {
        self.0.borrow().is_some()
    }

    /// Why the fence fired, once it did.
    #[must_use]
    pub fn reason(&self) -> Option<String> {
        self.0.borrow().clone()
    }

    /// Waits until the fence fires. Cancel-safe.
    pub async fn fired(&self) {
        let mut rx = self.0.clone();
        // The keeper's renewer holds the sender; once it ended without
        // firing (the keeper was released or dropped), wait forever.
        if rx.wait_for(Option::is_some).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

impl LeaseKeeper {
    /// Acquires (`scope`, `key`) for `ttl` and keeps it; `None` while
    /// another holder has it.
    ///
    /// # Errors
    ///
    /// As [`Store::acquire_lease`].
    pub async fn acquire(
        store: &Store,
        scope: &str,
        key: &str,
        ttl: Duration,
    ) -> intent_core::Result<Option<Self>> {
        Ok(store
            .acquire_lease(scope, key, ttl)
            .await?
            .map(|lease| Self::keep(store.clone(), lease)))
    }

    /// [`Self::acquire`] under a caller-chosen lease `id` (unique per acquire).
    ///
    /// # Errors
    ///
    /// As [`Store::acquire_lease_as`].
    pub async fn acquire_as(
        store: &Store,
        scope: &str,
        key: &str,
        ttl: Duration,
        id: &str,
    ) -> intent_core::Result<Option<Self>> {
        Ok(store
            .acquire_lease_as(scope, key, ttl, id)
            .await?
            .map(|lease| Self::keep(store.clone(), lease)))
    }

    /// Keeps `lease`, renewing it for its TTL at each half TTL.
    #[must_use]
    pub fn keep(store: Store, lease: Lease) -> Self {
        let tenant = store.lease_guard_tenant();
        let mut keeper = Self::keep_with(store, lease);
        keeper.guard = Arc::new(GuardedLease {
            tenant,
            lease: keeper.guard.lease.identity(),
        });
        keeper
    }

    /// [`Self::keep`], renewing through `renewer`.
    fn keep_with(renewer: impl Renew, lease: Lease) -> Self {
        Self::keep_with_margin(renewer, lease, Duration::ZERO)
    }

    /// [`Self::keep_with`], with the fence firing once no renewal succeeded
    /// by the lease's local deadline minus `margin` (capped at half the
    /// TTL), while the lease is still held: work under it stops before
    /// another process can acquire it. Each renewal is bounded by that
    /// deadline too.
    pub(crate) fn keep_with_margin(renewer: impl Renew, lease: Lease, margin: Duration) -> Self {
        let margin = margin.min(lease.ttl() / 2);
        let (tx, rx) = watch::channel(None);
        let scope = lease.scope().to_owned();
        let key = lease.key().to_owned();
        let token = lease.token();
        let guard = Arc::new(GuardedLease {
            tenant: None,
            lease: lease.identity(),
        });
        let lease = Arc::new(Mutex::new(Some(lease)));
        #[cfg(any(test, feature = "test-support"))]
        let fire = tx.clone();
        let renewer =
            intent_core::spawn_daemon(renew_until_lost(renewer, Arc::clone(&lease), margin, tx));
        Self {
            scope,
            key,
            token,
            lease,
            fence: LeaseFence(rx),
            renewer,
            guard,
            #[cfg(any(test, feature = "test-support"))]
            fire,
        }
    }

    /// The kept lease's scope.
    #[must_use]
    pub fn scope(&self) -> &str {
        &self.scope
    }

    /// The kept lease's key.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The kept lease's fencing token.
    #[must_use]
    pub fn token(&self) -> u64 {
        self.token
    }

    /// The fence: fires when the lease is lost.
    #[must_use]
    pub fn fence(&self) -> LeaseFence {
        self.fence.clone()
    }

    /// Whether the fence fired.
    #[must_use]
    pub fn is_fired(&self) -> bool {
        self.fence.is_fired()
    }

    /// Waits until the fence fires. Cancel-safe.
    pub async fn fired(&self) {
        self.fence.fired().await;
    }

    /// Runs `fut` so that every Postgres write it makes on this lease's
    /// tenant guards the lease in its own transaction: once the lease is
    /// lost, the write fails with `Error::LeaseLost` and changes nothing.
    /// See `lease_write_guard` for what it covers.
    pub fn guard_writes<F: Future>(&self, fut: F) -> impl Future<Output = F::Output> {
        crate::lease_write_guard::guard_scope(Arc::clone(&self.guard), fut)
    }

    /// The lease as [`Self::guard_writes`] guards it, for a guard that
    /// outlives a borrow of the keeper.
    pub(crate) fn write_guard(&self) -> Arc<GuardedLease> {
        Arc::clone(&self.guard)
    }

    /// The kept lease, for a write that guards it (`guard_lease`); `None`
    /// once released. Renewal waits while the guard is held, so hold it
    /// only for the write.
    pub async fn lease(&self) -> MutexGuard<'_, Option<Lease>> {
        self.lease.lock().await
    }

    /// Stops renewing and hands the lease back without releasing it, for a
    /// holder that releases it its own way (the tenant lease). `None` when
    /// it was already taken.
    #[cfg(feature = "postgres")]
    pub(crate) async fn stop(self) -> Option<Lease> {
        self.renewer.abort();
        self.lease.lock().await.take()
    }

    /// Stops renewing and frees the lease at once (a clean stop). Best
    /// effort: a failed release lapses after the TTL.
    pub async fn release(self, store: &Store) {
        self.renewer.abort();
        let Some(lease) = self.lease.lock().await.take() else {
            return;
        };
        if let Err(e) = store.release_lease(lease).await {
            tracing::debug!(
                scope = self.scope,
                error = %e,
                "lease release failed; it lapses by TTL"
            );
        }
    }
}

/// Test seam: makes a kept lease lost on demand, as if another process took
/// it, so a test can stop the work under it at a chosen point. From
/// [`LeaseKeeper::loss_for_tests`].
///
/// [`Self::take`] frees the lease and acquires its key as a new holder (a
/// higher token) in one step (`Store::take_lease_for_tests`), on `SQLite`
/// and Postgres alike, so a standby retrying the key never wins it first:
/// the keeper's next renewal finds it lost, and on Postgres every guarded
/// write fails with `Error::LeaseLost` from then on. [`Self::fire`] fires
/// the keeper's fence now, as that renewal would. [`Self::lose`] does both.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub struct LeaseLoss {
    store: Store,
    lease: Lease,
    fire: watch::Sender<Option<String>>,
}

#[cfg(any(test, feature = "test-support"))]
impl LeaseLoss {
    /// Frees the kept lease and acquires its key as a new holder, for the
    /// kept lease's TTL. The fence is left as it is. Returns the new lease;
    /// release it (`Store::release_lease`) to let the key be taken again.
    ///
    /// # Errors
    ///
    /// As [`Store::take_lease_for_tests`]; `Error::Internal` when another
    /// holder has the key (the kept lease was already lost).
    pub async fn take(&self) -> intent_core::Result<Lease> {
        let (scope, key) = (self.lease.scope(), self.lease.key());
        // One step (`Store::take_lease_for_tests`): a standby retrying the
        // key cannot acquire it between the release and the acquire.
        self.store
            .take_lease_for_tests(&self.lease)
            .await?
            .ok_or_else(|| {
                intent_core::Error::Internal(format!(
                    "lease {scope}/{key} was acquired by another holder before the test took it"
                ))
            })
    }

    /// Fires the keeper's fence now with `reason`, as a renewal that found
    /// the lease lost would. The store is left as it is.
    pub fn fire(&self, reason: &str) {
        self.fire.send_replace(Some(reason.to_owned()));
    }

    /// [`Self::take`], then [`Self::fire`]: the lease is lost and its holder
    /// knows it.
    ///
    /// # Errors
    ///
    /// As [`Self::take`]; the fence is not fired then.
    pub async fn lose(&self) -> intent_core::Result<Lease> {
        let taken = self.take().await?;
        self.fire("test: the lease was taken by another holder");
        Ok(taken)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl LeaseKeeper {
    /// Test seam: a [`LeaseLoss`] for this keeper's lease on `store`, the
    /// store it was acquired on.
    #[doc(hidden)]
    #[must_use]
    pub fn loss_for_tests(&self, store: &Store) -> LeaseLoss {
        LeaseLoss {
            store: store.clone(),
            lease: self.guard.lease.identity(),
            fire: self.fire.clone(),
        }
    }
}

impl Drop for LeaseKeeper {
    fn drop(&mut self) {
        self.renewer.abort();
    }
}

/// The renewer: halfway to each fence deadline (at each half TTL with no
/// margin) renews the lease for its TTL. A renewal
/// that reports the lease lost fires the fence; one that fails is retried
/// (backing off) until it succeeds or the lease ran out (its remaining time
/// reached `margin`), which fires it. A renewal that does not answer within
/// that time fires it too: the lease can no longer be proven held.
async fn renew_until_lost(
    store: impl Renew,
    lease: Arc<Mutex<Option<Lease>>>,
    margin: Duration,
    fence: watch::Sender<Option<String>>,
) {
    let mut retry = RETRY_MIN;
    loop {
        let wait = {
            let held = lease.lock().await;
            let Some(held) = held.as_ref() else { return };
            // Halfway to the fence deadline (the TTL less the margin), so
            // half that time is left to retry: half the TTL with no margin.
            let due_left = margin + held.ttl().saturating_sub(margin) / 2;
            held.remaining().saturating_sub(due_left)
        };
        tokio::time::sleep(wait).await;
        let mut held = lease.lock().await;
        let Some(current) = held.as_mut() else { return };
        let ttl = current.ttl();
        let left = current.remaining().saturating_sub(margin);
        // Bounded by the lease's own remaining time: past it the lease is unproven.
        let Ok(renewed) = tokio::time::timeout(left, store.renew(current, ttl)).await else {
            tracing::warn!(
                scope = current.scope(),
                "lease renewal did not answer before the fence deadline; fencing"
            );
            fence.send_replace(Some(
                "lease renewal did not answer before the lease's fence deadline".to_owned(),
            ));
            return;
        };
        match renewed {
            Ok(true) => retry = RETRY_MIN,
            Ok(false) => {
                tracing::info!(scope = current.scope(), "lease lost");
                fence.send_replace(Some(
                    "lease lost: another holder took it, or its holder stopped renewing".to_owned(),
                ));
                return;
            }
            Err(e) => {
                let left = current.remaining().saturating_sub(margin);
                if left.is_zero() {
                    tracing::warn!(
                        scope = current.scope(),
                        error = %e,
                        "lease renewal kept failing until the fence deadline; fencing"
                    );
                    fence.send_replace(Some(format!(
                        "lease renewal kept failing until the lease's deadline: {e}"
                    )));
                    return;
                }
                tracing::warn!(scope = current.scope(), error = %e, "lease renewal failed; retrying");
                drop(held);
                tokio::time::sleep(retry.min(left)).await;
                retry = (retry * 2).min(RETRY_MAX);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TTL: Duration = Duration::from_secs(600);

    async fn sqlite() -> (Store, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        (store, dir)
    }

    fn timeout() -> Duration {
        intentd_test_support::test_timeout(Duration::from_secs(10))
    }

    #[tokio::test]
    async fn the_keeper_renews_at_half_ttl_and_holds_the_key() {
        let (store, _dir) = sqlite().await;
        let ttl = Duration::from_millis(200);
        let keeper = LeaseKeeper::acquire(&store, "scan", "", ttl)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (keeper.scope(), keeper.key(), keeper.token()),
            ("scan", "", 1)
        );
        // timing-guard: several TTLs, so only renewals keep the lease
        tokio::time::sleep(ttl * 4).await;
        assert!(!keeper.is_fired());
        assert!(store
            .lease_is_held(keeper.lease().await.as_ref().unwrap())
            .await
            .unwrap());
        assert!(store
            .acquire_lease("scan", "", ttl)
            .await
            .unwrap()
            .is_none());
        keeper.release(&store).await;
        let next = store
            .acquire_lease("scan", "", ttl)
            .await
            .unwrap()
            .expect("release frees the key at once");
        assert_eq!(next.token(), 2);
    }

    #[tokio::test]
    async fn the_fence_fires_when_the_lease_is_lost() {
        let (store, _dir) = sqlite().await;
        let ttl = Duration::from_millis(40);
        let keeper = LeaseKeeper::acquire(&store, "scan", "", ttl)
            .await
            .unwrap()
            .unwrap();
        // Take the lease from under the keeper: stop its renewals by holding
        // its lease lock, let the lease lapse, and acquire it elsewhere.
        let other = {
            let _held = keeper.lease().await;
            tokio::time::timeout(timeout(), async {
                loop {
                    if let Some(l) = store.acquire_lease("scan", "", TTL).await.unwrap() {
                        break l;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the lease lapses")
        };
        tokio::time::timeout(timeout(), keeper.fired())
            .await
            .expect("the fence fires on loss");
        assert!(keeper.is_fired());
        assert!(keeper.fence().reason().unwrap().contains("lost"));
        keeper.release(&store).await;
        assert!(
            store.lease_is_held(&other).await.unwrap(),
            "a lost keeper's release leaves the new holder"
        );
    }

    /// The test seam: `lose` hands the key to a new holder and fires the
    /// fence at once, for a plain lease and a job lease alike; `take` alone
    /// leaves the fence until the keeper's next renewal finds the loss.
    #[tokio::test]
    async fn a_lease_loss_takes_the_key_and_fires_the_fence_on_demand() {
        let (store, _dir) = sqlite().await;
        let plain = LeaseKeeper::acquire(&store, "scan", "", TTL)
            .await
            .unwrap()
            .unwrap();
        let job = LeaseKeeper::keep(
            store.clone(),
            store
                .acquire_job_lease("test.job", "k", TTL, 4)
                .await
                .unwrap()
                .unwrap(),
        );
        for keeper in [&plain, &job] {
            assert!(!keeper.is_fired());
            let taken = keeper.loss_for_tests(&store).lose().await.unwrap();
            assert!(keeper.is_fired(), "the fence fired on demand");
            assert!(keeper.fence().reason().unwrap().contains("taken"));
            assert_eq!((taken.scope(), taken.key()), (keeper.scope(), keeper.key()));
            assert!(taken.token() > keeper.token(), "a newer holder");
            assert!(store.lease_is_held(&taken).await.unwrap());
            assert!(!store
                .lease_is_held(keeper.lease().await.as_ref().unwrap())
                .await
                .unwrap());
        }

        let ttl = Duration::from_millis(100);
        let renewing = LeaseKeeper::acquire(&store, "renewing", "", ttl)
            .await
            .unwrap()
            .unwrap();
        // Hold the keeper's lease lock so no renewal runs until the check.
        let held = renewing.lease().await;
        let taken = renewing.loss_for_tests(&store).take().await.unwrap();
        assert!(taken.token() > renewing.token(), "a newer holder");
        assert!(!renewing.is_fired(), "take leaves the fence");
        drop(held);
        tokio::time::timeout(timeout(), renewing.fired())
            .await
            .expect("the next renewal finds the lease lost");
        assert!(renewing.fence().reason().unwrap().contains("lost"));
    }

    /// A store whose renewal never answers, like a half-open connection.
    struct HungRenewal;

    impl Renew for HungRenewal {
        fn renew<'a>(&'a self, _: &'a mut Lease, _: Duration) -> Renewal<'a> {
            Box::pin(std::future::pending())
        }
    }

    #[tokio::test]
    async fn a_renewal_that_never_answers_fires_the_fence_by_expiry() {
        let (store, _dir) = sqlite().await;
        let ttl = Duration::from_millis(100);
        let lease = store.acquire_lease("scan", "", ttl).await.unwrap().unwrap();
        let keeper = LeaseKeeper::keep_with(HungRenewal, lease);
        tokio::time::timeout(timeout(), keeper.fired())
            .await
            .expect("the fence fires once the lease's remaining time ran out");
        assert!(keeper.fence().reason().unwrap().contains("did not answer"));
        // The hung renewal no longer holds the lease lock.
        let guard = tokio::time::timeout(timeout(), keeper.lease())
            .await
            .expect("guarded writes are not blocked by the hung renewal");
        assert!(
            guard.is_some(),
            "the fence fired but the lease is still kept"
        );
    }

    /// With a fence margin the fence fires while the lease is still held
    /// (paused clock: the hung renewal's bound decides alone).
    #[tokio::test]
    async fn a_fence_margin_fires_while_the_lease_is_still_held() {
        let (store, _dir) = sqlite().await;
        tokio::time::pause();
        let ttl = Duration::from_secs(60);
        let margin = Duration::from_secs(10);
        let lease = store.acquire_lease("scan", "", ttl).await.unwrap().unwrap();
        let keeper = LeaseKeeper::keep_with_margin(HungRenewal, lease, margin);
        keeper.fired().await;
        let guard = keeper.lease().await;
        let lease = guard.as_ref().expect("still kept");
        // The timer rounds to whole milliseconds.
        assert!(
            lease.remaining() + Duration::from_millis(1) >= margin,
            "fired with {:?} left, under the {margin:?} margin",
            lease.remaining()
        );
        assert!(store.lease_is_held(lease).await.unwrap());
    }

    /// A margin of half the TTL still leaves time to renew: the renewal is
    /// due halfway to the fence deadline, not at half the TTL.
    #[tokio::test]
    async fn a_keeper_with_a_margin_renews_before_its_deadline() {
        let (store, _dir) = sqlite().await;
        tokio::time::pause();
        let ttl = Duration::from_secs(60);
        let lease = store.acquire_lease("scan", "", ttl).await.unwrap().unwrap();
        let keeper = LeaseKeeper::keep_with_margin(store.clone(), lease, ttl / 2);
        // timing-guard: paused clock; ten TTLs pass only through renewals
        tokio::time::sleep(ttl * 10).await;
        assert!(!keeper.is_fired(), "{:?}", keeper.fence().reason());
        assert!(store
            .lease_is_held(keeper.lease().await.as_ref().unwrap())
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn the_fence_waits_forever_once_released_without_loss() {
        let (store, _dir) = sqlite().await;
        let keeper = LeaseKeeper::acquire(&store, "scan", "", TTL)
            .await
            .unwrap()
            .unwrap();
        let fence = keeper.fence();
        keeper.release(&store).await;
        assert!(!fence.is_fired());
        // fixed-deadline: allow — an observation window: asserts the fence stays unfired
        assert!(
            tokio::time::timeout(Duration::from_millis(50), fence.fired())
                .await
                .is_err(),
            "a clean release does not fire the fence"
        );
    }
}
