//! Leases: one owner-agnostic way for a process to hold a named unit of
//! work (`scope`, `key`) alone, for a bounded time.
//!
//! Any process of a tenant may acquire any lease; nothing ties a lease to
//! the tenant owner or the tenant epoch, so a tenant lease takeover neither
//! voids nor fences one. The work fences its own writes instead: a write
//! made for the lease holder guards the lease in the same transaction
//! (`guard_lease`), which fails unless the lease is still held.
//!
//! Postgres keeps leases in the `lease` table and decides expiry by the
//! database clock alone (`postgres/leases.rs`). `SQLite` has one process per
//! database file, so its leases live in this process (`LocalLeases`) under
//! the same rules, timed by the monotonic tokio clock.
//!
//! Rules, on both backends:
//! - a lease is acquired when nobody holds the key: no holder yet, the
//!   holder released it, or its TTL passed;
//! - every acquire makes a new lease id and a **fencing token** one higher
//!   than the key's last token, also across release and reacquire, so a
//!   later holder always has a higher token than every earlier one;
//! - leases are not re-entrant: a second acquire of a held key fails even in
//!   the holding process;
//! - renewal succeeds while the key still names this lease (also after its
//!   TTL passed, as long as nobody acquired it), and restarts the TTL; a job
//!   lease (`job_repo`) renews only before its TTL passed, because a lapsed
//!   one no longer counts against the tenant job cap and reviving it could
//!   put the tenant over the cap;
//! - release frees the key at once when it still names this lease (keeping
//!   its token) and is a no-op otherwise;
//! - a lease is held (`lease_is_held`, `guard_lease`) while the key names it
//!   and its TTL has not passed: a lapsed lease guards nothing until it is
//!   renewed.
//!
//! Postgres lease writes take the tenant writer lock
//! (`begin_write_as(Fence::LeaseOnly)`) for the writer-lock lint and its
//! ordering, without its owner check.
//!
//! The tenant lease is the lease of scope [`TENANT_SCOPE`]. Only the tenant
//! claim (`postgres/lease.rs`) acquires it, so this API refuses the scope.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::{Error, Result};
use tokio::time::Instant;

use crate::Store;

/// A held lease on (`scope`, `key`); see the module docs.
///
/// Its local deadline starts before the store call that acquired or
/// renewed it, so it never runs past the deadline the store recorded.
#[derive(Debug)]
pub struct Lease {
    scope: String,
    key: String,
    id: String,
    token: u64,
    ttl: Duration,
    deadline: Instant,
}

/// The scope of the tenant lease (`postgres/lease.rs`), which only the
/// tenant claim acquires: the generic API refuses it.
pub(crate) const TENANT_SCOPE: &str = "tenant";

impl Lease {
    pub(crate) fn new(scope: &str, key: &str, ttl: Duration, started: Instant) -> Self {
        Self::with_id(scope, key, uuid::Uuid::new_v4().to_string(), ttl, started)
    }

    /// [`Self::new`] with a lease id the caller chose (unique per acquire).
    pub(crate) fn with_id(
        scope: &str,
        key: &str,
        id: String,
        ttl: Duration,
        started: Instant,
    ) -> Self {
        Self {
            scope: scope.to_owned(),
            key: key.to_owned(),
            id,
            token: 0,
            ttl,
            deadline: started + ttl,
        }
    }

    /// A copy naming the same lease (scope, key, id and token), for a guard
    /// that must not wait on the keeper's lock (`lease_write_guard`).
    pub(crate) fn identity(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            key: self.key.clone(),
            id: self.id.clone(),
            token: self.token,
            ttl: self.ttl,
            deadline: self.deadline,
        }
    }

    /// The lease as acquired with `token` (a store that acquires outside
    /// [`Store::acquire_lease`] sets it).
    pub(crate) fn acquired(mut self, token: u64) -> Self {
        self.token = token;
        self
    }

    /// Record a renewal for `ttl` that started at `started` (a renewer
    /// outside [`Store::renew_lease`] calls it).
    #[cfg(feature = "postgres")]
    pub(crate) fn renewed(&mut self, started: Instant, ttl: Duration) {
        self.ttl = ttl;
        self.deadline = started + ttl;
    }

    /// What kind of work is leased (for example `job.pr.refresh`).
    #[must_use]
    pub fn scope(&self) -> &str {
        &self.scope
    }

    /// Which unit of `scope` is leased; `""` for work with one unit.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// This lease's own id (a fresh one per acquire).
    #[must_use]
    pub fn lease_id(&self) -> &str {
        &self.id
    }

    /// The fencing token: strictly increasing per (tenant, `scope`, `key`)
    /// over every holder; at least 1.
    #[must_use]
    pub fn token(&self) -> u64 {
        self.token
    }

    /// The TTL the last acquire or renewal granted.
    #[must_use]
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Time left before the lease may lapse, by this process's clock (a
    /// lower bound of the store's).
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    /// Whether half the TTL has passed since the last acquire or renewal: a
    /// holder renews then, well before another process can acquire it.
    #[must_use]
    pub fn needs_renewal(&self) -> bool {
        self.remaining() < self.ttl / 2
    }

    /// The token as Postgres stores it.
    #[cfg(feature = "postgres")]
    pub(crate) fn db_token(&self) -> i64 {
        i64::try_from(self.token).unwrap_or(i64::MAX)
    }

    pub(crate) fn lost(&self) -> Error {
        Error::LeaseLost(format!(
            "lease {}/{} (token {}) is no longer held",
            self.scope, self.key, self.token
        ))
    }
}

/// A lease TTL in whole milliseconds; at least 1 ms.
pub(crate) fn ttl_millis(ttl: Duration) -> Result<i64> {
    let ms = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
    if ms < 1 {
        return Err(Error::InvalidParams(
            "a lease TTL must be at least 1 ms".to_owned(),
        ));
    }
    Ok(ms)
}

fn validate(scope: &str, ttl: Duration) -> Result<()> {
    if scope.is_empty() {
        return Err(Error::InvalidParams(
            "a lease needs a non-empty scope".to_owned(),
        ));
    }
    if scope.starts_with(crate::JOB_LEASE_SCOPE_PREFIX) {
        return Err(Error::InvalidParams(format!(
            "job leases are taken only under the tenant job cap \
             (Store::acquire_job_lease), not as {scope:?}"
        )));
    }
    if scope == TENANT_SCOPE {
        return Err(Error::InvalidParams(
            "the tenant lease is taken only by claiming the tenant (Store::claim_tenant)"
                .to_owned(),
        ));
    }
    ttl_millis(ttl).map(|_| ())
}

impl Store {
    /// Acquires the lease (`scope`, `key`) for `ttl`; `None` while another
    /// lease holds the key. See the module docs for the rules.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for an empty `scope` or a TTL under 1 ms;
    /// `Error::StoreBusy` or `Error::Internal` if the database operation
    /// fails (nothing was acquired).
    pub async fn acquire_lease(
        &self,
        scope: &str,
        key: &str,
        ttl: Duration,
    ) -> Result<Option<Lease>> {
        self.acquire_lease_as(scope, key, ttl, &uuid::Uuid::new_v4().to_string())
            .await
    }

    /// [`Self::acquire_lease`] under a caller-chosen lease `id` (unique per
    /// acquire), so a caller cut short between commit and keeper creation can
    /// free it with [`Self::release_lease_by_id`].
    ///
    /// # Errors
    ///
    /// As [`Self::acquire_lease`].
    pub async fn acquire_lease_as(
        &self,
        scope: &str,
        key: &str,
        ttl: Duration,
        id: &str,
    ) -> Result<Option<Lease>> {
        validate(scope, ttl)?;
        let mut lease = Lease::with_id(scope, key, id.to_owned(), ttl, Instant::now());
        let token = dispatch!(self, backend => backend.lease_acquire(&lease).await)?;
        Ok(token.map(|token| {
            lease.token = token;
            lease
        }))
    }

    /// Frees (`scope`, `key`) while lease `id` holds it, whatever its token.
    /// A no-op when that acquire committed nothing or another holder now owns
    /// the key.
    ///
    /// # Errors
    ///
    /// As [`Self::release_lease`].
    pub async fn release_lease_by_id(&self, scope: &str, key: &str, id: &str) -> Result<()> {
        if scope.is_empty() {
            return Err(Error::InvalidParams(
                "a lease needs a non-empty scope".to_owned(),
            ));
        }
        if scope == TENANT_SCOPE {
            return Err(Error::InvalidParams(
                "the tenant lease cannot be released through release_lease_by_id".to_owned(),
            ));
        }
        dispatch!(self, backend => backend.lease_release_by_id(scope, key, id).await)
    }

    /// Renews `lease` for `ttl` from now. `false` means it was lost
    /// (another lease holds the key, or it was released): stop the work and
    /// drop the lease.
    ///
    /// # Errors
    ///
    /// `Error::InvalidParams` for a TTL under 1 ms; `Error::StoreBusy` or
    /// `Error::Internal` if the database operation fails. The lease may
    /// still be held then; renewing again tells.
    pub async fn renew_lease(&self, lease: &mut Lease, ttl: Duration) -> Result<bool> {
        ttl_millis(ttl)?;
        let started = Instant::now();
        let kept = dispatch!(self, backend => backend.lease_renew(lease, ttl).await)?;
        if kept {
            lease.ttl = ttl;
            lease.deadline = started + ttl;
        }
        Ok(kept)
    }

    /// Frees the key of `lease` at once, so another process can acquire it
    /// without waiting for the TTL. A no-op when the lease was lost.
    ///
    /// # Errors
    ///
    /// `Error::StoreBusy` or `Error::Internal` if the database operation
    /// fails (the lease then lapses after its TTL).
    pub async fn release_lease(&self, lease: Lease) -> Result<()> {
        dispatch!(self, backend => backend.lease_release(&lease).await)
    }

    /// Whether `lease` is still held: its key names it and its TTL has not
    /// passed by the store's clock. A read; it changes nothing.
    ///
    /// # Errors
    ///
    /// `Error::StoreBusy` or `Error::Internal` if the database read fails.
    pub async fn lease_is_held(&self, lease: &Lease) -> Result<bool> {
        dispatch!(self, backend => backend.lease_held(lease).await)
    }

    /// Test seam: an empty write transaction guarded by `lease`
    /// (`guard_lease`), committed only when the guard passes.
    ///
    /// # Errors
    ///
    /// `Error::LeaseLost` when the lease is no longer held.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn write_guarded_by_lease_for_tests(&self, lease: &Lease) -> Result<()> {
        dispatch!(self, backend => backend.write_guarded_by_lease_for_tests(lease).await)
    }

    /// Test seam: frees `lease` and acquires its key as a new holder (a
    /// higher token) for `lease`'s TTL in one step, so no other holder can
    /// acquire the key in between (a standby retrying it would otherwise
    /// race a release then an acquire). Takes the key as
    /// [`Self::acquire_lease`] would once `lease` no longer holds it; job
    /// scopes too, without the tenant job cap. `None` while another holder
    /// has the key.
    ///
    /// # Errors
    ///
    /// As [`Self::acquire_lease`] and [`Self::release_lease`].
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn take_lease_for_tests(&self, lease: &Lease) -> Result<Option<Lease>> {
        ttl_millis(lease.ttl())?;
        let new = Lease::new(lease.scope(), lease.key(), lease.ttl(), Instant::now());
        let token = dispatch!(self, backend => backend.lease_take_for_tests(lease, &new).await)?;
        Ok(token.map(|token| new.acquired(token)))
    }

    /// Test seam: every live non-tenant lease `(scope, key)` currently held on
    /// this store, sorted by `(scope, key)`. Used by cancel-safety tests to
    /// assert that no lease leaked after a job or runner was cancelled.
    ///
    /// # Errors
    ///
    /// `Error::StoreBusy` or `Error::Internal` if the database read fails.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn live_leases_for_tests(&self) -> Result<Vec<(String, String)>> {
        dispatch!(self, backend => backend.live_leases_for_tests().await)
    }
}

/// Whether `scope` is a job lease's (`job_repo`): capped per tenant, so it
/// renews only while unexpired.
pub(crate) fn is_job_scope(scope: &str) -> bool {
    scope.starts_with(crate::JOB_LEASE_SCOPE_PREFIX)
}

/// One key's state in `LocalLeases`: the holding lease (`None` once
/// released), the key's last token, and the holder's deadline.
struct LocalSlot {
    lease_id: Option<String>,
    token: u64,
    deadline: Instant,
}

/// `SQLite`'s leases: in this process, keyed by (`scope`, `key`). Shared by
/// every clone of the store. A released key keeps its slot, so its token
/// keeps increasing. Every method reads the clock only once it holds the
/// map's lock, so its expiry decisions follow the order the lock gives
/// (a call that waited on the lock judges expiry by the time it got it).
#[derive(Clone, Default)]
pub(crate) struct LocalLeases(Arc<Mutex<HashMap<(String, String), LocalSlot>>>);

impl LocalLeases {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(String, String), LocalSlot>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn slot(lease: &Lease) -> (String, String) {
        (lease.scope.clone(), lease.key.clone())
    }

    fn names(slot: &LocalSlot, lease: &Lease) -> bool {
        slot.lease_id.as_deref() == Some(lease.id.as_str()) && slot.token == lease.token
    }

    fn acquire(&self, lease: &Lease) -> Option<u64> {
        Self::acquire_in(&mut self.lock(), lease)
    }

    /// [`Self::acquire`], refused while `cap` live leases have a scope
    /// starting with `prefix`: counted under the map's lock, so no other
    /// acquire runs between the count and the acquire.
    pub(crate) fn acquire_capped(&self, lease: &Lease, prefix: &str, cap: u32) -> Option<u64> {
        self.acquire_capped_by(lease, |scope| scope.starts_with(prefix), cap)
    }

    /// [`Self::acquire`], refused while `cap` live leases have a scope
    /// `counted` accepts (a job class's scopes); counted under the map's
    /// lock as in [`Self::acquire_capped`].
    pub(crate) fn acquire_capped_by(
        &self,
        lease: &Lease,
        counted: impl Fn(&str) -> bool,
        cap: u32,
    ) -> Option<u64> {
        let mut leases = self.lock();
        let now = Instant::now();
        let live = leases
            .iter()
            .filter(|((scope, _), slot)| {
                counted(scope) && slot.lease_id.is_some() && slot.deadline > now
            })
            .count();
        if live >= usize::try_from(cap).unwrap_or(usize::MAX) {
            return None;
        }
        Self::acquire_in(&mut leases, lease)
    }

    fn acquire_in(leases: &mut HashMap<(String, String), LocalSlot>, lease: &Lease) -> Option<u64> {
        let now = Instant::now();
        let slot = leases.entry(Self::slot(lease)).or_insert(LocalSlot {
            lease_id: None,
            token: 0,
            deadline: now,
        });
        if slot.lease_id.is_some() && slot.deadline > now {
            return None;
        }
        slot.lease_id = Some(lease.id.clone());
        slot.token += 1;
        slot.deadline = now + lease.ttl;
        Some(slot.token)
    }

    /// Releases `old` and acquires `new`'s key under one hold of the map's
    /// lock (`Store::take_lease_for_tests`).
    #[cfg(any(test, feature = "test-support"))]
    fn take(&self, old: &Lease, new: &Lease) -> Option<u64> {
        let mut leases = self.lock();
        let now = Instant::now();
        if let Some(slot) = leases.get_mut(&Self::slot(old)) {
            if Self::names(slot, old) {
                slot.lease_id = None;
                slot.deadline = now;
            }
        }
        Self::acquire_in(&mut leases, new)
    }

    fn renew(&self, lease: &Lease, ttl: Duration) -> bool {
        let mut leases = self.lock();
        let now = Instant::now();
        match leases.get_mut(&Self::slot(lease)) {
            // A lapsed job lease left the tenant job cap's count
            // (`acquire_capped`): reviving it could put the tenant over.
            Some(slot) if is_job_scope(&lease.scope) && slot.deadline <= now => false,
            Some(slot) if Self::names(slot, lease) => {
                slot.deadline = now + ttl;
                true
            }
            _ => false,
        }
    }

    fn release(&self, lease: &Lease) {
        let mut leases = self.lock();
        let now = Instant::now();
        if let Some(slot) = leases.get_mut(&Self::slot(lease)) {
            if Self::names(slot, lease) {
                slot.lease_id = None;
                slot.deadline = now;
            }
        }
    }

    /// Frees (`scope`, `key`) while lease `id` holds it, whatever its token.
    pub(crate) fn release_by_id(&self, scope: &str, key: &str, id: &str) {
        let mut leases = self.lock();
        let now = Instant::now();
        if let Some(slot) = leases.get_mut(&(scope.to_owned(), key.to_owned())) {
            if slot.lease_id.as_deref() == Some(id) {
                slot.lease_id = None;
                slot.deadline = now;
            }
        }
    }

    /// Drops the key's slot while it names `lease`; see
    /// `SqliteStore::retire_lease`.
    fn retire(&self, lease: &Lease) {
        let mut leases = self.lock();
        let slot = Self::slot(lease);
        if leases.get(&slot).is_some_and(|s| Self::names(s, lease)) {
            leases.remove(&slot);
        }
    }

    /// The time until the earliest job lease lapses; zero for one that
    /// lapsed at or after `lapsed_since` and was not released.
    pub(crate) fn next_job_expiry_in(&self, lapsed_since: Instant) -> Option<Duration> {
        let leases = self.lock();
        let now = Instant::now();
        leases
            .iter()
            .filter(|((scope, _), slot)| {
                is_job_scope(scope)
                    && slot.lease_id.is_some()
                    && (slot.deadline > now || slot.deadline >= lapsed_since)
            })
            .map(|(_, slot)| slot.deadline.saturating_duration_since(now))
            .min()
    }

    fn is_held(&self, lease: &Lease) -> bool {
        let leases = self.lock();
        let now = Instant::now();
        leases
            .get(&Self::slot(lease))
            .is_some_and(|slot| Self::names(slot, lease) && slot.deadline > now)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn live_non_tenant(&self) -> Vec<(String, String)> {
        let leases = self.lock();
        let now = Instant::now();
        let mut live: Vec<(String, String)> = leases
            .iter()
            .filter(|((scope, _), slot)| {
                scope != TENANT_SCOPE && slot.lease_id.is_some() && slot.deadline > now
            })
            .map(|((scope, key), _)| (scope.clone(), key.clone()))
            .collect();
        live.sort();
        live
    }
}

impl crate::SqliteStore {
    // One process per database file: the leases live in this process.
    #[cfg_attr(
        not(any(test, feature = "test-support")),
        expect(clippy::unused_async, reason = "mirrors the Postgres lease")
    )]
    pub async fn lease_acquire(&self, lease: &Lease) -> Result<Option<u64>> {
        let token = self.leases.acquire(lease);
        #[cfg(any(test, feature = "test-support"))]
        if token.is_some() {
            crate::cancel_point::mark("store.lease_acquire.after").await;
        }
        Ok(token)
    }

    #[expect(clippy::unused_async, reason = "mirrors the Postgres lease")]
    pub async fn lease_renew(&self, lease: &Lease, ttl: Duration) -> Result<bool> {
        Ok(self.leases.renew(lease, ttl))
    }

    #[cfg_attr(
        not(any(test, feature = "test-support")),
        expect(clippy::unused_async, reason = "mirrors the Postgres lease")
    )]
    pub async fn lease_release(&self, lease: &Lease) -> Result<()> {
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.lease_release.before").await;
        self.leases.release(lease);
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.lease_release.after").await;
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    #[expect(clippy::unused_async, reason = "mirrors the Postgres lease")]
    pub async fn lease_take_for_tests(&self, old: &Lease, new: &Lease) -> Result<Option<u64>> {
        Ok(self.leases.take(old, new))
    }

    #[cfg_attr(
        not(any(test, feature = "test-support")),
        expect(clippy::unused_async, reason = "mirrors the Postgres lease")
    )]
    pub async fn lease_release_by_id(&self, scope: &str, key: &str, id: &str) -> Result<()> {
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.lease_release_by_id.before").await;
        self.leases.release_by_id(scope, key, id);
        #[cfg(any(test, feature = "test-support"))]
        crate::cancel_point::mark("store.lease_release_by_id.after").await;
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    #[expect(clippy::unused_async, reason = "mirrors the Postgres lease")]
    pub async fn live_leases_for_tests(&self) -> Result<Vec<(String, String)>> {
        Ok(self.leases.live_non_tenant())
    }

    #[expect(clippy::unused_async, reason = "mirrors the Postgres lease")]
    pub async fn lease_held(&self, lease: &Lease) -> Result<bool> {
        Ok(self.leases.is_held(lease))
    }

    /// Inside a write transaction: fails with `Error::LeaseLost` unless
    /// `lease` is still held. `SQLite` runs one writer at a time in one
    /// process, so the check holds for the transaction unless this process
    /// itself acquires the key after the lease lapsed, which a holder that
    /// renews at half TTL never lets happen.
    pub(crate) fn guard_lease(&self, lease: &Lease) -> Result<()> {
        if self.leases.is_held(lease) {
            Ok(())
        } else {
            Err(lease.lost())
        }
    }

    /// After a write guarded by `lease` committed: forgets the key, for
    /// work whose key is never used again (as Postgres `retire_lease`).
    pub(crate) fn retire_lease(&self, lease: &Lease) {
        self.leases.retire(lease);
    }

    // A lost lease fails before the transaction opens, so the paused-clock
    // tests never wait on a pool timer.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn write_guarded_by_lease_for_tests(&self, lease: &Lease) -> Result<()> {
        self.guard_lease(lease)?;
        let tx = self
            .write_pool()
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
        self.guard_lease(lease)?;
        tx.commit()
            .await
            .map_err(|e| Error::Internal(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn store() -> (Store, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.db")).await.unwrap();
        (store, dir)
    }

    /// A store, then paused time: `SQLite` leases never reach the database,
    /// so no pool timer runs while the clock is moved by hand.
    async fn paused_store() -> (Store, tempfile::TempDir) {
        let opened = store().await;
        tokio::time::pause();
        opened
    }

    const TTL: Duration = Duration::from_secs(60);

    #[tokio::test]
    async fn one_holder_at_a_time_until_release_and_tokens_keep_rising() {
        let (store, _dir) = paused_store().await;
        let held = store.acquire_lease("scan", "", TTL).await.unwrap().unwrap();
        assert_eq!((held.scope(), held.key(), held.token()), ("scan", "", 1));
        assert!(store.lease_is_held(&held).await.unwrap());
        assert!(
            store
                .acquire_lease("scan", "", TTL)
                .await
                .unwrap()
                .is_none(),
            "not re-entrant, even in the holding process"
        );
        let other = store.acquire_lease("scan", "other", TTL).await.unwrap();
        assert_eq!(
            other.map(|l| l.token()),
            Some(1),
            "another key is other work with its own tokens"
        );
        assert!(store
            .clone()
            .acquire_lease("scan", "", TTL)
            .await
            .unwrap()
            .is_none());
        let first_id = held.lease_id().to_owned();
        store.release_lease(held).await.unwrap();
        let again = store
            .acquire_lease("scan", "", TTL)
            .await
            .unwrap()
            .expect("release frees the key at once");
        assert_eq!(again.token(), 2, "the token survives release");
        assert_ne!(again.lease_id(), first_id);
    }

    #[tokio::test]
    async fn expiry_hands_over_with_a_higher_token_and_fences_the_old_holder() {
        let (store, _dir) = paused_store().await;
        let mut old = store.acquire_lease("scan", "", TTL).await.unwrap().unwrap();
        tokio::time::advance(TTL / 2).await;
        assert!(store
            .acquire_lease("scan", "", TTL)
            .await
            .unwrap()
            .is_none());
        tokio::time::advance(TTL).await;
        assert_eq!(old.remaining(), Duration::ZERO);
        assert!(
            !store.lease_is_held(&old).await.unwrap(),
            "a lapsed lease is not held"
        );
        assert!(
            matches!(
                store.write_guarded_by_lease_for_tests(&old).await,
                Err(Error::LeaseLost(_))
            ),
            "a stale holder's guarded write fails even before a takeover"
        );
        let mut new = store.acquire_lease("scan", "", TTL).await.unwrap().unwrap();
        assert!(new.token() > old.token());
        assert!(!store.renew_lease(&mut old, TTL).await.unwrap(), "lost");
        assert!(matches!(
            store.write_guarded_by_lease_for_tests(&old).await,
            Err(Error::LeaseLost(_))
        ));
        store.release_lease(old).await.unwrap();
        assert!(
            store.renew_lease(&mut new, TTL).await.unwrap(),
            "the old holder's release leaves the new lease"
        );
    }

    #[tokio::test]
    async fn renewal_extends_the_lease() {
        let (store, _dir) = paused_store().await;
        let mut held = store.acquire_lease("scan", "", TTL).await.unwrap().unwrap();
        tokio::time::advance(TTL * 3 / 4).await;
        assert!(held.needs_renewal());
        assert!(store.renew_lease(&mut held, TTL * 2).await.unwrap());
        assert_eq!(held.ttl(), TTL * 2);
        assert!(!held.needs_renewal());
        tokio::time::advance(TTL * 3 / 2).await;
        assert!(
            store
                .acquire_lease("scan", "", TTL)
                .await
                .unwrap()
                .is_none(),
            "renewed past the first TTL"
        );
        // Lapsed but untaken: still this lease, so it renews (same token).
        tokio::time::advance(TTL * 2).await;
        assert!(store.renew_lease(&mut held, TTL).await.unwrap());
        assert_eq!(held.token(), 1);
        assert!(store.lease_is_held(&held).await.unwrap());
        assert!(store
            .acquire_lease("scan", "", TTL)
            .await
            .unwrap()
            .is_none());
    }

    /// Every acquirer is spawned before any is awaited and all wait at one
    /// barrier, on several worker threads, so they contend for the lease
    /// table's lock together.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_acquirers_get_one_lease() {
        let (store, _dir) = store().await;
        let start = std::sync::Arc::new(tokio::sync::Barrier::new(16));
        let tries: Vec<_> = (0..16)
            .map(|_| {
                let s = store.clone();
                let start = std::sync::Arc::clone(&start);
                tokio::spawn(async move {
                    start.wait().await;
                    s.acquire_lease("scan", "", TTL).await.unwrap()
                })
            })
            .collect();
        let mut won = Vec::new();
        for t in tries {
            won.extend(t.await.unwrap());
        }
        assert_eq!(won.len(), 1);
        store
            .write_guarded_by_lease_for_tests(&won[0])
            .await
            .unwrap();
    }

    /// A job lease renewal that waits on the lease map's lock must judge
    /// expiry by the time it holds the lock: the lease may lapse, and its
    /// cap slot go to another job, while it waits.
    #[test]
    fn a_job_renewal_waiting_on_the_lock_does_not_revive_a_lapsed_lease() {
        let ttl = Duration::from_millis(200);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let _entered = rt.enter();
        let leases = LocalLeases::default();
        let fresh = Lease::new("job.test.a", "", ttl, Instant::now());
        let token = leases
            .acquire_capped(&fresh, crate::JOB_LEASE_SCOPE_PREFIX, 1)
            .unwrap();
        let late = fresh.acquired(token);
        let held = leases.lock();
        let renewer = {
            let leases = leases.clone();
            let late = late.identity();
            std::thread::spawn(move || leases.renew(&late, Duration::from_secs(60)))
        };
        // timing-guard: the renewer must be parked on the lock (clock already read) and the TTL must lapse; neither has an event
        std::thread::sleep(ttl * 2);
        let mut held = held;
        let other = Lease::new("job.test.b", "", Duration::from_secs(60), Instant::now());
        let live = held
            .iter()
            .filter(|((scope, _), slot)| {
                is_job_scope(scope) && slot.lease_id.is_some() && slot.deadline > Instant::now()
            })
            .count();
        assert_eq!(live, 0, "the lapsed lease left the cap's count");
        assert!(LocalLeases::acquire_in(&mut held, &other).is_some());
        drop(held);
        assert!(
            !renewer.join().unwrap(),
            "the lapsed job lease stays lapsed, or the tenant holds two at cap 1"
        );
    }

    /// The `LeaseLoss` seam's take frees the held lease and acquires its key
    /// as a new holder under one hold of the lease map's lock; a lost lease
    /// whose key another holder has takes nothing.
    #[tokio::test]
    async fn a_test_take_hands_the_key_to_a_new_holder_in_one_step() {
        let (store, _dir) = paused_store().await;
        let held = store.acquire_lease("scan", "", TTL).await.unwrap().unwrap();
        let taken = store.take_lease_for_tests(&held).await.unwrap().unwrap();
        assert_eq!(taken.token(), held.token() + 1);
        assert_eq!(taken.ttl(), held.ttl());
        assert_ne!(taken.lease_id(), held.lease_id());
        assert!(!store.lease_is_held(&held).await.unwrap(), "lost");
        assert!(store.lease_is_held(&taken).await.unwrap());
        assert!(store
            .acquire_lease("scan", "", TTL)
            .await
            .unwrap()
            .is_none());
        assert!(
            store.take_lease_for_tests(&held).await.unwrap().is_none(),
            "a lost lease cannot take the key from its new holder"
        );
        let job = store
            .acquire_job_lease("sweep", "k", TTL, 1)
            .await
            .unwrap()
            .unwrap();
        let job_taken = store.take_lease_for_tests(&job).await.unwrap().unwrap();
        assert_eq!(job_taken.scope(), job.scope());
        assert!(job_taken.token() > job.token());
    }

    #[tokio::test]
    async fn rejects_an_empty_scope_or_zero_ttl() {
        let (store, _dir) = store().await;
        assert!(matches!(
            store.acquire_lease("", "", TTL).await,
            Err(Error::InvalidParams(_))
        ));
        assert!(matches!(
            store.acquire_lease("scan", "", Duration::ZERO).await,
            Err(Error::InvalidParams(_))
        ));
        assert!(
            matches!(
                store.acquire_lease(TENANT_SCOPE, "", TTL).await,
                Err(Error::InvalidParams(_))
            ),
            "only the tenant claim takes the tenant lease"
        );
        let mut held = store.acquire_lease("scan", "", TTL).await.unwrap().unwrap();
        assert!(matches!(
            store.renew_lease(&mut held, Duration::ZERO).await,
            Err(Error::InvalidParams(_))
        ));
    }
}
