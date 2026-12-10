//! Guest connection seats shared by every process of an orchestrator
//! tenant (`sharing.maxConnectionsPerGuest`, `sharing.maxGuestConnections`).
//!
//! The desktop daemon is one process on `SQLite` and counts its guest
//! connections in memory (intent-transport `GuestRegistry`); these methods
//! are for an orchestrator tenant, whose owner and replicas each admit
//! guests. A seat is one `guest_connection` row:
//! - [`Store::admit_guest_seat`] admits under both caps atomically across
//!   processes, or refuses;
//! - the admitting listener (its `holder` id) renews the seats of its open
//!   connections with [`Store::renew_guest_seats`], and gives them back with
//!   [`Store::release_guest_seat`] / [`Store::release_guest_seats`];
//! - a seat its holder stopped renewing (a crashed or partitioned process)
//!   stops counting once its expiry passes, by the database clock.
//!
//! On `SQLite` each method fails: nothing there shares seats.

use std::time::Duration;

use intent_core::{Error, PrincipalId, Result};

use crate::Store;

/// The caps an admission checks; `0` = unlimited (as the settings say).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GuestSeatCaps {
    /// `sharing.maxConnectionsPerGuest`: one principal's seats.
    pub per_guest: u32,
    /// `sharing.maxGuestConnections`: the tenant's seats.
    pub total: u32,
}

impl GuestSeatCaps {
    /// Whether one more seat would pass a cap, given the live seats of the
    /// principal (`per_guest`) and of the tenant (`total`).
    #[must_use]
    pub fn full(self, per_guest: u64, total: u64) -> bool {
        (self.total != 0 && total >= u64::from(self.total))
            || (self.per_guest != 0 && per_guest >= u64::from(self.per_guest))
    }
}

/// `ttl` in whole milliseconds, at least 1, for the database interval.
#[cfg(any(feature = "postgres", test))]
pub(crate) fn ttl_ms(ttl: Duration) -> i64 {
    i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX).max(1)
}

fn no_seats_on_sqlite() -> Error {
    Error::Internal("guest seats are shared only by an orchestrator tenant (Postgres)".into())
}

impl Store {
    /// Whether this store shares guest seats across processes (an
    /// orchestrator tenant's Postgres store); `false` on `SQLite`.
    #[must_use]
    pub fn shares_guest_seats(&self) -> bool {
        match &self.backend {
            crate::Backend::Sqlite(_) => false,
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(_) => true,
        }
    }

    /// Admit one guest connection of `principal` for `holder` under `caps`:
    /// its seat id, or `None` when a cap is spent. The seat lives `ttl` past
    /// now (database clock) unless renewed.
    ///
    /// # Errors
    /// On `SQLite`; a database failure or a fenced owner write.
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "awaits only on the Postgres backend")
    )]
    pub async fn admit_guest_seat(
        &self,
        holder: &str,
        principal: &PrincipalId,
        caps: GuestSeatCaps,
        ttl: Duration,
    ) -> Result<Option<String>> {
        match &self.backend {
            crate::Backend::Sqlite(_) => {
                let _ = (holder, principal, caps, ttl);
                Err(no_seats_on_sqlite())
            }
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(pg) => {
                crate::postgres::boxed_call(|| pg.admit_guest_seat(holder, principal, caps, ttl))
                    .await
            }
        }
    }

    /// Push the expiry of `holder`'s live seats among `seats` to `ttl` past
    /// now (database clock); the ids renewed. A seat that already expired
    /// (or was swept, or released) is not renewed: the holder must stop
    /// serving its connection. A seat not listed (its connection closed,
    /// whatever became of its release) is left to expire.
    ///
    /// # Errors
    /// As [`Self::admit_guest_seat`].
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "awaits only on the Postgres backend")
    )]
    pub async fn renew_guest_seats(
        &self,
        holder: &str,
        seats: &[String],
        ttl: Duration,
    ) -> Result<Vec<String>> {
        match &self.backend {
            crate::Backend::Sqlite(_) => {
                let _ = (holder, seats, ttl);
                Err(no_seats_on_sqlite())
            }
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(pg) => {
                crate::postgres::boxed_call(|| pg.renew_guest_seats(holder, seats, ttl)).await
            }
        }
    }

    /// Give back one of `holder`'s seats; whether it was still there.
    ///
    /// # Errors
    /// As [`Self::admit_guest_seat`].
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "awaits only on the Postgres backend")
    )]
    pub async fn release_guest_seat(&self, holder: &str, seat: &str) -> Result<bool> {
        match &self.backend {
            crate::Backend::Sqlite(_) => {
                let _ = (holder, seat);
                Err(no_seats_on_sqlite())
            }
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(pg) => {
                crate::postgres::boxed_call(|| pg.release_guest_seat(holder, seat)).await
            }
        }
    }

    /// Give back every seat of `holder` (its listener stops); the number
    /// released.
    ///
    /// # Errors
    /// As [`Self::admit_guest_seat`].
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "awaits only on the Postgres backend")
    )]
    pub async fn release_guest_seats(&self, holder: &str) -> Result<u64> {
        match &self.backend {
            crate::Backend::Sqlite(_) => {
                let _ = holder;
                Err(no_seats_on_sqlite())
            }
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(pg) => {
                crate::postgres::boxed_call(|| pg.release_guest_seats(holder)).await
            }
        }
    }

    /// The tenant's live (unexpired) seats, or `principal`'s.
    ///
    /// # Errors
    /// As [`Self::admit_guest_seat`].
    #[cfg_attr(
        not(feature = "postgres"),
        expect(clippy::unused_async, reason = "awaits only on the Postgres backend")
    )]
    pub async fn live_guest_seats(&self, principal: Option<&PrincipalId>) -> Result<u64> {
        match &self.backend {
            crate::Backend::Sqlite(_) => {
                let _ = principal;
                Err(no_seats_on_sqlite())
            }
            #[cfg(feature = "postgres")]
            crate::Backend::Postgres(pg) => {
                crate::postgres::boxed_call(|| pg.live_guest_seats(principal)).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caps_refuse_at_either_limit_and_zero_is_unlimited() {
        let caps = GuestSeatCaps {
            per_guest: 2,
            total: 3,
        };
        assert!(!caps.full(1, 2));
        assert!(caps.full(2, 2), "the guest's own cap");
        assert!(caps.full(0, 3), "the tenant's cap");
        let unlimited = GuestSeatCaps {
            per_guest: 0,
            total: 0,
        };
        assert!(!unlimited.full(u64::MAX, u64::MAX));
    }

    #[test]
    fn ttl_is_at_least_one_millisecond() {
        assert_eq!(ttl_ms(Duration::ZERO), 1);
        assert_eq!(ttl_ms(Duration::from_secs(60)), 60_000);
    }

    /// The desktop store shares no seats: every method refuses, so a
    /// caller can never mistake it for a cross-process count.
    #[tokio::test]
    async fn sqlite_shares_no_seats() {
        let store = Store::open_in_memory().await.unwrap();
        assert!(!store.shares_guest_seats());
        let principal = PrincipalId::new();
        let caps = GuestSeatCaps {
            per_guest: 1,
            total: 1,
        };
        let ttl = Duration::from_secs(1);
        assert!(store
            .admit_guest_seat("h", &principal, caps, ttl)
            .await
            .is_err());
        assert!(store.renew_guest_seats("h", &[], ttl).await.is_err());
        assert!(store.release_guest_seat("h", "s").await.is_err());
        assert!(store.release_guest_seats("h").await.is_err());
        assert!(store.live_guest_seats(None).await.is_err());
    }
}
