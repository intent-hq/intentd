//! The tenant's guest connection seats, kept in its store so the guest
//! connection caps hold across the owner and every replica
//! (`intent_store::Store::admit_guest_seat`).
//!
//! Each listener is one seat `holder` (a random id) and tracks the seats of
//! its open connections. Every third of the TTL it renews exactly those
//! seats, by id:
//! - a closed connection's seat leaves the set at once, so it is never
//!   renewed again and expires even if its `DELETE` was lost;
//! - a seat the renewal did not find (it expired and another process swept
//!   it) is lost now;
//! - each seat keeps a deadline on this process's monotonic clock: when the
//!   call that last set its expiry started, plus the TTL. The database set
//!   the expiry after that start, so the deadline is never later than the
//!   real expiry. A separate timer closes a connection a twelfth of the TTL
//!   before its seat's deadline, whatever the renewal is doing: a renewal
//!   stuck on an unanswering database cannot hold a connection past its
//!   seat. A late renewal that renewed a seat already closed gives it back.
//!
//! A lost seat closes its connection ([`intent_transport::SharedSeat`])
//! before another process can take the seat. A process that crashes stops
//! renewing too, and its seats stop counting once they expire.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use intent_core::PrincipalId;
use intent_store::{GuestSeatCaps, Store};
use intent_transport::{GuestConnectionLimits, SharedGuestSeats, SharedSeat};
use tokio::sync::watch;
use tokio::time::Instant;

/// How long a seat counts past its last renewal.
pub const GUEST_SEAT_TTL: Duration = Duration::from_secs(60);

/// A seat of an open connection.
struct Held {
    /// Before the seat's database expiry (see the module docs).
    deadline: Instant,
    /// Set to `true` to close the connection.
    signal: watch::Sender<bool>,
}

/// The seats of one listener, in the tenant's store.
pub struct StoreGuestSeats {
    store: Store,
    holder: String,
    ttl: Duration,
    held: Mutex<HashMap<String, Held>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl StoreGuestSeats {
    /// Seats in `store` for a new holder, renewed every `ttl / 3` from now
    /// until [`Self::stop`].
    #[must_use]
    pub fn start(store: Store, ttl: Duration) -> Arc<Self> {
        let seats = Arc::new(Self {
            store,
            holder: format!("listener-{}", uuid::Uuid::new_v4().simple()),
            ttl,
            held: Mutex::new(HashMap::new()),
            tasks: Mutex::new(Vec::new()),
        });
        let every = ttl / 3;
        let tasks = vec![
            tokio::spawn(renew(Arc::downgrade(&seats), every)),
            tokio::spawn(enforce(Arc::downgrade(&seats), every, ttl / 12)),
        ];
        *seats.tasks.lock().unwrap_or_else(PoisonError::into_inner) = tasks;
        seats
    }

    /// This listener's holder id.
    #[must_use]
    pub fn holder(&self) -> &str {
        &self.holder
    }

    /// Whether this process's claim on the tenant is fenced: its writes are
    /// refused on purpose then (a stop or a lost lease), so a refused seat
    /// write is expected, not a failure. The seats expire, and the fence
    /// closes the connections.
    fn fenced(&self) -> bool {
        self.store
            .tenant_fence()
            .is_some_and(|fence| fence.is_fenced())
    }

    fn held(&self) -> std::sync::MutexGuard<'_, HashMap<String, Held>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stop renewing, close what still holds a seat, and give back every
    /// seat this holder has. A failure is logged: the seats then expire.
    pub async fn stop(&self) {
        for task in self
            .tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
        {
            task.abort();
        }
        for (_, held) in self.held().drain() {
            held.signal.send_replace(true);
        }
        match self.store.release_guest_seats(&self.holder).await {
            Ok(released) => {
                tracing::debug!(holder = %self.holder, released, "gave back the listener's guest seats");
            }
            Err(error) if self.fenced() => tracing::debug!(
                holder = %self.holder,
                %error,
                "the fenced listener's guest seats expire"
            ),
            Err(error) => tracing::warn!(
                holder = %self.holder,
                %error,
                "could not give back the listener's guest seats; they expire"
            ),
        }
    }

    /// One renewal round: renew the open connections' seats by id. A listed
    /// seat it did not renew is gone (expired and swept, or released by a
    /// stop), so its connection closes now. A seat it renewed after its
    /// connection closed (the round ran long) is given back.
    async fn renew_once(&self) {
        let listed: Vec<String> = self.held().keys().cloned().collect();
        if listed.is_empty() {
            return;
        }
        let started = Instant::now();
        let renewed = match self
            .store
            .renew_guest_seats(&self.holder, &listed, self.ttl)
            .await
        {
            Ok(renewed) => renewed,
            Err(error) if self.fenced() => {
                tracing::debug!(holder = %self.holder, %error, "the fenced listener does not renew its guest seats");
                return;
            }
            Err(error) => {
                tracing::warn!(holder = %self.holder, %error, "could not renew the listener's guest seats");
                return;
            }
        };
        let mut stale = Vec::new();
        {
            let mut held = self.held();
            for seat in &renewed {
                match held.get_mut(seat) {
                    Some(held) => held.deadline = started + self.ttl,
                    None => stale.push(seat.clone()),
                }
            }
            for seat in listed.iter().filter(|seat| !renewed.contains(seat)) {
                if let Some(held) = held.remove(seat) {
                    tracing::warn!(holder = %self.holder, %seat, "a guest seat expired; closing its connection");
                    held.signal.send_replace(true);
                }
            }
        }
        for seat in stale {
            self.give_back(seat);
        }
    }

    /// Close every connection whose seat's deadline is within `margin` of
    /// now; the earliest deadline left, if any. Runs on its own timer, so a
    /// renewal stuck on the database cannot hold a connection past its seat.
    fn enforce_deadlines(&self, margin: Duration) -> Option<Instant> {
        let now = Instant::now();
        let mut held = self.held();
        held.retain(|seat, held| {
            if held.deadline > now + margin {
                return true;
            }
            tracing::warn!(
                holder = %self.holder,
                %seat,
                "a guest seat could not be renewed before it expires; closing its connection"
            );
            held.signal.send_replace(true);
            false
        });
        held.values().map(|held| held.deadline).min()
    }

    /// Delete one seat in the background; a failure leaves it to expire.
    fn give_back(&self, seat: String) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let store = self.store.clone();
        let holder = self.holder.clone();
        runtime.spawn(async move {
            if let Err(error) = store.release_guest_seat(&holder, &seat).await {
                if store.tenant_fence().is_some_and(|fence| fence.is_fenced()) {
                    tracing::debug!(%holder, %error, "a fenced listener's guest seat expires");
                } else {
                    tracing::warn!(%holder, %error, "could not give back a guest seat; it expires");
                }
            }
        });
    }
}

async fn renew(seats: std::sync::Weak<StoreGuestSeats>, every: Duration) {
    let mut ticks = tokio::time::interval(every);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticks.tick().await;
    loop {
        ticks.tick().await;
        let Some(seats) = seats.upgrade() else { return };
        seats.renew_once().await;
    }
}

/// Close connections at their seats' deadlines, whatever the renewal is
/// doing: wakes at the earliest deadline (less `margin`), or every `every`
/// to pick up new seats.
async fn enforce(seats: std::sync::Weak<StoreGuestSeats>, every: Duration, margin: Duration) {
    loop {
        let earliest = {
            let Some(seats) = seats.upgrade() else { return };
            seats.enforce_deadlines(margin)
        };
        let wake = Instant::now() + every;
        let wake = earliest.map_or(wake, |deadline| {
            wake.min(deadline.checked_sub(margin).unwrap_or(deadline))
        });
        tokio::time::sleep_until(wake).await;
    }
}

impl SharedGuestSeats for StoreGuestSeats {
    fn admit<'a>(
        &'a self,
        principal: &'a PrincipalId,
        limits: GuestConnectionLimits,
    ) -> Pin<Box<dyn Future<Output = Result<Option<SharedSeat>, String>> + Send + 'a>> {
        Box::pin(async move {
            let caps = GuestSeatCaps {
                per_guest: limits.max_connections_per_guest,
                total: limits.max_guest_connections,
            };
            let started = Instant::now();
            let Some(id) = self
                .store
                .admit_guest_seat(&self.holder, principal, caps, self.ttl)
                .await
                .map_err(|e| e.to_string())?
            else {
                return Ok(None);
            };
            let (signal, lost) = watch::channel(false);
            self.held().insert(
                id.clone(),
                Held {
                    deadline: started + self.ttl,
                    signal,
                },
            );
            Ok(Some(SharedSeat { id, lost }))
        })
    }

    fn release(&self, seat: String) {
        // Out of the renewal set at once: whatever becomes of the delete,
        // this seat is never renewed again.
        self.held().remove(&seat);
        self.give_back(seat);
    }
}

#[cfg(all(test, feature = "postgres"))]
mod tests;
