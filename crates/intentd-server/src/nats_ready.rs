//! NATS-aware readiness for `GET /ready` (P0 §7.2).
//!
//! A process whose NATS link is down fails `GET /ready` (`503`) only while
//! it holds no tenant lease (the listener checks; a holder serves its own
//! tenants without NATS and is never made unready) and both hold:
//! - the link has been down continuously for [`NATS_UNREADY_GRACE`], so a
//!   brief blip never takes the process out of rotation; and
//! - another live process reports a healthy NATS link, so a cluster-wide
//!   NATS outage never fails every process (the holder keeps serving its
//!   clients directly, without NATS).
//!
//! `GET /health` reports the raw link state at once.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use intent_core::BoxFuture;
use tokio::sync::watch;
use tokio::time::Instant;

/// How long the NATS link must stay down before `GET /ready` may fail.
/// Matches `intentd-router`'s default drain grace.
pub const NATS_UNREADY_GRACE: Duration = Duration::from_secs(5);

/// Longest `GET /ready` waits for [`OtherHealthyProbe`]; past it the process
/// stays ready (a slow database must not fail readiness probes).
pub const OTHER_HEALTHY_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Whether another live process reports a healthy NATS link.
pub type OtherHealthyProbe = Arc<dyn Fn() -> BoxFuture<'static, bool> + Send + Sync>;

/// NATS link state as `GET /health` reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatsState {
    Connected,
    Disconnected,
}

impl NatsState {
    /// The `nats` value in `GET /health`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::Disconnected => "disconnected",
        }
    }
}

/// Tracks the NATS link's state and how long it has been down.
#[derive(Clone)]
pub struct NatsReadiness {
    link: watch::Receiver<bool>,
    down_since: Arc<Mutex<Option<Instant>>>,
    grace: Duration,
    other_healthy: OtherHealthyProbe,
}

impl NatsReadiness {
    /// Watch `link` (the NATS link's connected state) and use
    /// `other_healthy` to tell a single-process loss from a cluster-wide
    /// outage. Spawns a task recording each transition; it ends with the
    /// link.
    #[must_use]
    pub fn new(
        link: watch::Receiver<bool>,
        grace: Duration,
        other_healthy: OtherHealthyProbe,
    ) -> Self {
        let down_since = Arc::new(Mutex::new((!*link.borrow()).then(Instant::now)));
        let mut watcher = link.clone();
        let record = Arc::downgrade(&down_since);
        tokio::spawn(async move {
            while watcher.changed().await.is_ok() {
                let up = *watcher.borrow_and_update();
                let Some(record) = record.upgrade() else {
                    return;
                };
                let mut since = record
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if up {
                    *since = None;
                } else if since.is_none() {
                    *since = Some(Instant::now());
                }
            }
        });
        Self {
            link,
            down_since,
            grace,
            other_healthy,
        }
    }

    /// The link's current state.
    #[must_use]
    pub fn state(&self) -> NatsState {
        if *self.link.borrow() {
            NatsState::Connected
        } else {
            NatsState::Disconnected
        }
    }

    /// Whether `GET /ready` should fail: the link has been down for the
    /// grace and another live process reports NATS healthy.
    pub async fn unready(&self) -> bool {
        if *self.link.borrow() {
            return false;
        }
        // The watcher task may not have recorded this disconnect yet: count
        // from now, which only delays the 503.
        let since = *self
            .down_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(Instant::now);
        if since.elapsed() < self.grace {
            return false;
        }
        // A slow or failed probe keeps the process ready: never blackhole.
        tokio::time::timeout(OTHER_HEALTHY_PROBE_TIMEOUT, (self.other_healthy)())
            .await
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn probe(flag: &Arc<AtomicBool>) -> OtherHealthyProbe {
        let flag = flag.clone();
        Arc::new(move || {
            let v = flag.load(Ordering::SeqCst);
            Box::pin(async move { v })
        })
    }

    async fn settle() {
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unready_only_after_grace_and_while_another_process_is_healthy() {
        let (tx, rx) = watch::channel(true);
        let other = Arc::new(AtomicBool::new(true));
        let ready = NatsReadiness::new(rx, NATS_UNREADY_GRACE, probe(&other));
        assert_eq!(ready.state(), NatsState::Connected);
        assert!(!ready.unready().await);

        tx.send_replace(false);
        settle().await;
        assert_eq!(ready.state(), NatsState::Disconnected);
        // A blip shorter than the grace keeps the process ready.
        tokio::time::advance(NATS_UNREADY_GRACE.saturating_sub(Duration::from_millis(1))).await;
        assert!(!ready.unready().await);
        tx.send_replace(true);
        settle().await;
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(!ready.unready().await);

        // Down past the grace with another healthy process: unready.
        tx.send_replace(false);
        settle().await;
        tokio::time::advance(NATS_UNREADY_GRACE).await;
        assert!(ready.unready().await);
        // Cluster-wide outage (no other healthy process): stays ready.
        other.store(false, Ordering::SeqCst);
        assert!(!ready.unready().await);
        // Recovery is immediate.
        other.store(true, Ordering::SeqCst);
        tx.send_replace(true);
        settle().await;
        assert!(!ready.unready().await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_probe_that_never_answers_keeps_the_process_ready() {
        let (_tx, rx) = watch::channel(false);
        let hung: OtherHealthyProbe = Arc::new(|| Box::pin(std::future::pending()));
        let ready = NatsReadiness::new(rx, Duration::ZERO, hung);
        // Paused clock: the timeout fires as soon as the probe parks.
        assert!(!ready.unready().await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_link_down_at_start_counts_from_start() {
        let (_tx, rx) = watch::channel(false);
        let other = Arc::new(AtomicBool::new(true));
        let ready = NatsReadiness::new(rx, NATS_UNREADY_GRACE, probe(&other));
        assert!(!ready.unready().await);
        tokio::time::advance(NATS_UNREADY_GRACE).await;
        assert!(ready.unready().await);
    }
}
