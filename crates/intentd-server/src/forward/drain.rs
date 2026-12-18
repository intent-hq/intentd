//! Clean close of the `/internal/forward` links a stopping process serves.
//!
//! A process that exits with peer links open leaves the replica unable to
//! tell an envelope the holder never read from one it ran: both end with the
//! link lost and no reply, which the replica must report as `holder-changed`
//! with an unknown outcome. Before exiting, the process drains its links
//! instead ([`PeerLinkDrain::drain`]). Each link then:
//!
//! 1. answers every new opening envelope (unary call, stream, channel or
//!    app-session open, reverse call) with [`ForwardReply::NotHolder`] without
//!    dispatching it;
//! 2. keeps writing the replies of what it already dispatched, until none is
//!    left or the grace ends;
//! 3. stops reading, then sends one [`ForwardReply::Goaway`] naming every
//!    envelope it read and may have dispatched but did not answer, and closes.
//!
//! The link is ordered, so the replica has every reply written before the
//! `Goaway`. A call still pending there that the `Goaway` does not name was
//! never read, so it never ran: the replica treats it as `NotHolder` and may
//! retry it. A named one keeps `holder-changed` / outcome unknown.
//!
//! [`ForwardReply::NotHolder`]: super::ForwardReply::NotHolder
//! [`ForwardReply::Goaway`]: super::ForwardReply::Goaway

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

/// How long a draining link waits for the replies of calls it already
/// dispatched before it names them in its `Goaway`. A process drains after
/// its tenants stopped, so their work was already cut off.
pub const PEER_LINK_DRAIN_GRACE: Duration = Duration::from_secs(2);

/// Extra time [`PeerLinkDrain::drain`] allows past the grace for the links to
/// write their `Goaway` and close.
const CLOSE_SLACK: Duration = Duration::from_secs(1);

/// Process-wide drain signal for the `/internal/forward` links it serves.
#[derive(Clone)]
pub struct PeerLinkDrain {
    inner: Arc<Inner>,
}

struct Inner {
    /// `Some(grace)` once draining began.
    state: watch::Sender<Option<Duration>>,
    /// Links still open.
    live: watch::Sender<usize>,
}

impl Default for PeerLinkDrain {
    fn default() -> Self {
        Self {
            inner: Arc::new(Inner {
                state: watch::Sender::new(None),
                live: watch::Sender::new(0),
            }),
        }
    }
}

impl std::fmt::Debug for PeerLinkDrain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerLinkDrain")
            .field("grace", &*self.inner.state.borrow())
            .field("live", &*self.inner.live.borrow())
            .finish()
    }
}

impl PeerLinkDrain {
    /// Begin draining every link, now and accepted later: from this call on
    /// no link dispatches a new envelope. Idempotent; the first grace wins.
    pub fn begin(&self, grace: Duration) {
        self.inner.state.send_if_modified(|state| {
            if state.is_some() {
                return false;
            }
            *state = Some(grace);
            true
        });
    }

    /// Whether draining began.
    #[must_use]
    pub fn is_draining(&self) -> bool {
        self.inner.state.borrow().is_some()
    }

    /// Begin draining with `grace` and wait until every link closed, for at
    /// most `grace` plus a short slack. Returns whether every link closed.
    pub async fn drain(&self, grace: Duration) -> bool {
        self.begin(grace);
        self.wait_closed(grace.saturating_add(CLOSE_SLACK)).await
    }

    /// Wait at most `budget` until every link closed.
    pub async fn wait_closed(&self, budget: Duration) -> bool {
        let mut live = self.inner.live.subscribe();
        tokio::time::timeout(budget, live.wait_for(|n| *n == 0))
            .await
            .is_ok_and(|r| r.is_ok())
    }

    /// Number of links still open.
    #[must_use]
    pub fn live_links(&self) -> usize {
        *self.inner.live.borrow()
    }

    /// Register one link: the returned handle counts it open until dropped.
    pub(crate) fn register(&self) -> LinkDrainHandle {
        self.inner.live.send_modify(|n| *n += 1);
        LinkDrainHandle {
            state: self.inner.state.subscribe(),
            drain: self.clone(),
        }
    }
}

/// One link's view of the [`PeerLinkDrain`].
pub(crate) struct LinkDrainHandle {
    state: watch::Receiver<Option<Duration>>,
    drain: PeerLinkDrain,
}

impl LinkDrainHandle {
    /// The grace once draining began.
    pub(crate) fn grace(&self) -> Option<Duration> {
        *self.state.borrow()
    }

    /// Resolve once draining began, with its grace.
    pub(crate) async fn began(&mut self) -> Duration {
        let began = self
            .state
            .wait_for(Option::is_some)
            .await
            .map(|grace| grace.unwrap_or(PEER_LINK_DRAIN_GRACE));
        match began {
            Ok(grace) => grace,
            // The sender lives in `self.drain`; this cannot close.
            Err(_) => std::future::pending().await,
        }
    }
}

impl Drop for LinkDrainHandle {
    fn drop(&mut self) {
        self.drain
            .inner
            .live
            .send_modify(|n| *n = n.saturating_sub(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn drain_waits_for_registered_links_and_counts_them() {
        let drain = PeerLinkDrain::default();
        assert!(!drain.is_draining());
        assert!(drain.wait_closed(Duration::ZERO).await, "no link is open");

        let mut link = drain.register();
        assert_eq!(drain.live_links(), 1);
        assert_eq!(link.grace(), None);

        drain.begin(Duration::from_millis(5));
        drain.begin(Duration::from_secs(9));
        assert!(drain.is_draining());
        assert_eq!(
            link.began().await,
            Duration::from_millis(5),
            "first grace wins"
        );
        assert!(
            !drain.wait_closed(Duration::ZERO).await,
            "a registered link is still open"
        );

        let waiting = tokio::spawn({
            let drain = drain.clone();
            async move { drain.drain(Duration::from_secs(60)).await }
        });
        drop(link);
        assert!(waiting.await.unwrap(), "drain returns once the link closed");
        assert_eq!(drain.live_links(), 0);
    }
}
