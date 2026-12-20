//! Per-connection deadlines for [`crate::http::serve`].
//!
//! hyper's own header-read timer also runs while a keep-alive connection
//! sits idle between requests, so it cannot keep an idle connection open
//! longer than it lets a slow client take over a request head. Behind a
//! load balancer that reuses idle connections for up to 60 s, a 10 s idle
//! close makes it send requests to a socket the server just closed, and it
//! answers those with 502. So hyper's timer is off and each connection is
//! watched here instead, through three phases:
//!
//! - **idle** (no request in progress, including a new connection): closes
//!   after [`ConnLimits::keep_alive_idle`];
//! - **head** (the first byte of a request has arrived): the head must be
//!   in within [`ConnLimits::header_read_timeout`] of that byte;
//! - **busy** (the handler is running): no deadline here; the handler
//!   bounds its own body reads and provider calls.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::ConnLimits;

#[derive(Debug, Clone, Copy)]
enum Phase {
    Idle(Instant),
    Head(Instant),
    Busy,
}

/// One connection's phase and deadline.
#[derive(Debug)]
pub(crate) struct ConnWatch {
    phase: Mutex<Phase>,
    changed: Notify,
    limits: ConnLimits,
}

impl ConnWatch {
    pub(crate) fn new(limits: ConnLimits) -> Arc<Self> {
        Arc::new(Self {
            phase: Mutex::new(Phase::Idle(Instant::now() + limits.keep_alive_idle)),
            changed: Notify::new(),
            limits,
        })
    }

    fn set(&self, update: impl FnOnce(Phase) -> Option<Phase>) {
        let mut phase = self.phase.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(next) = update(*phase) {
            *phase = next;
            drop(phase);
            self.changed.notify_one();
        }
    }

    /// Bytes arrived: an idle connection starts a request head.
    fn bytes_arrived(&self) {
        let deadline = Instant::now() + self.limits.header_read_timeout;
        self.set(|phase| matches!(phase, Phase::Idle(_)).then_some(Phase::Head(deadline)));
    }

    /// The handler started on a request.
    pub(crate) fn request_started(&self) {
        self.set(|_| Some(Phase::Busy));
    }

    /// The handler answered; the connection is idle until the next request.
    pub(crate) fn request_finished(&self) {
        let deadline = Instant::now() + self.limits.keep_alive_idle;
        self.set(|_| Some(Phase::Idle(deadline)));
    }

    fn deadline(&self) -> Option<Instant> {
        match *self.phase.lock().unwrap_or_else(PoisonError::into_inner) {
            Phase::Idle(at) | Phase::Head(at) => Some(at),
            Phase::Busy => None,
        }
    }

    /// Resolves once the current phase's deadline passes.
    pub(crate) async fn expired(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.deadline() {
                None => changed.await,
                Some(at) if at <= Instant::now() => return,
                Some(at) => {
                    tokio::select! {
                        () = tokio::time::sleep_until(at) => {}
                        () = changed => {}
                    }
                }
            }
        }
    }
}

/// A connection's stream that reports arriving bytes to its [`ConnWatch`].
pub(crate) struct Watched<S> {
    inner: S,
    watch: Arc<ConnWatch>,
}

impl<S> Watched<S> {
    pub(crate) fn new(inner: S, watch: Arc<ConnWatch>) -> Self {
        Self { inner, watch }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Watched<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        if buf.filled().len() > before {
            self.watch.bytes_arrived();
        }
        polled
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Watched<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn limits() -> ConnLimits {
        ConnLimits {
            keep_alive_idle: Duration::from_secs(75),
            header_read_timeout: Duration::from_secs(10),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn phases_set_the_deadline() {
        let start = Instant::now();
        let watch = ConnWatch::new(limits());
        assert_eq!(watch.deadline(), Some(start + Duration::from_secs(75)));
        watch.bytes_arrived();
        assert_eq!(watch.deadline(), Some(start + Duration::from_secs(10)));
        // More bytes of the same head do not extend it.
        tokio::time::advance(Duration::from_secs(5)).await;
        watch.bytes_arrived();
        assert_eq!(watch.deadline(), Some(start + Duration::from_secs(10)));
        watch.request_started();
        assert_eq!(watch.deadline(), None);
        // Bytes while busy (a pipelined request) leave it busy.
        watch.bytes_arrived();
        assert_eq!(watch.deadline(), None);
        watch.request_finished();
        assert_eq!(
            watch.deadline(),
            Some(Instant::now() + Duration::from_secs(75))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_connection_never_expires_and_an_idle_one_does() {
        let watch = ConnWatch::new(limits());
        watch.request_started();
        let expired = watch.expired();
        tokio::pin!(expired);
        // fixed-deadline: allow — paused clock; an hour of a running handler.
        let held = tokio::time::timeout(Duration::from_secs(3600), expired.as_mut()).await;
        assert!(held.is_err(), "a busy connection expired");
        watch.request_finished();
        let at = Instant::now() + Duration::from_secs(75);
        expired.await;
        assert_eq!(Instant::now(), at);
    }
}
