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
//!
//! One socket read can carry the end of one request and the start of the
//! next, which hyper then holds in its buffer: no later read marks that
//! head's start. So the watch follows the request framing in the bytes it
//! sees ([`Framing`]: head, then a `Content-Length` body) and, when a
//! request is answered with part of the next head already read, gives it
//! the head deadline rather than the idle one. A body it cannot follow (a
//! chunked one) stops the tracking for the connection, which then keeps
//! the idle deadline, as a load balancer's connections need. A client that
//! sent a chunked request can then hold the connection for at most
//! `keep_alive_idle` plus `header_read_timeout` without a complete head.
//!
//! The deadline after a request starts when the handler returns, before
//! the response is written. So with a pipelined partial head the client
//! has `header_read_timeout`, not `keep_alive_idle`, to read a long
//! response; the account API's responses are small.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::ConnLimits;

/// Longest request head the tracking follows. hyper accepts longer ones
/// (about 400 KiB); past this the tracking gives up ([`Framing::Lost`]).
const MAX_HEAD: usize = 64 * 1024;
/// Stand-in deadline for an `Instant` addition that would overflow.
const FAR: Duration = Duration::from_secs(365 * 24 * 3600);

/// `now + after`, saturating far in the future instead of panicking.
fn deadline_after(after: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(after).unwrap_or_else(|| now + FAR)
}

/// Where the bytes read so far leave the request stream.
#[derive(Debug, PartialEq, Eq)]
enum Framing {
    /// Inside a request head (its bytes so far; empty between requests).
    Head(Vec<u8>),
    /// Inside a `Content-Length` body, with this many bytes left.
    Body(u64),
    /// A body or head this does not follow; nothing later counts as a head.
    Lost,
}

impl Framing {
    fn feed(&mut self, mut bytes: &[u8]) {
        while let Some((&byte, rest)) = bytes.split_first() {
            match self {
                Self::Lost => return,
                Self::Body(left) => {
                    let take = usize::try_from(*left).map_or(bytes.len(), |l| l.min(bytes.len()));
                    *left -= take as u64;
                    bytes = &bytes[take..];
                    if *left == 0 {
                        *self = Self::Head(Vec::new());
                    }
                }
                Self::Head(head) => {
                    bytes = rest;
                    // hyper skips empty lines before a request line.
                    if head.is_empty() && matches!(byte, b'\r' | b'\n') {
                        continue;
                    }
                    head.push(byte);
                    // httparse ends a line on CRLF or a bare LF.
                    if head.ends_with(b"\n\n") || head.ends_with(b"\n\r\n") {
                        *self = Self::after_head(head);
                    } else if head.len() > MAX_HEAD {
                        *self = Self::Lost;
                    }
                }
            }
        }
    }

    /// The framing after a complete head.
    fn after_head(head: &[u8]) -> Self {
        let mut length: Option<u64> = None;
        for line in head.split(|&b| b == b'\n').skip(1) {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let Some(colon) = line.iter().position(|&b| b == b':') else {
                continue;
            };
            let (name, value) = (line[..colon].trim_ascii(), &line[colon + 1..]);
            if name.eq_ignore_ascii_case(b"transfer-encoding") {
                return Self::Lost;
            }
            if name.eq_ignore_ascii_case(b"content-length") {
                // hyper accepts a comma list of equal values.
                let Ok(value) = std::str::from_utf8(value) else {
                    return Self::Lost;
                };
                for item in value.split(',') {
                    match (item.trim().parse::<u64>(), length) {
                        (Ok(n), None) => length = Some(n),
                        (Ok(n), Some(seen)) if n == seen => {}
                        _ => return Self::Lost,
                    }
                }
            }
        }
        match length {
            Some(n) if n > 0 => Self::Body(n),
            _ => Self::Head(Vec::new()),
        }
    }

    /// Part of a request head has been read.
    fn in_head(&self) -> bool {
        matches!(self, Self::Head(head) if !head.is_empty())
    }
}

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
    framing: Mutex<Framing>,
    changed: Notify,
    limits: ConnLimits,
}

impl ConnWatch {
    pub(crate) fn new(limits: ConnLimits) -> Arc<Self> {
        Arc::new(Self {
            phase: Mutex::new(Phase::Idle(deadline_after(limits.keep_alive_idle))),
            framing: Mutex::new(Framing::Head(Vec::new())),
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
    fn bytes_arrived(&self, bytes: &[u8]) {
        self.framing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .feed(bytes);
        let deadline = deadline_after(self.limits.header_read_timeout);
        self.set(|phase| matches!(phase, Phase::Idle(_)).then_some(Phase::Head(deadline)));
    }

    /// The handler started on a request.
    pub(crate) fn request_started(&self) {
        self.set(|_| Some(Phase::Busy));
    }

    /// The handler answered; the connection is idle until the next
    /// request, or already inside its head when part of it was read.
    pub(crate) fn request_finished(&self) {
        let in_head = self
            .framing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .in_head();
        let next = if in_head {
            Phase::Head(deadline_after(self.limits.header_read_timeout))
        } else {
            Phase::Idle(deadline_after(self.limits.keep_alive_idle))
        };
        self.set(|_| Some(next));
    }

    fn deadline(&self) -> Option<Instant> {
        let phase = *self.phase.lock().unwrap_or_else(PoisonError::into_inner);
        match phase {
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
            self.watch.bytes_arrived(&buf.filled()[before..]);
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
        watch.bytes_arrived(b"GET / HTTP/1.1\r\n");
        assert_eq!(watch.deadline(), Some(start + Duration::from_secs(10)));
        // More bytes of the same head do not extend it.
        tokio::time::advance(Duration::from_secs(5)).await;
        watch.bytes_arrived(b"Host: a\r\n\r\n");
        assert_eq!(watch.deadline(), Some(start + Duration::from_secs(10)));
        watch.request_started();
        assert_eq!(watch.deadline(), None);
        // Bytes while busy (a whole pipelined request) leave it busy.
        watch.bytes_arrived(b"GET /b HTTP/1.1\r\n\r\n");
        assert_eq!(watch.deadline(), None);
        watch.request_finished();
        assert_eq!(
            watch.deadline(),
            // fixed-deadline: allow — paused clock; the expected keep_alive_idle deadline, not a wait.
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
        // fixed-deadline: allow — paused clock; the expected keep_alive_idle deadline, not a wait.
        let at = Instant::now() + Duration::from_secs(75);
        expired.await;
        assert_eq!(Instant::now(), at);
    }

    fn fed(chunks: &[&[u8]]) -> Framing {
        let mut framing = Framing::Head(Vec::new());
        for chunk in chunks {
            framing.feed(chunk);
        }
        framing
    }

    #[test]
    fn framing_follows_heads_and_content_length_bodies() {
        let get = b"GET /a HTTP/1.1\r\nHost: x\r\n\r\n".as_slice();
        assert_eq!(fed(&[get]), Framing::Head(Vec::new()));
        assert!(!fed(&[get]).in_head());
        // A whole request and half the next, in one read.
        assert!(fed(&[get, b"GET /b HTTP/1.1\r\nHo"]).in_head());
        // A body, split across reads, is not a head.
        let post = b"POST /a HTTP/1.1\r\ncontent-length: 5\r\n\r\nhel".as_slice();
        assert_eq!(fed(&[post]), Framing::Body(2));
        assert_eq!(fed(&[post, b"lo"]), Framing::Head(Vec::new()));
        assert!(fed(&[post, b"loGET"]).in_head());
        // Empty lines before a request line are skipped.
        assert!(!fed(&[get, b"\r\n"]).in_head());
    }

    #[test]
    fn framing_ends_heads_on_bare_lf_too() {
        let lf = b"GET /a HTTP/1.1\nHost: x\n\n".as_slice();
        assert_eq!(fed(&[lf]), Framing::Head(Vec::new()));
        let mixed = b"GET /a HTTP/1.1\r\nHost: x\n\r\n".as_slice();
        assert_eq!(fed(&[mixed]), Framing::Head(Vec::new()));
        let lf_post = b"POST /a HTTP/1.1\nContent-Length: 2\n\nhi".as_slice();
        assert_eq!(fed(&[lf_post]), Framing::Head(Vec::new()));
        assert!(fed(&[lf, b"GET /b"]).in_head());
    }

    #[test]
    fn framing_reads_header_bytes_and_repeated_lengths_like_hyper() {
        // A non-UTF-8 header value does not stop the tracking.
        let latin1 = b"POST /a HTTP/1.1\r\nX-Name: caf\xe9\r\nContent-Length: 2\r\n\r\n";
        assert_eq!(fed(&[latin1.as_slice()]), Framing::Body(2));
        // hyper accepts a list of equal lengths.
        let listed = b"POST /a HTTP/1.1\r\nContent-Length: 3, 3\r\n\r\n".as_slice();
        assert_eq!(fed(&[listed]), Framing::Body(3));
        let unequal = b"POST /a HTTP/1.1\r\nContent-Length: 3, 4\r\n\r\n".as_slice();
        assert_eq!(fed(&[unequal]), Framing::Lost);
    }

    #[test]
    fn framing_gives_up_on_bodies_it_cannot_follow() {
        let chunked = b"POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n5\r\n".as_slice();
        assert_eq!(fed(&[chunked]), Framing::Lost);
        assert!(!fed(&[chunked, b"GET /b"]).in_head());
        let conflicting = b"POST /a HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n";
        assert_eq!(fed(&[conflicting.as_slice()]), Framing::Lost);
        assert_eq!(fed(&[&vec![b'a'; MAX_HEAD + 1]]), Framing::Lost);
    }

    #[tokio::test(start_paused = true)]
    async fn huge_limits_do_not_overflow() {
        let watch = ConnWatch::new(ConnLimits {
            keep_alive_idle: Duration::MAX,
            header_read_timeout: Duration::MAX,
        });
        watch.bytes_arrived(b"G");
        watch.request_started();
        watch.request_finished();
        assert!(watch.deadline().is_some());
    }
}
