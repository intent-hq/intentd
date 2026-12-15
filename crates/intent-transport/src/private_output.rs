//! Final native writes retain the original immutable output owner. No fence is
//! held while a socket is Pending; readiness always re-enters admission.
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::{future::poll_fn, Sink};
use intent_core::repository_request::RepositoryPrivateOutput;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio_tungstenite::tungstenite::Message;

/// Write `frame` followed by `\n` using a single vectored write (`writev`)
/// without cross-frame buffering. Advancing `written` handles partial writes
/// and falls back to `poll_write` once only the trailing newline remains.
fn poll_write_frame_line_vectored<W: AsyncWrite + Unpin>(
    writer: &mut W,
    cx: &mut Context<'_>,
    frame: &[u8],
    written: usize,
) -> Poll<std::io::Result<usize>> {
    if written < frame.len() {
        let bufs = [
            std::io::IoSlice::new(&frame[written..]),
            std::io::IoSlice::new(b"\n"),
        ];
        std::pin::Pin::new(writer).poll_write_vectored(cx, &bufs)
    } else {
        std::pin::Pin::new(writer).poll_write(cx, b"\n")
    }
}

pub(crate) struct PrivateOutput(Arc<dyn RepositoryPrivateOutput>);

/// An item in the existing bounded native outbound lanes. Private items retain
/// their immutable producer owner instead of becoming ordinary JSON strings.
pub struct OutboundFrame(Frame);
enum Frame {
    Public(String),
    Private(PrivateOutput),
}

impl From<String> for OutboundFrame {
    fn from(text: String) -> Self {
        Self(Frame::Public(text))
    }
}
impl From<&str> for OutboundFrame {
    fn from(text: &str) -> Self {
        text.to_string().into()
    }
}
impl std::fmt::Debug for OutboundFrame {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutboundFrame")
            .field("private", &self.is_private())
            .field("bytes", &self.len())
            .finish()
    }
}
impl std::ops::Deref for OutboundFrame {
    type Target = str;
    fn deref(&self) -> &str {
        match &self.0 {
            Frame::Public(text) => text,
            Frame::Private(_) => panic!("private native output requires its admitted writer"),
        }
    }
}
impl OutboundFrame {
    pub(crate) fn private(owner: Arc<dyn RepositoryPrivateOutput>) -> Self {
        Self(Frame::Private(PrivateOutput::new(owner)))
    }
    /// Public recovery controls may carry receipts; private payloads never do.
    pub(crate) fn public_text(&self) -> Option<&str> {
        match &self.0 {
            Frame::Public(text) => Some(text),
            Frame::Private(_) => None,
        }
    }
    pub(crate) fn is_private(&self) -> bool {
        matches!(self.0, Frame::Private(_))
    }
    pub(crate) fn len(&self) -> usize {
        match &self.0 {
            Frame::Public(s) => s.len(),
            Frame::Private(p) => p.0.frame().len(),
        }
    }
    pub(crate) async fn write_uds<W: AsyncWrite + Unpin + Send>(
        &self,
        writer: &mut W,
    ) -> Result<(), ()> {
        match &self.0 {
            Frame::Private(output) => output.write_uds(writer).await,
            Frame::Public(text) => {
                let bytes = text.as_bytes();
                let total = bytes.len() + 1;
                let mut written = 0;
                while written < total {
                    let n =
                        poll_fn(|cx| poll_write_frame_line_vectored(writer, cx, bytes, written))
                            .await
                            .map_err(|_| ())?;
                    if n == 0 {
                        return Err(());
                    }
                    written += n;
                }
                writer.flush().await.map_err(|_| ())
            }
        }
    }
    pub(crate) async fn write_wss<S>(self, sink: &mut S) -> Result<(), ()>
    where
        S: Sink<Message> + Unpin + Send,
        S::Error: Send,
    {
        match self.0 {
            Frame::Private(output) => output.write_wss(sink).await,
            Frame::Public(text) => futures::SinkExt::send(sink, Message::Text(text.into()))
                .await
                .map_err(|_| ()),
        }
    }
}

#[cfg(test)]
impl PartialEq<&str> for OutboundFrame {
    fn eq(&self, other: &&str) -> bool {
        !self.is_private() && &**self == *other
    }
}
#[cfg(test)]
impl PartialEq<String> for OutboundFrame {
    fn eq(&self, other: &String) -> bool {
        !self.is_private() && &**self == other
    }
}

impl PrivateOutput {
    pub(crate) fn new(owner: Arc<dyn RepositoryPrivateOutput>) -> Self {
        Self(owner)
    }

    fn poll<T: Send, E: Send>(
        &self,
        cx: &mut Context<'_>,
        action: impl FnOnce(&mut Context<'_>) -> Poll<Result<T, E>> + Send,
    ) -> Poll<Result<T, ()>> {
        // Context is not Send. Rebuild it inside the synchronous fence from
        // its Send waker rather than holding a guard across an async write.
        let waker = cx.waker().clone();
        let mut action = Some(action);
        let mut result = None;
        let admitted = self.0.with_current(&mut || {
            let action = action
                .take()
                .ok_or_else(|| intent_core::Error::Internal("output already polled".into()))?;
            result = Some(action(&mut Context::from_waker(&waker)));
            Ok(())
        });
        if admitted.is_err() {
            return Poll::Ready(Err(()));
        }
        match result {
            Some(Poll::Pending) => Poll::Pending,
            Some(Poll::Ready(result)) => Poll::Ready(result.map_err(|_| ())),
            None => Poll::Ready(Err(())),
        }
    }

    /// On refusal/error the writer must close without flushing any buffered
    /// private bytes. A later public frame must not flush a retired envelope.
    pub(crate) async fn write_uds<W: AsyncWrite + Unpin + Send>(
        &self,
        writer: &mut W,
    ) -> Result<(), ()> {
        #[cfg(feature = "repository-test-fixtures")]
        fixture_hold(self.0.frame(), "uds-before-write").await?;
        let bytes = self.0.frame().as_bytes();
        let total = bytes.len() + 1;
        let mut written = 0;
        while written < total {
            let n = poll_fn(|cx| {
                self.poll(cx, |cx| {
                    poll_write_frame_line_vectored(writer, cx, bytes, written)
                })
            })
            .await?;
            if n == 0 {
                return Err(());
            }
            written += n;
        }
        poll_fn(|cx| self.poll(cx, |cx| std::pin::Pin::new(&mut *writer).poll_flush(cx))).await
    }

    pub(crate) async fn write_wss<S>(&self, sink: &mut S) -> Result<(), ()>
    where
        S: Sink<Message> + Unpin + Send,
        S::Error: Send,
    {
        poll_fn(|cx| self.poll(cx, |cx| std::pin::Pin::new(&mut *sink).poll_ready(cx))).await?;
        self.0
            .with_current(&mut || {
                std::pin::Pin::new(&mut *sink)
                    .start_send(Message::Text(self.0.frame().to_owned().into()))
                    .map_err(|_| {
                        intent_core::Error::Internal("private output writer unavailable".into())
                    })
            })
            .map_err(|_| ())?;
        #[cfg(feature = "repository-test-fixtures")]
        fixture_hold(self.0.frame(), "wss-before-flush").await?;
        poll_fn(|cx| self.poll(cx, |cx| std::pin::Pin::new(&mut *sink).poll_flush(cx))).await
    }
}

/// Disposable daemon fixtures only. Never compiled into a packaged daemon.
/// Holds one selected private frame outside admission locks; resumption still
/// goes through the original production admission and writer error paths.
#[cfg(feature = "repository-test-fixtures")]
async fn fixture_hold(frame: &str, stage: &str) -> Result<(), ()> {
    use std::io::Write as _;
    let Some(root) = std::env::var_os("INTENT_TEST_PRIVATE_WRITE_HOLD") else {
        return Ok(());
    };
    let root = std::path::PathBuf::from(root);
    let Ok(needle) = std::fs::read_to_string(root.join("arm")) else {
        return Ok(());
    };
    if needle.is_empty() || !frame.contains(&needle) || !frame.contains("subscription.push") {
        return Ok(());
    }
    let marker = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join("entered"));
    let mut marker = match marker {
        Ok(marker) => marker,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => return Ok(()),
        Err(_) => return Err(()),
    };
    marker.write_all(stage.as_bytes()).map_err(|_| ())?;
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while !root.join("release").exists() {
            // timing-guard: disposable cross-process writer barrier readiness
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| ())
}

#[cfg(feature = "repository-test-fixtures")]
pub(crate) fn fixture_discarded_queue(queue: &mut crate::conn::OutboundReceiver) {
    let Some(root) = std::env::var_os("INTENT_TEST_PRIVATE_WRITE_HOLD") else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    if !root.join("entered").exists() {
        return;
    }
    let mut public = Vec::new();
    for lane in [&mut queue.priority, &mut queue.bulk] {
        while let Ok(frame) = lane.try_recv() {
            if !frame.is_private() {
                public.push(frame.to_string());
            }
        }
    }
    // These items would be dropped on the same error path; this records their
    // presence without writing or flushing them through the failed socket.
    let _ = std::fs::write(
        root.join("discarded-public.json"),
        serde_json::to_vec(&public).unwrap(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::AsyncReadExt;

    struct Owner {
        frame: String,
        live: AtomicBool,
        inside: AtomicBool,
    }
    impl RepositoryPrivateOutput for Owner {
        fn frame(&self) -> &str {
            &self.frame
        }
        fn with_current(
            &self,
            action: &mut (dyn FnMut() -> intent_core::Result<()> + Send),
        ) -> intent_core::Result<()> {
            if !self.live.load(Ordering::Acquire) {
                return Err(intent_core::Error::Forbidden("retired".into()));
            }
            self.inside.store(true, Ordering::Release);
            let result = action();
            self.inside.store(false, Ordering::Release);
            result
        }
    }
    fn owner() -> Arc<Owner> {
        Arc::new(Owner {
            frame: "{\"private\":\"original\"}".into(),
            live: AtomicBool::new(true),
            inside: AtomicBool::new(false),
        })
    }

    #[tokio::test]
    async fn native_private_output_existing_queue_retains_owner_until_final_write() {
        let owner = owner();
        let (tx, mut rx) = crate::conn::outbound_channel();
        tx.bulk_sender()
            .send(OutboundFrame::private(owner.clone()))
            .await
            .unwrap();
        let frame = rx.recv().await.unwrap();
        assert!(frame.is_private());
        owner.live.store(false, Ordering::Release);
        let (mut writer, mut reader) = tokio::io::duplex(128);
        assert!(frame.write_uds(&mut writer).await.is_err());
        drop(writer);
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        assert!(bytes.is_empty());
    }

    #[tokio::test]
    async fn native_private_output_uds_positive_and_revoked_before_write() {
        let owner = owner();
        let output = PrivateOutput::new(owner.clone());
        let (mut writer, mut reader) = tokio::io::duplex(128);
        output.write_uds(&mut writer).await.unwrap();
        let mut bytes = vec![0; owner.frame.len() + 1];
        reader.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, format!("{}\n", owner.frame).as_bytes());
        owner.live.store(false, Ordering::Release);
        assert!(output.write_uds(&mut writer).await.is_err());
        drop(writer);
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty(), "revoked queued envelope writes no bytes");
    }

    #[tokio::test]
    async fn native_private_output_uds_rechecks_after_backpressure_without_holding_fences() {
        let owner = owner();
        let output = PrivateOutput::new(owner.clone());
        let (mut writer, mut reader) = tokio::io::duplex(1);
        let send = output.write_uds(&mut writer);
        tokio::pin!(send);
        assert!(futures::poll!(&mut send).is_pending());
        assert!(!owner.inside.load(Ordering::Acquire));
        owner.live.store(false, Ordering::Release);
        assert_eq!(reader.read_u8().await.unwrap(), b'{');
        assert!(
            send.await.is_err(),
            "retired owner cannot send the remainder"
        );
    }

    struct Socket {
        owner: Arc<Owner>,
        pending: bool,
        sent: usize,
        flushed: bool,
    }
    impl Sink<Message> for Socket {
        type Error = ();
        fn poll_ready(self: std::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
            assert!(self.owner.inside.load(Ordering::Acquire));
            Poll::Ready(Ok(()))
        }
        fn start_send(mut self: std::pin::Pin<&mut Self>, message: Message) -> Result<(), ()> {
            assert!(self.owner.inside.load(Ordering::Acquire));
            assert_eq!(message, Message::Text(self.owner.frame.clone().into()));
            self.sent += 1;
            Ok(())
        }
        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), ()>> {
            assert!(self.owner.inside.load(Ordering::Acquire));
            if self.pending {
                Poll::Pending
            } else {
                self.flushed = true;
                Poll::Ready(Ok(()))
            }
        }
        fn poll_close(self: std::pin::Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
            panic!("retired buffer must be dropped without flushing close")
        }
    }

    #[tokio::test]
    async fn native_private_output_wss_rechecks_flush_and_never_falls_back_after_revocation() {
        let owner = owner();
        let output = PrivateOutput::new(owner.clone());
        let mut socket = Socket {
            owner: owner.clone(),
            pending: false,
            sent: 0,
            flushed: false,
        };
        output.write_wss(&mut socket).await.unwrap();
        assert_eq!(socket.sent, 1);
        assert!(socket.flushed);
        socket.pending = true;
        socket.flushed = false;
        {
            let send = output.write_wss(&mut socket);
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending());
            assert!(!owner.inside.load(Ordering::Acquire));
            owner.live.store(false, Ordering::Release);
            assert!(send.await.is_err());
        }
        assert!(!socket.flushed);
    }
    #[tokio::test]
    async fn recovery_private_uds_write_keeps_authority_and_cancels_backpressure() {
        let owner = owner();
        let frame = OutboundFrame::private(owner.clone());
        let (tx, mut rx) = crate::conn::outbound_channel();
        tx.bulk_sender().send(frame).await.unwrap();
        let frame = rx.recv().await.unwrap();
        let (mut writer, mut reader) = tokio::io::duplex(128);
        assert!(
            tx.recovery
                .prepare_frame(&frame)
                .finish(async { frame.write_uds(&mut writer).await.is_ok() })
                .await
        );
        let mut bytes = vec![0; owner.frame.len() + 1];
        reader.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, format!("{}\n", owner.frame).as_bytes());
        let (mut held, mut tail) = tokio::io::duplex(1);
        {
            let send = tx
                .recovery
                .prepare_frame(&frame)
                .finish(async { frame.write_uds(&mut held).await.is_ok() });
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending());
            assert!(!owner.inside.load(Ordering::Acquire));
            tx.recovery.close();
            assert!(!send.await);
        }
        drop(held);
        let mut remainder = Vec::new();
        tail.read_to_end(&mut remainder).await.unwrap();
        assert_eq!(
            remainder, b"{",
            "only the byte admitted before cancellation may leave"
        );
    }

    #[tokio::test]
    async fn recovery_private_wss_write_cancels_without_flushing_queued_bytes() {
        let owner = owner();
        let (tx, mut rx) = crate::conn::outbound_channel();
        let mut socket = Socket {
            owner: owner.clone(),
            pending: false,
            sent: 0,
            flushed: false,
        };
        let first_frame = OutboundFrame::private(owner.clone());
        let prepared = tx.recovery.prepare_frame(&first_frame);
        assert!(
            prepared
                .finish(async { first_frame.write_wss(&mut socket).await.is_ok() })
                .await
        );
        assert!(socket.flushed);
        socket.pending = true;
        socket.flushed = false;
        tx.send_bulk("later public frame".into()).await.unwrap();
        {
            let second_frame = OutboundFrame::private(owner.clone());
            let prepared = tx.recovery.prepare_frame(&second_frame);
            let send = prepared.finish(async { second_frame.write_wss(&mut socket).await.is_ok() });
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending());
            assert!(!owner.inside.load(Ordering::Acquire));
            tx.recovery.close();
            assert!(!send.await);
        }
        assert!(!socket.flushed);
        assert!(tx.recovery.is_closed());
        let queued = rx.recv().await.unwrap();
        socket.pending = false;
        let prepared = tx.recovery.prepare_frame(&queued);
        assert!(
            !prepared
                .finish(async { queued.write_wss(&mut socket).await.is_ok() })
                .await
        );
        assert!(
            !socket.flushed,
            "later traffic must not flush canceled private bytes"
        );
    }

    struct VectoredSpyWriter {
        written: Vec<u8>,
        max_per_call: usize,
        vectored_calls: usize,
        plain_calls: usize,
        flushes: usize,
        fail_after_bytes: Option<usize>,
    }

    impl VectoredSpyWriter {
        fn new(max_per_call: usize) -> Self {
            Self {
                written: Vec::new(),
                max_per_call,
                vectored_calls: 0,
                plain_calls: 0,
                flushes: 0,
                fail_after_bytes: None,
            }
        }
    }

    impl AsyncWrite for VectoredSpyWriter {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.plain_calls += 1;
            if self
                .fail_after_bytes
                .is_some_and(|limit| self.written.len() >= limit)
            {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "injected error",
                )));
            }
            let take = buf.len().min(self.max_per_call);
            self.written.extend_from_slice(&buf[..take]);
            Poll::Ready(Ok(take))
        }

        fn poll_write_vectored(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut Context<'_>,
            bufs: &[std::io::IoSlice<'_>],
        ) -> Poll<std::io::Result<usize>> {
            self.vectored_calls += 1;
            if self
                .fail_after_bytes
                .is_some_and(|limit| self.written.len() >= limit)
            {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "injected error",
                )));
            }
            let mut remaining = self.max_per_call;
            let mut copied = 0;
            for slice in bufs {
                if remaining == 0 {
                    break;
                }
                let take = slice.len().min(remaining);
                self.written.extend_from_slice(&slice[..take]);
                copied += take;
                remaining -= take;
            }
            Poll::Ready(Ok(copied))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            self.flushes += 1;
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn vectored_uds_write_uses_single_writev_for_public_and_private() {
        let public = OutboundFrame::from("{\"jsonrpc\":\"2.0\",\"result\":true}");
        let mut spy = VectoredSpyWriter::new(1024);
        public.write_uds(&mut spy).await.unwrap();
        assert_eq!(spy.written, b"{\"jsonrpc\":\"2.0\",\"result\":true}\n");
        assert_eq!(
            spy.vectored_calls, 1,
            "public frame + newline must write in 1 writev"
        );
        assert_eq!(spy.plain_calls, 0);
        assert_eq!(spy.flushes, 1);

        let owner = owner();
        let private = OutboundFrame::private(owner.clone());
        let mut private_spy = VectoredSpyWriter::new(1024);
        private.write_uds(&mut private_spy).await.unwrap();
        assert_eq!(private_spy.written, format!("{}\n", owner.frame).as_bytes());
        assert_eq!(
            private_spy.vectored_calls, 1,
            "private frame + newline must write in 1 writev"
        );
        assert_eq!(private_spy.plain_calls, 0);
        assert_eq!(private_spy.flushes, 1);
    }

    #[tokio::test]
    async fn vectored_uds_write_handles_partial_writes_and_private_isolation() {
        // Partial write stopping exactly at frame.len(), leaving only `\n`.
        let text = "{\"ok\":1}";
        let public = OutboundFrame::from(text);
        let mut spy = VectoredSpyWriter::new(text.len());
        public.write_uds(&mut spy).await.unwrap();
        assert_eq!(spy.written, b"{\"ok\":1}\n");
        assert_eq!(spy.vectored_calls, 1);
        assert_eq!(spy.plain_calls, 1, "remaining newline uses single write");

        // Partial write on PrivateOutput followed by error does not leak or buffer
        // retired bytes into a subsequent public write.
        let owner = owner();
        let private = OutboundFrame::private(owner.clone());
        let mut iso_spy = VectoredSpyWriter::new(4);
        iso_spy.fail_after_bytes = Some(4);
        assert!(private.write_uds(&mut iso_spy).await.is_err());
        assert_eq!(iso_spy.written, &owner.frame.as_bytes()[..4]);
        assert_eq!(iso_spy.flushes, 0);

        iso_spy.fail_after_bytes = None;
        iso_spy.max_per_call = 1024;
        OutboundFrame::from("{\"pub\":1}")
            .write_uds(&mut iso_spy)
            .await
            .unwrap();
        assert_eq!(
            &iso_spy.written[4..],
            b"{\"pub\":1}\n",
            "no un-flushed private tail may leak ahead of a later public frame"
        );
    }

    #[tokio::test]
    async fn public_wss_write_moves_owned_frame_without_cloning() {
        struct CaptureSink(Vec<Message>);
        impl Sink<Message> for CaptureSink {
            type Error = ();
            fn poll_ready(
                self: std::pin::Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Result<(), ()>> {
                Poll::Ready(Ok(()))
            }
            fn start_send(mut self: std::pin::Pin<&mut Self>, item: Message) -> Result<(), ()> {
                self.0.push(item);
                Ok(())
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Result<(), ()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_close(
                self: std::pin::Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Result<(), ()>> {
                Poll::Ready(Ok(()))
            }
        }
        let mut sink = CaptureSink(Vec::new());
        let frame = OutboundFrame::from("{\"jsonrpc\":\"2.0\",\"result\":42}");
        frame.write_wss(&mut sink).await.unwrap();
        assert_eq!(
            sink.0,
            vec![Message::Text("{\"jsonrpc\":\"2.0\",\"result\":42}".into())]
        );
    }
}
