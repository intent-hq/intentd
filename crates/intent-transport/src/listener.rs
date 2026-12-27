//! Local listener (§5.1): Unix domain socket on Unix, named pipe on Windows.
//!
//! On Unix this binds a `tokio::net::UnixListener` at the resolved socket path
//! with mode `0600`, removes a stale socket before bind, and serves
//! newline-delimited JSON-RPC frames. One task is spawned per connection.
//!
//! A connection is no longer strictly request/response: in addition to reading
//! requests and writing their responses, the daemon PUSHES server-initiated
//! `events.event` notifications (PROTOCOL §6) over the same open connection.
//! `events.subscribe` / `events.unsubscribe` are handled as a FAST-PATH before
//! the JSON-RPC dispatcher (mirroring `websocket-api-server.ts`). Per-connection
//! subscription state is runtime-only and dropped when the connection closes.
//!
//! On Windows the same per-connection frame loop is served over a named pipe
//! (`tokio::net::windows::named_pipe`) whose name is derived from the resolved
//! socket path via [`derive_pipe_name`], so the daemon and cloudlands-fe agree
//! on the rendezvous point without exchanging extra state. On targets that are
//! neither unix nor windows, `serve_uds` still returns an `Unsupported` error
//! at runtime.

mod startup;
pub use startup::StartupLocalListener;

use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use intent_core::WorkspaceApi;
use intent_services::EventBus;
#[cfg(any(windows, test))]
use sha2::{Digest, Sha256};

#[cfg(any(unix, windows))]
use crate::accept_backoff::{sleep_unless_shutdown, AcceptBackoff, AcceptFailure};
use crate::control::SystemControl;
use crate::reverse::PrimaryReverseRegistry;
use crate::rpc_limit::RpcLimiter;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use tokio::net::UnixListener;

#[cfg(any(unix, windows))]
use tokio::io::{AsyncBufReadExt, BufReader};

#[cfg(any(unix, windows))]
use crate::conn::{outbound_channel, process_frame, ConnSubs};
#[cfg(any(unix, windows))]
#[cfg(any(unix, windows))]
use crate::reverse::{ReverseChannel, ReverseTransport};

/// Derive the Windows named-pipe name for a resolved socket path (the spec's
/// pipe-name contract, mirrored byte-for-byte by cloudlands-fe):
/// `\\.\pipe\intentd-<hash16>` where `<hash16>` = first 16 hex chars of the
/// SHA-256 of the socket path after normalization — absolute form, backslash
/// separators, lowercased. Hashing (instead of embedding the path) isolates
/// instances per data dir (prod vs dev vs tests) without pipe-name length or
/// charset concerns.
///
/// Known vector (the cloudlands-fe unit test mirrors this exact pair):
///   input:      `C:\Users\Alice\AppData\Roaming\intentd\intentd.sock`
///   normalized: `c:\users\alice\appdata\roaming\intentd\intentd.sock`
///   pipe name:  `\\.\pipe\intentd-f763fc173ce41365`
///
/// The caller must pass an ABSOLUTE path (the Windows listener resolves via
/// `std::path::absolute` first); this function only normalizes separators and
/// case so it compiles and is unit-tested on every platform.
#[cfg(any(windows, test))]
pub(crate) fn derive_pipe_name(resolved_socket_path: &str) -> String {
    let normalized = resolved_socket_path.replace('/', "\\").to_lowercase();
    let digest = Sha256::digest(normalized.as_bytes());
    format!(r"\\.\pipe\intentd-{}", hex::encode(&digest[..8]))
}

/// Resolve `socket_path` to absolute form and derive the pipe name it maps to.
/// Public so local clients (the `intentd` CLI) connect to the exact same pipe
/// the listener binds, without re-implementing the resolution.
///
/// # Errors
///
/// Returns the I/O error from resolving `socket_path` to an absolute path.
#[cfg(windows)]
pub fn pipe_name_for_socket_path(socket_path: &Path) -> std::io::Result<String> {
    let absolute = std::path::absolute(socket_path)?;
    Ok(derive_pipe_name(&absolute.to_string_lossy()))
}

/// Serve JSON-RPC over the local transport (UDS on Unix, named pipe on
/// Windows) until `shutdown` resolves. `bus` is the shared in-process event
/// bus that connection subscriptions are wired to. `control`, when present,
/// exposes the `system.status`/`system.shutdown` control surface (§5.7) to
/// local clients (`intentd status`/`stop`).
///
/// This wrapper installs a fresh (empty) [`PrimaryReverseRegistry`] and an
/// unlimited [`RpcLimiter`] so tests and other lightweight callers stay
/// one-liner. Composition roots that share a registry across the UDS + WSS
/// listeners (REV-1) — and the daemon-wide outstanding-RPC cap — call
/// [`serve_uds_with_reverse`] instead.
///
/// # Errors
///
/// Returns the underlying I/O error if binding or serving the local socket fails.
pub async fn serve_uds<F>(
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    socket_path: &Path,
    control: Option<Arc<dyn SystemControl>>,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()>,
{
    serve_uds_with_reverse(
        api,
        bus,
        socket_path,
        control,
        None,
        Arc::new(PrimaryReverseRegistry::new()),
        RpcLimiter::unlimited(),
        shutdown,
    )
    .await
}

/// Variant of [`serve_uds`] that threads the shared REV-1 primary registry
/// through so every accepted connection registers its per-connection reverse
/// channel with the sticky "first-client wins" target set used by
/// agent-initiated reverse RPCs (§5.14/§12.4). Composition roots build ONE
/// registry, hand it to both the UDS + WSS listeners, and hand it to
/// `Services::with_reverse_dispatch` so agent-initiated `browser.exec` calls
/// see the same live set of clients. `server_pairing_info`, when present,
/// exposes `server.pairingInfo`/`server.rotateToken` (§5.2) to local clients.
/// `limiter` is the daemon-wide outstanding-slow-path-RPC cap
/// (`server.maxOutstandingRpcs`) shared with the WSS listener.
///
/// # Errors
///
/// Returns the underlying I/O error if binding or serving the local socket fails.
#[cfg(unix)]
#[expect(clippy::too_many_arguments)]
pub async fn serve_uds_with_reverse<F>(
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    socket_path: &Path,
    control: Option<Arc<dyn SystemControl>>,
    server_pairing_info: Option<Arc<dyn crate::server::ServerPairingInfo>>,
    reverse_registry: Arc<PrimaryReverseRegistry>,
    limiter: RpcLimiter,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()>,
{
    serve_uds_with_connections(
        api,
        bus,
        socket_path,
        control,
        server_pairing_info,
        reverse_registry,
        limiter,
        None,
        shutdown,
    )
    .await
}

/// [`serve_uds_with_reverse`] that also joins every accepted connection to
/// `connections` when set (the orchestrator's tenant connections): closing
/// the set ends each connection, and a connection accepted after the set
/// closed ends at once. `None` is exactly [`serve_uds_with_reverse`].
///
/// # Errors
///
/// Returns the underlying I/O error if binding or serving the local socket fails.
#[cfg(unix)]
#[expect(clippy::too_many_arguments)]
pub async fn serve_uds_with_connections<F>(
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    socket_path: &Path,
    control: Option<Arc<dyn SystemControl>>,
    server_pairing_info: Option<Arc<dyn crate::server::ServerPairingInfo>>,
    reverse_registry: Arc<PrimaryReverseRegistry>,
    limiter: RpcLimiter,
    connections: Option<crate::connection_set::ConnectionHook>,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()>,
{
    let listener = bind_uds(socket_path)?;
    serve_bound_uds_with_connections(
        listener,
        api,
        bus,
        socket_path,
        control,
        server_pairing_info,
        reverse_registry,
        limiter,
        connections,
        shutdown,
    )
    .await
}

/// Bind the local socket at `socket_path` with mode `0600`, removing a stale
/// socket file first (§5.1). The socket accepts connections once this
/// returns: a caller that binds before spawning the serve loop can announce
/// the socket without racing its `listen(2)`.
///
/// # Errors
///
/// Returns the underlying I/O error if the socket cannot be bound.
#[cfg(unix)]
pub fn bind_uds(socket_path: &Path) -> std::io::Result<UnixListener> {
    if let Some(parent) = socket_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if socket_path.exists() {
        let _ = std::fs::remove_file(socket_path);
    }
    let listener = UnixListener::bind(socket_path)?;
    std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

/// [`serve_uds_with_connections`] on a socket [`bind_uds`] bound at
/// `socket_path`; the socket file is removed when serving stops.
///
/// # Errors
///
/// Returns the underlying I/O error if serving the local socket fails.
#[cfg(unix)]
#[expect(clippy::too_many_arguments)]
pub async fn serve_bound_uds_with_connections<F>(
    listener: UnixListener,
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    socket_path: &Path,
    control: Option<Arc<dyn SystemControl>>,
    server_pairing_info: Option<Arc<dyn crate::server::ServerPairingInfo>>,
    reverse_registry: Arc<PrimaryReverseRegistry>,
    limiter: RpcLimiter,
    connections: Option<crate::connection_set::ConnectionHook>,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()>,
{
    tracing::info!(path = %socket_path.display(), "intentd listening on UDS");
    // REV-2: `client:*` events for the shared registry (no-op when the WSS
    // listener already spawned the publisher).
    reverse_registry.spawn_client_event_publisher(api.clone());

    let read_listener = crate::context::ReadListenerGuard::default();
    let media_limiter = crate::media::MediaStreamLimiter::default();
    tokio::pin!(shutdown);
    let mut backoff = AcceptBackoff::default();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _addr)) => {
                        if let Some(failures) = backoff.on_success() {
                            tracing::info!(failures, "uds accept recovered");
                        }
                        let api = api.clone();
                        let bus = bus.clone();
                        let control = control.clone();
                        let server_pairing_info = server_pairing_info.clone();
                        let reverse_registry = reverse_registry.clone();
                        let limiter = limiter.clone();
                        let read_owners = read_listener.0.clone();
                        let media_limiter = media_limiter.clone();
                        // Closing the set ends the connection: the serve
                        // future (and with it the socket) is dropped.
                        let closed = Arc::new(tokio::sync::Notify::new());
                        let membership = match connections.as_ref() {
                            // A closed set admits nothing: drop the
                            // connection unread, so none of its frames
                            // reaches the router.
                            Some(set) if set.is_closed() => continue,
                            Some(set) => {
                                let closed = closed.clone();
                                match set.register(move || closed.notify_one()) {
                                    Some(guard) => Some(guard),
                                    None => continue,
                                }
                            }
                            None => None,
                        };
                        tokio::spawn(async move {
                            let _membership = membership;
                            tokio::select! {
                                // The close wins over a frame already read.
                                biased;
                                () = closed.notified() => {
                                    tracing::debug!("uds connection closed by its connection set");
                                }
                                served = dispatch_local_stream(stream, api, bus, control, server_pairing_info, reverse_registry, limiter, read_owners, media_limiter) => {
                                    if let Err(e) = served {
                                        tracing::debug!(error = %e, "uds connection ended");
                                    }
                                }
                            }
                        });
                    }
                    // Descriptor exhaustion (intent-hq/intent#4390): sleep
                    // with jittered backoff instead of spinning, and keep the
                    // shutdown branch winning while asleep.
                    Err(e) => match backoff.on_error(&e) {
                        AcceptFailure::Backoff { delay, streak, warn } => {
                            if warn {
                                tracing::warn!(
                                    error = %e,
                                    streak,
                                    delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                                    "uds accept failed: out of descriptors, backing off"
                                );
                            }
                            if sleep_unless_shutdown(delay, &mut shutdown).await {
                                break;
                            }
                        }
                        AcceptFailure::Other => tracing::warn!(error = %e, "uds accept failed"),
                    },
                }
            }
            () = &mut shutdown => break,
        }
    }

    let _ = std::fs::remove_file(socket_path);
    tracing::info!("intentd UDS listener stopped");
    Ok(())
}

#[cfg(any(unix, windows))]
struct AbortWriter(tokio::task::AbortHandle);
#[cfg(any(unix, windows))]
impl Drop for AbortWriter {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(any(unix, windows))]
struct PrefixedStream<S> {
    first: Option<u8>,
    inner: S,
}

#[cfg(any(unix, windows))]
impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for PrefixedStream<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if let Some(byte) = self.first.take() {
            if buf.remaining() > 0 {
                buf.put_slice(&[byte]);
                return std::task::Poll::Ready(Ok(()));
            }
            self.first = Some(byte);
        }
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

#[cfg(any(unix, windows))]
impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for PrefixedStream<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// First-byte protocol dispatch on the local UDS / Windows named pipe
/// (PROTOCOL §1.1, §1.5): connections beginning with `G` or `H` (`GET`/`HEAD`)
/// are handled as HTTP/1.1 binary media requests; all other connections enter
/// the newline-delimited JSON-RPC loop unchanged.
#[cfg(any(unix, windows))]
#[expect(clippy::too_many_arguments)]
async fn dispatch_local_stream<S>(
    mut stream: S,
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    control: Option<Arc<dyn SystemControl>>,
    server_pairing_info: Option<Arc<dyn crate::server::ServerPairingInfo>>,
    reverse_registry: Arc<PrimaryReverseRegistry>,
    limiter: RpcLimiter,
    read_owners: Arc<crate::context::ReadConnectionOwners>,
    media_limiter: crate::media::MediaStreamLimiter,
) -> std::io::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use tokio::io::AsyncReadExt as _;

    let mut first = [0u8; 1];
    let n = stream.read(&mut first).await?;
    if n == 0 {
        return Ok(());
    }
    let prefixed = PrefixedStream {
        first: Some(first[0]),
        inner: stream,
    };
    if matches!(first[0], b'G' | b'H') {
        return crate::media::serve_uds_media_http(prefixed, api, media_limiter).await;
    }
    let (read_half, write_half) = tokio::io::split(prefixed);
    handle_connection(
        read_half,
        write_half,
        api,
        bus,
        control,
        server_pairing_info,
        reverse_registry,
        limiter,
        read_owners,
    )
    .await
}

/// Serve one in-process connection with exactly the UDS semantics (primary
/// principal, administrator, local) and return the client half. Used by the
/// Assistant's `ws.rpc` loopback ([`crate::agent_rpc`]). It registers with a
/// private reverse registry, so it is never a reverse-RPC or relay target.
#[cfg(any(unix, windows))]
pub(crate) fn spawn_loopback_connection(
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    control: Option<Arc<dyn SystemControl>>,
    server_pairing_info: Option<Arc<dyn crate::server::ServerPairingInfo>>,
    limiter: RpcLimiter,
) -> tokio::io::DuplexStream {
    let (client, server) = tokio::io::duplex(64 * 1024);
    tokio::spawn(async move {
        let (read_half, write_half) = tokio::io::split(server);
        if let Err(e) = handle_connection(
            read_half,
            write_half,
            api,
            bus,
            control,
            server_pairing_info,
            Arc::new(PrimaryReverseRegistry::new()),
            limiter,
            Arc::new(crate::context::ReadConnectionOwners::default()),
        )
        .await
        {
            tracing::debug!(error = %e, "agent rpc loopback connection ended");
        }
    });
    client
}

/// Serve one connection: read newline-delimited frames, answer requests, push
/// matching `events.event` notifications, and clean up all subscriptions on exit.
/// Generic over the split stream halves so the Unix socket and Windows named
/// pipe share one frame loop byte-for-byte.
#[cfg(any(unix, windows))]
#[expect(clippy::too_many_arguments)]
async fn handle_connection<R, W>(
    read_half: R,
    write_half: W,
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    control: Option<Arc<dyn SystemControl>>,
    server_pairing_info: Option<Arc<dyn crate::server::ServerPairingInfo>>,
    reverse_registry: Arc<PrimaryReverseRegistry>,
    limiter: RpcLimiter,
    read_owners: Arc<crate::context::ReadConnectionOwners>,
) -> std::io::Result<()>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    // UDS is the local user's transport: bind the primary principal as
    // administrator for the life of the connection (multiplayer w1). Without
    // a principal store (test stubs) the connection runs unbound.
    let caller = crate::auth::ResolvedCredential::Legacy
        .into_caller(api.as_ref())
        .await;
    let read_connection =
        crate::context::with_credential_context(false, caller.clone(), None, None, async {
            if caller.is_some() {
                crate::context::ReadConnectionGuard::bind(
                    api.as_ref(),
                    intent_core::repository_request::RepositoryWireEntry::AdmittedLocal,
                )
            } else {
                crate::context::ReadConnectionGuard::absent()
            }
        })
        .await;
    read_owners.register(&read_connection);
    let mut reader = BufReader::new(read_half);

    // One writer task drains the two-lane outbound queue (priority lane
    // first, so RPC responses overtake queued event/subscription pushes on a
    // saturated link) and responses and pushed notifications never interleave
    // mid-frame on the socket.
    let (out_tx, mut out_rx) = outbound_channel();
    let _retirements = read_connection.forward_retirements(out_tx.priority_sender());
    let writer_read_connection = read_connection.clone();
    let writer_recovery = out_tx.recovery.clone();
    let writer = tokio::spawn(async move {
        let _retire_on_writer_exit = writer_read_connection;
        let mut write_half = write_half;
        while let Some(frame) = out_rx.recv().await {
            // Hard cap: never write multi-hundred-MB frames (observed git.diffs
            // at 277 MiB HOL'd the writer for ~38s and timed out host.status).
            // Last-resort backstop for non-response frames (subscription
            // pushes/events): oversized router responses are already replaced
            // with a `-32010` error at serialization, where the request id is
            // known.
            if frame.len() > crate::MAX_OUTBOUND_MESSAGE_BYTES {
                tracing::error!(
                    frame_bytes = frame.len(),
                    limit = crate::MAX_OUTBOUND_MESSAGE_BYTES,
                    "dropping oversized outbound UDS frame"
                );
                continue;
            }
            if !writer_recovery
                .prepare_frame(&frame)
                .finish(async { frame.write_uds(&mut write_half).await.is_ok() })
                .await
            {
                #[cfg(feature = "repository-test-fixtures")]
                crate::private_output::fixture_discarded_queue(&mut out_rx);
                break;
            }
        }
        writer_recovery.close();
    });
    let _abort_writer = AbortWriter(writer.abort_handle());

    let mut subs = ConnSubs::default();
    let reverse = ReverseChannel::new(out_tx.priority_sender());
    // REV-2: register this connection's reverse channel with the shared
    // target registry; it becomes an eligible `browser.exec` target once
    // `client.hello` binds an identity advertising `browserExec`. The guard
    // drops when this function returns (and on panic-unwind), so failover
    // among eligible connections is exactly the arrival order and the
    // registry announces `client:disconnected` for a departed logical client.
    let reverse_guard = reverse_registry.register(reverse.clone(), ReverseTransport::Uds);
    // Per-connection logical-client binding (§16): `None` until `client.hello`.
    let mut client_id: Option<intent_core::ClientId> = None;
    let conn_id = crate::context::next_connection_id();
    let mut line = Vec::new();
    let mut app_ended = false;
    let connection = async {
        loop {
            line.clear();
            // Intent apps (§5.60): an ended app session (or a failed attach)
            // closes the connection: EOF after the queued replies flush.
            let app_end = subs.app.end_signal();
            let read = tokio::select! {
                biased;
                () = crate::app_conn::wait_end(app_end) => {
                    app_ended = true;
                    break Ok(());
                }
                read = read_line_bounded(&mut reader, &mut line, crate::MAX_INBOUND_MESSAGE_BYTES) => read,
            };
            match read {
                // An orderly input half-close leaves the peer's response
                // reader alive. Drain admitted replies during cleanup; only
                // recovery/security failure hard-cancels the writer.
                Ok(BoundedLine::Eof) => break Ok(()),
                Ok(BoundedLine::Line) => {}
                Ok(BoundedLine::TooLong) => {
                    // Over-limit frame (monorepo#472): answer with a `-32600`
                    // error (`id: null` — the request was never parsed) and end
                    // the connection WITHOUT draining the rest of the oversized
                    // line into memory.
                    let frame = crate::events::error_frame(
                        &serde_json::Value::Null,
                        -32600,
                        &format!(
                            "message exceeds maximum size of {} bytes",
                            crate::MAX_INBOUND_MESSAGE_BYTES
                        ),
                    );
                    let _ = out_tx.send_priority(frame).await;
                    break Ok(());
                }
                Err(e) => break Err(e),
            }
            let Ok(text) = std::str::from_utf8(&line) else {
                break Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "frame is not valid UTF-8",
                ));
            };
            let trimmed = text.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                continue;
            }
            // A send failure means the writer/client is gone → end the connection.
            // UDS is the local control transport, so `is_local = true` (§12.3).
            // Wrap in connection context (is_tcp=false for UDS) so server.* RPCs can
            // gate on real origin (§5.2), with the primary principal bound.
            let origin = crate::context::RpcOrigin {
                transport: crate::context::RpcTransport::Uds,
                conn_id: Some(conn_id),
                client_id: client_id.clone(),
            };
            let frame_ok = crate::context::with_rpc_origin(
                Some(origin),
                crate::context::with_credential_context(
                    false,
                    caller.clone(),
                    None,
                    reverse_guard.desktop_connection(),
                    read_connection.run(async {
                        crate::context::with_repository_frame(trimmed, || {
                            process_frame(
                                trimmed,
                                &api,
                                &bus,
                                &out_tx,
                                &mut subs,
                                &reverse,
                                &reverse_guard,
                                control.as_ref(),
                                server_pairing_info.as_ref(),
                                &mut client_id,
                                true,
                                &limiter,
                            )
                        })
                        .await
                    }),
                ),
            )
            .await;
            if !frame_ok || subs.pairing.revoked {
                break Ok(());
            }
        }
    };
    let io_result = tokio::select! {
        biased;
        () = out_tx.recovery.cancelled() => Ok(()),
        result = connection => result,
    };
    if out_tx.recovery.is_closed() {
        writer.abort();
    }

    read_connection.retire();
    // Cleanup: abort all subscriptions, then close the outbound
    // queue and let the writer finish. The reverse channel and its registry
    // guard hold `out_tx` clones, so both must drop before the writer can
    // observe the channel closing — otherwise the writer (and the socket's
    // write half) would outlive the connection and the peer would never see
    // EOF after a server-initiated close (e.g. an oversized frame).
    drop(subs);
    reverse.close();
    drop(reverse_guard);
    drop(reverse);
    drop(out_tx);
    if app_ended {
        // In-flight app calls hold sender clones; the app must still see
        // EOF promptly (§5.60 "Session end"), so the flush is bounded.
        let mut writer = writer;
        if tokio::time::timeout(APP_END_FLUSH_GRACE, &mut writer)
            .await
            .is_err()
        {
            writer.abort();
        }
    } else {
        let _ = writer.await;
    }
    io_result
}

/// How long an ended app connection may keep flushing answered replies
/// before its socket closes.
#[cfg(any(unix, windows))]
const APP_END_FLUSH_GRACE: std::time::Duration = std::time::Duration::from_secs(2);

/// Outcome of one bounded line read (see [`read_line_bounded`]).
#[cfg(any(unix, windows))]
enum BoundedLine {
    /// A complete line (newline consumed, not included in the buffer) — or the
    /// final unterminated line before EOF.
    Line,
    /// Clean EOF with no buffered bytes.
    Eof,
    /// The line exceeded the limit; the tail was NOT read into memory.
    TooLong,
}

/// Read one newline-delimited line into `buf`, never buffering more than
/// `limit` bytes (monorepo#472). Unlike `read_line`, an over-limit line yields
/// [`BoundedLine::TooLong`] with at most `limit` bytes consumed, so a hostile
/// or buggy client cannot make the daemon buffer an unbounded frame.
#[cfg(any(unix, windows))]
async fn read_line_bounded<R>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    limit: usize,
) -> std::io::Result<BoundedLine>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(if buf.is_empty() {
                BoundedLine::Eof
            } else {
                BoundedLine::Line
            });
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len() + pos > limit {
                return Ok(BoundedLine::TooLong);
            }
            buf.extend_from_slice(&available[..pos]);
            reader.consume(pos + 1);
            return Ok(BoundedLine::Line);
        }
        let len = available.len();
        if buf.len() + len > limit {
            return Ok(BoundedLine::TooLong);
        }
        buf.extend_from_slice(available);
        reader.consume(len);
    }
}

/// Windows implementation of [`serve_uds_with_reverse`]: serve the same
/// newline-delimited JSON-RPC frame loop over a named pipe whose name is
/// derived from `socket_path` (see [`derive_pipe_name`]). Loop of
/// create-instance → connect → spawn handler; the next instance is created
/// BEFORE the connected one is handed to its task so there is no accept gap.
///
/// The first instance is created with `first_pipe_instance(true)` so a second
/// daemon on the same data dir fails fast at bind time — the single-instance
/// guard equivalent of the UDS bind conflict. Named pipes are per-boot kernel
/// objects scoped to the creating process, so there is no stale-file removal
/// before bind and nothing to unlink on shutdown. The default pipe security
/// descriptor grants full control to the creating user, SYSTEM, and
/// Administrators, and read-only to Everyone (who therefore cannot open a
/// duplex pipe) — so other non-admin users cannot connect, though this is not
/// a strict 0600 equivalent.
///
/// # Errors
///
/// Returns the underlying I/O error if creating or serving the named pipe fails.
#[cfg(windows)]
#[expect(clippy::too_many_arguments)]
pub async fn serve_uds_with_reverse<F>(
    api: Arc<dyn WorkspaceApi>,
    bus: EventBus,
    socket_path: &Path,
    control: Option<Arc<dyn SystemControl>>,
    server_pairing_info: Option<Arc<dyn crate::server::ServerPairingInfo>>,
    reverse_registry: Arc<PrimaryReverseRegistry>,
    limiter: RpcLimiter,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()>,
{
    use tokio::net::windows::named_pipe::ServerOptions;

    let pipe_name = pipe_name_for_socket_path(socket_path)?;
    let mut server = ServerOptions::new()
        .first_pipe_instance(true)
        .create(&pipe_name)?;
    tracing::info!(pipe = %pipe_name, path = %socket_path.display(), "intentd listening on named pipe");
    // REV-2: `client:*` events for the shared registry (no-op when the WSS
    // listener already spawned the publisher).
    reverse_registry.spawn_client_event_publisher(api.clone());

    let read_listener = crate::context::ReadListenerGuard::default();
    let media_limiter = crate::media::MediaStreamLimiter::default();
    tokio::pin!(shutdown);
    let mut backoff = AcceptBackoff::default();
    'accept: loop {
        tokio::select! {
            connected = server.connect() => {
                match connected {
                    Ok(()) => {
                        // The replacement instance needs a handle of its own,
                        // so at exhaustion `create` fails with
                        // ERROR_TOO_MANY_OPEN_FILES: back off like a failed
                        // connect instead of tearing the listener down. The
                        // connected client waits out the bounded delay and is
                        // served once an instance exists. Other create errors
                        // stay fatal, as before.
                        let next = loop {
                            match ServerOptions::new().create(&pipe_name) {
                                Ok(next) => break next,
                                Err(e) => match backoff.on_error(&e) {
                                    AcceptFailure::Backoff { delay, streak, warn } => {
                                        if warn {
                                            tracing::warn!(
                                                error = %e,
                                                streak,
                                                delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                                                "named-pipe instance create failed: out of resources, backing off"
                                            );
                                        }
                                        if sleep_unless_shutdown(delay, &mut shutdown).await {
                                            break 'accept;
                                        }
                                    }
                                    AcceptFailure::Other => return Err(e),
                                },
                            }
                        };
                        if let Some(failures) = backoff.on_success() {
                            tracing::info!(failures, "named-pipe connect recovered");
                        }
                        let stream = std::mem::replace(&mut server, next);
                        let api = api.clone();
                        let bus = bus.clone();
                        let control = control.clone();
                        let server_pairing_info = server_pairing_info.clone();
                        let reverse_registry = reverse_registry.clone();
                        let limiter = limiter.clone();
                        let read_owners = read_listener.0.clone();
                        let media_limiter = media_limiter.clone();
                        tokio::spawn(async move {
                            if let Err(e) = dispatch_local_stream(stream, api, bus, control, server_pairing_info, reverse_registry, limiter, read_owners, media_limiter).await {
                                tracing::debug!(error = %e, "named-pipe connection ended");
                            }
                        });
                    }
                    Err(e) => match backoff.on_error(&e) {
                        AcceptFailure::Backoff { delay, streak, warn } => {
                            if warn {
                                tracing::warn!(
                                    error = %e,
                                    streak,
                                    delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                                    "named-pipe connect failed: out of resources, backing off"
                                );
                            }
                            if sleep_unless_shutdown(delay, &mut shutdown).await {
                                break;
                            }
                        }
                        AcceptFailure::Other => tracing::warn!(error = %e, "named-pipe connect failed"),
                    },
                }
            }
            () = &mut shutdown => break,
        }
    }

    tracing::info!("intentd named-pipe listener stopped");
    Ok(())
}

/// Fallback for targets that are neither unix nor windows: the composition
/// root (`intentd/src/main.rs`) references this symbol unconditionally, so the
/// crate must expose it on every platform. Any attempt to serve reports an
/// `Unsupported` error at runtime.
#[cfg(not(any(unix, windows)))]
#[expect(clippy::too_many_arguments)]
pub async fn serve_uds_with_reverse<F>(
    _api: Arc<dyn WorkspaceApi>,
    _bus: EventBus,
    _socket_path: &Path,
    _control: Option<Arc<dyn SystemControl>>,
    _server_pairing_info: Option<Arc<dyn crate::server::ServerPairingInfo>>,
    _reverse_registry: Arc<PrimaryReverseRegistry>,
    _limiter: RpcLimiter,
    _shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()>,
{
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "local IPC transport is not supported on this platform",
    ))
}

#[cfg(test)]
mod pipe_name_tests {
    use super::derive_pipe_name;

    /// Known vector from the spec's pipe-name contract — the cloudlands-fe
    /// unit test mirrors this exact input → output pair.
    #[test]
    fn derives_known_vector() {
        assert_eq!(
            derive_pipe_name(r"C:\Users\Alice\AppData\Roaming\intentd\intentd.sock"),
            r"\\.\pipe\intentd-f763fc173ce41365"
        );
    }

    #[test]
    fn normalizes_separators_and_case() {
        assert_eq!(
            derive_pipe_name("C:/Dev/Intent Data/intentd.sock"),
            r"\\.\pipe\intentd-3f81294c4c07e710"
        );
        assert_eq!(
            derive_pipe_name(r"c:\dev\intent data\intentd.sock"),
            derive_pipe_name("C:/DEV/Intent Data/intentd.sock"),
        );
    }

    #[test]
    fn distinct_paths_get_distinct_pipes() {
        assert_ne!(
            derive_pipe_name(r"c:\a\intentd.sock"),
            derive_pipe_name(r"c:\b\intentd.sock")
        );
    }
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::{read_line_bounded, BoundedLine};
    use tokio::io::BufReader;

    #[tokio::test]
    async fn bounded_reader_reads_lines_within_limit() {
        let data: &[u8] = b"first\nsecond\n";
        let mut reader = BufReader::new(data);
        let mut buf = Vec::new();
        assert!(matches!(
            read_line_bounded(&mut reader, &mut buf, 64).await.unwrap(),
            BoundedLine::Line
        ));
        assert_eq!(buf, b"first");
        buf.clear();
        assert!(matches!(
            read_line_bounded(&mut reader, &mut buf, 64).await.unwrap(),
            BoundedLine::Line
        ));
        assert_eq!(buf, b"second");
        buf.clear();
        assert!(matches!(
            read_line_bounded(&mut reader, &mut buf, 64).await.unwrap(),
            BoundedLine::Eof
        ));
    }

    #[tokio::test]
    async fn bounded_reader_returns_final_unterminated_line() {
        let data: &[u8] = b"tail-no-newline";
        let mut reader = BufReader::new(data);
        let mut buf = Vec::new();
        assert!(matches!(
            read_line_bounded(&mut reader, &mut buf, 64).await.unwrap(),
            BoundedLine::Line
        ));
        assert_eq!(buf, b"tail-no-newline");
    }

    #[tokio::test]
    async fn bounded_reader_allows_line_exactly_at_limit() {
        let data = [vec![b'a'; 8], b"\n".to_vec()].concat();
        let mut reader = BufReader::new(&data[..]);
        let mut buf = Vec::new();
        assert!(matches!(
            read_line_bounded(&mut reader, &mut buf, 8).await.unwrap(),
            BoundedLine::Line
        ));
        assert_eq!(buf.len(), 8);
    }

    #[tokio::test]
    async fn bounded_reader_rejects_over_limit_line_without_buffering_it() {
        // A 1 MiB line against an 8-byte limit: TooLong, with at most `limit`
        // bytes buffered — the reader must not slurp the rest.
        let data = [vec![b'a'; 1024 * 1024], b"\n".to_vec()].concat();
        let mut reader = BufReader::new(&data[..]);
        let mut buf = Vec::new();
        assert!(matches!(
            read_line_bounded(&mut reader, &mut buf, 8).await.unwrap(),
            BoundedLine::TooLong
        ));
        assert!(
            buf.len() <= 8,
            "buffered {} bytes past the limit",
            buf.len()
        );
    }

    #[tokio::test]
    async fn recovery_legacy_input_half_close_drains_admitted_reply() {
        use std::sync::Arc;
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};

        struct LegacyApi;
        impl intent_core::WorkspaceApi for LegacyApi {}

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("bus.db"))
            .await
            .unwrap();
        let bus = intent_services::EventBus::new(store);
        let (mut input, reader) = tokio::io::duplex(2048);
        let (writer, output) = tokio::io::duplex(2048);
        // Prebuffer input and its orderly EOF before starting the connection.
        // The current-thread loop must admit the response before its writer
        // has a chance to run, and must retain that response across half-close.
        input.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"events.subscribe\",\"params\":{\"eventTypes\":[\"file:*\"]}}\n").await.unwrap();
        input.shutdown().await.unwrap();
        let task = tokio::spawn(super::handle_connection(
            reader,
            writer,
            Arc::new(LegacyApi),
            bus,
            None,
            None,
            Arc::new(crate::reverse::PrimaryReverseRegistry::new()),
            crate::rpc_limit::RpcLimiter::unlimited(),
            Arc::new(crate::context::ReadConnectionOwners::default()),
        ));
        let mut lines = BufReader::new(output).lines();
        let line = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            lines.next_line(),
        )
        .await
        .unwrap()
        .unwrap()
        .expect("orderly input EOF must drain its admitted reply");
        let reply: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["id"], 7);
        assert!(reply["result"]["subscriptionId"].is_string());
        assert!(reply["result"].get("lossRecovery").is_none());
        assert!(lines.next_line().await.unwrap().is_none());
        task.await.unwrap().unwrap();
    }

    // Deterministic writer failure in the actual local connection loop. The
    // request owner is the same private fixture used by the real UDS/TLS tests.
    #[tokio::test]
    async fn read_carrier_writer_failure_retires_a_held_original_request() {
        use std::pin::Pin;
        use std::sync::Arc;
        use std::task::{Context, Poll};

        use crate::conn::read_delivery_tests::FixtureApi;
        use intentd_test_support::PausePoint;
        use tokio::io::{AsyncWrite, AsyncWriteExt as _};
        use tokio::sync::Notify;

        struct BrokenWriter(Arc<Notify>);
        impl AsyncWrite for BrokenWriter {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                self.0.notify_one();
                Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let dir = tempfile::Builder::new()
            .prefix("carrier-writer-")
            .tempdir()
            .unwrap();
        let bus = intent_services::EventBus::new(
            intent_store::Store::open(&dir.path().join("bus.db"))
                .await
                .unwrap(),
        );
        let handler = PausePoint::new("handler");
        let api = Arc::new(FixtureApi::holding_handler(handler.clone()));
        let failed = Arc::new(Notify::new());
        let limiter = crate::rpc_limit::RpcLimiter::new(1);
        let (mut input, reader) = tokio::io::duplex(2048);
        let task = tokio::spawn(super::handle_connection(
            reader,
            BrokenWriter(failed.clone()),
            api.clone(),
            bus,
            None,
            None,
            Arc::new(crate::reverse::PrimaryReverseRegistry::new()),
            limiter.clone(),
            Arc::new(crate::context::ReadConnectionOwners::default()),
        ));
        input.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"settings.get\",\"params\":{\"path\":\"private\"}}\n").await.unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            handler.wait_reached(),
        )
        .await
        .unwrap();
        let original = api.connections.lock().unwrap()[0].clone();
        assert!(!original.is_closed());
        input.write_all(b"invalid-json\n").await.unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            failed.notified(),
        )
        .await
        .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            async {
                while !original.is_closed() || !original.captured_are_retired() {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            async {
                while !task.is_finished() {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("writer failure must cancel the physical connection");
        handler.release();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            async {
                while limiter.try_acquire().is_err() {
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .unwrap();
        drop(input);
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            task,
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    }

    #[tokio::test]
    async fn read_carrier_late_local_binding_cannot_escape_listener_retirement() {
        use crate::conn::read_delivery_tests::FixtureApi;
        use intentd_test_support::PausePoint;
        use std::sync::Arc;
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};

        let dir = tempfile::Builder::new()
            .prefix("carrier-late-bind-")
            .tempdir()
            .unwrap();
        let bus = intent_services::EventBus::new(
            intent_store::Store::open(&dir.path().join("bus.db"))
                .await
                .unwrap(),
        );
        let primary = PausePoint::new("primary");
        let api = Arc::new(FixtureApi::holding_primary(primary.clone()));
        let listener = crate::context::ReadListenerGuard::default();
        let (mut input, reader) = tokio::io::duplex(2048);
        let (writer, output) = tokio::io::duplex(2048);
        let task = tokio::spawn(super::handle_connection(
            reader,
            writer,
            api.clone(),
            bus,
            None,
            None,
            Arc::new(crate::reverse::PrimaryReverseRegistry::new()),
            crate::rpc_limit::RpcLimiter::unlimited(),
            listener.0.clone(),
        ));
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            primary.wait_reached(),
        )
        .await
        .unwrap();
        assert!(api.connections.lock().unwrap().is_empty());
        drop(listener);
        primary.release();
        let mut lines = BufReader::new(output).lines();
        for path in ["private", "ordinary"] {
            let request = serde_json::json!({"jsonrpc":"2.0","id":7,"method":"settings.get","params":{"path":path}});
            input
                .write_all(format!("{request}\n").as_bytes())
                .await
                .unwrap();
            let line = tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                lines.next_line(),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            let result: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(result.get("result").is_some(), path == "ordinary");
        }
        let original = api.connections.lock().unwrap()[0].clone();
        assert!(original.is_closed());
        assert!(original.captured_are_retired());
        drop(input);
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            task,
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    }

    struct HoldingMediaApi {
        key: [u8; 32],
        held_streams:
            std::sync::Mutex<Vec<tokio::sync::mpsc::Sender<intent_core::Result<Vec<u8>>>>>,
    }

    impl HoldingMediaApi {
        fn new() -> Self {
            Self {
                key: [0x5Au8; 32],
                held_streams: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn mint_uds_ticket(&self) -> String {
            let payload = crate::media::MediaTicketPayload {
                v: 1,
                kid: "test".to_owned(),
                jti: "jti-1".to_owned(),
                tid: "default".to_owned(),
                sub: "local".to_owned(),
                cred: crate::media::MediaTicketCred::Uds,
                wid: "ws-1".to_owned(),
                source: intent_core::media::MediaSource::File {
                    path: "clip.mp4".to_owned(),
                    git_root_id: None,
                },
                exp: crate::media::default_ticket_exp(),
            };
            crate::media::sign_media_ticket(&self.key, &payload).unwrap()
        }

        fn finish_all_streams(&self) {
            self.held_streams.lock().unwrap().clear();
        }
    }

    impl intent_core::WorkspaceApi for HoldingMediaApi {
        fn media_ticket_signing_key(&self) -> (String, [u8; 32]) {
            ("test".to_owned(), self.key)
        }

        fn media_open_range(
            &self,
            _workspace_id: intent_core::WorkspaceId,
            _source: intent_core::media::MediaSource,
            _range: Option<intent_core::media::MediaStreamRange>,
            include_body: bool,
        ) -> intent_core::BoxFuture<'_, intent_core::Result<intent_core::media::MediaOpen>>
        {
            let meta = intent_core::media::MediaStreamMeta {
                mime_type: "video/mp4".to_owned(),
                size: 16,
                etag: "\"v1\"".to_owned(),
                immutable: false,
                canonical_resource: "clip.mp4".to_owned(),
            };
            if !include_body {
                return Box::pin(async move {
                    Ok(intent_core::media::MediaOpen::Stream { meta, stream: None })
                });
            }
            let (tx, rx) = tokio::sync::mpsc::channel(2);
            let _ = tx.try_send(Ok(b"head".to_vec()));
            self.held_streams.lock().unwrap().push(tx);
            Box::pin(async move {
                Ok(intent_core::media::MediaOpen::Stream {
                    meta,
                    stream: Some(rx),
                })
            })
        }
    }

    #[tokio::test]
    async fn local_media_streams_share_listener_limiter_across_connections() {
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        use super::{dispatch_local_stream, EventBus, WorkspaceApi};

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("bus.db"))
            .await
            .unwrap();
        let bus = EventBus::new(store);
        let api = Arc::new(HoldingMediaApi::new());
        let api_dyn: Arc<dyn WorkspaceApi> = api.clone();
        let ticket = api.mint_uds_ticket();
        let limiter = crate::media::MediaStreamLimiter::default();
        let read_owners = crate::context::ReadListenerGuard::default();
        let reverse_registry = Arc::new(crate::reverse::PrimaryReverseRegistry::new());
        let request =
            format!("GET /media/{ticket} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");

        let mut active_clients = Vec::new();
        let mut tasks = Vec::new();
        for _ in 0..crate::media::MAX_MEDIA_STREAMS_PER_PRINCIPAL {
            let (mut client, server) = tokio::io::duplex(4096);
            tasks.push(tokio::spawn(dispatch_local_stream(
                server,
                api_dyn.clone(),
                bus.clone(),
                None,
                None,
                reverse_registry.clone(),
                crate::rpc_limit::RpcLimiter::unlimited(),
                read_owners.0.clone(),
                limiter.clone(),
            )));
            client.write_all(request.as_bytes()).await.unwrap();
            let mut head = vec![0u8; 512];
            let n = tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                client.read(&mut head),
            )
            .await
            .unwrap()
            .unwrap();
            let head_str = String::from_utf8_lossy(&head[..n]);
            assert!(
                head_str.starts_with("HTTP/1.1 200 OK"),
                "expected 200 OK for active stream, got: {head_str}"
            );
            active_clients.push(client);
        }

        // Next concurrent connection shares the listener limiter and must be rejected with 429.
        let (mut overflow_client, overflow_server) = tokio::io::duplex(4096);
        let overflow_task = tokio::spawn(dispatch_local_stream(
            overflow_server,
            api_dyn.clone(),
            bus.clone(),
            None,
            None,
            reverse_registry.clone(),
            crate::rpc_limit::RpcLimiter::unlimited(),
            read_owners.0.clone(),
            limiter.clone(),
        ));
        overflow_client.write_all(request.as_bytes()).await.unwrap();
        let mut overflow_resp = Vec::new();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            overflow_client.read_to_end(&mut overflow_resp),
        )
        .await
        .unwrap()
        .unwrap();
        let overflow_str = String::from_utf8_lossy(&overflow_resp);
        assert!(
            overflow_str.starts_with("HTTP/1.1 503 "),
            "expected 503 Service Unavailable when per-principal limit is exhausted, got: {overflow_str}"
        );
        overflow_task.await.unwrap().unwrap();

        api.finish_all_streams();
        drop(active_clients);
        for task in tasks {
            let _ = task.await;
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_named_pipe_media_streams_share_listener_limiter() {
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::windows::named_pipe::ClientOptions;

        use super::{pipe_name_for_socket_path, serve_uds_with_reverse, EventBus, WorkspaceApi};

        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("bus.db"))
            .await
            .unwrap();
        let bus = EventBus::new(store);
        let api = Arc::new(HoldingMediaApi::new());
        let api_dyn: Arc<dyn WorkspaceApi> = api.clone();
        let ticket = api.mint_uds_ticket();
        let sock_path = dir.path().join("media-limiter.sock");
        let pipe_name = pipe_name_for_socket_path(&sock_path).unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

        let server_task = tokio::spawn(async move {
            serve_uds_with_reverse(
                api_dyn,
                bus,
                &sock_path,
                None,
                None,
                Arc::new(crate::reverse::PrimaryReverseRegistry::new()),
                crate::rpc_limit::RpcLimiter::unlimited(),
                async move {
                    let _ = stop_rx.await;
                },
            )
            .await
        });

        let open_pipe = || async {
            let deadline = tokio::time::Instant::now()
                + intentd_test_support::test_timeout(std::time::Duration::from_secs(5));
            loop {
                match ClientOptions::new().open(&pipe_name) {
                    Ok(c) => return c,
                    Err(_) if tokio::time::Instant::now() < deadline => {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    Err(e) => panic!("failed to open named pipe {pipe_name}: {e}"),
                }
            }
        };

        let request =
            format!("GET /media/{ticket} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        let mut active_clients = Vec::new();
        for _ in 0..crate::media::MAX_MEDIA_STREAMS_PER_PRINCIPAL {
            let mut client = open_pipe().await;
            client.write_all(request.as_bytes()).await.unwrap();
            let mut head = vec![0u8; 512];
            let n = tokio::time::timeout(
                intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
                client.read(&mut head),
            )
            .await
            .unwrap()
            .unwrap();
            let head_str = String::from_utf8_lossy(&head[..n]);
            assert!(
                head_str.starts_with("HTTP/1.1 200 OK"),
                "expected 200 OK on Windows named pipe, got: {head_str}"
            );
            active_clients.push(client);
        }

        let mut overflow = open_pipe().await;
        overflow.write_all(request.as_bytes()).await.unwrap();
        let mut overflow_resp = Vec::new();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            overflow.read_to_end(&mut overflow_resp),
        )
        .await
        .unwrap()
        .unwrap();
        let overflow_str = String::from_utf8_lossy(&overflow_resp);
        assert!(
            overflow_str.starts_with("HTTP/1.1 503 "),
            "expected 503 Service Unavailable across concurrent Windows named pipes, got: {overflow_str}"
        );

        api.finish_all_streams();
        drop(active_clients);
        let _ = stop_tx.send(());
        let _ = server_task.await;
    }
}
