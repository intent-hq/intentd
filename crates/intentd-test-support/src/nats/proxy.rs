//! [`FaultProxy`]: an in-process TCP proxy that injects network faults.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

const BUF: usize = 16 * 1024;
/// How often a slow reader takes its next chunk.
const SLOW_TICK: Duration = Duration::from_millis(10);

#[derive(Clone, Debug, Default)]
struct Faults {
    /// Bumped by [`FaultProxy::cut`]; a connection from an older generation closes.
    generation: u64,
    down: bool,
    paused: bool,
    delay: Duration,
    /// Extra hold on chunks toward the server only.
    to_server_delay: Duration,
    /// Bytes per [`SLOW_TICK`] forwarded to the client, when set.
    slow_reader: Option<usize>,
}

/// A TCP proxy on a random `127.0.0.1` port that forwards to `upstream`.
///
/// Modes, all switchable at any time and combinable:
///
/// - [`cut`](Self::cut): close every open connection, both sides. New
///   connections are still accepted unless the proxy is down.
/// - [`set_down`](Self::set_down): close each new connection at once, so a
///   reconnecting client keeps failing (an outage). Pair it with `cut`.
/// - [`pause`](Self::pause) / [`resume`](Self::resume): stop moving bytes in
///   both directions, keeping connections open. Unread bytes back up in the
///   kernel buffers, as on a stalled network path.
/// - [`set_delay`](Self::set_delay): hold each chunk this long before
///   forwarding it, in both directions.
/// - [`set_to_server_delay`](Self::set_to_server_delay): hold each chunk
///   toward the server this long, on top of `set_delay` (a slow uplink: the
///   client's commands reach the server late, its replies do not).
/// - [`set_slow_reader`](Self::set_slow_reader): forward at most this many
///   bytes per 10 ms toward the client, so the server sees a slow consumer.
///
/// Dropping the proxy stops it and closes every connection.
pub struct FaultProxy {
    addr: SocketAddr,
    faults: watch::Sender<Faults>,
    accept: JoinHandle<()>,
}

impl FaultProxy {
    /// Listen on a random loopback port and forward to `upstream`.
    ///
    /// # Panics
    ///
    /// When no loopback port can be bound.
    pub async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind the fault proxy");
        let addr = listener.local_addr().expect("fault proxy address");
        let (faults, rx) = watch::channel(Faults::default());
        let accept = tokio::spawn(accept_loop(listener, upstream, rx));
        Self {
            addr,
            faults,
            accept,
        }
    }

    /// The address clients connect to.
    #[must_use]
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// `nats://127.0.0.1:<port>` of the proxy.
    #[must_use]
    pub fn url(&self) -> String {
        format!("nats://{}", self.addr)
    }

    /// Close every open connection.
    pub fn cut(&self) {
        self.faults.send_modify(|f| f.generation += 1);
    }

    /// While `down`, close each new connection as soon as it is accepted.
    pub fn set_down(&self, down: bool) {
        self.faults.send_modify(|f| f.down = down);
    }

    /// Stop forwarding bytes until [`resume`](Self::resume).
    pub fn pause(&self) {
        self.faults.send_modify(|f| f.paused = true);
    }

    /// Forward bytes again after [`pause`](Self::pause).
    pub fn resume(&self) {
        self.faults.send_modify(|f| f.paused = false);
    }

    /// Hold each forwarded chunk for `delay` (zero turns it off).
    pub fn set_delay(&self, delay: Duration) {
        self.faults.send_modify(|f| f.delay = delay);
    }

    /// Hold each chunk toward the server for `delay` more (zero turns it
    /// off); chunks toward the client are not held by it.
    pub fn set_to_server_delay(&self, delay: Duration) {
        self.faults.send_modify(|f| f.to_server_delay = delay);
    }

    /// Forward at most `bytes_per_tick` bytes per 10 ms toward the client
    /// (`None` turns it off). Zero is treated as one byte.
    pub fn set_slow_reader(&self, bytes_per_tick: Option<usize>) {
        self.faults
            .send_modify(|f| f.slow_reader = bytes_per_tick.map(|n| n.max(1)));
    }
}

impl Drop for FaultProxy {
    fn drop(&mut self) {
        // Aborting the accept task drops its JoinSet, which aborts every
        // connection task and closes their sockets.
        self.accept.abort();
    }
}

async fn accept_loop(listener: TcpListener, upstream: SocketAddr, faults: watch::Receiver<Faults>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((client, _)) = accepted else {
                    // A persistent error (EMFILE) would otherwise spin.
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                };
                // Read the generation here, not in the task: a cut between
                // this accept and the task's first poll must close it too.
                let (down, generation) = {
                    let faults = faults.borrow();
                    (faults.down, faults.generation)
                };
                if down {
                    drop(client);
                    continue;
                }
                connections.spawn(connection(client, upstream, generation, faults.clone()));
            }
            Some(_) = connections.join_next() => {}
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    ToServer,
    ToClient,
}

async fn connection(
    client: TcpStream,
    upstream: SocketAddr,
    generation: u64,
    mut faults: watch::Receiver<Faults>,
) {
    let Ok(server) = TcpStream::connect(upstream).await else {
        return;
    };
    let _ = client.set_nodelay(true);
    let _ = server.set_nodelay(true);
    let (client_read, client_write) = client.into_split();
    let (server_read, server_write) = server.into_split();
    let to_server = forward(
        client_read,
        server_write,
        faults.clone(),
        Direction::ToServer,
    );
    let to_client = forward(
        server_read,
        client_write,
        faults.clone(),
        Direction::ToClient,
    );
    // The first side to finish (EOF, error, or a cut) closes both: dropping
    // the halves closes the sockets.
    tokio::select! {
        () = to_server => {}
        () = to_client => {}
        _ = faults.wait_for(|f| f.generation != generation) => {}
    }
}

async fn forward(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut faults: watch::Receiver<Faults>,
    direction: Direction,
) {
    let mut buf = vec![0; BUF];
    loop {
        if faults.wait_for(|f| !f.paused).await.is_err() {
            return;
        }
        let limit = match direction {
            Direction::ToClient => faults.borrow().slow_reader.unwrap_or(BUF).min(BUF),
            Direction::ToServer => BUF,
        };
        let read = tokio::select! {
            // Fault changes first, so a read never uses a stale limit.
            biased;
            // Re-check pause and the slow-reader limit when they change.
            changed = faults.changed() => {
                if changed.is_err() { return; }
                continue;
            }
            read = from.read(&mut buf[..limit]) => read,
        };
        let n = match read {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        let delay = {
            let faults = faults.borrow();
            match direction {
                Direction::ToServer => faults.delay + faults.to_server_delay,
                Direction::ToClient => faults.delay,
            }
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        // A pause that started while this chunk was read holds it too.
        if faults.wait_for(|f| !f.paused).await.is_err() {
            return;
        }
        if to.write_all(&buf[..n]).await.is_err() {
            return;
        }
        if direction == Direction::ToClient && faults.borrow().slow_reader.is_some() {
            tokio::time::sleep(SLOW_TICK).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_timeout;

    /// An upstream that echoes every byte back.
    async fn echo_server() -> SocketAddr {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let (mut read, mut write) = stream.into_split();
                    let _ = tokio::io::copy(&mut read, &mut write).await;
                });
            }
        });
        addr
    }

    async fn roundtrip(stream: &mut TcpStream, bytes: &[u8]) -> Vec<u8> {
        stream.write_all(bytes).await.unwrap();
        let mut back = vec![0; bytes.len()];
        tokio::time::timeout(
            test_timeout(Duration::from_secs(10)),
            stream.read_exact(&mut back),
        )
        .await
        .expect("echo timed out")
        .expect("echo read");
        back
    }

    async fn reads_eof(stream: &mut TcpStream) -> bool {
        let mut byte = [0u8; 1];
        matches!(
            tokio::time::timeout(
                test_timeout(Duration::from_secs(10)),
                stream.read(&mut byte)
            )
            .await,
            Ok(Ok(0) | Err(_))
        )
    }

    #[tokio::test]
    async fn forwards_both_ways() {
        let proxy = FaultProxy::start(echo_server().await).await;
        let mut stream = TcpStream::connect(proxy.addr()).await.unwrap();
        assert_eq!(roundtrip(&mut stream, b"ping").await, b"ping");
    }

    #[tokio::test]
    async fn cut_closes_open_connections_only() {
        let proxy = FaultProxy::start(echo_server().await).await;
        let mut old = TcpStream::connect(proxy.addr()).await.unwrap();
        assert_eq!(roundtrip(&mut old, b"a").await, b"a");
        proxy.cut();
        assert!(reads_eof(&mut old).await, "cut left the connection open");
        let mut new = TcpStream::connect(proxy.addr()).await.unwrap();
        assert_eq!(roundtrip(&mut new, b"b").await, b"b");
    }

    #[tokio::test]
    async fn down_closes_new_connections() {
        let proxy = FaultProxy::start(echo_server().await).await;
        proxy.set_down(true);
        let mut refused = TcpStream::connect(proxy.addr()).await.unwrap();
        let _ = refused.write_all(b"x").await;
        assert!(
            reads_eof(&mut refused).await,
            "a down proxy kept a connection"
        );
        proxy.set_down(false);
        let mut stream = TcpStream::connect(proxy.addr()).await.unwrap();
        assert_eq!(roundtrip(&mut stream, b"up").await, b"up");
    }

    #[tokio::test]
    async fn pause_holds_bytes_until_resume() {
        let proxy = FaultProxy::start(echo_server().await).await;
        let mut stream = TcpStream::connect(proxy.addr()).await.unwrap();
        assert_eq!(roundtrip(&mut stream, b"1").await, b"1");
        proxy.pause();
        stream.write_all(b"2").await.unwrap();
        let mut byte = [0u8; 1];
        assert!(
            tokio::time::timeout(
                test_timeout(Duration::from_millis(200)),
                stream.read(&mut byte)
            )
            .await
            .is_err(),
            "a byte crossed a paused proxy"
        );
        proxy.resume();
        tokio::time::timeout(
            test_timeout(Duration::from_secs(10)),
            stream.read_exact(&mut byte),
        )
        .await
        .expect("resume did not release the byte")
        .unwrap();
        assert_eq!(&byte, b"2");
    }

    #[tokio::test]
    async fn delay_holds_each_chunk() {
        let proxy = FaultProxy::start(echo_server().await).await;
        let mut stream = TcpStream::connect(proxy.addr()).await.unwrap();
        proxy.set_delay(Duration::from_millis(100));
        let started = std::time::Instant::now();
        assert_eq!(roundtrip(&mut stream, b"slow").await, b"slow");
        // One chunk each way: at least twice the delay.
        assert!(
            started.elapsed() >= Duration::from_millis(200),
            "{:?}",
            started.elapsed()
        );
        proxy.set_delay(Duration::ZERO);
        assert_eq!(roundtrip(&mut stream, b"fast").await, b"fast");
    }

    #[tokio::test]
    async fn to_server_delay_holds_only_the_uplink() {
        let proxy = FaultProxy::start(echo_server().await).await;
        let mut stream = TcpStream::connect(proxy.addr()).await.unwrap();
        proxy.set_to_server_delay(Duration::from_millis(100));
        let started = std::time::Instant::now();
        assert_eq!(roundtrip(&mut stream, b"up").await, b"up");
        // Held once, toward the echo server.
        assert!(
            started.elapsed() >= Duration::from_millis(100),
            "{:?}",
            started.elapsed()
        );
        proxy.set_to_server_delay(Duration::ZERO);
        assert_eq!(roundtrip(&mut stream, b"fast").await, b"fast");
    }

    #[tokio::test]
    async fn slow_reader_throttles_toward_the_client() {
        let proxy = FaultProxy::start(echo_server().await).await;
        let mut stream = TcpStream::connect(proxy.addr()).await.unwrap();
        proxy.set_slow_reader(Some(10));
        let payload = vec![7u8; 200];
        let started = std::time::Instant::now();
        assert_eq!(roundtrip(&mut stream, &payload).await, payload);
        // 200 bytes at 10 bytes per 10 ms tick: at least 19 ticks.
        assert!(
            started.elapsed() >= SLOW_TICK * 19,
            "{:?}",
            started.elapsed()
        );
    }
}
