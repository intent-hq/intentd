//! Smoke tests for the NATS fixture and fault proxy (`intentd_test_support::nats`).
//!
//! Each test starts its own `nats-server` on a random loopback port. Without
//! one on this host the tests print a skip message and pass, unless
//! `INTENTD_REQUIRE_NATS=1` (CI's coverage jobs), where they fail. Install the
//! pinned server with `scripts/install-nats-server.py` (the monorepo's
//! `make bootstrap-dev-host` runs it).
//!
//! The client is a minimal raw NATS protocol client, so these tests need no
//! NATS client crate.
#![cfg(unix)]

use std::net::SocketAddr;
use std::time::Duration;

use intentd_test_support::nats::{FaultProxy, NatsServer};
use intentd_test_support::test_timeout;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

/// A raw NATS protocol client: enough to subscribe, publish and receive.
struct RawClient {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

/// One delivered `MSG`: its subject and payload.
#[derive(Debug, PartialEq, Eq)]
struct Msg {
    subject: String,
    payload: Vec<u8>,
}

impl RawClient {
    /// Connect and finish the handshake (INFO, CONNECT, PING/PONG); `None`
    /// when the connection closes first.
    async fn try_connect(addr: SocketAddr) -> Option<Self> {
        let stream = TcpStream::connect(addr).await.ok()?;
        let (read, writer) = stream.into_split();
        let mut client = Self {
            reader: BufReader::new(read),
            writer,
        };
        let info = client.line().await?;
        assert!(info.starts_with("INFO "), "expected INFO, got {info:?}");
        client
            .send(b"CONNECT {\"verbose\":false,\"pedantic\":false}\r\n")
            .await
            .ok()?;
        client.flush().await.then_some(client)
    }

    async fn connect(addr: SocketAddr) -> Self {
        tokio::time::timeout(
            test_timeout(Duration::from_secs(10)),
            Self::try_connect(addr),
        )
        .await
        .expect("NATS handshake timed out")
        .expect("NATS connection closed during the handshake")
    }

    async fn send(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.writer.write_all(bytes).await
    }

    /// PING and wait for the PONG: the server has processed everything sent
    /// before. False when the connection closed.
    async fn flush(&mut self) -> bool {
        if self.send(b"PING\r\n").await.is_err() {
            return false;
        }
        loop {
            match self.line().await.as_deref() {
                Some("PONG") => return true,
                Some(line) if line.starts_with("INFO ") || line == "+OK" => {}
                Some(other) => panic!("expected PONG, got {other:?}"),
                None => return false,
            }
        }
    }

    async fn subscribe(&mut self, subject: &str) {
        self.send(format!("SUB {subject} 1\r\n").as_bytes())
            .await
            .expect("send SUB");
        assert!(self.flush().await, "connection closed after SUB");
    }

    async fn publish(&mut self, subject: &str, payload: &[u8]) {
        let mut frame = format!("PUB {subject} {}\r\n", payload.len()).into_bytes();
        frame.extend_from_slice(payload);
        frame.extend_from_slice(b"\r\n");
        self.send(&frame).await.expect("send PUB");
        assert!(self.flush().await, "connection closed after PUB");
    }

    /// The next line without its CRLF; `None` at end of stream or on error.
    async fn line(&mut self) -> Option<String> {
        let mut line = String::new();
        match self.reader.read_line(&mut line).await {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(line.trim_end_matches("\r\n").to_owned()),
        }
    }

    /// The next `MSG`, answering server PINGs; `None` when the connection closes.
    async fn next_msg(&mut self) -> Option<Msg> {
        loop {
            let line = self.line().await?;
            if line == "PING" {
                self.send(b"PONG\r\n").await.ok()?;
                continue;
            }
            let Some(rest) = line.strip_prefix("MSG ") else {
                continue;
            };
            let parts: Vec<&str> = rest.split(' ').collect();
            let len: usize = parts.last()?.parse().ok()?;
            let mut payload = vec![0; len + 2];
            self.reader.read_exact(&mut payload).await.ok()?;
            payload.truncate(len);
            return Some(Msg {
                subject: parts[0].to_owned(),
                payload,
            });
        }
    }

    async fn expect_msg(&mut self) -> Msg {
        tokio::time::timeout(test_timeout(Duration::from_secs(10)), self.next_msg())
            .await
            .expect("no NATS message in time")
            .expect("connection closed before a message")
    }
}

#[tokio::test]
async fn publishes_and_receives_through_the_fixture() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let subject = format!("{}.smoke", server.subject_prefix());
    let mut sub = RawClient::connect(server.addr()).await;
    sub.subscribe(&subject).await;
    let mut publisher = RawClient::connect(server.addr()).await;
    publisher.publish(&subject, b"hello").await;
    assert_eq!(
        sub.expect_msg().await,
        Msg {
            subject,
            payload: b"hello".to_vec()
        }
    );
    assert!(
        server.url().starts_with("nats://127.0.0.1:"),
        "{}",
        server.url()
    );
}

#[tokio::test]
async fn each_server_has_its_own_port_and_prefix() {
    let (Some(a), Some(b)) = (NatsServer::start().await, NatsServer::start().await) else {
        return;
    };
    assert_ne!(a.addr(), b.addr());
    assert_ne!(a.subject_prefix(), b.subject_prefix());
    assert!(!a.subject_prefix().contains(['.', '*', '>', ' ']));
}

#[tokio::test]
async fn publishes_and_receives_through_the_proxy() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let subject = format!("{}.proxied", server.subject_prefix());
    let mut sub = RawClient::connect(proxy.addr()).await;
    sub.subscribe(&subject).await;
    let mut publisher = RawClient::connect(proxy.addr()).await;
    publisher.publish(&subject, b"through the proxy").await;
    assert_eq!(sub.expect_msg().await.payload, b"through the proxy");
    assert!(
        proxy.url().starts_with("nats://127.0.0.1:"),
        "{}",
        proxy.url()
    );
}

#[tokio::test]
async fn cut_closes_live_connections_and_down_refuses_new_ones() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let mut client = RawClient::connect(proxy.addr()).await;

    proxy.set_down(true);
    proxy.cut();
    let closed = tokio::time::timeout(test_timeout(Duration::from_secs(10)), client.next_msg())
        .await
        .expect("cut did not close the connection");
    assert_eq!(closed, None);
    assert!(
        RawClient::try_connect(proxy.addr()).await.is_none(),
        "a down proxy completed a NATS handshake"
    );

    proxy.set_down(false);
    let subject = format!("{}.after", server.subject_prefix());
    let mut sub = RawClient::connect(proxy.addr()).await;
    sub.subscribe(&subject).await;
    RawClient::connect(server.addr())
        .await
        .publish(&subject, b"back")
        .await;
    assert_eq!(sub.expect_msg().await.payload, b"back");
}

#[tokio::test]
async fn pause_holds_messages_until_resume() {
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let subject = format!("{}.paused", server.subject_prefix());
    let mut sub = RawClient::connect(proxy.addr()).await;
    sub.subscribe(&subject).await;

    proxy.pause();
    RawClient::connect(server.addr())
        .await
        .publish(&subject, b"held")
        .await;
    assert!(
        tokio::time::timeout(test_timeout(Duration::from_millis(300)), sub.next_msg())
            .await
            .is_err(),
        "a message crossed a paused proxy"
    );
    proxy.resume();
    assert_eq!(sub.expect_msg().await.payload, b"held");
}
