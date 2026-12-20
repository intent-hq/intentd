//! Connection timeouts of the account API behind a load balancer: an idle
//! keep-alive connection must outlive the AWS ALB's 60 s idle timeout, or
//! the ALB reuses a connection the server just closed and answers 502.
//! Slow request heads are still cut off.
//!
//! The clock is paused and only `/healthz` is called, so no database is
//! needed (the pool is lazy and never connects).

#![cfg(feature = "postgres")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use intent_accounts::{AccountService, AccountsConfig, ConnLimits, SystemClock};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const HEALTHZ: &[u8] = b"GET /healthz HTTP/1.1\r\nHost: accounts\r\n\r\n";

async fn server() -> (std::net::SocketAddr, tokio::sync::oneshot::Sender<()>) {
    server_with(ConnLimits::default()).await
}

async fn server_with(
    limits: ConnLimits,
) -> (std::net::SocketAddr, tokio::sync::oneshot::Sender<()>) {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused@127.0.0.1:1/unused")
        .expect("lazy pool");
    let service = Arc::new(AccountService::new(
        pool,
        AccountsConfig::new(url::Url::parse("https://accounts.test/").unwrap()),
        BTreeMap::new(),
        Arc::new(SystemClock),
        intent_accounts::keys::Keyring::random("unused"),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(intent_accounts::http::serve_with(
        listener,
        service,
        limits,
        async {
            let _ = stopped.await;
        },
    ));
    (addr, stop)
}

/// Sends one request and reads its whole response (`Content-Length`).
async fn round_trip(conn: &mut TcpStream) -> String {
    conn.write_all(HEALTHZ).await.unwrap();
    read_response(conn).await
}

/// Reads one whole response (`Content-Length`).
async fn read_response(conn: &mut TcpStream) -> String {
    let mut response = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        let n = conn.read(&mut buf).await.unwrap();
        assert!(n > 0, "connection closed before the response ended");
        response.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&response);
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if body.len() >= length {
                return text.into_owned();
            }
        }
    }
}

/// Whether the server closed `conn` (EOF on read).
async fn closed(conn: &mut TcpStream) -> bool {
    let mut buf = [0u8; 16];
    matches!(conn.read(&mut buf).await, Ok(0) | Err(_))
}

#[tokio::test(start_paused = true)]
async fn idle_keep_alive_connection_outlives_the_load_balancer_idle_timeout() {
    let (addr, _stop) = server().await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    assert!(round_trip(&mut conn).await.starts_with("HTTP/1.1 200"));
    // The ALB keeps an idle connection for 60 s and may reuse it until then.
    // timing-guard: paused clock; models the load balancer's idle wait.
    tokio::time::sleep(Duration::from_secs(70)).await;
    assert!(
        round_trip(&mut conn).await.starts_with("HTTP/1.1 200"),
        "the server closed an idle connection the load balancer could still reuse"
    );
}

#[tokio::test(start_paused = true)]
async fn idle_keep_alive_connection_closes_after_the_keep_alive_timeout() {
    let (addr, _stop) = server().await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    assert!(round_trip(&mut conn).await.starts_with("HTTP/1.1 200"));
    // Nothing arrives: the read waits until the server closes, which the
    // paused clock reaches by jumping to the server's idle deadline.
    let before = tokio::time::Instant::now();
    assert!(closed(&mut conn).await);
    let waited = before.elapsed();
    // elapsed-assert: allow — paused clock: `waited` is the server's deadline
    assert!(waited > Duration::from_secs(60), "closed after {waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_slow_request_head_is_still_cut_off() {
    let (addr, _stop) = server().await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    assert!(round_trip(&mut conn).await.starts_with("HTTP/1.1 200"));
    // Half a request head, then nothing.
    conn.write_all(b"GET /healthz HTTP/1.1\r\nHost: acc")
        .await
        .unwrap();
    let before = tokio::time::Instant::now();
    assert!(closed(&mut conn).await);
    let waited = before.elapsed();
    // The head deadline, not an immediate close and not the idle one.
    // elapsed-assert: allow — paused clock: `waited` is the server's deadline
    assert!(
        waited > Duration::from_secs(9) && waited <= Duration::from_secs(10),
        "head allowed {waited:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_bare_lf_request_leaves_the_connection_idle_not_in_a_head() {
    let (addr, _stop) = server().await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    // hyper (httparse) accepts heads whose lines end in a bare LF.
    let lf = b"GET /healthz HTTP/1.1\nHost: accounts\n\n";
    conn.write_all(lf).await.unwrap();
    assert!(read_response(&mut conn).await.starts_with("HTTP/1.1 200"));
    // timing-guard: paused clock; models the load balancer's idle wait.
    tokio::time::sleep(Duration::from_secs(70)).await;
    conn.write_all(lf).await.unwrap();
    assert!(
        read_response(&mut conn).await.starts_with("HTTP/1.1 200"),
        "an LF-only request was taken for a partial head and the idle connection closed"
    );
}

#[tokio::test(start_paused = true)]
async fn the_keep_alive_timeout_is_configurable() {
    let (addr, _stop) = server_with(ConnLimits {
        keep_alive_idle: Duration::from_secs(120),
        ..ConnLimits::default()
    })
    .await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    assert!(round_trip(&mut conn).await.starts_with("HTTP/1.1 200"));
    // timing-guard: paused clock; past the 75 s default.
    tokio::time::sleep(Duration::from_secs(100)).await;
    assert!(round_trip(&mut conn).await.starts_with("HTTP/1.1 200"));
    let before = tokio::time::Instant::now();
    assert!(closed(&mut conn).await);
    // The deadline restarts after each answer.
    assert_eq!(before.elapsed(), Duration::from_secs(120));
}

#[tokio::test(start_paused = true)]
async fn a_new_connection_that_sends_nothing_closes_after_the_keep_alive_timeout() {
    let (addr, _stop) = server().await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    let before = tokio::time::Instant::now();
    assert!(closed(&mut conn).await);
    assert_eq!(before.elapsed(), ConnLimits::default().keep_alive_idle);
}

#[tokio::test(start_paused = true)]
async fn a_pipelined_partial_head_is_cut_off_like_any_slow_head() {
    let (addr, _stop) = server().await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    // One write: a whole request, then half of the next head. The server
    // reads both at once, so no later read marks the second head's start.
    let mut bytes = HEALTHZ.to_vec();
    bytes.extend_from_slice(b"GET /healthz HTTP/1.1\r\nHost: acc");
    conn.write_all(&bytes).await.unwrap();
    assert!(read_response(&mut conn).await.starts_with("HTTP/1.1 200"));
    let before = tokio::time::Instant::now();
    assert!(closed(&mut conn).await);
    let waited = before.elapsed();
    // elapsed-assert: allow — paused clock: `waited` is the server's deadline
    assert!(waited <= Duration::from_secs(10), "head allowed {waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_request_body_is_not_taken_for_the_next_head() {
    let (addr, _stop) = server().await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    conn.write_all(
        b"POST /nowhere HTTP/1.1\r\nHost: accounts\r\nContent-Length: 11\r\n\r\n{\"a\": true}",
    )
    .await
    .unwrap();
    assert!(read_response(&mut conn).await.starts_with("HTTP/1.1 404"));
    // timing-guard: paused clock; models the load balancer's idle wait.
    tokio::time::sleep(Duration::from_secs(70)).await;
    assert!(
        round_trip(&mut conn).await.starts_with("HTTP/1.1 200"),
        "the body was taken for a slow head and the idle connection closed"
    );
}
