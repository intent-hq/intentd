//! Smoke test for the `MinIO` fixture (`intentd_test_support::minio`).
//!
//! Starts a real `minio` server on a random loopback port. Without one on this
//! host the test prints a skip message and passes, unless
//! `INTENTD_REQUIRE_MINIO=1` (CI's test/coverage jobs), where it fails.
#![cfg(unix)]

use intentd_test_support::minio::MinioServer;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

#[tokio::test]
async fn minio_starts_serves_health_and_stops() {
    let Some(mut server) = MinioServer::start().await else {
        return;
    };
    let addr = server.addr();
    assert_ne!(addr.port(), 0);
    assert_eq!(server.endpoint_url(), format!("http://{addr}"));

    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect to live minio");
    let req =
        format!("GET /minio/health/live HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write probe");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .await
        .expect("read probe");
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "expected 200 OK from /minio/health/live, got: {response:?}"
    );

    server.kill();
}
