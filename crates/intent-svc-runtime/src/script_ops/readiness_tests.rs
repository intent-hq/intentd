use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[test]
fn health_url_accepts_only_loopback_http_and_paths() {
    for ok in [
        "http://localhost:3000/health",
        "http://LOCALHOST:3000",
        "https://localhost/ready?x=1",
        "http://127.0.0.1:8080/",
        "http://127.9.8.7:1/",
        "http://[::1]:5173/health",
        "/health",
        "/ready?probe=1",
    ] {
        assert!(validate_health_url(ok).is_ok(), "{ok} should be accepted");
    }
    for bad in [
        "",
        "//evil.example/health",
        "ftp://localhost/",
        "http://daemon.localhost:3000/",
        "http://example.com/",
        "http://10.0.0.5:3000/",
        "http://0.0.0.0:3000/",
        "http://[::]:3000/",
        "http://[::ffff:127.0.0.1]:3000/",
        "http://user:pw@localhost:3000/",
        "http://localhost:3000/#frag",
        "http://localhost:3000/a\\b",
        "http://localhost:3000/a b",
        "http://localhost:3000/\u{7}",
        "http://localhost:0/",
        "http://localhost:99999/",
        "http://localhost:/",
        "http://127.1/",
        "health",
    ] {
        assert!(
            validate_health_url(bad).is_err(),
            "{bad:?} should be refused"
        );
    }
    let long = format!("/{}", "a".repeat(HEALTH_URL_MAX_BYTES));
    assert!(validate_health_url(&long).is_err());
}

#[test]
fn relative_health_url_resolves_against_the_detected_origin() {
    assert_eq!(resolve("/health", None), Resolved::Wait);
    let Resolved::Target(target) = resolve("/health?a=1", Some("http://localhost:5173/app/x?y"))
    else {
        panic!("expected a target");
    };
    assert_eq!(target.port, 5173);
    assert_eq!(target.path, "/health?a=1");
    assert_eq!(target.host, Host::Localhost);
    assert_eq!(
        resolve("/health", Some("http://example.com:80/")),
        Resolved::Unsafe
    );
    assert_eq!(resolve("http://example.com/", None), Resolved::Unsafe);
    assert!(matches!(
        resolve("http://127.0.0.1:9/x", None),
        Resolved::Target(_)
    ));
}

#[test]
fn localhost_connects_to_both_loopback_families_without_dns() {
    let Resolved::Target(target) = resolve("http://localhost:4000/", None) else {
        panic!("expected a target");
    };
    let addrs = target.addrs();
    assert_eq!(addrs.len(), 2);
    assert!(addrs
        .iter()
        .all(|a| a.ip().is_loopback() && a.port() == 4000));
    let request = String::from_utf8(target.request()).unwrap();
    assert!(request.starts_with("GET / HTTP/1.1\r\nHost: localhost:4000\r\n"));
    assert!(!request.to_ascii_lowercase().contains("cookie"));
    assert!(!request.to_ascii_lowercase().contains("authorization"));
}

#[test]
fn ready_pattern_refuses_controls_and_oversize() {
    assert!(validate_ready_pattern("Listening on").is_ok());
    assert!(validate_ready_pattern("").is_err());
    assert!(validate_ready_pattern("a\nb").is_err());
    assert!(validate_ready_pattern("a\rb").is_err());
    assert!(validate_ready_pattern("a\u{1b}b").is_err());
    assert!(validate_ready_pattern(&"x".repeat(READY_PATTERN_MAX_BYTES)).is_ok());
    assert!(validate_ready_pattern(&"x".repeat(READY_PATTERN_MAX_BYTES + 1)).is_err());
}

fn feed_all(pattern: &str, chunks: &[&[u8]]) -> bool {
    let mut m = ReadyMatcher::new(pattern);
    chunks.iter().any(|c| m.feed(c))
}

#[test]
fn matcher_spans_chunks_utf8_and_ansi_fragments() {
    assert!(feed_all(
        "ready ✓",
        &[b"server rea", b"dy \xE2", b"\x9C\x93 ok"]
    ));
    assert!(feed_all(
        "READY",
        &[b"\x1b[3", b"2mRE", b"\x1b]0;title\x07AD", b"\x1b[0", b"mY"]
    ));
    assert!(feed_all("READY", &[b"RE\x1b]8;;http://x\x1b", b"\\ADY"]));
}

#[test]
fn matcher_never_spans_a_line_boundary() {
    assert!(!feed_all("READY", &[b"REA\nDY"]));
    assert!(!feed_all("READY", &[b"REA\r", b"DY"]));
    assert!(feed_all("READY", &[b"x\r\nREADY\r\n"]));
}

#[test]
fn matcher_is_case_sensitive_and_literal() {
    assert!(!feed_all("Ready", &[b"READY\n"]));
    assert!(!feed_all("a.c", &[b"abc\n"]));
    assert!(feed_all("a.c", &[b"xa.cx"]));
}

#[test]
fn matcher_keeps_bounded_state_and_reset_drops_partials() {
    let mut m = ReadyMatcher::new("needle");
    assert!(!m.feed(&vec![b'x'; 100_000]));
    assert!(m.line.len() < "needle".len());
    assert!(!m.feed(b"nee"));
    m.reset();
    assert!(!m.feed(b"dle"));
    assert!(m.feed(b" needle"));
}

#[test]
fn matcher_drops_overlong_ansi_sequences() {
    let mut m = ReadyMatcher::new("READY");
    let mut bytes = b"\x1b]".to_vec();
    bytes.extend(std::iter::repeat_n(b'z', ANSI_MAX_BYTES + 10));
    bytes.extend_from_slice(b"READY");
    assert!(m.feed(&bytes));
}

#[test]
fn status_line_parsing() {
    assert_eq!(
        parse_status(b"HTTP/1.1 204 No Content\r\n\r\n"),
        CheckResult::Http {
            status: Some(204),
            error: None
        }
    );
    assert_eq!(
        parse_status(b"HTTP/1.0 503 Busy\r\n\r\n"),
        CheckResult::Http {
            status: Some(503),
            error: Some(HTTP_STATUS)
        }
    );
    assert_eq!(
        parse_status(b"HTTP/1.1 700 X\r\n\r\n"),
        failed(CONNECTION_FAILED)
    );
    assert_eq!(parse_status(b"garbage\r\n\r\n"), failed(CONNECTION_FAILED));
}

#[test]
fn check_results_latch_and_clear_metadata() {
    let mut check = AttemptCheck::default();
    assert!(!check.apply(
        &CheckResult::Http {
            status: Some(503),
            error: Some(HTTP_STATUS)
        },
        "t1".into()
    ));
    assert_eq!(check.last_status, Some(503));
    assert!(!check.apply(&failed(TIMEOUT), "t2".into()));
    assert_eq!(
        check.last_status, None,
        "a network failure clears lastStatus"
    );
    assert_eq!(check.last_error, Some(TIMEOUT));
    assert!(check.apply(
        &CheckResult::Http {
            status: Some(200),
            error: None
        },
        "t3".into()
    ));
    assert_eq!(check.last_error, None);
    assert!(
        !check.apply(&failed(TIMEOUT), "t4".into()),
        "ready is a latch"
    );
    assert!(check.ready);
    assert_eq!(check.checked_at.as_deref(), Some("t3"));
}

async fn serve_once(response: Vec<u8>) -> (u16, tokio::task::JoinHandle<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut req = vec![0u8; 4096];
        let n = sock.read(&mut req).await.unwrap_or(0);
        req.truncate(n);
        let _ = sock.write_all(&response).await;
        let _ = sock.flush().await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        req
    });
    (port, task)
}

fn target(port: u16, path: &str) -> Target {
    match resolve(&format!("http://127.0.0.1:{port}{path}"), None) {
        Resolved::Target(t) => t,
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn probe_reads_only_the_head_and_never_follows_redirects() {
    let (port, server) = serve_once(
        b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/elsewhere\r\nContent-Length: 1000000\r\n\r\nbody"
            .to_vec(),
    )
    .await;
    let result = probe(&target(port, "/health?q=1")).await;
    assert_eq!(
        result,
        CheckResult::Http {
            status: Some(302),
            error: Some(HTTP_STATUS)
        }
    );
    let req = String::from_utf8(server.await.unwrap()).unwrap();
    assert!(req.starts_with("GET /health?q=1 HTTP/1.1\r\n"), "{req}");
}

#[tokio::test]
async fn probe_success_does_not_wait_for_the_body() {
    let (port, _server) =
        serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 999999\r\n\r\npartial".to_vec()).await;
    // The server keeps the connection open with the body unsent: waiting
    // for it would end in `timeout`.
    assert_eq!(
        probe(&target(port, "/")).await,
        CheckResult::Http {
            status: Some(200),
            error: None
        }
    );
}

#[tokio::test]
async fn probe_refuses_oversized_headers() {
    let mut response = b"HTTP/1.1 200 OK\r\n".to_vec();
    for i in 0..400 {
        response.extend_from_slice(format!("X-Filler-{i}: {}\r\n", "v".repeat(40)).as_bytes());
    }
    response.extend_from_slice(b"\r\n");
    let (port, _server) = serve_once(response).await;
    assert_eq!(probe(&target(port, "/")).await, failed(CONNECTION_FAILED));
}

#[tokio::test]
async fn probe_times_out_on_a_silent_server() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _hold = tokio::spawn(async move {
        let (_sock, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });
    assert_eq!(probe(&target(port, "/")).await, failed(TIMEOUT));
}

#[tokio::test]
async fn probe_reports_a_refused_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    assert_eq!(probe(&target(port, "/")).await, failed(CONNECTION_FAILED));
}

#[tokio::test]
async fn tls_probe_against_plain_http_is_tls_failed() {
    let (port, _server) = serve_once(b"HTTP/1.1 200 OK\r\n\r\n".to_vec()).await;
    let Resolved::Target(t) = resolve(&format!("https://127.0.0.1:{port}/"), None) else {
        panic!("expected a target");
    };
    assert_eq!(probe(&t).await, failed(TLS_FAILED));
}
