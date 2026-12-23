//! `intentd-accounts` must accept `PlanetScale`'s `sslrootcert=system` URL
//! parameter on `INTENTD_ACCOUNTS_DATABASE_URL` (mapping it to sqlx's bundled
//! webpki roots and enforcing `sslmode=verify-full`), matching `intent-store`.
#![cfg(feature = "postgres")]

use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

/// Accepts one Postgres `SSLRequest` (8 bytes) and replies `S` (TLS supported),
/// records whether the client sends a TLS `ClientHello` record (`0x16`), then
/// closes the socket.
///
/// With raw `sqlx::PgPoolOptions::connect(url)`, `sslrootcert=system` causes
/// sqlx to read a local file literally named `system` as soon as the server
/// replies `S`, failing with `No such file or directory` before sending a
/// `ClientHello`. With `intent_store::postgres::connect_options`,
/// `sslrootcert=system` is mapped to the bundled webpki roots so the client
/// proceeds directly to the TLS handshake and sends `ClientHello` (`0x16`).
fn spawn_tls_accepting_stub() -> (
    std::net::SocketAddr,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub listener");
    let addr = listener.local_addr().expect("stub addr");
    let saw_client_hello = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&saw_client_hello);
    let handle = thread::spawn(move || {
        for _ in 0..4 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut req = [0u8; 8];
            if stream.read_exact(&mut req).is_ok() && req == [0, 0, 0, 8, 4, 210, 22, 47] {
                let _ = stream.write_all(b"S");
                let _ = stream.flush();
                let mut hello = [0u8; 1];
                if stream.read_exact(&mut hello).is_ok() && hello[0] == 0x16 {
                    flag.store(true, Ordering::SeqCst);
                }
            }
            drop(stream);
        }
    });
    (addr, saw_client_hello, handle)
}

#[test]
fn account_database_url_maps_sslrootcert_system_instead_of_reading_a_file() {
    let (addr, saw_client_hello, _stub) = spawn_tls_accepting_stub();
    let url = format!(
        "postgres://u:p@127.0.0.1:{}/intent_accounts?sslmode=verify-full&sslrootcert=system",
        addr.port()
    );
    let out = Command::new(env!("CARGO_BIN_EXE_intentd-accounts"))
        .arg("migrate")
        .env_clear()
        .env("INTENTD_ACCOUNTS_DATABASE_URL", &url)
        .env("RUST_LOG", "error")
        .stdin(Stdio::null())
        .output()
        .expect("run intentd-accounts migrate");

    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_ne!(out.status.code(), Some(0), "stub must not pass migrate");
    assert!(
        saw_client_hello.load(Ordering::SeqCst),
        "expected intentd-accounts to start a TLS handshake using bundled roots:\n{combined}"
    );
    assert!(
        !combined.contains("No such file or directory")
            && !combined.contains("cannot find the file")
            && !combined.contains("failed to read certificate"),
        "intentd-accounts treated sslrootcert=system as a filesystem path:\n{combined}"
    );
}

#[test]
fn account_database_url_refuses_sslrootcert_system_with_weak_sslmode() {
    let url = "postgres://u:p@127.0.0.1:1/intent_accounts?sslmode=require&sslrootcert=system";
    let out = Command::new(env!("CARGO_BIN_EXE_intentd-accounts"))
        .arg("migrate")
        .env_clear()
        .env("INTENTD_ACCOUNTS_DATABASE_URL", url)
        .env("RUST_LOG", "error")
        .stdin(Stdio::null())
        .output()
        .expect("run intentd-accounts migrate");

    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_ne!(out.status.code(), Some(0));
    assert!(
        combined.contains("sslrootcert=system needs sslmode=verify-full"),
        "expected weak sslmode with sslrootcert=system to be rejected before connecting:\n{combined}"
    );
}
