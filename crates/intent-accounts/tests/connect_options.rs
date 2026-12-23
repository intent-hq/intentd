//! `intentd-accounts` must accept `PlanetScale`'s `sslrootcert=system` URL
//! parameter on `INTENTD_ACCOUNTS_DATABASE_URL` (mapping it to sqlx's bundled
//! webpki roots and enforcing `sslmode=verify-full`), matching `intent-store`.
#![cfg(feature = "postgres")]

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use intentd_test_support::test_timeout;

/// Accepts Postgres `SSLRequest` frames (8 bytes) and replies `S` (TLS
/// supported), recording whether the client then sends a TLS `ClientHello`
/// record (`0x16`). Stops and joins cleanly on [`TlsStub::stop`].
///
/// With raw `sqlx::PgPoolOptions::connect(url)`, `sslrootcert=system` causes
/// sqlx to read a local file literally named `system` as soon as the server
/// replies `S`, failing with `No such file or directory` before sending a
/// `ClientHello`. With `intent_store::postgres::connect_options`,
/// `sslrootcert=system` is mapped to the bundled webpki roots so the client
/// proceeds directly to the TLS handshake and sends `ClientHello` (`0x16`).
struct TlsStub {
    addr: SocketAddr,
    saw_client_hello: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl TlsStub {
    fn spawn() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub listener");
        let addr = listener.local_addr().expect("stub addr");
        let saw_client_hello = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&saw_client_hello);
        let stop_flag = Arc::clone(&stop);
        let read_timeout = test_timeout(Duration::from_secs(10));
        let handle = thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                if stop_flag.load(Ordering::SeqCst) {
                    break;
                }
                let _ = stream.set_read_timeout(Some(read_timeout));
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
        Self {
            addr,
            saw_client_hello,
            stop,
            handle: Some(handle),
        }
    }

    fn stop(mut self) -> bool {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            handle.join().expect("join stub listener");
        }
        self.saw_client_hello.load(Ordering::SeqCst)
    }
}

impl Drop for TlsStub {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[test]
fn account_database_url_maps_sslrootcert_system_instead_of_reading_a_file() {
    let stub = TlsStub::spawn();
    let url = format!(
        "postgres://u:p@127.0.0.1:{}/intent_accounts?sslmode=verify-full&sslrootcert=system",
        stub.addr.port()
    );
    let out = Command::new(env!("CARGO_BIN_EXE_intentd-accounts"))
        .arg("migrate")
        .env_clear()
        .env("INTENTD_ACCOUNTS_DATABASE_URL", &url)
        .env("RUST_LOG", "error")
        .stdin(Stdio::null())
        .output()
        .expect("run intentd-accounts migrate");

    let saw_client_hello = stub.stop();
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        out.status.code(),
        Some(1),
        "stub must fail migrate cleanly with ExitCode::FAILURE:\n{combined}"
    );
    assert!(
        saw_client_hello,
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
    assert_eq!(
        out.status.code(),
        Some(1),
        "expected ExitCode::FAILURE:\n{combined}"
    );
    assert!(
        combined.contains("sslrootcert=system needs sslmode=verify-full"),
        "expected weak sslmode with sslrootcert=system to be rejected before connecting:\n{combined}"
    );
}
