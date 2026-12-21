//! A real `minio` S3 server for tests.
//!
//! [`MinioServer::start`] runs `minio server` on a random loopback port
//! (`127.0.0.1:0`) with its own temp data folder, the way [`crate::nats::NatsServer`]
//! runs `nats-server`. The process is a [`GuardedChild`], so a panicking or
//! killed test never leaves it behind.
//!
//! The binary is `$INTENTD_MINIO_SERVER` when set (a broken override always
//! fails), else `minio` on PATH. Install the pinned version with intentd's
//! `scripts/install-minio.py`. Without one, [`MinioServer::start`] prints a
//! skip message and returns `None`, unless `INTENTD_REQUIRE_MINIO=1` (CI's
//! test/coverage jobs), where it panics. It works under the monorepo's
//! `HERMETIC=1`, which hides only provider CLIs.

use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::{record_test_tempdir, test_timeout, GuardedChild};

/// Path of the `minio` binary to run, overriding the PATH lookup.
pub const MINIO_SERVER_ENV: &str = "INTENTD_MINIO_SERVER";
/// `1` makes a missing `minio` binary a test failure instead of a skip.
pub const REQUIRE_MINIO_ENV: &str = "INTENTD_REQUIRE_MINIO";

const ROOT_USER: &str = "intenttest";
const ROOT_PASSWORD: &str = "intenttestsecret";

/// What [`locate`] resolved: a binary to run, or a reason to skip.
#[derive(Debug, PartialEq, Eq)]
pub enum Located {
    /// Run this binary.
    Found(PathBuf),
    /// Skip the test, with this reason.
    Skip(String),
}

/// Resolve the binary from the override (`$INTENTD_MINIO_SERVER`), the PATH
/// value and the require flag. Panics when the server is required and
/// missing. Pure, so the skip and require rules are testable without
/// touching the process environment.
///
/// # Panics
///
/// When `required` and no usable binary is found, or when the
/// `$INTENTD_MINIO_SERVER` override is set but not an executable file.
#[must_use]
#[track_caller]
pub fn locate(
    override_path: Option<OsString>,
    path: Option<&std::ffi::OsStr>,
    required: bool,
) -> Located {
    let missing = |reason: String| {
        assert!(
            !required,
            "{REQUIRE_MINIO_ENV}=1 but {reason}; install it with scripts/install-minio.py"
        );
        Located::Skip(format!(
            "skipping: {reason} (install it with intentd's scripts/install-minio.py)"
        ))
    };
    if let Some(binary) = override_path.filter(|value| !value.is_empty()) {
        let binary = PathBuf::from(binary);
        // An explicit override that does not work is a setup error, never a skip.
        assert!(
            is_executable(&binary),
            "{MINIO_SERVER_ENV}={} is not an executable file",
            binary.display()
        );
        return Located::Found(binary);
    }
    path.into_iter()
        .flat_map(std::env::split_paths)
        .map(|dir| dir.join("minio"))
        .find(|candidate| is_executable(candidate))
        .map_or_else(
            || missing("minio is not on PATH".to_owned()),
            Located::Found,
        )
}

fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt as _;
    path.metadata()
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

/// A running `minio` server on `127.0.0.1`, killed on drop.
pub struct MinioServer {
    child: GuardedChild,
    addr: SocketAddr,
    dir: tempfile::TempDir,
}

impl MinioServer {
    /// Start a server on a random loopback port and wait until `/minio/health/live`
    /// returns `200 OK`. Returns `None` (after printing a skip message to stderr)
    /// when no `minio` binary is installed and `INTENTD_REQUIRE_MINIO` is not `1`.
    ///
    /// # Panics
    ///
    /// When the server is required and missing, or does not start.
    pub async fn start() -> Option<Self> {
        let required = std::env::var(REQUIRE_MINIO_ENV).as_deref() == Ok("1");
        let binary = match locate(
            std::env::var_os(MINIO_SERVER_ENV),
            std::env::var_os("PATH").as_deref(),
            required,
        ) {
            Located::Found(binary) => binary,
            Located::Skip(reason) => {
                eprintln!("{reason}");
                return None;
            }
        };
        Some(Self::start_binary(&binary).await)
    }

    /// Start `binary` on a random loopback port.
    ///
    /// # Panics
    ///
    /// When the server cannot be spawned or does not become healthy in time.
    pub async fn start_binary(binary: &Path) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("intentd-minio-")
            .tempdir()
            .expect("create the minio temp folder");
        record_test_tempdir(dir.path());
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).expect("create minio data folder");
        let log_path = dir.path().join("minio.log");
        let stdout_log = std::fs::File::create(&log_path).expect("create minio log file");
        let stderr_log = stdout_log.try_clone().expect("clone minio log file");

        let mut command = Command::new(binary);
        command
            .arg("server")
            .arg(&data_dir)
            .args(["--address", "127.0.0.1:0"])
            .env("MINIO_ROOT_USER", ROOT_USER)
            .env("MINIO_ROOT_PASSWORD", ROOT_PASSWORD)
            .env("MINIO_BROWSER", "off")
            .env("MINIO_UPDATE", "off")
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout_log))
            .stderr(Stdio::from(stderr_log));

        let child = GuardedChild::spawn(&mut command)
            .unwrap_or_else(|err| panic!("spawn {}: {err}", binary.display()));
        let mut server = Self {
            child,
            addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            dir,
        };
        server.addr = server.wait_ready().await;
        server
    }

    /// Wait for `MinIO` to log its `API: http://127.0.0.1:<port>` line, then
    /// wait for `GET /minio/health/live` to return HTTP 200.
    async fn wait_ready(&mut self) -> SocketAddr {
        let deadline = tokio::time::Instant::now() + test_timeout(Duration::from_secs(30));
        let mut discovered = None;
        loop {
            if let Ok(Some(status)) = self.child.try_wait() {
                panic!("minio exited at start ({status}):\n{}", self.log());
            }
            if discovered.is_none() {
                discovered = parse_api_addr(&self.log());
            }
            if let Some(addr) = discovered {
                if health_live(addr).await {
                    return addr;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "minio did not become healthy in time:\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The S3 endpoint URL, `http://127.0.0.1:<port>`.
    #[must_use]
    pub fn endpoint_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The listening socket address.
    #[must_use]
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The root access key configured for this test server.
    #[must_use]
    pub fn access_key(&self) -> &str {
        ROOT_USER
    }

    /// The root secret key configured for this test server.
    #[must_use]
    pub fn secret_key(&self) -> &str {
        ROOT_PASSWORD
    }

    /// The server's combined stdout and stderr log so far, for failure messages.
    #[must_use]
    pub fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("minio.log")).unwrap_or_default()
    }

    /// Kill the server now (simulating an outage). Dropping it does the same.
    pub fn kill(&mut self) {
        let _ = self.child.kill_tree();
    }
}

/// Extract the `127.0.0.1:<port>` address from `MinIO`'s `API: http://127.0.0.1:<port>` banner line.
fn parse_api_addr(log: &str) -> Option<SocketAddr> {
    for line in log.lines() {
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix("API:") else {
            continue;
        };
        for token in rest.split_whitespace() {
            if let Some(host_port) = token.strip_prefix("http://") {
                if let Ok(addr) = host_port.parse::<SocketAddr>() {
                    return Some(addr);
                }
            }
        }
    }
    None
}

async fn health_live(addr: SocketAddr) -> bool {
    let probe = async {
        let Ok(mut stream) = tokio::net::TcpStream::connect(addr).await else {
            return false;
        };
        let req =
            format!("GET /minio/health/live HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        if stream.write_all(req.as_bytes()).await.is_err() {
            return false;
        }
        let mut buf = [0u8; 64];
        let Ok(n) = stream.read(&mut buf).await else {
            return false;
        };
        let head = std::str::from_utf8(&buf[..n]).unwrap_or("");
        head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200")
    };
    tokio::time::timeout(test_timeout(Duration::from_secs(2)), probe)
        .await
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn executable(dir: &Path, name: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt as _;
        let path = dir.join(name);
        std::fs::write(&path, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[test]
    fn locate_prefers_the_override_then_path() {
        let dir = tempfile::tempdir().unwrap();
        let on_path = executable(dir.path(), "minio");
        let other = executable(dir.path(), "custom-minio");
        let path = Some(OsString::from(format!(
            "/nonexistent:{}",
            dir.path().display()
        )));
        assert_eq!(locate(None, path.as_deref(), true), Located::Found(on_path));
        assert_eq!(
            locate(Some(other.clone().into()), path.as_deref(), true),
            Located::Found(other)
        );
        assert_eq!(
            locate(Some(OsString::new()), path.as_deref(), false),
            Located::Found(dir.path().join("minio"))
        );
    }

    #[test]
    fn locate_skips_when_missing_and_not_required() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("minio"), "not executable").unwrap();
        let Located::Skip(reason) = locate(None, Some(dir.path().as_os_str()), false) else {
            panic!("a non-executable minio was used");
        };
        assert!(
            reason.starts_with("skipping: minio is not on PATH"),
            "{reason}"
        );
    }

    #[test]
    #[should_panic(expected = "INTENTD_MINIO_SERVER=/nonexistent/minio is not an executable file")]
    fn locate_fails_on_a_broken_override_even_when_not_required() {
        let _ = locate(Some("/nonexistent/minio".into()), None, false);
    }

    #[test]
    #[should_panic(expected = "INTENTD_REQUIRE_MINIO=1 but minio is not on PATH")]
    fn locate_fails_when_missing_and_required() {
        let _ = locate(None, Some(std::ffi::OsStr::new("/nonexistent")), true);
    }

    #[test]
    fn parses_minio_api_banner() {
        let sample = "\
INFO: Formatting 1st pool
MinIO Object Storage Server
API: http://127.0.0.1:38609  http://10.0.0.2:38609
Docs: https://docs.min.io
";
        assert_eq!(
            parse_api_addr(sample),
            Some(SocketAddr::from(([127, 0, 0, 1], 38609)))
        );
        assert_eq!(parse_api_addr("API: \n"), None);
        assert_eq!(parse_api_addr("no banner yet"), None);
    }
}
