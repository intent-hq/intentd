//! A real `nats-server` for tests, and a fault proxy to put in front of it.
//!
//! [`NatsServer::start`] runs the server on a random loopback port with its
//! own temp folder, the way the Postgres backend tests get a fresh database.
//! The process is a [`GuardedChild`], so a panicking or killed test never
//! leaves it behind. Each server also gets a random
//! [`subject_prefix`](NatsServer::subject_prefix) for tests that share one.
//!
//! The binary is `$INTENTD_NATS_SERVER` when set (a broken override always
//! fails), else `nats-server` on PATH.
//! Install the pinned version with intentd's `scripts/install-nats-server.py`
//! (the monorepo's `make bootstrap-dev-host` runs it). Without one,
//! [`NatsServer::start`] prints a skip message and returns `None`, unless
//! `INTENTD_REQUIRE_NATS=1` (CI's coverage jobs), where it panics. It works
//! under the monorepo's `HERMETIC=1`, which hides only provider CLIs.
//!
//! [`FaultProxy`] is an in-process TCP proxy between a client and the server
//! that can cut connections, refuse new ones, pause, add latency, and act as
//! a slow reader.

mod proxy;

use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

pub use proxy::FaultProxy;

use crate::{record_test_tempdir, test_timeout, GuardedChild};

/// Path of the `nats-server` binary to run, overriding the PATH lookup.
pub const NATS_SERVER_ENV: &str = "INTENTD_NATS_SERVER";
/// `1` makes a missing `nats-server` a test failure instead of a skip.
pub const REQUIRE_NATS_ENV: &str = "INTENTD_REQUIRE_NATS";

/// What [`locate`] resolved: a binary to run, or a reason to skip.
#[derive(Debug, PartialEq, Eq)]
pub enum Located {
    /// Run this binary.
    Found(PathBuf),
    /// Skip the test, with this reason.
    Skip(String),
}

/// Resolve the binary from the override (`$INTENTD_NATS_SERVER`), the PATH
/// value and the require flag. Panics when the server is required and
/// missing. Pure, so the skip and require rules are testable without
/// touching the process environment.
///
/// # Panics
///
/// When `required` and no usable binary is found, or when the
/// `$INTENTD_NATS_SERVER` override is set but not an executable file.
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
            "{REQUIRE_NATS_ENV}=1 but {reason}; install it with scripts/install-nats-server.py"
        );
        Located::Skip(format!(
            "skipping: {reason} (install it with intentd's scripts/install-nats-server.py, \
             or run make bootstrap-dev-host in the monorepo)"
        ))
    };
    if let Some(binary) = override_path.filter(|value| !value.is_empty()) {
        let binary = PathBuf::from(binary);
        // An explicit override that does not work is a setup error, never a skip.
        assert!(
            is_executable(&binary),
            "{NATS_SERVER_ENV}={} is not an executable file",
            binary.display()
        );
        return Located::Found(binary);
    }
    path.into_iter()
        .flat_map(std::env::split_paths)
        .map(|dir| dir.join("nats-server"))
        .find(|candidate| is_executable(candidate))
        .map_or_else(
            || missing("nats-server is not on PATH".to_owned()),
            Located::Found,
        )
}

fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt as _;
    path.metadata()
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

/// A running `nats-server` on `127.0.0.1`, killed on drop.
pub struct NatsServer {
    child: GuardedChild,
    addr: SocketAddr,
    prefix: String,
    dir: tempfile::TempDir,
}

impl NatsServer {
    /// Start a server on a random loopback port and wait until it accepts
    /// connections. `None` (after a skip message on stderr) when no
    /// `nats-server` is installed and `INTENTD_REQUIRE_NATS` is not `1`.
    ///
    /// # Panics
    ///
    /// When the server is required and missing, or does not start.
    pub async fn start() -> Option<Self> {
        Self::start_with_config("").await
    }

    /// [`Self::start`] with `config` as the server's configuration file
    /// (for example `authorization` with subject permissions). The command
    /// line still sets the address, port and log.
    ///
    /// # Panics
    ///
    /// As [`Self::start`], or when the configuration cannot be written.
    pub async fn start_with_config(config: &str) -> Option<Self> {
        let required = std::env::var(REQUIRE_NATS_ENV).as_deref() == Ok("1");
        let binary = match locate(
            std::env::var_os(NATS_SERVER_ENV),
            std::env::var_os("PATH").as_deref(),
            required,
        ) {
            Located::Found(binary) => binary,
            Located::Skip(reason) => {
                eprintln!("{reason}");
                return None;
            }
        };
        Some(Self::start_binary_with_config(&binary, config).await)
    }

    /// Start `binary` as above.
    ///
    /// # Panics
    ///
    /// When the server cannot be spawned or does not start listening in time.
    pub async fn start_binary(binary: &Path) -> Self {
        Self::start_binary_with_config(binary, "").await
    }

    async fn start_binary_with_config(binary: &Path, config: &str) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("intentd-nats-")
            .tempdir()
            .expect("create the nats-server temp folder");
        record_test_tempdir(dir.path());
        let stderr = std::fs::File::create(dir.path().join("stderr.log"))
            .expect("create the nats-server stderr file");
        let mut command = Command::new(binary);
        if !config.is_empty() {
            let path = dir.path().join("nats-server.conf");
            std::fs::write(&path, config).expect("write the nats-server configuration");
            command.arg("--config").arg(path);
        }
        let child = GuardedChild::spawn(
            command
                .args(["--addr", "127.0.0.1", "--port", "-1"])
                .arg("--ports_file_dir")
                .arg(dir.path())
                .arg("--log")
                .arg(dir.path().join("nats-server.log"))
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                // Startup errors (a bad flag) come before the log file opens.
                .stderr(stderr),
        )
        .unwrap_or_else(|err| panic!("spawn {}: {err}", binary.display()));
        let mut server = Self {
            child,
            addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            prefix: format!("t{:016x}", rand_u64()),
            dir,
        };
        server.addr = server.wait_ready().await;
        server
    }

    /// Wait for the ports file, then for the port to accept a connection.
    async fn wait_ready(&mut self) -> SocketAddr {
        let deadline = tokio::time::Instant::now() + test_timeout(Duration::from_secs(20));
        loop {
            if let Ok(Some(status)) = self.child.try_wait() {
                panic!("nats-server exited at start ({status}):\n{}", self.log());
            }
            if let Some(addr) = read_ports_file(self.dir.path()) {
                if tokio::net::TcpStream::connect(addr).await.is_ok() {
                    return addr;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "nats-server did not start listening in time:\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The client URL, `nats://127.0.0.1:<port>`.
    #[must_use]
    pub fn url(&self) -> String {
        format!("nats://{}", self.addr)
    }

    /// The listening address.
    #[must_use]
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// A random subject token unique to this server (`t` + 16 hex digits),
    /// for tests that want their own subject space.
    #[must_use]
    pub fn subject_prefix(&self) -> &str {
        &self.prefix
    }

    /// The server's stderr and log so far, for failure messages.
    #[must_use]
    pub fn log(&self) -> String {
        let read =
            |name: &str| std::fs::read_to_string(self.dir.path().join(name)).unwrap_or_default();
        format!("{}{}", read("stderr.log"), read("nats-server.log"))
    }

    /// Kill the server now (an outage). Dropping it does the same.
    pub fn kill(&mut self) {
        let _ = self.child.kill_tree();
    }
}

/// The client address in a `--ports_file_dir` folder's ports file
/// (`{"nats":["nats://127.0.0.1:4222"]}`), once the server has written it.
fn read_ports_file(dir: &Path) -> Option<SocketAddr> {
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "ports"))
        .find_map(|entry| parse_ports(&std::fs::read_to_string(entry.path()).ok()?))
}

fn parse_ports(text: &str) -> Option<SocketAddr> {
    let rest = &text[text.find("nats://")? + "nats://".len()..];
    rest[..rest.find('"')?].parse().ok()
}

/// A random u64 from std's per-process `SipHash` keys, without a `rand` dependency.
fn rand_u64() -> u64 {
    use std::hash::{BuildHasher as _, Hasher as _};
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    hasher.write_u32(std::process::id());
    hasher.finish()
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
        let on_path = executable(dir.path(), "nats-server");
        let other = executable(dir.path(), "custom-nats");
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
            Located::Found(dir.path().join("nats-server"))
        );
    }

    #[test]
    fn locate_skips_when_missing_and_not_required() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("nats-server"), "not executable").unwrap();
        let Located::Skip(reason) = locate(None, Some(dir.path().as_os_str()), false) else {
            panic!("a non-executable nats-server was used");
        };
        assert!(
            reason.starts_with("skipping: nats-server is not on PATH"),
            "{reason}"
        );
    }

    #[test]
    #[should_panic(
        expected = "INTENTD_NATS_SERVER=/nonexistent/nats-server is not an executable file"
    )]
    fn locate_fails_on_a_broken_override_even_when_not_required() {
        let _ = locate(Some("/nonexistent/nats-server".into()), None, false);
    }

    #[test]
    #[should_panic(expected = "INTENTD_REQUIRE_NATS=1 but nats-server is not on PATH")]
    fn locate_fails_when_missing_and_required() {
        let _ = locate(None, Some(std::ffi::OsStr::new("/nonexistent")), true);
    }

    #[test]
    fn parses_the_ports_file() {
        assert_eq!(
            parse_ports(r#"{"nats":["nats://127.0.0.1:46197"]}"#),
            Some(SocketAddr::from(([127, 0, 0, 1], 46197)))
        );
        assert_eq!(parse_ports(r#"{"nats":[]}"#), None);
        assert_eq!(parse_ports(r#"{"nats":["nats://127.0.0.1:"#), None);
    }

    #[test]
    fn prefixes_differ() {
        assert_ne!(rand_u64(), rand_u64());
    }
}
