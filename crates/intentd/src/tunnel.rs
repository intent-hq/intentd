//! Tailcat tunnel sidecar supervisor (`server.tunnel.*`).
//!
//! When `server.tunnel.enabled` is true and the WSS listener is up, the daemon
//! runs a bundled [tailcat](https://github.com/tailscale/tailcat) child
//! process (`tailcat serve --json --key=<key> <wss-port>`) that forwards
//! tunnel traffic to the local WSS port. The private key is persisted under
//! the daemon data dir (`tunnel/tailcat.private.json`), so the `tc...`
//! address — derived from the key — is stable across daemon and sidecar
//! restarts. A self-hosted relay (`server.tunnel.derpUrl`) gets its own key,
//! with the relay's region embedded in the address: tailcat (v0.4.0) puts
//! only a region number in the address otherwise, which a dialer would look
//! up in tailcat's default map. Each start with a relay first checks that
//! its map loads and one of its relays answers; there is no fallback to the
//! default relay. The supervisor restarts the child with capped exponential
//! backoff when it exits unexpectedly, and kills it on stop (settings toggle
//! or daemon shutdown; `kill_on_drop` covers abort paths).
//!
//! A daemon that dies without stopping the child (SIGKILL, a crash) must not
//! leave it running with the same key (intent-hq/intent#11804): on Linux the
//! child gets a parent-death signal, and every start first stops any
//! `tailcat serve` still holding the key, which also covers macOS.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use intent_core::{Error, Result};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

/// Longest wait for the child's `{"listenAddr": ...}` stdout line before the
/// start attempt is failed (tailcat fetches a DERP map over the network on
/// startup, so allow for slow links).
const DEFAULT_ADDRESS_TIMEOUT: Duration = Duration::from_secs(60);

/// Restart backoff bounds for unexpected child exits.
const RESTART_BACKOFF_INITIAL: Duration = Duration::from_millis(500);
const RESTART_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Resolve the tailcat binary ([`intent_core::tailcat::resolve_tailcat_bin`],
/// shared with the orchestrator).
pub use intent_core::tailcat::resolve_tailcat_bin;

/// Map a tailcat spawn failure into an actionable error. `NotFound` means the
/// sidecar binary is missing entirely (`resolve_tailcat_bin` already probed
/// every location), which in practice means an intentd installed from a
/// release archive that predates the bundled sidecar — say so and how to fix
/// it instead of surfacing the raw OS error. The exception is an
/// `INTENTD_TAILCAT_BIN` override: it short-circuits the probe, so a missing
/// override path is the override's fault, not a stale install. Other spawn
/// failures keep the underlying error.
fn tailcat_spawn_error(action: &str, bin: &Path, e: &std::io::Error) -> Error {
    let overridden = std::env::var("INTENTD_TAILCAT_BIN").is_ok_and(|p| !p.is_empty());
    tailcat_spawn_error_impl(action, bin, e, overridden)
}

fn tailcat_spawn_error_impl(
    action: &str,
    bin: &Path,
    e: &std::io::Error,
    overridden: bool,
) -> Error {
    if e.kind() == std::io::ErrorKind::NotFound {
        if overridden {
            return Error::Internal(format!(
                "cannot run tailcat {action}: the INTENTD_TAILCAT_BIN override points \
                 at a missing binary ({}); fix or unset INTENTD_TAILCAT_BIN (when it \
                 is set, no other location is probed)",
                bin.display()
            ));
        }
        return Error::Internal(format!(
            "cannot run tailcat {action}: the tailcat sidecar binary was not found \
             ({}; checked libexec/ and the directory next to the intentd binary, \
             then PATH). The installation may be incomplete. Run `intentd update` \
             to update or repair it. If it still reports already up to date, \
             reinstall intentd to refresh the updater. Releases before \
             v0.9.10 did not bundle the tailcat sidecar \
             (https://github.com/tailscale/tailcat)",
            bin.display()
        ));
    }
    Error::Internal(format!(
        "cannot run tailcat {action} ({}): {e}",
        bin.display()
    ))
}

/// Supervisor for the tailcat sidecar. One instance lives in the composition
/// root (`DaemonControl`); `start`/`stop` are idempotent and safe to call
/// from concurrent settings updates (single async Mutex over the state).
pub struct TunnelSupervisor {
    bin: PathBuf,
    /// `<data_dir>/tunnel`: holds `tailcat.private.json` (the default
    /// relay's key) and one key per self-hosted relay; same key ⇒ same
    /// `tc...` address across restarts.
    state_dir: PathBuf,
    address_timeout: Duration,
    state: tokio::sync::Mutex<Option<Running>>,
}

/// Live sidecar state: the stable address plus handles to stop the
/// supervision task (which owns the child). `up` is cleared by the
/// supervision task while the child is down (crash → restart/backoff loop)
/// so the address accessors stop advertising a route nothing is serving.
struct Running {
    address: String,
    up: std::sync::Arc<std::sync::atomic::AtomicBool>,
    recycle: std::sync::Arc<tokio::sync::Notify>,
    stop_tx: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl TunnelSupervisor {
    /// The key for `derp_url`: `tailcat.private.json` for the default relay,
    /// else one named after a hash of the URL.
    fn key_path(&self, derp_url: Option<&str>) -> PathBuf {
        use sha2::Digest as _;
        match derp_url.filter(|u| !u.is_empty()) {
            None => self.state_dir.join("tailcat.private.json"),
            Some(url) => {
                let digest = sha2::Sha256::digest(url.as_bytes());
                let mut prefix = [0u8; 8];
                prefix.copy_from_slice(&digest[..8]);
                let name = u64::from_be_bytes(prefix);
                self.state_dir
                    .join(format!("tailcat-relay-{name:016x}.private.json"))
            }
        }
    }

    /// `state_dir` is the directory holding the persisted key (created on
    /// first start), conventionally `<data_dir>/tunnel`.
    pub fn new(bin: PathBuf, state_dir: &Path) -> Self {
        Self {
            bin,
            state_dir: state_dir.to_path_buf(),
            address_timeout: DEFAULT_ADDRESS_TIMEOUT,
            state: tokio::sync::Mutex::new(None),
        }
    }

    /// Test seam: shorten the address wait so failure paths don't stall tests.
    #[cfg(all(test, unix))]
    fn with_address_timeout(mut self, timeout: Duration) -> Self {
        self.address_timeout = timeout;
        self
    }

    /// Start the sidecar forwarding to `127.0.0.1:<ws_port>`, returning the
    /// stable `tc...` address once tailcat reports it. Idempotent: returns
    /// the current address when already running. Generates and persists the
    /// key on first use.
    pub async fn start(
        &self,
        ws_port: u16,
        derp_url: Option<String>,
        egress_policy: &intent_core::EgressPolicy,
    ) -> Result<String> {
        let mut state = self.state.lock().await;
        if let Some(running) = state.as_ref() {
            return Ok(running.address.clone());
        }
        if let Some(url) = derp_url.as_deref() {
            check_relay(url, egress_policy).await?;
        }
        let key_path = self.key_path(derp_url.as_deref());
        self.ensure_key(&key_path, derp_url.as_deref()).await?;
        #[cfg(unix)]
        leftover::stop(&self.state_dir).await;
        let (child, address) = spawn_and_read_address(
            &self.bin,
            &key_path,
            ws_port,
            derp_url.as_deref(),
            self.address_timeout,
        )
        .await?;
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let up = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let recycle = std::sync::Arc::new(tokio::sync::Notify::new());
        let task = intent_core::spawn_daemon(supervise(
            self.bin.clone(),
            key_path,
            ws_port,
            derp_url,
            self.address_timeout,
            address.clone(),
            child,
            stop_rx,
            std::sync::Arc::clone(&up),
            std::sync::Arc::clone(&recycle),
        ));
        *state = Some(Running {
            address: address.clone(),
            up,
            recycle,
            stop_tx,
            task,
        });
        Ok(address)
    }

    /// Stop the sidecar (kill the child). Idempotent: no-op when stopped.
    pub async fn stop(&self) {
        let running = self.state.lock().await.take();
        if let Some(mut running) = running {
            let _ = running.stop_tx.send(true);
            // Give the supervision task a bounded window to kill the child
            // gracefully; `kill_on_drop` on the Command backstops the abort.
            if tokio::time::timeout(Duration::from_secs(5), &mut running.task)
                .await
                .is_err()
            {
                running.task.abort();
            }
        }
    }

    /// Stop tailcat processes an earlier daemon left running with a key in
    /// this daemon's tunnel folder (intent-hq/intent#11804). Run once at
    /// daemon startup, so a leftover is stopped even when the tunnel stays
    /// off. No-op once the tunnel runs: its start already swept.
    pub async fn stop_leftovers(&self) {
        let state = self.state.lock().await;
        if state.is_none() {
            #[cfg(unix)]
            leftover::stop(&self.state_dir).await;
        }
    }

    /// Replace the running child with a new one at once. No-op when stopped.
    pub async fn recycle(&self) {
        if let Some(running) = self.state.lock().await.as_ref() {
            running.recycle.notify_one();
        }
    }

    /// Current `tc...` address, or `None` when stopped or while the child is
    /// down in the restart/backoff loop — the surfaces that advertise the
    /// address (pairing/status) must not hand out a route nothing serves.
    pub async fn address(&self) -> Option<String> {
        self.state
            .lock()
            .await
            .as_ref()
            .filter(|r| r.up.load(std::sync::atomic::Ordering::Relaxed))
            .map(|r| r.address.clone())
    }

    /// Current `tc...` address without awaiting: `None` when stopped, down
    /// (restart/backoff), or when the state lock is momentarily held. For
    /// synchronous read paths (`system.status`) that must not block — mirrors
    /// the `try_lock` fallback used for port/fingerprint there,
    /// self-correcting on the next call.
    pub fn address_now(&self) -> Option<String> {
        self.state.try_lock().ok().and_then(|s| {
            s.as_ref()
                .filter(|r| r.up.load(std::sync::atomic::Ordering::Relaxed))
                .map(|r| r.address.clone())
        })
    }

    /// Generate the persisted key on first use (`tailcat genkey`). The key
    /// derives the stable `tc...` address; `--fixed-region` bakes the DERP
    /// rendezvous region in so restarts land in the same place without
    /// re-probing. `derp_url` (when set) must be passed here too so region
    /// discovery uses the configured DERP map, not tailcat's default one.
    async fn ensure_key(&self, key_path: &Path, derp_url: Option<&str>) -> Result<()> {
        if key_path.exists() {
            return Ok(());
        }
        if let Some(dir) = key_path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| {
                Error::Internal(format!(
                    "cannot create tunnel state dir {}: {e}",
                    dir.display()
                ))
            })?;
        }
        let output = genkey_command(&self.bin, key_path, derp_url)
            .output()
            .await
            .map_err(|e| tailcat_spawn_error("genkey", &self.bin, &e))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Internal(format!(
                "tailcat genkey failed ({}): {}",
                output.status,
                stderr.trim()
            )));
        }
        Ok(())
    }
}

/// Build the `tailcat genkey` command: persisted key path, optional custom
/// DERP map URL (so `--fixed-region` discovery probes the configured map,
/// not the default one, and `--embed-derp-map` puts that region in the
/// address), fixed region baked into the key.
fn genkey_command(bin: &Path, key_path: &Path, derp_url: Option<&str>) -> Command {
    let mut cmd = Command::new(bin);
    cmd.arg("genkey")
        .arg(format!("--key={}", key_path.display()));
    if let Some(url) = derp_url.filter(|u| !u.is_empty()) {
        cmd.arg(format!("--derpmap-url={url}"))
            .arg("--embed-derp-map");
    }
    cmd.arg("--fixed-region").stdin(Stdio::null());
    cmd
}

/// How long the relay check waits for the map, and for any relay to answer.
const RELAY_MAP_TIMEOUT: Duration = Duration::from_secs(10);
const RELAY_NODE_TIMEOUT: Duration = Duration::from_secs(5);

/// What every failed relay check says first; the cloud bootstrap looks for it.
pub const RELAY_UNREACHABLE: &str = "the self-hosted relay is unreachable";

/// One DERP relay of a map to probe.
#[derive(Debug, PartialEq, Eq)]
struct RelayTarget {
    host: String,
    port: u16,
    /// The map's `InsecureForTests`: the relay speaks plain HTTP.
    insecure: bool,
}

impl RelayTarget {
    /// derper's liveness endpoint on this relay.
    fn probe_url(&self) -> String {
        let scheme = if self.insecure { "http" } else { "https" };
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        format!("{scheme}://{host}:{}/derp/probe", self.port)
    }
}

/// The DERP relays of `map` to probe: each node's `IPv4` (unless empty or
/// `"none"`) or `HostName`, at `DERPPort` (default 443). STUN-only nodes
/// relay nothing and are left out.
fn relay_targets(map: &serde_json::Value) -> Vec<RelayTarget> {
    let mut targets = Vec::new();
    let regions = map["Regions"]
        .as_object()
        .into_iter()
        .flat_map(|r| r.values());
    for node in regions.flat_map(|region| region["Nodes"].as_array().into_iter().flatten()) {
        if node["STUNOnly"].as_bool() == Some(true) {
            continue;
        }
        let host = [&node["IPv4"], &node["HostName"]]
            .into_iter()
            .filter_map(serde_json::Value::as_str)
            .find(|h| !h.is_empty() && *h != "none");
        let port = node["DERPPort"]
            .as_u64()
            .and_then(|p| u16::try_from(p).ok())
            .filter(|p| *p != 0)
            .unwrap_or(443);
        if let Some(host) = host {
            targets.push(RelayTarget {
                host: host.to_owned(),
                port,
                insecure: node["InsecureForTests"].as_bool() == Some(true),
            });
        }
    }
    targets
}

/// Fetch the DERP map at `url` and ask its relays' liveness endpoint, all
/// at once within [`RELAY_NODE_TIMEOUT`]; any HTTP answer counts. A TCP
/// connect alone proves nothing: an E2B sandbox's network accepts a connect
/// to any port (intent#9825).
///
/// Under a restricted [`intent_core::EgressPolicy`] (standalone orchestrator
/// mode), both the map fetch and every relay probe enforce DNS resolution,
/// `check_ip_port`, `.no_proxy()`, no redirects, and resolved-address pinning,
/// and errors scrub internal IPs. Note that the external `tailcat --derpmap-url`
/// sidecar binary also fetches the DERP map outside Rust's HTTP guard, so this
/// preflight plus `settings.update` admission act as the Rust-side gate before
/// `tailcat` is spawned.
async fn check_relay(url: &str, egress_policy: &intent_core::EgressPolicy) -> Result<()> {
    let restricted = egress_policy.is_restricted();
    let display_url = if restricted {
        scrub_relay_url_for_error(url)
    } else {
        url.to_owned()
    };
    let unreachable =
        |why: String| Error::Internal(format!("{RELAY_UNREACHABLE} ({display_url}): {why}"));
    let client = intent_sourcecontrol::egress_http::build_pinned_client(
        url,
        egress_policy,
        None,
        RELAY_MAP_TIMEOUT,
        None,
    )
    .await
    .map_err(&unreachable)?;
    let resp = client.get(url).send().await.map_err(|e| {
        if restricted {
            tracing::warn!(error = %e, "DERP map fetch failed under restricted egress policy");
            let summary = if e.is_timeout() {
                "timed out"
            } else {
                "request failed"
            };
            unreachable(format!("its map did not load ({summary})"))
        } else {
            unreachable(format!("its map did not load: {e}"))
        }
    })?;
    let status = resp.status();
    if !status.is_success() {
        return Err(if restricted {
            unreachable(format!("its map did not load (HTTP {status})"))
        } else {
            unreachable(format!("its map did not load: HTTP status {status}"))
        });
    }
    let map: serde_json::Value = resp.json().await.map_err(|e| {
        if restricted {
            tracing::warn!(error = %e, "DERP map decode failed under restricted egress policy");
            unreachable("its map is not a DERP map".to_owned())
        } else {
            unreachable(format!("its map is not a DERP map: {e}"))
        }
    })?;
    let targets = relay_targets(&map);
    if targets.is_empty() {
        return Err(unreachable("its map lists no relay".into()));
    }
    let mut probes = tokio::task::JoinSet::new();
    for target in targets {
        let policy = egress_policy.clone();
        probes.spawn(async move {
            let probe_url = target.probe_url();
            let parsed = reqwest::Url::parse(&probe_url).map_err(|_| {
                if restricted {
                    "invalid relay probe URL".to_owned()
                } else {
                    format!("{}:{}: invalid probe URL", target.host, target.port)
                }
            })?;
            if parsed.path() != "/derp/probe"
                || parsed.query().is_some()
                || parsed.fragment().is_some()
            {
                return Err(if restricted {
                    "invalid relay probe URL".to_owned()
                } else {
                    format!("{}:{}: invalid probe host", target.host, target.port)
                });
            }
            // A relay may serve a self-signed certificate (pinned by `CertName`,
            // which tailcat checks); this probe only asks whether it answers.
            #[expect(
                clippy::disallowed_methods,
                reason = "DERP relay probe needs danger_accept_invalid_certs and enforces EgressPolicy per target via egress_http::apply_egress_pinning"
            )]
            let builder = reqwest::Client::builder()
                .timeout(RELAY_NODE_TIMEOUT)
                .danger_accept_invalid_certs(true)
                .redirect(reqwest::redirect::Policy::none());
            let builder = intent_sourcecontrol::egress_http::apply_egress_pinning(
                builder, &parsed, &policy,
            )
            .await?;
            #[expect(
                clippy::disallowed_methods,
                reason = "DERP relay probe with EgressPolicy applied via apply_egress_pinning"
            )]
            let probe = builder
                .build()
                .map_err(|e| format!("http client init failed: {e}"))?;
            probe.get(parsed).send().await.map(drop).map_err(|e| {
                if restricted {
                    tracing::warn!(
                        error = %e,
                        "DERP relay probe failed under restricted egress policy"
                    );
                    if e.is_timeout() {
                        "relay probe timed out".to_owned()
                    } else {
                        "relay probe failed".to_owned()
                    }
                } else {
                    format!("{}:{}: {e}", target.host, target.port)
                }
            })
        });
    }
    let answered = tokio::time::timeout(RELAY_NODE_TIMEOUT, async {
        let mut last = String::new();
        while let Some(probe) = probes.join_next().await {
            match probe {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(why)) => last = why,
                Err(e) => last = e.to_string(),
            }
        }
        Err(last)
    })
    .await;
    match answered {
        Ok(Ok(())) => Ok(()),
        Ok(Err(last)) => Err(unreachable(format!(
            "no relay in its map answered ({last})"
        ))),
        Err(_) => Err(unreachable(format!(
            "no relay in its map answered within {}s",
            RELAY_NODE_TIMEOUT.as_secs()
        ))),
    }
}

/// Remove any embedded userinfo from `url` before surfacing it in restricted
/// error messages; never resolves DNS or echoes internal IPs.
fn scrub_relay_url_for_error(url: &str) -> String {
    let Ok(mut parsed) = reqwest::Url::parse(url) else {
        return "<invalid-url>".to_owned();
    };
    if !parsed.username().is_empty() || parsed.password().is_some() {
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
    }
    parsed.into()
}

/// Build the `tailcat serve` command: JSON address output, the persisted key,
/// forwarding to the WSS port only. `derp_url` (when set) overrides the DERP
/// map URL used to resolve the relay region (self-hosted relay support).
fn serve_command(bin: &Path, key_path: &Path, ws_port: u16, derp_url: Option<&str>) -> Command {
    let mut cmd = Command::new(bin);
    cmd.arg("serve")
        .arg("--json")
        .arg(format!("--key={}", key_path.display()));
    if let Some(url) = derp_url.filter(|u| !u.is_empty()) {
        cmd.arg(format!("--derpmap-url={url}"));
    }
    cmd.arg(ws_port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    cmd
}

/// Spawn the sidecar and wait (bounded) for the `{"listenAddr": ...}` line on
/// stdout. On success returns the child (stdout drained by the supervisor)
/// and the address.
async fn spawn_and_read_address(
    bin: &Path,
    key_path: &Path,
    ws_port: u16,
    derp_url: Option<&str>,
    timeout: Duration,
) -> Result<(Child, String)> {
    let mut child = spawn_tied_to_daemon(serve_command(bin, key_path, ws_port, derp_url))
        .await
        .map_err(|e| tailcat_spawn_error("serve", bin, &e))?;
    // Drain stderr into the daemon log so crash-loop causes (bad DERP map,
    // key parse failure, network errors) are diagnosable, and the child never
    // blocks on a full pipe.
    if let Some(stderr) = child.stderr.take() {
        intent_core::spawn_daemon(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = line.trim();
                if !line.is_empty() {
                    tracing::debug!(target: "tailcat", "{line}");
                }
            }
        });
    }
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Error::Internal("tailcat stdout not captured".to_string()))?;
    let mut lines = BufReader::new(stdout).lines();
    let address = tokio::time::timeout(timeout, async {
        while let Ok(Some(line)) = lines.next_line().await {
            if let Some(addr) = parse_listen_addr(&line) {
                return Some(addr);
            }
        }
        None
    })
    .await;
    match address {
        Ok(Some(addr)) => {
            // Keep draining stdout in the background so the child never
            // blocks on a full pipe.
            intent_core::spawn_daemon(
                async move { while let Ok(Some(_)) = lines.next_line().await {} },
            );
            Ok((child, addr))
        }
        Ok(None) => {
            let _ = child.kill().await;
            Err(Error::Internal(
                "tailcat exited before reporting its address".to_string(),
            ))
        }
        Err(_) => {
            let _ = child.kill().await;
            Err(Error::Internal(format!(
                "tailcat did not report its address within {}s",
                timeout.as_secs()
            )))
        }
    }
}

/// Spawn `cmd` so that the child gets SIGTERM when the daemon dies.
///
/// Linux sends `PR_SET_PDEATHSIG` when the *thread* that forked the child
/// exits, not the process, and tokio retires idle threads (a worker that ran
/// `block_in_place` becomes one). So every child forks from one thread that
/// lives as long as the daemon. Elsewhere this is a plain spawn; the start
/// sweep in [`leftover`] stops what a dead daemon left behind.
#[cfg(target_os = "linux")]
async fn spawn_tied_to_daemon(mut cmd: Command) -> std::io::Result<Child> {
    use std::sync::{mpsc, OnceLock};
    type Job = (
        Command,
        tokio::runtime::Handle,
        tokio::sync::oneshot::Sender<std::io::Result<Child>>,
    );
    static SPAWNER: OnceLock<Option<mpsc::Sender<Job>>> = OnceLock::new();

    let parent = libc::pid_t::try_from(std::process::id()).unwrap_or(0);
    // SAFETY: `prctl` and `getppid` are async-signal-safe; the hook
    // allocates nothing.
    unsafe {
        cmd.pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            // The daemon died before the signal was armed.
            if libc::getppid() != parent {
                return Err(std::io::Error::from_raw_os_error(libc::ESRCH));
            }
            Ok(())
        });
    }
    let spawner = SPAWNER.get_or_init(|| {
        let (tx, rx) = mpsc::channel::<Job>();
        std::thread::Builder::new()
            .name("tailcat-spawner".into())
            .spawn(move || {
                for (mut cmd, runtime, reply) in rx {
                    let _entered = runtime.enter();
                    let _ = reply.send(cmd.spawn());
                }
            })
            .ok()
            .map(|_| tx)
    });
    let Some(spawner) = spawner else {
        return Err(std::io::Error::other(
            "cannot start the tailcat spawner thread",
        ));
    };
    let (reply, child_rx) = tokio::sync::oneshot::channel();
    spawner
        .send((cmd, tokio::runtime::Handle::current(), reply))
        .map_err(|_| std::io::Error::other("the tailcat spawner thread stopped"))?;
    child_rx
        .await
        .map_err(|_| std::io::Error::other("the tailcat spawner thread stopped"))?
}

#[cfg(not(target_os = "linux"))]
#[expect(
    clippy::unused_async,
    reason = "the Linux version awaits its spawner thread"
)]
async fn spawn_tied_to_daemon(mut cmd: Command) -> std::io::Result<Child> {
    cmd.spawn()
}

/// Stop `tailcat serve` processes that an earlier daemon left holding a key.
#[cfg(unix)]
mod leftover {
    use std::ffi::OsStr;
    use std::path::Path;
    use std::time::Duration;

    use nix::sys::signal::{kill, Signal};
    use sysinfo::{Pid, ProcessRefreshKind, ProcessStatus, ProcessesToUpdate, System, UpdateKind};

    /// How long leftovers get to exit on SIGTERM before SIGKILL.
    const GRACE: Duration = Duration::from_secs(3);

    /// A matched process: its pid and start time, so a pid reused while
    /// waiting is never signalled.
    type Found = (Pid, u64);

    /// SIGTERM every live `tailcat serve` whose `--key=` names a file in
    /// `state_dir`, then SIGKILL any still running after [`GRACE`]. The keys
    /// live in this daemon's data dir, which only one daemon holds at a time,
    /// so a match is always a leftover. Matching any key in the folder also
    /// stops one serving a relay this daemon no longer uses.
    pub(super) async fn stop(state_dir: &Path) {
        if !state_dir.is_dir() {
            return;
        }
        let dir = state_dir.to_path_buf();
        let found = tokio::task::spawn_blocking(move || matching(&dir))
            .await
            .unwrap_or_default();
        if found.is_empty() {
            return;
        }
        tracing::warn!(
            pids = ?found.iter().map(|(pid, _)| *pid).collect::<Vec<_>>(),
            dir = %state_dir.display(),
            "stopping tailcat tunnel sidecars an earlier daemon left running"
        );
        signal_all(&found, Signal::SIGTERM);
        let deadline = tokio::time::Instant::now() + GRACE;
        let mut running = found;
        while !running.is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let check = running.clone();
            running = tokio::task::spawn_blocking(move || still_running(&check))
                .await
                .unwrap_or_default();
        }
        signal_all(&running, Signal::SIGKILL);
    }

    fn signal_all(found: &[Found], signal: Signal) {
        for (pid, _) in found {
            if let Ok(raw) = i32::try_from(pid.as_u32()) {
                let _ = kill(nix::unistd::Pid::from_raw(raw), signal);
            }
        }
    }

    fn live(process: &sysinfo::Process) -> bool {
        !matches!(
            process.status(),
            ProcessStatus::Zombie | ProcessStatus::Dead
        )
    }

    /// Whether `arg` is `--key=<a file directly in state_dir>`.
    fn names_key_in(arg: &OsStr, state_dir: &Path) -> bool {
        arg.to_str()
            .and_then(|arg| arg.strip_prefix("--key="))
            .and_then(|key| Path::new(key).parent())
            .is_some_and(|parent| parent == state_dir)
    }

    fn matching(state_dir: &Path) -> Vec<Found> {
        let Ok(mut system) = System::new() else {
            return Vec::new();
        };
        system.refresh_processes_specifics(
            ProcessesToUpdate::All,
            true,
            ProcessRefreshKind::nothing().with_cmd(UpdateKind::Always),
        );
        let own = Pid::from_u32(std::process::id());
        system
            .processes()
            .iter()
            .filter(|(pid, process)| {
                **pid != own
                    && live(process)
                    && process.cmd().iter().any(|arg| arg == "serve")
                    && process.cmd().iter().any(|arg| names_key_in(arg, state_dir))
            })
            .map(|(pid, process)| (*pid, process.start_time()))
            .collect()
    }

    fn still_running(found: &[Found]) -> Vec<Found> {
        let Ok(mut system) = System::new() else {
            return Vec::new();
        };
        let pids: Vec<Pid> = found.iter().map(|(pid, _)| *pid).collect();
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&pids),
            true,
            ProcessRefreshKind::nothing(),
        );
        found
            .iter()
            .copied()
            .filter(|(pid, started)| {
                system
                    .process(*pid)
                    .is_some_and(|p| live(p) && p.start_time() == *started)
            })
            .collect()
    }
}

/// Extract `listenAddr` from a tailcat `--json` stdout line.
fn parse_listen_addr(line: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
    value
        .get("listenAddr")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

/// Own the child until stopped: on unexpected exit, restart with capped
/// exponential backoff (reset after a stable run). The persisted key makes
/// every restart report the same address; a restart that reports a different
/// one (key file replaced underneath us) is logged loudly but kept — the
/// supervisor's `address` still serves the original until stop/start.
#[expect(clippy::too_many_arguments)]
async fn supervise(
    bin: PathBuf,
    key_path: PathBuf,
    ws_port: u16,
    derp_url: Option<String>,
    address_timeout: Duration,
    expected_address: String,
    mut child: Child,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
    up: std::sync::Arc<std::sync::atomic::AtomicBool>,
    recycle: std::sync::Arc<tokio::sync::Notify>,
) {
    let mut backoff = RESTART_BACKOFF_INITIAL;
    loop {
        let mut delay = backoff;
        // Own the live child until it exits, a resume recycles it, or a stop
        // arrives. Stop wins any tie.
        let started = tokio::time::Instant::now();
        tokio::select! {
            biased;
            _ = stop_rx.changed() => {
                let _ = child.kill().await;
                return;
            }
            status = child.wait() => {
                if *stop_rx.borrow() {
                    return;
                }
                // Stop advertising the address while nothing serves it —
                // pairing/status surfaces omit tcAddress until the restart
                // below succeeds.
                up.store(false, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(
                    status = ?status.ok(),
                    "tailcat tunnel sidecar exited unexpectedly; restarting"
                );
                // A run that survived well past the backoff cap is "stable":
                // reset the backoff so a later crash restarts promptly.
                if started.elapsed() > RESTART_BACKOFF_MAX * 2 {
                    backoff = RESTART_BACKOFF_INITIAL;
                }
            }
            () = recycle.notified() => {
                up.store(false, std::sync::atomic::Ordering::Relaxed);
                let _ = child.kill().await;
                tracing::info!("tailcat tunnel sidecar restarting after a host resume");
                backoff = RESTART_BACKOFF_INITIAL;
                delay = Duration::ZERO;
            }
        }

        // Restart with capped exponential backoff until a spawn succeeds or
        // a stop arrives.
        child = loop {
            // A resume during the wait ends it and takes the pending signal,
            // so it does not recycle the child spawned next.
            tokio::select! {
                biased;
                _ = stop_rx.changed() => return,
                () = recycle.notified() => {
                    backoff = RESTART_BACKOFF_INITIAL;
                    delay = Duration::ZERO;
                }
                () = tokio::time::sleep(delay) => {}
            }
            if *stop_rx.borrow() {
                return;
            }
            if !delay.is_zero() {
                backoff = (backoff * 2).min(RESTART_BACKOFF_MAX);
            }
            match spawn_and_read_address(
                &bin,
                &key_path,
                ws_port,
                derp_url.as_deref(),
                address_timeout,
            )
            .await
            {
                Ok((new_child, addr)) => {
                    if addr == expected_address {
                        tracing::info!(address = %addr, "tailcat tunnel sidecar restarted");
                    } else {
                        tracing::error!(
                            expected = %expected_address,
                            actual = %addr,
                            "tailcat tunnel address changed across restart \
                             (key file replaced?); clients hold a stale address"
                        );
                    }
                    up.store(true, std::sync::atomic::Ordering::Relaxed);
                    break new_child;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "tailcat tunnel restart failed; will retry");
                    delay = backoff;
                }
            }
        };
    }
}

/// Restart `tunnel`'s child on every host resume from `resumes`, until the
/// stream closes. A paused VM or a sleeping host thaws the same tailcat
/// process with stale relay and peer state: it stays alive, but no dial
/// reaches it until it restarts.
pub fn recycle_on_resume(
    tunnel: std::sync::Arc<TunnelSupervisor>,
    mut resumes: tokio::sync::broadcast::Receiver<crate::suspend::ResumeEvent>,
) -> tokio::task::JoinHandle<()> {
    use tokio::sync::broadcast::error::RecvError;
    intent_core::spawn_daemon(async move {
        loop {
            match resumes.recv().await {
                Ok(_) | Err(RecvError::Lagged(_)) => tunnel.recycle().await,
                Err(RecvError::Closed) => return,
            }
        }
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use intentd_test_support::GuardedChild;
    use std::os::unix::fs::PermissionsExt;

    /// Write an executable fake-tailcat shell script into `dir`. The script
    /// handles both `genkey` (creates the key file) and `serve` (prints the
    /// JSON address derived from the key file's content, then sleeps).
    fn write_fake_tailcat(dir: &Path) -> PathBuf {
        let path = dir.join("fake-tailcat.sh");
        let script = r#"#!/bin/sh
key=""
for arg in "$@"; do
  case "$arg" in
    --key=*) key="${arg#--key=}" ;;
  esac
done
case "$1" in
  genkey)
    printf 'key-%s' $$ > "$key"
    ;;
  serve)
    printf '{"listenAddr":"tc-%s"}\n' "$(cat "$key")"
    exec sleep 600
    ;;
esac
"#;
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[tokio::test]
    async fn start_reports_address_and_is_idempotent_and_stable_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let bin = write_fake_tailcat(dir.path());
        let sup = TunnelSupervisor::new(bin.clone(), dir.path());

        let addr = sup
            .start(5181, None, &intent_core::EgressPolicy::Unrestricted)
            .await
            .unwrap();
        assert!(addr.starts_with("tc-key-"), "unexpected address: {addr}");
        assert_eq!(sup.address().await.as_deref(), Some(addr.as_str()));

        // Idempotent: second start returns the same address, no respawn.
        assert_eq!(
            sup.start(5181, None, &intent_core::EgressPolicy::Unrestricted)
                .await
                .unwrap(),
            addr
        );

        // Stable across supervisor restarts: the persisted key file survives,
        // so a fresh supervisor reports the same address.
        sup.stop().await;
        assert_eq!(sup.address().await, None);
        let sup2 = TunnelSupervisor::new(bin, dir.path());
        assert_eq!(
            sup2.start(5181, None, &intent_core::EgressPolicy::Unrestricted)
                .await
                .unwrap(),
            addr
        );
        sup2.stop().await;
    }

    #[tokio::test]
    async fn address_is_absent_while_child_is_down() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fake-tailcat.sh");
        // First serve run prints the address and waits for the exit marker,
        // then dies; later runs never print, so the restart loop keeps
        // failing (short address timeout) and the address must stay absent.
        let wait_exit = intentd_test_support::Barrier::sh_wait_expr("$dir/exit-now");
        let script = format!(
            r#"#!/bin/sh
key=""
for arg in "$@"; do
  case "$arg" in
    --key=*) key="${{arg#--key=}}" ;;
  esac
done
dir=$(dirname "$key")
case "$1" in
  genkey)
    printf 'k' > "$key"
    ;;
  serve)
    n=$(cat "$dir/runs" 2>/dev/null || echo 0)
    n=$((n+1))
    echo "$n" > "$dir/runs"
    if [ "$n" -eq 1 ]; then
      printf '{{"listenAddr":"tcTest"}}\n'
      {wait_exit}
      exit 1
    fi
    exec sleep 600
    ;;
esac
"#
        );
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let sup =
            TunnelSupervisor::new(path, dir.path()).with_address_timeout(Duration::from_secs(2));

        let addr = sup
            .start(5181, None, &intent_core::EgressPolicy::Unrestricted)
            .await
            .unwrap();
        assert_eq!(addr, "tcTest");
        assert_eq!(sup.address().await.as_deref(), Some("tcTest"));

        // Kill the child; the supervisor must stop advertising the address
        // while the restart/backoff loop has nothing serving it.
        std::fs::write(dir.path().join("exit-now"), b"").unwrap();
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(10));
        loop {
            if sup.address().await.is_none() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "address still advertised after child exit"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(sup.address_now(), None);
        sup.stop().await;
    }

    /// A paused VM (E2B sandbox) or a sleeping host thaws the same tailcat
    /// process, whose relay and peer state went stale while frozen: it stays
    /// alive but no dial reaches it. A host resume must restart it.
    #[tokio::test]
    async fn host_resume_restarts_the_sidecar_with_the_same_address() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fake-tailcat.sh");
        let script = r#"#!/bin/sh
key=""
for arg in "$@"; do
  case "$arg" in
    --key=*) key="${arg#--key=}" ;;
  esac
done
dir=$(dirname "$key")
case "$1" in
  genkey)
    printf 'k' > "$key"
    ;;
  serve)
    echo $$ >> "$dir/runs"
    printf '{"listenAddr":"tcTest"}\n'
    exec sleep 600
    ;;
esac
"#;
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let sup = std::sync::Arc::new(TunnelSupervisor::new(path, dir.path()));
        assert_eq!(
            sup.start(5181, None, &intent_core::EgressPolicy::Unrestricted)
                .await
                .unwrap(),
            "tcTest"
        );

        let tracker = crate::suspend::SuspendTracker::new();
        let recycler = recycle_on_resume(std::sync::Arc::clone(&sup), tracker.subscribe());
        let now = std::time::Instant::now();
        tracker.record_suspend(now, now, Duration::from_secs(60));

        let pids = || {
            std::fs::read_to_string(dir.path().join("runs"))
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        let runs = || pids().len();
        let deadline = tokio::time::Instant::now()
            + intentd_test_support::test_timeout(Duration::from_secs(10));
        while runs() < 2 || sup.address().await.is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "tailcat not restarted after host resume (runs = {})",
                runs()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(runs(), 2);
        assert_eq!(sup.address().await.as_deref(), Some("tcTest"));
        let first = pids()[0].clone();
        let alive = std::process::Command::new("kill")
            .args(["-0", &first])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success();
        assert!(!alive, "the frozen tailcat (pid {first}) is still running");

        recycler.abort();
        sup.stop().await;
    }

    /// A `serve` that stays a shell, so its command line keeps `--key=...`
    /// the way the real tailcat binary's does.
    fn write_lingering_fake_tailcat(dir: &Path) -> PathBuf {
        let path = dir.join("fake-tailcat.sh");
        let script = r#"#!/bin/sh
key=""
for arg in "$@"; do
  case "$arg" in
    --key=*) key="${arg#--key=}" ;;
  esac
done
case "$1" in
  genkey)
    printf 'k' > "$key"
    ;;
  serve)
    printf '{"listenAddr":"tcTest"}\n'
    while :; do sleep 0.1 </dev/null >/dev/null 2>&1; done
    ;;
esac
"#;
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    /// Wait (bounded) for a child of this test to exit; `false` if it is
    /// still running at the deadline.
    async fn exits_within(child: &mut GuardedChild, budget: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + intentd_test_support::test_timeout(budget);
        while tokio::time::Instant::now() < deadline {
            if child.try_wait().unwrap().is_some() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }

    /// Run the fake `tailcat serve` with `--key=<key>`, as a leftover would.
    fn spawn_serve(bin: &Path, key: &Path) -> GuardedChild {
        GuardedChild::spawn(
            std::process::Command::new(bin)
                .arg("serve")
                .arg("--json")
                .arg(format!("--key={}", key.display()))
                .arg("5181")
                .stdin(Stdio::null())
                .stdout(Stdio::null()),
        )
        .unwrap()
    }

    /// intent-hq/intent#11804: a daemon killed without a chance to stop its
    /// sidecar (SIGKILL; no parent-death signal on macOS) leaves a `tailcat
    /// serve` holding the same key. The next start stops it, and leaves a
    /// tailcat with a key outside this daemon's tunnel folder alone.
    #[tokio::test]
    async fn start_stops_a_leftover_tailcat_with_the_same_key() {
        let dir = tempfile::tempdir().unwrap();
        let other_dir = tempfile::tempdir().unwrap();
        let bin = write_lingering_fake_tailcat(dir.path());
        let sup = TunnelSupervisor::new(bin.clone(), dir.path());
        let key = sup.key_path(None);
        std::fs::write(&key, "k").unwrap();
        let mut leftover = spawn_serve(&bin, &key);
        let mut unrelated = spawn_serve(&bin, &other_dir.path().join("tailcat.private.json"));

        assert_eq!(
            sup.start(5181, None, &intent_core::EgressPolicy::Unrestricted)
                .await
                .unwrap(),
            "tcTest"
        );
        let stopped = exits_within(&mut leftover, Duration::from_secs(10)).await;
        let unrelated_alive = unrelated.try_wait().unwrap().is_none();
        sup.stop().await;
        assert!(stopped, "the leftover tailcat with the same key still runs");
        assert!(
            unrelated_alive,
            "a tailcat with another daemon's key was stopped"
        );
    }

    /// The startup sweep stops a leftover even while the tunnel stays off,
    /// including one serving a relay key the daemon no longer uses.
    #[tokio::test]
    async fn stop_leftovers_stops_any_key_in_the_tunnel_folder_while_off() {
        let dir = tempfile::tempdir().unwrap();
        let bin = write_lingering_fake_tailcat(dir.path());
        let sup = TunnelSupervisor::new(bin.clone(), dir.path());
        let relay_key = sup.key_path(Some("https://relay.example/derpmap.json"));
        let mut leftover = spawn_serve(&bin, &relay_key);

        sup.stop_leftovers().await;
        assert!(
            exits_within(&mut leftover, Duration::from_secs(10)).await,
            "the leftover tailcat with an old relay key still runs"
        );
        assert_eq!(sup.address().await, None);
    }

    /// Serializes tests that touch the process-global `INTENTD_TAILCAT_BIN`
    /// env var with tests whose error path reads it (`tailcat_spawn_error`).
    static TAILCAT_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Removes `INTENTD_TAILCAT_BIN` for the guard's lifetime and restores the
    /// prior value on drop (including on panic), so a test whose assertions
    /// depend on the var being unset does not inherit one from the calling
    /// shell. The caller must hold `TAILCAT_ENV_LOCK` for the guard's lifetime.
    struct TailcatEnvUnset {
        prev: Option<std::ffi::OsString>,
    }

    impl TailcatEnvUnset {
        fn new() -> Self {
            let prev = std::env::var_os("INTENTD_TAILCAT_BIN");
            std::env::remove_var("INTENTD_TAILCAT_BIN");
            Self { prev }
        }
    }

    impl Drop for TailcatEnvUnset {
        fn drop(&mut self) {
            match self.prev.take() {
                Some(v) => std::env::set_var("INTENTD_TAILCAT_BIN", v),
                None => std::env::remove_var("INTENTD_TAILCAT_BIN"),
            }
        }
    }

    #[tokio::test]
    async fn stop_is_idempotent_and_start_fails_on_missing_binary() {
        let _env = TAILCAT_ENV_LOCK.lock().await;
        // The asserted guidance is the unset-override branch of
        // `tailcat_spawn_error`; an INTENTD_TAILCAT_BIN inherited from the
        // shell would flip it to the override branch (intent-hq/intent#4348).
        let _unset = TailcatEnvUnset::new();
        let dir = tempfile::tempdir().unwrap();
        let sup = TunnelSupervisor::new(dir.path().join("no-such-tailcat"), dir.path())
            .with_address_timeout(Duration::from_secs(2));
        sup.stop().await; // no-op when never started
        let err = sup
            .start(5181, None, &intent_core::EgressPolicy::Unrestricted)
            .await
            .unwrap_err();
        // A missing binary must produce the actionable sidecar-not-found
        // guidance, not the raw ENOENT (regression: pre-v0.9.10 release
        // archives shipped without libexec/tailcat).
        let msg = err.to_string();
        assert!(
            msg.contains("sidecar binary was not found") && msg.contains("intentd update"),
            "error should carry the actionable guidance: {err}"
        );
        assert_eq!(sup.address().await, None);
    }

    #[test]
    fn tailcat_spawn_error_maps_not_found_to_actionable_guidance() {
        let bin = Path::new("/opt/intentd/libexec/tailcat");
        let not_found = std::io::Error::from(std::io::ErrorKind::NotFound);
        let msg = tailcat_spawn_error_impl("genkey", bin, &not_found, false).to_string();
        assert!(msg.contains("cannot run tailcat genkey"), "{msg}");
        assert!(msg.contains("sidecar binary was not found"), "{msg}");
        assert!(msg.contains("/opt/intentd/libexec/tailcat"), "{msg}");
        assert!(msg.contains("intentd update"), "{msg}");
        assert!(msg.contains("installation may be incomplete"), "{msg}");
        assert!(msg.contains("update or repair"), "{msg}");
        assert!(msg.contains("before v0.9.10"), "{msg}");
        assert!(
            msg.contains("reinstall intentd to refresh the updater"),
            "{msg}"
        );
        assert!(
            msg.contains("https://github.com/tailscale/tailcat"),
            "{msg}"
        );
        // The probe skips INTENTD_TAILCAT_BIN when it is unset, so the message
        // must not claim it was checked.
        assert!(!msg.contains("INTENTD_TAILCAT_BIN"), "{msg}");

        // An INTENTD_TAILCAT_BIN override short-circuits the probe: blame the
        // override, not a stale install ("intentd update" would not fix it).
        let msg =
            tailcat_spawn_error_impl("genkey", Path::new("/custom/tailcat"), &not_found, true)
                .to_string();
        assert!(msg.contains("cannot run tailcat genkey"), "{msg}");
        assert!(msg.contains("INTENTD_TAILCAT_BIN override"), "{msg}");
        assert!(msg.contains("/custom/tailcat"), "{msg}");
        assert!(msg.contains("fix or unset INTENTD_TAILCAT_BIN"), "{msg}");
        assert!(!msg.contains("intentd update"), "{msg}");
        assert!(!msg.contains("checked libexec/"), "{msg}");

        // Any other spawn failure keeps the raw OS error, no guidance.
        let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        let msg = tailcat_spawn_error_impl("serve", bin, &denied, false).to_string();
        assert!(msg.contains("cannot run tailcat serve"), "{msg}");
        assert!(msg.contains(&denied.to_string()), "{msg}");
        assert!(!msg.contains("intentd update"), "{msg}");
    }

    #[tokio::test]
    async fn start_fails_when_child_exits_without_address() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fake-tailcat.sh");
        // genkey succeeds; serve exits without printing an address.
        std::fs::write(
            &path,
            "#!/bin/sh\ncase \"$1\" in genkey) : > \"${2#--key=}\" ;; serve) exit 1 ;; esac\n",
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let sup =
            TunnelSupervisor::new(path, dir.path()).with_address_timeout(Duration::from_secs(5));
        let err = start_retrying_etxtbsy(&sup).await;
        assert!(
            err.to_string().contains("before reporting"),
            "unexpected error: {err}"
        );
    }

    /// Retry `start` on the Unix ETXTBSY fork/exec race: a concurrent test's
    /// fork can briefly hold the just-written script's write fd open,
    /// failing our exec with "Text file busy".
    async fn start_retrying_etxtbsy(sup: &TunnelSupervisor) -> Error {
        for _ in 0..20 {
            match sup
                .start(5181, None, &intent_core::EgressPolicy::Unrestricted)
                .await
            {
                Ok(addr) => panic!("start unexpectedly succeeded: {addr}"),
                Err(e) if e.to_string().contains("Text file busy") => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => return e,
            }
        }
        panic!("exec kept hitting ETXTBSY");
    }

    #[test]
    fn parse_listen_addr_extracts_address() {
        assert_eq!(
            parse_listen_addr(r#"{"listenAddr":"tcABC"}"#).as_deref(),
            Some("tcABC")
        );
        assert_eq!(parse_listen_addr("not json"), None);
        assert_eq!(parse_listen_addr(r#"{"other":"x"}"#), None);
    }

    #[test]
    fn serve_command_includes_derp_url_only_when_set() {
        let cmd = serve_command(Path::new("tailcat"), Path::new("/k"), 5181, None);
        let args: Vec<_> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().to_string())
            .collect();
        assert!(args.contains(&"serve".to_string()));
        assert!(args.contains(&"--json".to_string()));
        assert!(args.contains(&"5181".to_string()));
        assert!(!args.iter().any(|a| a.starts_with("--derpmap-url")));

        let cmd = serve_command(
            Path::new("tailcat"),
            Path::new("/k"),
            5181,
            Some("https://derp.example.com/map.json"),
        );
        let args: Vec<_> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().to_string())
            .collect();
        assert!(args.contains(&"--derpmap-url=https://derp.example.com/map.json".to_string()));
    }

    #[test]
    fn relay_targets_skip_stun_only_nodes_and_default_to_port_443() {
        let map = serde_json::json!({ "Regions": {
            "900": { "Nodes": [
                { "HostName": "derp.example.com" },
                { "HostName": "b.example.com", "IPv4": "none", "DERPPort": 8443 },
                { "HostName": "stun.example.com", "STUNOnly": true },
                { "HostName": "c.example.com", "IPv4": "192.0.2.7", "DERPPort": 0 },
                { "IPv4": "" },
            ] },
        } });
        let target = |host: &str, port: u16| RelayTarget {
            host: host.to_owned(),
            port,
            insecure: false,
        };
        assert_eq!(
            relay_targets(&map),
            [
                target("derp.example.com", 443),
                target("b.example.com", 8443),
                target("192.0.2.7", 443),
            ]
        );
        assert_eq!(
            target("b.example.com", 8443).probe_url(),
            "https://b.example.com:8443/derp/probe"
        );
        assert!(relay_targets(&serde_json::json!({})).is_empty());
    }

    #[test]
    fn resolve_tailcat_bin_prefers_env_override() {
        // Serialized by cargo's per-test process? No — env is process-global.
        // Use a unique var read + restore to stay hermetic.
        let _env = TAILCAT_ENV_LOCK.blocking_lock();
        let prev = std::env::var("INTENTD_TAILCAT_BIN").ok();
        std::env::set_var("INTENTD_TAILCAT_BIN", "/custom/tailcat");
        assert_eq!(resolve_tailcat_bin(), PathBuf::from("/custom/tailcat"));
        match prev {
            Some(v) => std::env::set_var("INTENTD_TAILCAT_BIN", v),
            None => std::env::remove_var("INTENTD_TAILCAT_BIN"),
        }
    }

    /// A local server: each connection gets an HTTP 200 with `body`, or
    /// with `None` is closed without a byte, as E2B's network answers a
    /// connect to any port. Returns its port.
    async fn local_server(body: Option<String>) -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let Some(body) = body.clone() else {
                    continue;
                };
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        port
    }

    /// The URL of a DERP map whose one plain-HTTP node is `node_port`.
    async fn map_url(node_port: u16) -> String {
        let map = serde_json::json!({ "Regions": { "900": { "RegionID": 900, "Nodes": [{
            "Name": "900a", "RegionID": 900, "HostName": "127.0.0.1",
            "DERPPort": node_port, "InsecureForTests": true,
        }] } } });
        let port = local_server(Some(map.to_string())).await;
        format!("http://127.0.0.1:{port}/derpmap.json")
    }

    /// E2B's network accepts a connect to any port: a relay that takes the
    /// connection and never answers is not reachable (intent#9825).
    #[tokio::test]
    async fn a_relay_that_accepts_connections_but_never_answers_is_unreachable() {
        let node = local_server(None).await;
        let error = check_relay(
            &map_url(node).await,
            &intent_core::EgressPolicy::Unrestricted,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains(RELAY_UNREACHABLE), "{error}");
        assert!(error.contains(&format!("127.0.0.1:{node}")), "{error}");
    }

    #[tokio::test]
    async fn a_relay_that_answers_its_probe_is_reachable() {
        let node = local_server(Some(String::new())).await;
        check_relay(
            &map_url(node).await,
            &intent_core::EgressPolicy::Unrestricted,
        )
        .await
        .unwrap();
    }

    /// A local server that counts incoming connections before serving `body`.
    async fn counting_local_server(
        body: String,
    ) -> (u16, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let hits_c = std::sync::Arc::clone(&hits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                hits_c.fetch_add(1, Ordering::SeqCst);
                let body = body.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        (port, hits)
    }

    #[tokio::test]
    async fn restricted_orchestrator_blocks_private_derp_url_and_unallowlisted_relay_node() {
        use std::sync::atomic::Ordering;

        let (node_port, node_hits) = counting_local_server(String::new()).await;
        let map = serde_json::json!({ "Regions": { "900": { "RegionID": 900, "Nodes": [{
            "Name": "900a", "RegionID": 900, "HostName": "127.0.0.1",
            "DERPPort": node_port, "InsecureForTests": true,
        }] } } });
        let (map_port, map_hits) = counting_local_server(map.to_string()).await;
        let derp_url = format!("http://127.0.0.1:{map_port}/derpmap.json");

        // 1. Default restricted orchestrator blocks private/loopback derpUrl
        //    with zero HTTP hits and before spawning tailcat.
        let restricted = intent_core::EgressPolicy::restricted_default();
        let dir = tempfile::tempdir().unwrap();
        let sup = TunnelSupervisor::new(dir.path().join("no-such-tailcat"), dir.path());
        let err = sup
            .start(5181, Some(derp_url.clone()), &restricted)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains(RELAY_UNREACHABLE), "{err}");
        assert_eq!(
            map_hits.load(Ordering::SeqCst),
            0,
            "blocked derpUrl must not hit the local map server"
        );
        assert_eq!(
            node_hits.load(Ordering::SeqCst),
            0,
            "blocked derpUrl must not hit the local relay node"
        );

        // 2. Metadata derpUrl stays hard-blocked even with 169.254.0.0/16 allowlisted.
        let meta_allow = intent_core::EgressAllowlist::parse(Some("169.254.0.0/16")).unwrap();
        let meta_policy = intent_core::EgressPolicy::restricted_with_allowlist(meta_allow);
        let meta_err = check_relay("http://169.254.169.254/latest/meta-data", &meta_policy)
            .await
            .unwrap_err()
            .to_string();
        assert!(meta_err.contains("cloud metadata"), "{meta_err}");

        // 3. Allowlisting only the map server fetches the map, then blocks the
        //    unallowlisted relay node with zero probe hits and no node port/IP echo.
        let map_only =
            intent_core::EgressAllowlist::parse(Some(&format!("127.0.0.1:{map_port}"))).unwrap();
        let map_only_policy = intent_core::EgressPolicy::restricted_with_allowlist(map_only);
        let node_err = check_relay(&derp_url, &map_only_policy)
            .await
            .unwrap_err()
            .to_string();
        assert!(node_err.contains(RELAY_UNREACHABLE), "{node_err}");
        assert!(
            !node_err.contains(&node_port.to_string()),
            "restricted error must not echo blocked relay node port: {node_err}"
        );
        assert_eq!(
            map_hits.load(Ordering::SeqCst),
            1,
            "allowlisted map server should be fetched once"
        );
        assert_eq!(
            node_hits.load(Ordering::SeqCst),
            0,
            "unallowlisted relay node must not be probed"
        );

        // 3b. A map listing a private-network relay IP must not echo that IP.
        let private_ip_map = serde_json::json!({ "Regions": { "901": { "RegionID": 901, "Nodes": [{
            "Name": "901a", "RegionID": 901, "IPv4": "10.99.88.77",
            "DERPPort": 443,
        }] } } });
        let (priv_map_port, _) = counting_local_server(private_ip_map.to_string()).await;
        let priv_map_allow =
            intent_core::EgressAllowlist::parse(Some(&format!("127.0.0.1:{priv_map_port}")))
                .unwrap();
        let priv_map_policy = intent_core::EgressPolicy::restricted_with_allowlist(priv_map_allow);
        let priv_err = check_relay(
            &format!("http://127.0.0.1:{priv_map_port}/derpmap.json"),
            &priv_map_policy,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            !priv_err.contains("10.99.88.77"),
            "restricted error must not echo blocked relay internal IP: {priv_err}"
        );

        // 4. Allowlisting both map server and relay node lets self-hosted
        //    orchestrator tunnels keep working.
        let both = intent_core::EgressAllowlist::parse(Some(&format!(
            "127.0.0.1:{map_port},127.0.0.1:{node_port}"
        )))
        .unwrap();
        let both_policy = intent_core::EgressPolicy::restricted_with_allowlist(both);
        check_relay(&derp_url, &both_policy).await.unwrap();
        assert_eq!(node_hits.load(Ordering::SeqCst), 1);
    }
}
