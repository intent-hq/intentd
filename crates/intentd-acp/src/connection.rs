//! Connection target resolution for `intentd-acp`.
//!
//! Supports four connection modes to an `intentd` server:
//! 1. Local socket (Unix domain socket or Windows named pipe) via `--socket`,
//!    `--data-dir` / `INTENTD_DATA_DIR`, or platform default data directory.
//! 2. Remote WSS (direct TLS with certificate pinning + Bearer token) and/or
//!    Tailcat pipe routing via `--pair-uri` (`intent://pair?v=1&...`) or
//!    explicit `--host` / `--tailcat` + `--fingerprint` + `--token`.
//! 3. Saved host lookup (`--saved-host <name|id>`) resolved through the local
//!    daemon's `savedHosts.exportSecrets`, supporting direct WSS and Tailcat.
//! 4. Dev-only plain `ws://` via `--insecure-ws`.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::Args;

/// Default WSS listener port for `intentd`.
pub const DEFAULT_WSS_PORT: u16 = 5181;

/// CLI / environment connection flags shared by the binary and library.
#[derive(Debug, Clone, Default, Args)]
pub struct ConnectionArgs {
    /// Path to a local `intentd` Unix domain socket (or Windows pipe seed path).
    #[arg(long, env = "INTENTD_SOCKET", value_name = "PATH")]
    pub socket: Option<PathBuf>,

    /// Override `intentd` data directory (`<dir>/intentd.sock`).
    #[arg(long, env = "INTENTD_DATA_DIR", value_name = "DIR")]
    pub data_dir: Option<PathBuf>,

    /// Connect to a remote `intentd` using an `intent://pair?v=1&...` URI
    /// (supports direct WSS hosts and Tailcat `tc=` routes).
    #[arg(long, env = "INTENTD_PAIR_URI", value_name = "URI")]
    pub pair_uri: Option<String>,

    /// Connect to a remote `intentd` saved on the local daemon (by label or ID).
    #[arg(long, env = "INTENTD_SAVED_HOST", value_name = "NAME_OR_ID")]
    pub saved_host: Option<String>,

    /// Remote `intentd` hostname or IP (comma-separated or repeatable).
    #[arg(long = "host", env = "INTENTD_HOST", value_delimiter = ',')]
    pub hosts: Vec<String>,

    /// Remote `intentd` WSS port (default: 5181).
    #[arg(long, env = "INTENTD_PORT")]
    pub port: Option<u16>,

    /// Tailcat address (`tc...`) for tunneling to a remote `intentd`.
    #[arg(long, env = "INTENTD_TAILCAT", value_name = "TC_ADDR")]
    pub tailcat: Option<String>,

    /// Override path to the `tailcat` binary (default: `INTENTD_TAILCAT_BIN` or auto-discovered).
    #[arg(long, env = "INTENTD_TAILCAT_BIN", value_name = "PATH")]
    pub tailcat_bin: Option<PathBuf>,

    /// Pinned SHA-256 TLS certificate fingerprint for remote WSS connections.
    #[arg(long, env = "INTENTD_FINGERPRINT", value_name = "SHA256")]
    pub fingerprint: Option<String>,

    /// Bearer token for remote WSS connections (prefer `--token-file` or env).
    #[arg(long, env = "INTENTD_TOKEN", value_name = "TOKEN")]
    pub token: Option<String>,

    /// Read the remote WSS bearer token from a file (trimmed of trailing newlines).
    #[arg(long, env = "INTENTD_TOKEN_FILE", value_name = "PATH")]
    pub token_file: Option<PathBuf>,

    /// Dev-only: connect to an insecure `ws://host:port/ws` daemon (`intentd serve --insecure`).
    #[arg(long, env = "INTENTD_INSECURE_WS", value_name = "WS_URL")]
    pub insecure_ws: Option<String>,
}

/// Resolved remote WSS connection parameters (direct host(s) and/or Tailcat).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteWssTarget {
    pub label: String,
    pub hosts: Vec<String>,
    pub port: u16,
    pub fingerprint: String,
    pub token: String,
    pub tailcat_address: Option<String>,
    pub tailcat_bin: PathBuf,
}

/// Resolved daemon connection target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionTarget {
    /// Local Unix domain socket (or Windows named pipe derived from the path).
    Local { socket_path: PathBuf },
    /// Remote pinned TLS WebSocket (direct and/or via Tailcat).
    RemoteWss(RemoteWssTarget),
    /// Look up a saved host on the local daemon, then connect via `RemoteWss`.
    SavedHost {
        local_socket: PathBuf,
        selector: String,
        tailcat_bin: PathBuf,
    },
    /// Dev-only plaintext `ws://` endpoint.
    InsecureWs { url: String },
}

impl ConnectionArgs {
    /// Resolve CLI/environment flags into a concrete [`ConnectionTarget`].
    ///
    /// # Errors
    ///
    /// Returns an error if mutually incompatible remote flags are provided or
    /// required remote credentials (port, fingerprint, token, route) are missing.
    pub fn resolve(&self) -> Result<ConnectionTarget> {
        let tailcat_bin = self
            .tailcat_bin
            .clone()
            .unwrap_or_else(intent_core::tailcat::resolve_tailcat_bin);

        if let Some(url) = non_empty(self.insecure_ws.as_deref()) {
            let normalized = normalize_ws_url(url)?;
            return Ok(ConnectionTarget::InsecureWs { url: normalized });
        }

        if let Some(uri) = non_empty(self.pair_uri.as_deref()) {
            let mut target = parse_pair_uri(uri, tailcat_bin)?;
            if let Some(port) = self.port {
                target.port = port;
            }
            if let Some(tc) = non_empty(self.tailcat.as_deref()) {
                target.tailcat_address = Some(tc.to_owned());
            }
            return Ok(ConnectionTarget::RemoteWss(target));
        }

        if let Some(selector) = non_empty(self.saved_host.as_deref()) {
            let local_socket = self.resolve_local_socket()?;
            return Ok(ConnectionTarget::SavedHost {
                local_socket,
                selector: selector.to_owned(),
                tailcat_bin,
            });
        }

        let explicit_hosts: Vec<String> = self
            .hosts
            .iter()
            .map(|h| h.trim())
            .filter(|h| !h.is_empty())
            .map(str::to_owned)
            .collect();
        let explicit_tc = non_empty(self.tailcat.as_deref()).map(str::to_owned);
        let has_remote_flag = !explicit_hosts.is_empty()
            || explicit_tc.is_some()
            || non_empty(self.fingerprint.as_deref()).is_some()
            || non_empty(self.token.as_deref()).is_some()
            || self.token_file.is_some();

        if has_remote_flag {
            if explicit_hosts.is_empty() && explicit_tc.is_none() {
                bail!("remote connection requires --host or --tailcat (or --pair-uri)");
            }
            let fingerprint = non_empty(self.fingerprint.as_deref())
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "remote connection requires --fingerprint (or INTENTD_FINGERPRINT)"
                    )
                })?
                .to_owned();
            let token = self.resolve_token()?;
            let port = self.port.unwrap_or(DEFAULT_WSS_PORT);
            if port == 0 {
                bail!("--port must be a non-zero TCP port");
            }
            let label = explicit_hosts
                .first()
                .cloned()
                .or_else(|| explicit_tc.clone())
                .unwrap_or_else(|| "remote".to_owned());
            return Ok(ConnectionTarget::RemoteWss(RemoteWssTarget {
                label,
                hosts: explicit_hosts,
                port,
                fingerprint,
                token,
                tailcat_address: explicit_tc,
                tailcat_bin,
            }));
        }

        let socket_path = self.resolve_local_socket()?;
        Ok(ConnectionTarget::Local { socket_path })
    }

    fn resolve_local_socket(&self) -> Result<PathBuf> {
        if let Some(socket) = &self.socket {
            return Ok(socket.clone());
        }
        if let Some(dir) = &self.data_dir {
            return Ok(dir.join("intentd.sock"));
        }
        let data_dir = intent_core::config::resolve_data_dir()
            .map_err(|e| anyhow::anyhow!("cannot resolve intentd data directory: {e}"))?;
        Ok(data_dir.join("intentd.sock"))
    }

    fn resolve_token(&self) -> Result<String> {
        if let Some(token) = non_empty(self.token.as_deref()) {
            return Ok(token.to_owned());
        }
        if let Some(path) = &self.token_file {
            return read_token_file(path);
        }
        bail!("remote connection requires --token, --token-file, or INTENTD_TOKEN")
    }
}

fn read_token_file(path: &Path) -> Result<String> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read token file {}", path.display()))?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("token file {} is empty", path.display());
    }
    Ok(trimmed.to_owned())
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

fn normalize_ws_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if !trimmed.starts_with("ws://") && !trimmed.starts_with("wss://") {
        bail!("--insecure-ws must start with ws:// (got {trimmed:?})");
    }
    if trimmed.ends_with("/ws") {
        Ok(trimmed.to_owned())
    } else {
        Ok(format!("{}/ws", trimmed.trim_end_matches('/')))
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            ) {
                if let Ok(byte) = u8::try_from(hi * 16 + lo) {
                    out.push(byte);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse an `intent://pair?v=1&host=...&port=...&fp=...&token=...&tc=...` URI.
///
/// # Errors
///
/// Returns an error if the scheme, version, port, fingerprint, token, or routes
/// are missing or malformed.
pub fn parse_pair_uri(uri: &str, tailcat_bin: PathBuf) -> Result<RemoteWssTarget> {
    let query = uri
        .trim()
        .strip_prefix("intent://pair?")
        .ok_or_else(|| anyhow::anyhow!("not a valid intent://pair?v=1&... URI"))?;

    let mut version = None;
    let mut hosts = Vec::new();
    let mut port: Option<u16> = None;
    let mut fp = String::new();
    let mut token = String::new();
    let mut tc = None;

    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        let val = percent_decode(v);
        match k {
            "v" => version = Some(val),
            "host" => {
                for h in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    hosts.push(h.to_owned());
                }
            }
            "port" => port = val.parse::<u16>().ok().filter(|p| *p > 0),
            "fp" => fp = val,
            "token" => token = val,
            "tc" if !val.trim().is_empty() => tc = Some(val.trim().to_owned()),
            _ => {}
        }
    }

    if version.as_deref() != Some("1") {
        bail!("unsupported intent://pair version (expected v=1)");
    }
    let port = port.ok_or_else(|| anyhow::anyhow!("intent://pair URI is missing a valid port"))?;
    if fp.trim().is_empty() {
        bail!("intent://pair URI is missing certificate fingerprint (fp)");
    }
    if token.is_empty() {
        bail!("intent://pair URI is missing bearer token");
    }
    if hosts.is_empty() && tc.is_none() {
        bail!("intent://pair URI has neither host nor tc route");
    }

    let label = hosts
        .first()
        .cloned()
        .or_else(|| tc.clone())
        .unwrap_or_else(|| "remote".to_owned());

    Ok(RemoteWssTarget {
        label,
        hosts,
        port,
        fingerprint: fp,
        token,
        tailcat_address: tc,
        tailcat_bin,
    })
}
