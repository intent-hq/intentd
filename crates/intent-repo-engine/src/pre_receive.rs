//! In-process IPC bridge between `git receive-pack`'s Rust `pre-receive` hook
//! binary (`intent-repo-pre-receive`) and [`crate::RepoEngine::receive_pack`].
//!
//! No shell script is ever executed: `core.hooksPath` points to a scratch hooks
//! directory containing only a link to the compiled `intent-repo-pre-receive`
//! binary, which forwards stdin ref updates and `GIT_OBJECT_DIRECTORY` over a
//! per-session socket authenticated by a random nonce.

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::Path;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader as TokioBufReader};

use crate::error::{EngineError, Result};

/// Environment variable naming the per-session pre-receive IPC endpoint.
pub const ENDPOINT_ENV: &str = "INTENT_REPO_PRE_RECEIVE_ENDPOINT";

/// Environment variable carrying the per-session random authentication nonce.
pub const TOKEN_ENV: &str = "INTENT_REPO_PRE_RECEIVE_TOKEN";

/// One ref update line passed to `pre-receive` on stdin (`<old> <new> <ref>`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreReceiveUpdate {
    pub old_oid: String,
    pub new_oid: String,
    pub ref_name: String,
}

/// Request sent by `intent-repo-pre-receive` to [`PreReceiveServer`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreReceiveRequest {
    pub token: String,
    pub git_object_directory: Option<String>,
    pub git_alternate_object_directories: Option<String>,
    pub updates: Vec<PreReceiveUpdate>,
}

/// Response returned by [`PreReceiveServer`] to `intent-repo-pre-receive`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreReceiveResponse {
    pub ok: bool,
    pub message: String,
}

impl PreReceiveResponse {
    #[must_use]
    pub fn accept() -> Self {
        Self {
            ok: true,
            message: String::new(),
        }
    }

    #[must_use]
    pub fn reject(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            message: message.into(),
        }
    }
}

/// Server side of the per-session pre-receive IPC channel.
pub struct PreReceiveServer {
    endpoint: String,
    token: String,
    #[cfg(unix)]
    listener: tokio::net::UnixListener,
    #[cfg(not(unix))]
    listener: tokio::net::TcpListener,
}

impl PreReceiveServer {
    /// Bind a new per-session IPC endpoint inside `scratch_dir`.
    ///
    /// # Errors
    /// Returns [`EngineError::Io`] if the listener cannot be bound.
    #[cfg_attr(
        unix,
        expect(
            clippy::unused_async,
            reason = "async on non-unix for TcpListener::bind"
        )
    )]
    pub async fn bind(scratch_dir: &Path) -> Result<Self> {
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let sock_path = scratch_dir.join("pre-receive.sock");
            let listener = tokio::net::UnixListener::bind(&sock_path)?;
            std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600))?;
            Ok(Self {
                endpoint: sock_path.to_string_lossy().into_owned(),
                token,
                listener,
            })
        }

        #[cfg(not(unix))]
        {
            let _ = scratch_dir;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            Ok(Self {
                endpoint: addr.to_string(),
                token,
                listener,
            })
        }
    }

    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    #[must_use]
    pub fn token(&self) -> &str {
        &self.token
    }

    /// Wait for one `pre-receive` invocation, verify its session token, run
    /// `handler`, and write the response.
    ///
    /// # Errors
    /// Returns [`EngineError`] on transport or serialization errors.
    pub async fn serve_one<F, Fut>(self, handler: F) -> Result<()>
    where
        F: FnOnce(PreReceiveRequest) -> Fut,
        Fut: std::future::Future<Output = PreReceiveResponse>,
    {
        loop {
            let (stream, _) = self.listener.accept().await?;
            let mut reader = TokioBufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await?;
            let Ok(req) = serde_json::from_str::<PreReceiveRequest>(line.trim()) else {
                let mut stream = reader.into_inner();
                let _ = stream.shutdown().await;
                continue;
            };

            if req.token != self.token {
                let resp = PreReceiveResponse::reject("intent: invalid pre-receive session token");
                if let Ok(mut encoded) = serde_json::to_string(&resp) {
                    encoded.push('\n');
                    let mut stream = reader.into_inner();
                    let _ = stream.write_all(encoded.as_bytes()).await;
                    let _ = stream.shutdown().await;
                }
                continue;
            }

            let resp = handler(req).await;
            let mut encoded = serde_json::to_string(&resp)
                .map_err(|e| EngineError::Internal(format!("pre-receive encode: {e}")))?;
            encoded.push('\n');
            let mut stream = reader.into_inner();
            stream.write_all(encoded.as_bytes()).await?;
            stream.shutdown().await?;
            return Ok(());
        }
    }
}

/// Entry point for the `intent-repo-pre-receive` helper binary.
#[must_use]
pub fn run_pre_receive_cli() -> i32 {
    match run_pre_receive_cli_inner() {
        Ok(resp) if resp.ok => 0,
        Ok(resp) => {
            if !resp.message.is_empty() {
                eprintln!("{}", resp.message);
            }
            1
        }
        Err(msg) => {
            eprintln!("intent: pre-receive error: {msg}");
            1
        }
    }
}

fn run_pre_receive_cli_inner() -> std::result::Result<PreReceiveResponse, String> {
    let endpoint = std::env::var(ENDPOINT_ENV).map_err(|_| format!("missing {ENDPOINT_ENV}"))?;
    let token = std::env::var(TOKEN_ENV).map_err(|_| format!("missing {TOKEN_ENV}"))?;

    let mut stdin_buf = String::new();
    std::io::stdin()
        .read_to_string(&mut stdin_buf)
        .map_err(|e| format!("read stdin: {e}"))?;

    let mut updates = Vec::new();
    for line in stdin_buf.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.splitn(3, ' ');
        let (Some(old_oid), Some(new_oid), Some(ref_name)) =
            (parts.next(), parts.next(), parts.next())
        else {
            return Err(format!("malformed pre-receive line: {trimmed:?}"));
        };
        updates.push(PreReceiveUpdate {
            old_oid: old_oid.to_owned(),
            new_oid: new_oid.to_owned(),
            ref_name: ref_name.to_owned(),
        });
    }

    let req = PreReceiveRequest {
        token,
        git_object_directory: std::env::var("GIT_OBJECT_DIRECTORY").ok(),
        git_alternate_object_directories: std::env::var("GIT_ALTERNATE_OBJECT_DIRECTORIES").ok(),
        updates,
    };
    let mut payload = serde_json::to_string(&req).map_err(|e| format!("encode request: {e}"))?;
    payload.push('\n');

    #[cfg(unix)]
    let mut stream = std::os::unix::net::UnixStream::connect(&endpoint)
        .map_err(|e| format!("connect {endpoint}: {e}"))?;

    #[cfg(not(unix))]
    let mut stream =
        std::net::TcpStream::connect(&endpoint).map_err(|e| format!("connect {endpoint}: {e}"))?;

    stream
        .write_all(payload.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;
    stream.flush().map_err(|e| format!("flush request: {e}"))?;

    let mut reader = BufReader::new(stream);
    let mut resp_line = String::new();
    reader
        .read_line(&mut resp_line)
        .map_err(|e| format!("read response: {e}"))?;
    serde_json::from_str(resp_line.trim()).map_err(|e| format!("decode response: {e}"))
}
