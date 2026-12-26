//! A client of the orchestrator's listeners, as the desktop and web clients
//! connect: WSS with the pinned certificate and a bearer token, or the local
//! socket with newline-delimited JSON-RPC.
#![allow(dead_code, reason = "each test binary uses part of it")]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

pub type Wss = WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>;

pub fn wait() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(30))
}

/// Accept only the certificate whose SHA-256 is `fingerprint` (colon-separated
/// upper-case hex, as the listener reports it).
#[derive(Debug)]
struct Pinned {
    fingerprint: String,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        use sha2::Digest as _;
        let seen = sha2::Sha256::digest(end_entity.as_ref())
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect::<Vec<_>>()
            .join(":");
        if seen == self.fingerprint {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General(format!(
                "fingerprint {seen} is not {}",
                self.fingerprint
            )))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Open `/ws` on `port` over TLS pinned to `fingerprint`, with `token` (the
/// `?token=` form) when given. `Err` carries the refused upgrade, or the
/// I/O error when nothing listens.
pub async fn wss(
    port: u16,
    fingerprint: &str,
    token: Option<&str>,
) -> Result<Wss, tokio_tungstenite::tungstenite::Error> {
    let provider = Arc::new(intent_transport::ring_crypto_provider());
    let config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Pinned {
            fingerprint: fingerprint.to_owned(),
            provider,
        }))
        .with_no_client_auth();
    let tcp = TcpStream::connect(("127.0.0.1", port)).await?;
    let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await?;
    let url = match token {
        Some(token) => format!("wss://localhost:{port}/ws?token={token}"),
        None => format!("wss://localhost:{port}/ws"),
    };
    tokio_tungstenite::client_async(url, tls)
        .await
        .map(|(ws, _)| ws)
}

/// The HTTP status of a refused upgrade.
pub fn refused_status(error: &tokio_tungstenite::tungstenite::Error) -> Option<u16> {
    match error {
        tokio_tungstenite::tungstenite::Error::Http(response) => Some(response.status().as_u16()),
        _ => None,
    }
}

/// Call `method` over a WebSocket and return the whole response.
pub async fn ws_rpc<S>(ws: &mut WebSocketStream<S>, id: i64, method: &str, params: Value) -> Value
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .expect("send");
    loop {
        let next = tokio::time::timeout(wait(), ws.next())
            .await
            .unwrap_or_else(|_| panic!("{method} timed out"));
        match next {
            Some(Ok(Message::Text(text))) => {
                let value: Value = serde_json::from_str(&text).unwrap();
                if value["id"] == json!(id) {
                    return value;
                }
            }
            Some(Ok(Message::Ping(payload))) => {
                let _ = ws.send(Message::Pong(payload)).await;
            }
            Some(Ok(_)) => {}
            other => panic!("{method}: the connection ended: {other:?}"),
        }
    }
}

/// The connection gets a close frame or ends.
pub async fn ws_ends<S>(ws: &mut WebSocketStream<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let next = tokio::time::timeout(wait(), ws.next())
            .await
            .expect("the connection was not closed");
        match next {
            None | Some(Err(_) | Ok(Message::Close(_))) => return,
            Some(Ok(_)) => {}
        }
    }
}

/// Whether a late connection is refused: nothing listens any more, or the
/// upgrade is answered `503`.
pub fn refused_late(error: &tokio_tungstenite::tungstenite::Error) -> bool {
    matches!(error, tokio_tungstenite::tungstenite::Error::Io(_))
        || refused_status(error) == Some(503)
}

/// A local-socket client.
pub struct Uds(BufReader<UnixStream>);

impl Uds {
    pub async fn connect(path: &std::path::Path) -> Self {
        Self(BufReader::new(UnixStream::connect(path).await.unwrap()))
    }

    /// Send `method` without waiting for an answer.
    pub async fn send(&mut self, id: i64, method: &str, params: Value) {
        let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        let mut line = frame.to_string();
        line.push('\n');
        let _ = self.0.get_mut().write_all(line.as_bytes()).await;
    }

    /// Call `method` and return the whole response.
    pub async fn rpc(&mut self, id: i64, method: &str, params: Value) -> Value {
        let frame = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        let mut line = frame.to_string();
        line.push('\n');
        self.0.get_mut().write_all(line.as_bytes()).await.unwrap();
        loop {
            let mut reply = String::new();
            let read = tokio::time::timeout(wait(), self.0.read_line(&mut reply))
                .await
                .unwrap_or_else(|_| panic!("{method} timed out"))
                .unwrap();
            assert_ne!(read, 0, "{method}: the connection ended");
            let value: Value = serde_json::from_str(&reply).unwrap();
            if value["id"] == json!(id) {
                return value;
            }
        }
    }

    /// The socket is closed.
    pub async fn ends(&mut self) {
        let mut buf = [0u8; 4096];
        loop {
            let read = tokio::time::timeout(wait(), self.0.read(&mut buf))
                .await
                .expect("the connection was not closed");
            if matches!(read, Ok(0) | Err(_)) {
                return;
            }
        }
    }
}

/// `response`'s result, failing on an error response.
#[track_caller]
pub fn result(response: &Value) -> &Value {
    assert!(response.get("error").is_none(), "{response}");
    &response["result"]
}

/// Wait until `done`.
pub async fn until(what: &str, mut done: impl FnMut() -> bool) {
    tokio::time::timeout(wait(), async {
        while !done() {
            // timing-guard: poll interval of the `until` wait on observable state
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// Turn the request-write switch on in this test process when
/// `INTENTD_SERVER_REQUEST_WRITES` says so, as the orchestrator's
/// start does: the store-postgres CI job reruns the suites that serve a
/// tenant's clients with it on, so their request-safe RPCs run in the
/// request-write scope and fail on a refusal or error. These suites do not
/// read the tripwire; `request_writes_e2e` fails on any tripwire warning in
/// the binary's log.
pub fn request_writes_from_env() {
    let raw = std::env::var(intentd_server::REQUEST_WRITES_ENV).ok();
    if intentd_server::request_writes_from_env(raw.as_deref())
        .expect("a valid request-writes switch")
    {
        intent_transport::request_role::enable_request_write_scope();
    }
}

/// Write the tiny TCP-to-stdio Python bridge used to drive real `git fetch` /
/// `git push` against a [`intent_git::node_git::GitServiceSession::Stream`].
pub fn write_git_bridge(dir: &Path) -> PathBuf {
    let bridge = dir.join("bridge.py");
    let script = r"import os, selectors, socket, sys
port = int(os.environ['INTENT_TEST_GIT_PORT'])
sock = socket.create_connection(('127.0.0.1', port))
sock.setblocking(False)
stdin_fd, stdout_fd = sys.stdin.fileno(), sys.stdout.fileno()
os.set_blocking(stdin_fd, False)
sel = selectors.DefaultSelector()
sel.register(stdin_fd, selectors.EVENT_READ, 'in')
sel.register(sock, selectors.EVENT_READ, 'sock')
sock_open = True
while sock_open:
    for key, _ in sel.select():
        if key.data == 'in':
            try:
                chunk = os.read(stdin_fd, 65536)
            except BlockingIOError:
                continue
            if not chunk:
                sel.unregister(stdin_fd)
                try:
                    sock.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
            else:
                sock.setblocking(True)
                try:
                    sock.sendall(chunk)
                except OSError:
                    sock_open = False
                finally:
                    sock.setblocking(False)
        else:
            try:
                chunk = sock.recv(65536)
            except BlockingIOError:
                continue
            if not chunk:
                sel.unregister(sock)
                sock_open = False
            else:
                v = memoryview(chunk)
                while v:
                    try:
                        n = os.write(stdout_fd, v)
                        v = v[n:]
                    except BlockingIOError:
                        pass
";
    std::fs::write(&bridge, script).expect("write bridge.py");
    bridge
}

/// Drive a real `git` command (`git fetch` or `git push`) over an already-opened
/// [`intent_git::node_git::GitServiceSession::Stream`] via a local TCP bridge.
///
/// Sets `GIT_SSH_VARIANT=simple` so git does not send an OpenSSH `-G` probe
/// that would consume `TcpListener::accept()`, and isolates git config from host
/// global/system files.
pub async fn run_git_over_stream(
    repo_dir: &Path,
    bridge: &Path,
    git_args: &[&str],
    session: intent_git::node_git::GitServiceSession,
) -> std::process::Output {
    let intent_git::node_git::GitServiceSession::Stream(mut stream) = session else {
        panic!("expected GitServiceSession::Stream for repository-service workspace");
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let pump = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept bridge tcp");
        let (mut tcp_read, mut tcp_write) = tcp.into_split();

        let to_service = tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match tcp_read.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if stream.stdin.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = stream.stdin.shutdown().await;
        });

        let from_service = tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match stream.stdout.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if tcp_write.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = tcp_write.shutdown().await;
        });

        let finish_ok = stream.finish.await.expect("stream finish");
        let _ = to_service.await;
        let _ = from_service.await;
        finish_ok
    });

    let out = tokio::time::timeout(
        wait(),
        tokio::process::Command::new("git")
            .current_dir(repo_dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("INTENT_TEST_GIT_PORT", port.to_string())
            .env("GIT_SSH_VARIANT", "simple")
            .env("GIT_SSH_COMMAND", format!("python3 {}", bridge.display()))
            .args(git_args)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("git over stream timeout")
    .expect("run git over bridge");

    assert!(
        out.status.success(),
        "git {git_args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    let finish_ok = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(15)),
        pump,
    )
    .await
    .expect("bridge pump timeout")
    .expect("bridge pump");
    assert!(
        finish_ok,
        "remote git stream reported failure (stderr: {})",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

#[cfg(feature = "postgres")]
pub async fn tenant_lease_row(
    pool: &intent_store::postgres::PgPool,
    tenant: &str,
) -> (String, i64) {
    sqlx::query_as(
        "SELECT COALESCE(holder, ''), token FROM lease \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant)
    .fetch_one(pool)
    .await
    .expect("read tenant lease row")
}

#[cfg(feature = "postgres")]
pub async fn try_tenant_lease_row(
    pool: &intent_store::postgres::PgPool,
    tenant: &str,
) -> Option<(String, i64)> {
    sqlx::query_as(
        "SELECT COALESCE(holder, ''), token FROM lease \
         WHERE tenant_id = $1 AND scope = 'tenant' AND lease_key = ''",
    )
    .bind(tenant)
    .fetch_optional(pool)
    .await
    .expect("read optional tenant lease row")
}

#[cfg(feature = "postgres")]
fn with_database(url: &str, name: &str) -> String {
    let (head, query) = url
        .split_once('?')
        .map_or((url, None), |(h, q)| (h, Some(q)));
    let base = head.rsplit_once('/').map_or(head, |(b, _)| b);
    match query {
        Some(q) => format!("{base}/{name}?{q}"),
        None => format!("{base}/{name}"),
    }
}

#[cfg(feature = "postgres")]
pub fn with_pg_param(url: &str, key: &str, value: &str) -> String {
    if url.contains('?') {
        format!("{url}&{key}={value}")
    } else {
        format!("{url}?{key}={value}")
    }
}

/// Drop an isolated database created by [`fresh_isolated_db`] after closing
/// `pool`. Safe to call at the end of a long-running test so repeated runs do
/// not accumulate scratch databases.
#[cfg(feature = "postgres")]
pub async fn drop_isolated_db(db_url: &str, pool: intent_store::postgres::PgPool) {
    pool.close().await;
    let Ok(base) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        return;
    };
    let head = db_url.split_once('?').map_or(db_url, |(h, _)| h);
    let Some((_, name)) = head.rsplit_once('/') else {
        return;
    };
    if !name.starts_with("intent_store_test_")
        || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return;
    }
    if let Ok(admin) = intent_store::postgres::connect(&base, 1).await {
        let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
        )))
        .execute(&admin)
        .await;
        admin.close().await;
    }
}

/// Create an isolated migrated Postgres database so `tenant_placement` rows
/// driven by real `intentd-server` child processes never collide with other
/// tests sharing the cluster.
#[cfg(feature = "postgres")]
pub async fn fresh_isolated_db() -> Option<(String, intent_store::postgres::PgPool)> {
    let Ok(base) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let name = format!("intent_store_test_{now}_{}", uuid::Uuid::new_v4().simple());
    let admin = intent_store::postgres::connect(&base, 1)
        .await
        .expect("connect admin db");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .expect("create isolated test database");
    admin.close().await;
    let url = with_database(&base, &name);
    let pool = intent_store::postgres::connect(&url, 8)
        .await
        .expect("connect isolated db");
    intent_store::postgres::migrate(&pool)
        .await
        .expect("migrate isolated db");
    Some((url, pool))
}

/// Configuration for spawning a real `intentd-server` OS child process in
/// dynamic placement mode (`INTENTD_SERVER_PLACEMENT=dynamic`).
#[cfg(feature = "postgres")]
pub struct DynamicServerChildConfig<'a> {
    pub db_url: &'a str,
    pub instance: &'a str,
    pub data_dir: &'a std::path::Path,
    pub log_path: &'a std::path::Path,
    pub secrets_key_b64: &'a str,
    pub extra_env: &'a [(&'a str, &'a str)],
}

/// Spawn a real `intentd-server` OS child process under `GuardedChild` (so
/// panics never leak an orphan process).
#[cfg(feature = "postgres")]
pub fn spawn_dynamic_server_child(
    cfg: &DynamicServerChildConfig<'_>,
) -> intentd_test_support::GuardedChild {
    std::fs::create_dir_all(cfg.data_dir).expect("create child server data dir");
    let log_file = std::fs::File::create(cfg.log_path).expect("create child server log");
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_intentd-server"));
    cmd.env("INTENTD_POSTGRES_URL", cfg.db_url)
        .env_remove("INTENTD_POSTGRES_TENANTS")
        .env(intentd_server::placement::PLACEMENT_ENV, "dynamic")
        .env(intentd_server::placement::MAX_TENANTS_ENV, "4")
        .env("INTENTD_SERVER_INSTANCE", cfg.instance)
        .env("INTENTD_SERVER_INTERNAL_ADDR", "127.0.0.1:9")
        .env("INTENTD_SERVER_WS_PORT", "0")
        .env("INTENTD_DATA_DIR", cfg.data_dir)
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env("INTENTD_SECRETS_KEY", cfg.secrets_key_b64)
        .env("INTENTD_SECRETS_KEY_ID", "k1")
        .env_remove(intentd_server::REPLICA_ENV)
        .env_remove(intentd_server::REQUEST_WRITES_ENV)
        .env_remove(intentd_server::HANDOFF_ENV)
        .env_remove(intentd_server::placement::REBALANCE_ENV)
        .env(intentd_server::CLAIM_WAIT_ENV, "0")
        .stdin(std::process::Stdio::null())
        .stdout(log_file.try_clone().expect("clone log handle"))
        .stderr(log_file);
    for (k, v) in cfg.extra_env {
        cmd.env(k, v);
    }
    intentd_test_support::GuardedChild::spawn(&mut cmd).expect("spawn real intentd-server")
}

/// Wait for a spawned dynamic `intentd-server` child process to claim `tenant`'s
/// lease at an epoch strictly greater than `after_epoch`.
#[cfg(feature = "postgres")]
pub async fn wait_for_child_lease_claim(
    pool: &intent_store::postgres::PgPool,
    tenant: &str,
    instance: &str,
    after_epoch: i64,
    timeout: Duration,
    child: &mut intentd_test_support::GuardedChild,
    log_path: &std::path::Path,
) -> i64 {
    tokio::time::timeout(intentd_test_support::test_timeout(timeout), async {
        loop {
            if let Some((holder, token)) = try_tenant_lease_row(pool, tenant).await {
                if holder == instance && token > after_epoch {
                    return token;
                }
            }
            if let Some(status) = child.try_wait().expect("poll child intentd-server") {
                panic!(
                    "real intentd-server child {instance} exited early ({status}); log:\n{}",
                    std::fs::read_to_string(log_path).unwrap_or_default()
                );
            }
            // timing-guard: poll interval while waiting for child intentd-server to claim lease
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "real intentd-server child {instance} never claimed tenant lease; log:\n{}",
            std::fs::read_to_string(log_path).unwrap_or_default()
        )
    })
}

/// Minimal loopback mock of the internal accounts API (`GET /internal/v1/jwks`,
/// `GET /internal/v1/revocations`, `GET /internal/v1/tenants/{id}/members`) for
/// real `intentd-server` child processes serving cloud tenants.
#[cfg(feature = "postgres")]
pub struct MockCloudAccounts {
    base_url: String,
    signer: intent_cloud_auth::Es256Signer,
    task: tokio::task::JoinHandle<()>,
}

#[cfg(feature = "postgres")]
impl MockCloudAccounts {
    pub const ISSUER: &'static str = "https://accounts.staging.test";

    /// Start the mock accounts HTTP server on a free loopback port, listing
    /// `admin_user` as an `Admin` member of `tenant`.
    pub async fn start(tenant: String, admin_user: String) -> Self {
        let signer = intent_cloud_auth::Es256Signer::generate("k1").expect("generate ES256 signer");
        let jwks_body = serde_json::to_string(&intent_cloud_auth::Jwks {
            keys: vec![signer.public_jwk()],
        })
        .expect("serialize JWKS");
        let revocations_body = r#"{"revocations":[]}"#.to_owned();
        let members_body = serde_json::to_string(&json!({
            "tenant": { "id": tenant, "generation": 1 },
            "members": [{ "user": admin_user, "role": intent_core::HostMemberRole::Admin }],
        }))
        .expect("serialize members");
        let members_path = format!("/internal/v1/tenants/{tenant}/members");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock accounts listener");
        let port = listener.local_addr().expect("mock accounts addr").port();

        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let jwks_body = jwks_body.clone();
                let revocations_body = revocations_body.clone();
                let members_body = members_body.clone();
                let members_path = members_path.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("");
                    let (status, body) = if path == "/internal/v1/jwks" {
                        ("200 OK", jwks_body.as_str())
                    } else if path.starts_with("/internal/v1/revocations") {
                        ("200 OK", revocations_body.as_str())
                    } else if path == members_path {
                        ("200 OK", members_body.as_str())
                    } else {
                        ("404 Not Found", r#"{"error":"not found"}"#)
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        Self {
            base_url: format!("http://127.0.0.1:{port}"),
            signer,
            task,
        }
    }

    /// Start the mock accounts HTTP server on a free loopback port, listing
    /// `admin_user` as an `Admin` member of any requested tenant
    /// (`/internal/v1/tenants/{tid}/members`). Used by multi-tenant load tests.
    pub async fn start_any_tenant(admin_user: String) -> Self {
        let signer = intent_cloud_auth::Es256Signer::generate("k1").expect("generate ES256 signer");
        let jwks_body = serde_json::to_string(&intent_cloud_auth::Jwks {
            keys: vec![signer.public_jwk()],
        })
        .expect("serialize JWKS");
        let revocations_body = r#"{"revocations":[]}"#.to_owned();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock accounts listener");
        let port = listener.local_addr().expect("mock accounts addr").port();

        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let jwks_body = jwks_body.clone();
                let revocations_body = revocations_body.clone();
                let admin_user = admin_user.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("");
                    let owned_body: String;
                    let (status, body) = if path == "/internal/v1/jwks" {
                        ("200 OK", jwks_body.as_str())
                    } else if path.starts_with("/internal/v1/revocations") {
                        ("200 OK", revocations_body.as_str())
                    } else if let Some(tid) = path
                        .strip_prefix("/internal/v1/tenants/")
                        .and_then(|rest| rest.strip_suffix("/members"))
                        .filter(|tid| !tid.is_empty() && !tid.contains('/'))
                    {
                        owned_body = serde_json::to_string(&json!({
                            "tenant": { "id": tid, "generation": 1 },
                            "members": [{ "user": admin_user, "role": intent_core::HostMemberRole::Admin }],
                        }))
                        .expect("serialize members");
                        ("200 OK", owned_body.as_str())
                    } else {
                        ("404 Not Found", r#"{"error":"not found"}"#)
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        Self {
            base_url: format!("http://127.0.0.1:{port}"),
            signer,
            task,
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Mint a signed ES256 admin access token for `user` on `tenant`.
    pub fn admin_token(&self, tenant: &str, user: &str, sid: &str) -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_secs()
            .cast_signed();
        self.signer
            .sign(&intent_cloud_auth::AccessClaims {
                iss: Self::ISSUER.into(),
                aud: intent_cloud_auth::audience_for(tenant),
                sub: user.into(),
                tid: tenant.into(),
                role: intent_cloud_auth::TenantRole::Admin,
                sid: sid.into(),
                generation: 1,
                iat: now - 5,
                nbf: now - 5,
                exp: now + 3600,
                jti: format!("j-{sid}"),
                name: Some(format!("{user} name")),
                avatar: None,
            })
            .expect("sign cloud access token")
    }
}

#[cfg(feature = "postgres")]
impl Drop for MockCloudAccounts {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Extract `internal_port=Some(<N>)` from the child `intentd-server` log line
/// `"multi-tenant client listener started"`.
#[cfg(feature = "postgres")]
fn parse_logged_internal_port(log: &str) -> Option<u16> {
    for line in log.lines() {
        if !line.contains("multi-tenant client listener started") {
            continue;
        }
        if let Some(after) = line.split("internal_port=Some(").nth(1) {
            let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
            if let Ok(port) = digits.parse::<u16>() {
                if port > 0 {
                    return Some(port);
                }
            }
        }
    }
    None
}

/// Wait for a spawned dynamic `intentd-server` child process to publish its
/// internal router mTLS port, mount `tenant`, complete cloud revocation
/// catch-up, and accept an authenticated cloud WebSocket upgrade over the
/// router mTLS hop (`X-Intent-Router-Protocol: 1`, `X-Intent-Tenant`,
/// `Authorization: Bearer <token>`).
#[cfg(feature = "postgres")]
pub async fn wait_for_child_cloud_ws(
    instance: &str,
    tenant: &str,
    mtls: &intentd_test_support::mtls::MtlsBundle,
    token: &str,
    child: &mut intentd_test_support::GuardedChild,
    log_path: &std::path::Path,
) -> Wss {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

    let tls_cfg = intent_transport::build_internal_client_tls_config(
        &mtls.client_cert,
        &mtls.client_key,
        &mtls.ca,
    )
    .expect("build router mTLS client config");
    let connector = tokio_rustls::TlsConnector::from(tls_cfg);

    let mut last_err = String::new();
    tokio::time::timeout(wait(), async {
        loop {
            if let Some(status) = child.try_wait().expect("poll child intentd-server") {
                panic!(
                    "real intentd-server child {instance} exited before WS ready ({status}); log:\n{}",
                    std::fs::read_to_string(log_path).unwrap_or_default()
                );
            }
            let log = std::fs::read_to_string(log_path).unwrap_or_default();
            if let Some(port) = parse_logged_internal_port(&log) {
                if let Ok(tcp) = TcpStream::connect(("127.0.0.1", port)).await {
                    let server_name = ServerName::try_from("localhost").unwrap();
                    match connector.connect(server_name, tcp).await {
                        Ok(tls) => {
                            let mut req = format!("wss://localhost:{port}/ws")
                                .into_client_request()
                                .expect("build WS request");
                            let headers = req.headers_mut();
                            headers.insert(
                                "X-Intent-Router-Protocol",
                                intent_transport::ROUTER_PROTOCOL_VERSION
                                    .to_string()
                                    .parse()
                                    .unwrap(),
                            );
                            headers.insert("X-Intent-Tenant", tenant.parse().unwrap());
                            headers.insert(
                                "Authorization",
                                format!("Bearer {token}").parse().unwrap(),
                            );
                            match tokio_tungstenite::client_async(req, tls).await {
                                Ok((ws, _)) => return ws,
                                Err(err) => {
                                    let status = refused_status(&err);
                                    if matches!(status, Some(421 | 503))
                                        || matches!(
                                            err,
                                            tokio_tungstenite::tungstenite::Error::Io(_)
                                        )
                                    {
                                        last_err = format!("{err}");
                                    } else {
                                        panic!(
                                            "real intentd-server child {instance} refused cloud WS upgrade unexpectedly ({err}); log:\n{log}"
                                        );
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            last_err = format!("mTLS connect: {err}");
                        }
                    }
                }
            }
            // timing-guard: poll interval waiting for child cloud-tenant internal mTLS listener and revocation catch-up
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "real intentd-server child {instance} never accepted cloud WS upgrade (last_err: {last_err}); log:\n{}",
            std::fs::read_to_string(log_path).unwrap_or_default()
        )
    })
}
