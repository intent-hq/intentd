//! Repository service client and shared [`RepositoryHost`] adapter (A3d-R7a,
//! Pilot PR 1).
//!
//! One [`ReposServiceHost`] serves both `TenantKind::Cloud` and
//! `TenantKind::SelfHosted` over a [`ReposTransport`] trait with two
//! implementations:
//! - [`ReposServiceClient`] — HTTP/2 mTLS client for the dedicated
//!   `intentd-repos` service (`INTENTD_REPOS_URL`, mandatory for cloud tenants
//!   and container/EKS deployments).
//! - [`InProcessReposTransport`] — in-process `RepoEngine<PostgresRefStore>`
//!   over the shared `ObjectStore` (single-server orchestrators, dev, and CI).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt as _, Full, StreamBody};
use hyper::body::Frame;
use hyper::header::{HeaderValue, CONTENT_TYPE};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use intent_core::{BoxFuture, Error, Result};
use intent_git::node_git::{
    self, AgentRemote, GitServiceSession, GitServiceStream, ReceiveRefAllow, ReceiveRefPolicy,
};
use intent_git::push::PushOutcome;
use intent_git::ref_storage::{GitStorage, RefExpect, RefRepository};
use intent_git::repo_cache::{CacheEnsureProgress, ProgressChunkFn};
use intent_services::repository_host::{
    CloudEnsureRequest, CloudEnsureResponse, CloudImportBundleRequest, CloudImportBundleResponse,
    RepositoryHost,
};
use rustls::pki_types::ServerName;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::mpsc;

/// Base HTTPS URL of the internal `intentd-repos` service (e.g.
/// `https://intentd-repos.intent.svc:8444`). Unset while disabled.
pub const REPOS_URL_ENV: &str = "INTENTD_REPOS_URL";

const UPLOAD_PACK_HEADER: &str = "x-intent-upload-pack";
const RECEIVE_PACK_HEADER: &str = "x-intent-receive-pack";
const TENANT_LEASE_EPOCH_HEADER: &str = "x-intent-tenant-lease-epoch";

/// Process-wide `intentd-repos` client, installed once at server startup.
static REPOS_CLIENT: OnceLock<Arc<ReposServiceClient>> = OnceLock::new();

/// Install the process-wide `intentd-repos` client.
///
/// # Errors
/// When a client is already installed.
pub fn install_repos_client(client: Arc<ReposServiceClient>) -> std::result::Result<(), String> {
    REPOS_CLIENT
        .set(client)
        .map_err(|_| "an intentd-repos client is already installed".to_owned())
}

/// The installed `intentd-repos` client, if configured.
#[must_use]
pub fn repos_client() -> Option<Arc<ReposServiceClient>> {
    REPOS_CLIENT.get().cloned()
}

/// Process-wide in-process repository engine transport (single-server / dev / CI).
#[cfg(feature = "postgres")]
static IN_PROCESS_REPOS: OnceLock<Arc<InProcessReposTransport>> = OnceLock::new();

/// Install the process-wide [`InProcessReposTransport`].
///
/// # Errors
/// When an in-process transport is already installed.
#[cfg(feature = "postgres")]
pub fn install_in_process_repos(
    transport: Arc<InProcessReposTransport>,
) -> std::result::Result<(), String> {
    IN_PROCESS_REPOS
        .set(transport)
        .map_err(|_| "an in-process repository transport is already installed".to_owned())
}

/// The installed [`InProcessReposTransport`], if configured.
#[cfg(feature = "postgres")]
#[must_use]
pub fn in_process_repos() -> Option<Arc<InProcessReposTransport>> {
    IN_PROCESS_REPOS.get().cloned()
}

/// Returns `true` when this binary was invoked via the `pre-receive` hook
/// symlink (`argv[0]` basename is `"pre-receive"` or `"intent-repo-pre-receive"`
/// and `INTENT_REPO_PRE_RECEIVE_ENDPOINT` is present in the environment).
#[cfg(feature = "postgres")]
#[must_use]
pub fn is_pre_receive_invocation() -> bool {
    let argv0 = std::env::args_os().next();
    let basename = argv0
        .as_deref()
        .and_then(|p| Path::new(p).file_name())
        .and_then(|s| s.to_str());
    matches!(basename, Some("pre-receive" | "intent-repo-pre-receive"))
        && std::env::var_os(intent_repo_engine::pre_receive::ENDPOINT_ENV).is_some()
}

/// Allowed forge hostnames for in-process `RepoEngine` (comma-separated,
/// defaults to `"github.com"`).
pub const ALLOWED_FORGE_HOSTS_ENV: &str = "INTENTD_REPOS_ALLOWED_FORGE_HOSTS";
/// Local pack cache directory for in-process `RepoEngine`.
pub const IN_PROCESS_CACHE_DIR_ENV: &str = "INTENTD_REPOS_CACHE_DIR";
/// Local pack cache disk budget in bytes for in-process `RepoEngine` (default 10 GiB).
pub const IN_PROCESS_CACHE_BUDGET_BYTES_ENV: &str = "INTENTD_REPOS_CACHE_BUDGET_BYTES";

/// One ref entry returned by [`ReposTransport::list_refs_raw`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportRefEntry {
    pub name: String,
    pub target: String,
}

/// Precondition on one ref inside [`ReposTransport::update_refs_raw`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportRefExpectation {
    Absent,
    Exact(String),
    Any,
}

/// One ref update inside [`ReposTransport::update_refs_raw`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportRefUpdate {
    pub name: String,
    pub expected: TransportRefExpectation,
    pub new_target: Option<String>,
}

/// Typed error returned by [`ReposTransport::update_refs_raw`] so
/// [`ServiceRefRepository`] maps conflicts and lease fencing to `git2::ErrorCode`.
#[derive(Debug)]
pub enum TransportRefError {
    Conflict {
        message: String,
        actual_is_none: bool,
    },
    Fenced(String),
    Other(String),
}

/// Shared transport backing [`ReposServiceHost`] for both remote HTTP/2 mTLS
/// (`ReposServiceClient`) and in-process `RepoEngine` (`InProcessReposTransport`).
#[async_trait]
pub trait ReposTransport: Send + Sync {
    async fn ensure(
        &self,
        tenant: &str,
        tenant_lease_epoch: i64,
        req: &CloudEnsureRequest,
    ) -> Result<CloudEnsureResponse>;

    async fn import_bundle(
        &self,
        tenant: &str,
        tenant_lease_epoch: i64,
        req: &CloudImportBundleRequest,
    ) -> Result<CloudImportBundleResponse>;

    async fn fetch(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        refspecs: Vec<String>,
        force: bool,
        token: Option<&str>,
    ) -> Result<()>;

    async fn list_refs_raw(
        &self,
        tenant: &str,
        repo_id: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<TransportRefEntry>>;

    async fn update_refs_raw(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        updates: Vec<TransportRefUpdate>,
    ) -> std::result::Result<(), TransportRefError>;

    async fn delete_refs_by_prefix(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        prefix: &str,
    ) -> Result<u64>;

    async fn push_to_forge(
        &self,
        tenant: &str,
        repo_id: &str,
        branch: &str,
        from_ref_or_commit: &str,
        expected_remote_head: ExpectedRemoteHeadWire,
        token: Option<&str>,
    ) -> Result<String>;

    async fn open_upload_pack(
        &self,
        tenant: &str,
        repo_id: &str,
        visible_prefixes: Vec<String>,
        visible_refs: Vec<String>,
    ) -> Result<GitServiceStream>;

    async fn open_receive_pack(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        policy: &ReceiveRefPolicy,
    ) -> Result<GitServiceStream>;
}

/// Read [`REPOS_URL_ENV`] and the server's internal mTLS cert env vars
/// (`INTENTD_SERVER_INTERNAL_CERT`, `_KEY`, `_CA`), build a [`ReposServiceClient`],
/// and install it process-wide. Returns `Ok(false)` when [`REPOS_URL_ENV`] is
/// unset or blank.
///
/// # Errors
/// When [`REPOS_URL_ENV`] is invalid, any internal cert env var is missing or
/// unreadable, or a client is already installed.
#[cfg(unix)]
pub fn install_from_env(var: impl Fn(&str) -> Option<String>) -> std::result::Result<bool, String> {
    use crate::listen::{INTERNAL_CA_ENV, INTERNAL_CERT_ENV, INTERNAL_KEY_ENV};

    let Some(url) = var(REPOS_URL_ENV).filter(|v| !v.trim().is_empty()) else {
        return Ok(false);
    };
    let read = |name: &str| -> std::result::Result<String, String> {
        let path = var(name)
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| format!("{name} is required with {REPOS_URL_ENV}"))?;
        std::fs::read_to_string(path.trim()).map_err(|e| format!("{name} ({path}): {e}"))
    };
    let tls = intent_transport::build_internal_client_tls_config(
        &read(INTERNAL_CERT_ENV)?,
        &read(INTERNAL_KEY_ENV)?,
        &read(INTERNAL_CA_ENV)?,
    )
    .map_err(|e| format!("intentd-repos client certificate: {e}"))?;
    let mut tls_cfg = (*tls).clone();
    tls_cfg.alpn_protocols = vec![b"h2".to_vec()];
    let client = ReposServiceClient::new(&url, Arc::new(tls_cfg))
        .map_err(|e| format!("{REPOS_URL_ENV}: {e}"))?;
    install_repos_client(Arc::new(client))?;
    tracing::info!(url = %url.trim(), "cloud repository service client configured");
    Ok(true)
}

type ReqBody = BoxBody<Bytes, std::io::Error>;
type H2Sender = hyper::client::conn::http2::SendRequest<ReqBody>;

/// HTTP/2 mTLS client for `intentd-repos`.
pub struct ReposServiceClient {
    host: String,
    port: u16,
    authority: String,
    server_name: ServerName<'static>,
    tls: Arc<rustls::ClientConfig>,
    conn: tokio::sync::Mutex<Option<H2Sender>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ErrorEnvelope {
    #[serde(default)]
    error: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    data: serde_json::Value,
}

#[derive(Debug)]
struct ReposApiError {
    status: StatusCode,
    code: String,
    message: String,
    data: serde_json::Value,
}

impl ReposApiError {
    fn into_core_error(self) -> Error {
        match self.code.as_str() {
            "cloud-managed" => Error::CloudManaged(self.message),
            "not-found" => Error::NotFound(self.message),
            "invalid-input" => Error::InvalidParams(self.message),
            "fenced" => Error::Internal(format!("fenced: {}", self.message)),
            "ref-conflict" => Error::Internal(format!("ref-conflict: {}", self.message)),
            other if !other.is_empty() => Error::Internal(format!("{other}: {}", self.message)),
            _ => Error::Internal(format!(
                "intentd-repos HTTP {}: {}",
                self.status, self.message
            )),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EnsureWireRequest<'a> {
    provider: &'a str,
    host: &'a str,
    owner: &'a str,
    name: &'a str,
    hub_key: &'a str,
    remote_url: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reported_size_bytes: Option<u64>,
    tenant_lease_epoch: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EnsureWireResponse {
    repo_id: String,
    default_branch: Option<String>,
    bytes: i64,
    created: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RefEntryWireOut<'a> {
    name: &'a str,
    target: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ImportBundleWireRequest<'a> {
    provider: &'a str,
    host: &'a str,
    owner: &'a str,
    name: &'a str,
    hub_key: &'a str,
    remote_url: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_branch: Option<&'a str>,
    workspace_id: &'a str,
    workspace_branch: &'a str,
    workspace_head_sha: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    workspace_wip_commit_sha: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_ref: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_sha: Option<&'a str>,
    tracking_refs: Vec<RefEntryWireOut<'a>>,
    tenant_lease_epoch: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImportBundleWireResponse {
    repo_id: String,
    default_branch: Option<String>,
    bytes: i64,
    created: bool,
    refs_updated: usize,
    head_sha: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FetchWireRequest<'a> {
    refspecs: Vec<String>,
    tenant_lease_epoch: i64,
    force: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UploadPackWireHeader {
    visible_prefixes: Vec<String>,
    visible_refs: Vec<String>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum ReceiveRefAllowWire {
    Standard,
    PinsOnly,
    Orphaned {
        #[serde(rename = "orphanedAt")]
        orphaned_at: String,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReceiveRefPolicyWire {
    prefix: String,
    allow: ReceiveRefAllowWire,
    pin_rewritten: bool,
    max_receive_bytes: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReceivePackWireHeader {
    tenant_lease_epoch: i64,
    policy: ReceiveRefPolicyWire,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RefEntryWire {
    name: String,
    target: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListRefsWireResponse {
    refs: Vec<RefEntryWire>,
}

#[derive(Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "camelCase")]
enum RefExpectationWire {
    Absent,
    Exact(String),
    Any,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RefUpdateWire {
    name: String,
    expected: RefExpectationWire,
    #[serde(rename = "new", skip_serializing_if = "Option::is_none")]
    new_target: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UpdateRefsWireRequest {
    tenant_lease_epoch: i64,
    updates: Vec<RefUpdateWire>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteRefsWireResponse {
    deleted: u64,
}

/// Expected remote head precondition for `POST /v1/tenants/{t}/repos/{r}:pushToForge`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "camelCase")]
pub enum ExpectedRemoteHeadWire {
    Absent,
    Exact(String),
    Any,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PushToForgeWireRequest<'a> {
    branch: &'a str,
    from_ref_or_commit: &'a str,
    expected_remote_head: ExpectedRemoteHeadWire,
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<&'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PushToForgeWireResponse {
    commit_oid: String,
}

impl ReposServiceClient {
    /// Construct a new HTTP/2 mTLS client for `base_url` (must be `https://...`).
    ///
    /// # Errors
    /// When `base_url` is not a valid `https://` URL with a host.
    pub fn new(
        base_url: &str,
        mut tls: Arc<rustls::ClientConfig>,
    ) -> std::result::Result<Self, String> {
        let parsed = url::Url::parse(base_url.trim()).map_err(|e| format!("invalid URL: {e}"))?;
        if parsed.scheme() != "https" {
            return Err(format!("expected https:// URL, got {}", parsed.scheme()));
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| "URL has no host".to_owned())?
            .to_owned();
        let port = parsed.port_or_known_default().unwrap_or(443);
        let server_name = ServerName::try_from(host.clone())
            .map_err(|e| format!("invalid TLS server name {host:?}: {e}"))?;
        if !tls.alpn_protocols.iter().any(|p| p.as_slice() == b"h2") {
            let mut cfg = (*tls).clone();
            cfg.alpn_protocols = vec![b"h2".to_vec()];
            tls = Arc::new(cfg);
        }
        let authority = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        Ok(Self {
            host,
            port,
            authority,
            server_name,
            tls,
            conn: tokio::sync::Mutex::new(None),
        })
    }

    async fn sender(&self) -> Result<H2Sender> {
        let mut guard = self.conn.lock().await;
        if let Some(existing) = guard.as_mut() {
            if !existing.is_closed() && existing.ready().await.is_ok() {
                return Ok(existing.clone());
            }
            *guard = None;
        }
        let tcp = tokio::net::TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| {
                Error::Internal(format!(
                    "repository-unavailable: connect to intentd-repos ({}): {e}",
                    self.authority
                ))
            })?;
        let connector = tokio_rustls::TlsConnector::from(Arc::clone(&self.tls));
        let tls_stream = connector
            .connect(self.server_name.clone(), tcp)
            .await
            .map_err(|e| {
                Error::Internal(format!(
                    "repository-unavailable: mTLS handshake with intentd-repos: {e}"
                ))
            })?;
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls_stream))
                .await
                .map_err(|e| {
                    Error::Internal(format!(
                        "repository-unavailable: HTTP/2 handshake with intentd-repos: {e}"
                    ))
                })?;
        tokio::spawn(async move {
            if let Err(err) = conn.await {
                tracing::debug!(%err, "intentd-repos HTTP/2 connection ended");
            }
        });
        sender.ready().await.map_err(|e| {
            Error::Internal(format!(
                "repository-unavailable: intentd-repos connection not ready: {e}"
            ))
        })?;
        *guard = Some(sender.clone());
        Ok(sender)
    }

    async fn send_raw(
        &self,
        req: Request<ReqBody>,
    ) -> Result<hyper::Response<hyper::body::Incoming>> {
        let mut sender = self.sender().await?;
        sender.send_request(req).await.map_err(|e| {
            Error::Internal(format!(
                "repository-unavailable: intentd-repos request failed: {e}"
            ))
        })
    }

    async fn send_json_raw(
        &self,
        method: Method,
        path_and_query: &str,
        body: Option<Bytes>,
        extra_headers: &[(&str, String)],
    ) -> std::result::Result<Bytes, ReposApiError> {
        let uri = format!("https://{}{}", self.authority, path_and_query);
        let mut builder = Request::builder().method(method).uri(uri);
        if body.is_some() {
            builder = builder.header(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        }
        for (name, val) in extra_headers {
            builder = builder.header(*name, val.as_str());
        }
        let body_bytes = body.unwrap_or_default();
        let req_body: ReqBody = Full::new(body_bytes)
            .map_err(|never| match never {})
            .boxed();
        let req = builder.body(req_body).map_err(|e| ReposApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal".into(),
            message: format!("build request: {e}"),
            data: serde_json::Value::Null,
        })?;
        let resp = self.send_raw(req).await.map_err(|e| ReposApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "repository-unavailable".into(),
            message: e.to_string(),
            data: serde_json::Value::Null,
        })?;
        let status = resp.status();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| ReposApiError {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "repository-unavailable".into(),
                message: format!("read response body: {e}"),
                data: serde_json::Value::Null,
            })?
            .to_bytes();
        if status.is_success() {
            return Ok(bytes);
        }
        Err(parse_error_response(status, &bytes))
    }

    /// Call `POST /v1/tenants/{t}/repos:ensure`.
    ///
    /// # Errors
    /// When the service refuses the request, the tenant is fenced, or the
    /// service is unreachable.
    pub async fn ensure(
        &self,
        tenant: &str,
        tenant_lease_epoch: i64,
        req: &CloudEnsureRequest,
    ) -> Result<CloudEnsureResponse> {
        let wire = EnsureWireRequest {
            provider: &req.provider,
            host: &req.host,
            owner: &req.owner,
            name: &req.name,
            hub_key: &req.hub_key,
            remote_url: req.remote_url.as_str(),
            reported_size_bytes: req.reported_size_bytes,
            tenant_lease_epoch,
            token: req.token.as_deref().map(String::as_str),
        };
        let body = serde_json::to_vec(&wire)
            .map_err(|e| Error::Internal(format!("serialize ensure request: {e}")))?;
        let path = format!("/v1/tenants/{tenant}/repos:ensure");
        let bytes = self
            .send_json_raw(Method::POST, &path, Some(Bytes::from(body)), &[])
            .await
            .map_err(ReposApiError::into_core_error)?;
        let resp: EnsureWireResponse = serde_json::from_slice(&bytes)
            .map_err(|e| Error::Internal(format!("decode ensure response: {e}")))?;
        Ok(CloudEnsureResponse {
            repo_id: resp.repo_id,
            default_branch: resp.default_branch,
            bytes: resp.bytes,
            created: resp.created,
        })
    }

    /// Stream `POST /v1/tenants/{t}/repos:importBundle` using the length-prefixed
    /// framing `[u32 BE json_len][JSON][raw git/repo.bundle stream]`.
    ///
    /// # Errors
    /// When the bundle file cannot be read, the service refuses the import,
    /// the tenant is fenced, or the service is unreachable.
    pub async fn import_bundle(
        &self,
        tenant: &str,
        tenant_lease_epoch: i64,
        req: &CloudImportBundleRequest,
    ) -> Result<CloudImportBundleResponse> {
        let wire = ImportBundleWireRequest {
            provider: &req.provider,
            host: &req.host,
            owner: &req.owner,
            name: &req.name,
            hub_key: &req.hub_key,
            remote_url: req
                .remote_url
                .as_ref()
                .map_or("", intent_git::RemoteUrl::as_str),
            default_branch: req
                .default_branch
                .as_ref()
                .and_then(intent_git::RefName::branch_name),
            workspace_id: &req.workspace_id,
            workspace_branch: req
                .workspace_branch
                .branch_name()
                .unwrap_or(req.workspace_branch.as_str()),
            workspace_head_sha: &req.workspace_head_sha,
            workspace_wip_commit_sha: req.workspace_wip_commit_sha.as_deref(),
            base_ref: req
                .base_ref
                .as_ref()
                .and_then(intent_git::RefName::branch_name),
            base_sha: req.base_sha.as_deref(),
            tracking_refs: req
                .tracking_refs
                .iter()
                .map(|(name, target)| RefEntryWireOut {
                    name: name.as_str(),
                    target,
                })
                .collect(),
            tenant_lease_epoch,
        };
        let meta_bytes = serde_json::to_vec(&wire)
            .map_err(|e| Error::Internal(format!("serialize importBundle request: {e}")))?;
        let meta_len = u32::try_from(meta_bytes.len())
            .map_err(|_| Error::InvalidParams("importBundle metadata exceeds u32 length".into()))?;

        let mut file = tokio::fs::File::open(&req.bundle_path)
            .await
            .map_err(|e| Error::Internal(format!("open git bundle for upload: {e}")))?;

        let (tx, rx) = mpsc::channel::<std::io::Result<Frame<Bytes>>>(16);
        let mut header_frame = Vec::with_capacity(4 + meta_bytes.len());
        header_frame.extend_from_slice(&meta_len.to_be_bytes());
        header_frame.extend_from_slice(&meta_bytes);
        tokio::spawn(async move {
            if tx
                .send(Ok(Frame::data(Bytes::from(header_frame))))
                .await
                .is_err()
            {
                return;
            }
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                match file.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx
                            .send(Ok(Frame::data(Bytes::copy_from_slice(&buf[..n]))))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        break;
                    }
                }
            }
        });

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let req_body: ReqBody = StreamBody::new(stream).boxed();
        let uri = format!(
            "https://{}/v1/tenants/{tenant}/repos:importBundle",
            self.authority
        );
        let http_req = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            )
            .body(req_body)
            .map_err(|e| Error::Internal(format!("build importBundle request: {e}")))?;

        let resp = self.send_raw(http_req).await?;
        let status = resp.status();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| {
                Error::Internal(format!(
                    "repository-unavailable: read importBundle response body: {e}"
                ))
            })?
            .to_bytes();
        if !status.is_success() {
            return Err(parse_error_response(status, &bytes).into_core_error());
        }
        let decoded: ImportBundleWireResponse = serde_json::from_slice(&bytes)
            .map_err(|e| Error::Internal(format!("decode importBundle response: {e}")))?;
        Ok(CloudImportBundleResponse {
            repo_id: decoded.repo_id,
            default_branch: decoded.default_branch,
            bytes: decoded.bytes,
            created: decoded.created,
            refs_updated: decoded.refs_updated,
            head_sha: decoded.head_sha,
        })
    }

    /// Call `POST /v1/tenants/{t}/repos/{r}:fetch`.
    ///
    /// # Errors
    /// When the fetch fails, the tenant is fenced, or the service is unreachable.
    pub async fn fetch(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        refspecs: Vec<String>,
        force: bool,
        token: Option<&str>,
    ) -> Result<()> {
        let wire = FetchWireRequest {
            refspecs,
            tenant_lease_epoch,
            force,
            token,
        };
        let body = serde_json::to_vec(&wire)
            .map_err(|e| Error::Internal(format!("serialize fetch request: {e}")))?;
        let path = format!("/v1/tenants/{tenant}/repos/{repo_id}:fetch");
        let _ = self
            .send_json_raw(Method::POST, &path, Some(Bytes::from(body)), &[])
            .await
            .map_err(ReposApiError::into_core_error)?;
        Ok(())
    }

    async fn list_refs_raw(
        &self,
        tenant: &str,
        repo_id: &str,
        prefix: Option<&str>,
    ) -> std::result::Result<Vec<RefEntryWire>, ReposApiError> {
        let path = match prefix {
            Some(p) if !p.is_empty() => {
                let encoded: String = url::form_urlencoded::Serializer::new(String::new())
                    .append_pair("prefix", p)
                    .finish();
                format!("/v1/tenants/{tenant}/repos/{repo_id}/refs?{encoded}")
            }
            _ => format!("/v1/tenants/{tenant}/repos/{repo_id}/refs"),
        };
        let bytes = self.send_json_raw(Method::GET, &path, None, &[]).await?;
        let resp: ListRefsWireResponse =
            serde_json::from_slice(&bytes).map_err(|e| ReposApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal".into(),
                message: format!("decode refs response: {e}"),
                data: serde_json::Value::Null,
            })?;
        Ok(resp.refs)
    }

    async fn update_refs_raw(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        updates: Vec<RefUpdateWire>,
    ) -> std::result::Result<(), ReposApiError> {
        let wire = UpdateRefsWireRequest {
            tenant_lease_epoch,
            updates,
        };
        let body = serde_json::to_vec(&wire).map_err(|e| ReposApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal".into(),
            message: format!("serialize update_refs request: {e}"),
            data: serde_json::Value::Null,
        })?;
        let path = format!("/v1/tenants/{tenant}/repos/{repo_id}/refs:update");
        let _ = self
            .send_json_raw(Method::POST, &path, Some(Bytes::from(body)), &[])
            .await?;
        Ok(())
    }

    /// Call `DELETE /v1/tenants/{t}/repos/{r}/refs?prefix=...`.
    ///
    /// # Errors
    /// When deletion fails, the tenant is fenced, or the service is unreachable.
    pub async fn delete_refs_by_prefix(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        prefix: &str,
    ) -> Result<u64> {
        let encoded: String = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("prefix", prefix)
            .finish();
        let path = format!("/v1/tenants/{tenant}/repos/{repo_id}/refs?{encoded}");
        let headers = [(TENANT_LEASE_EPOCH_HEADER, tenant_lease_epoch.to_string())];
        let bytes = self
            .send_json_raw(Method::DELETE, &path, None, &headers)
            .await
            .map_err(ReposApiError::into_core_error)?;
        let resp: DeleteRefsWireResponse = serde_json::from_slice(&bytes)
            .map_err(|e| Error::Internal(format!("decode delete_refs response: {e}")))?;
        Ok(resp.deleted)
    }

    /// Call `POST /v1/tenants/{t}/repos/{r}:pushToForge`.
    ///
    /// # Errors
    /// When the forge push fails, the lease precondition does not match, or the
    /// service is unreachable.
    pub async fn push_to_forge(
        &self,
        tenant: &str,
        repo_id: &str,
        branch: &str,
        from_ref_or_commit: &str,
        expected_remote_head: ExpectedRemoteHeadWire,
        token: Option<&str>,
    ) -> Result<String> {
        let wire = PushToForgeWireRequest {
            branch,
            from_ref_or_commit,
            expected_remote_head,
            token,
        };
        let body = serde_json::to_vec(&wire)
            .map_err(|e| Error::Internal(format!("serialize pushToForge request: {e}")))?;
        let path = format!("/v1/tenants/{tenant}/repos/{repo_id}:pushToForge");
        let bytes = self
            .send_json_raw(Method::POST, &path, Some(Bytes::from(body)), &[])
            .await
            .map_err(ReposApiError::into_core_error)?;
        let resp: PushToForgeWireResponse = serde_json::from_slice(&bytes)
            .map_err(|e| Error::Internal(format!("decode pushToForge response: {e}")))?;
        Ok(resp.commit_oid)
    }

    /// Open a full-duplex HTTP/2 streaming git session (`:uploadPack` or `:receivePack`).
    async fn open_git_stream(
        &self,
        path: &str,
        header_name: &'static str,
        header_json: String,
    ) -> Result<GitServiceStream> {
        let (stdin_writer, mut stdin_reader) = tokio::io::duplex(64 * 1024);
        let (req_tx, req_rx) = mpsc::channel::<std::io::Result<Frame<Bytes>>>(16);

        // Pump git client stdin bytes into the outgoing HTTP/2 request body.
        tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match stdin_reader.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if req_tx
                            .send(Ok(Frame::data(Bytes::copy_from_slice(&buf[..n]))))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
        });

        let stream = futures_util::stream::unfold(req_rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let req_body: ReqBody = StreamBody::new(stream).boxed();
        let uri = format!("https://{}{}", self.authority, path);
        let req = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            )
            .header(header_name, header_json.as_str())
            .body(req_body)
            .map_err(|e| Error::Internal(format!("build git stream request: {e}")))?;

        let resp = self.send_raw(req).await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp
                .into_body()
                .collect()
                .await
                .map(http_body_util::Collected::to_bytes)
                .unwrap_or_default();
            return Err(parse_error_response(status, &bytes).into_core_error());
        }

        let (mut stdout_writer, stdout_reader) = tokio::io::duplex(64 * 1024);
        let mut resp_body = resp.into_body();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<bool>();
        tokio::spawn(async move {
            let mut ok = true;
            while let Some(frame_res) = resp_body.frame().await {
                match frame_res {
                    Ok(frame) => {
                        if let Ok(data) = frame.into_data() {
                            if !data.is_empty() && stdout_writer.write_all(&data).await.is_err() {
                                ok = false;
                                break;
                            }
                        }
                    }
                    Err(err) => {
                        // `intentd-repos` surfaces mid-stream git/policy/fence errors by
                        // resetting the HTTP/2 stream with an errored body frame.
                        tracing::warn!(%err, "intentd-repos git stream ended with error");
                        ok = false;
                        break;
                    }
                }
            }
            let _ = stdout_writer.shutdown().await;
            let _ = done_tx.send(ok);
        });
        let finish: BoxFuture<'static, std::io::Result<bool>> =
            Box::pin(async move { Ok(done_rx.await.unwrap_or(false)) });

        Ok(GitServiceStream {
            stdin: Box::pin(stdin_writer),
            stdout: Box::pin(stdout_reader),
            finish,
        })
    }

    /// Open a streaming `POST /v1/tenants/{t}/repos/{r}:uploadPack` session.
    ///
    /// # Errors
    /// When the service refuses the session or is unreachable.
    pub async fn open_upload_pack(
        &self,
        tenant: &str,
        repo_id: &str,
        visible_prefixes: Vec<String>,
        visible_refs: Vec<String>,
    ) -> Result<GitServiceStream> {
        let header = UploadPackWireHeader {
            visible_prefixes,
            visible_refs,
        };
        let header_json = serde_json::to_string(&header)
            .map_err(|e| Error::Internal(format!("serialize uploadPack header: {e}")))?;
        let path = format!("/v1/tenants/{tenant}/repos/{repo_id}:uploadPack");
        self.open_git_stream(&path, UPLOAD_PACK_HEADER, header_json)
            .await
    }

    /// Open a streaming `POST /v1/tenants/{t}/repos/{r}:receivePack` session.
    ///
    /// # Errors
    /// When the service refuses the session or is unreachable.
    pub async fn open_receive_pack(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        policy: &ReceiveRefPolicy,
    ) -> Result<GitServiceStream> {
        let allow = match &policy.allow {
            ReceiveRefAllow::Standard => ReceiveRefAllowWire::Standard,
            ReceiveRefAllow::PinsOnly => ReceiveRefAllowWire::PinsOnly,
            ReceiveRefAllow::Orphaned { orphaned_at } => ReceiveRefAllowWire::Orphaned {
                orphaned_at: orphaned_at.clone(),
            },
        };
        let header = ReceivePackWireHeader {
            tenant_lease_epoch,
            policy: ReceiveRefPolicyWire {
                prefix: policy.prefix.clone(),
                allow,
                pin_rewritten: policy.pin_rewritten,
                max_receive_bytes: policy.max_receive_bytes,
            },
        };
        let header_json = serde_json::to_string(&header)
            .map_err(|e| Error::Internal(format!("serialize receivePack header: {e}")))?;
        let path = format!("/v1/tenants/{tenant}/repos/{repo_id}:receivePack");
        self.open_git_stream(&path, RECEIVE_PACK_HEADER, header_json)
            .await
    }
}

fn parse_error_response(status: StatusCode, bytes: &[u8]) -> ReposApiError {
    if let Ok(env) = serde_json::from_slice::<ErrorEnvelope>(bytes) {
        return ReposApiError {
            status,
            code: env.error,
            message: env.message,
            data: env.data,
        };
    }
    ReposApiError {
        status,
        code: String::new(),
        message: String::from_utf8_lossy(bytes).into_owned(),
        data: serde_json::Value::Null,
    }
}

#[async_trait]
impl ReposTransport for ReposServiceClient {
    async fn ensure(
        &self,
        tenant: &str,
        tenant_lease_epoch: i64,
        req: &CloudEnsureRequest,
    ) -> Result<CloudEnsureResponse> {
        Self::ensure(self, tenant, tenant_lease_epoch, req).await
    }

    async fn import_bundle(
        &self,
        tenant: &str,
        tenant_lease_epoch: i64,
        req: &CloudImportBundleRequest,
    ) -> Result<CloudImportBundleResponse> {
        Self::import_bundle(self, tenant, tenant_lease_epoch, req).await
    }

    async fn fetch(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        refspecs: Vec<String>,
        force: bool,
        token: Option<&str>,
    ) -> Result<()> {
        Self::fetch(
            self,
            tenant,
            repo_id,
            tenant_lease_epoch,
            refspecs,
            force,
            token,
        )
        .await
    }

    async fn list_refs_raw(
        &self,
        tenant: &str,
        repo_id: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<TransportRefEntry>> {
        let refs = Self::list_refs_raw(self, tenant, repo_id, prefix)
            .await
            .map_err(ReposApiError::into_core_error)?;
        Ok(refs
            .into_iter()
            .map(|r| TransportRefEntry {
                name: r.name,
                target: r.target,
            })
            .collect())
    }

    async fn update_refs_raw(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        updates: Vec<TransportRefUpdate>,
    ) -> std::result::Result<(), TransportRefError> {
        let wire: Vec<RefUpdateWire> = updates
            .into_iter()
            .map(|u| RefUpdateWire {
                name: u.name,
                expected: match u.expected {
                    TransportRefExpectation::Absent => RefExpectationWire::Absent,
                    TransportRefExpectation::Exact(v) => RefExpectationWire::Exact(v),
                    TransportRefExpectation::Any => RefExpectationWire::Any,
                },
                new_target: u.new_target,
            })
            .collect();
        Self::update_refs_raw(self, tenant, repo_id, tenant_lease_epoch, wire)
            .await
            .map_err(|err| match err.code.as_str() {
                "ref-conflict" => TransportRefError::Conflict {
                    actual_is_none: err
                        .data
                        .get("actual")
                        .is_none_or(serde_json::Value::is_null),
                    message: err.message,
                },
                "fenced" => TransportRefError::Fenced(err.message),
                _ => TransportRefError::Other(err.message),
            })
    }

    async fn delete_refs_by_prefix(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        prefix: &str,
    ) -> Result<u64> {
        Self::delete_refs_by_prefix(self, tenant, repo_id, tenant_lease_epoch, prefix).await
    }

    async fn push_to_forge(
        &self,
        tenant: &str,
        repo_id: &str,
        branch: &str,
        from_ref_or_commit: &str,
        expected_remote_head: ExpectedRemoteHeadWire,
        token: Option<&str>,
    ) -> Result<String> {
        Self::push_to_forge(
            self,
            tenant,
            repo_id,
            branch,
            from_ref_or_commit,
            expected_remote_head,
            token,
        )
        .await
    }

    async fn open_upload_pack(
        &self,
        tenant: &str,
        repo_id: &str,
        visible_prefixes: Vec<String>,
        visible_refs: Vec<String>,
    ) -> Result<GitServiceStream> {
        Self::open_upload_pack(self, tenant, repo_id, visible_prefixes, visible_refs).await
    }

    async fn open_receive_pack(
        &self,
        tenant: &str,
        repo_id: &str,
        tenant_lease_epoch: i64,
        policy: &ReceiveRefPolicy,
    ) -> Result<GitServiceStream> {
        Self::open_receive_pack(self, tenant, repo_id, tenant_lease_epoch, policy).await
    }
}

/// [`RepositoryHost`] backed by a [`ReposTransport`] (`intentd-repos` HTTP/2
/// mTLS or in-process `RepoEngine`) for one tenant at its current
/// `tenant_lease_epoch`.
pub struct ReposServiceHost {
    transport: Arc<dyn ReposTransport>,
    tenant: String,
    lease_epoch: i64,
    runtime: tokio::runtime::Handle,
    remote_urls: Arc<Mutex<HashMap<String, String>>>,
    is_cloud: bool,
    #[cfg(feature = "postgres")]
    pg_pool: Option<intent_store::postgres::PgPool>,
}

impl ReposServiceHost {
    /// Construct a service-backed [`RepositoryHost`] over an HTTP/2 mTLS
    /// [`ReposServiceClient`] for `tenant` at `lease_epoch`.
    #[must_use]
    pub fn new(
        client: Arc<ReposServiceClient>,
        tenant: impl Into<String>,
        lease_epoch: i64,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self::from_transport(client, tenant, lease_epoch, runtime)
    }

    /// Construct a [`RepositoryHost`] over any [`ReposTransport`] (HTTP/2 mTLS
    /// or in-process `RepoEngine`).
    #[must_use]
    pub fn from_transport(
        transport: Arc<dyn ReposTransport>,
        tenant: impl Into<String>,
        lease_epoch: i64,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            transport,
            tenant: tenant.into(),
            lease_epoch,
            runtime,
            remote_urls: Arc::new(Mutex::new(HashMap::new())),
            is_cloud: true,
            #[cfg(feature = "postgres")]
            pg_pool: None,
        }
    }

    /// Set whether this host serves a `TenantKind::Cloud` tenant (controls
    /// whether local-disk refusals return `Error::CloudManaged` vs
    /// `Error::InvalidParams`).
    #[must_use]
    pub fn with_is_cloud(mut self, is_cloud: bool) -> Self {
        self.is_cloud = is_cloud;
        self
    }

    /// Attach the tenant's Postgres pool so `remote_url` can fall back to the
    /// `repository` table after a failover onto a fresh server.
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn with_pg_pool(mut self, pool: intent_store::postgres::PgPool) -> Self {
        self.pg_pool = Some(pool);
        self
    }

    fn require_repo_id<'a>(&self, path: &'a Path) -> Result<&'a str> {
        node_git::parse_cloud_repo_id(path).ok_or_else(|| {
            let msg = format!("expected repository id path, got {}", path.display());
            if self.is_cloud {
                Error::CloudManaged(msg)
            } else {
                Error::InvalidParams(msg)
            }
        })
    }

    #[cfg_attr(
        not(feature = "postgres"),
        expect(
            clippy::unused_async,
            reason = "awaits Postgres RepositoryStore when postgres feature is enabled"
        )
    )]
    async fn remote_url_async(
        &self,
        repo_path: &Path,
        remote_name: &str,
    ) -> Result<Option<String>> {
        if remote_name != "origin" {
            return Ok(None);
        }
        let repo_id = self.require_repo_id(repo_path)?;
        let cached = self
            .remote_urls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(repo_id)
            .cloned();
        if let Some(url) = cached {
            return Ok(Some(url));
        }
        #[cfg(feature = "postgres")]
        if let Some(pool) = self.pg_pool.clone() {
            let tenant = intent_store::postgres::TenantId::new(&self.tenant)?;
            let store = intent_store::postgres::RepositoryStore::new(pool);
            if let Some(rec) = store.get_repository(&tenant, repo_id).await? {
                self.remote_urls
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(repo_id.to_owned(), rec.remote_url.clone());
                return Ok(Some(rec.remote_url));
            }
        }
        Ok(None)
    }

    fn local_disk_refused(&self, op: &str) -> Error {
        if self.is_cloud {
            Error::CloudManaged(format!(
                "{op} is not available on a cloud tenant using the central repository service"
            ))
        } else {
            Error::InvalidParams(format!(
                "{op} is not available when orchestrator object storage is enabled"
            ))
        }
    }
}

struct ServiceGitStorage {
    transport: Arc<dyn ReposTransport>,
    tenant: String,
    lease_epoch: i64,
    runtime: tokio::runtime::Handle,
}

impl GitStorage for ServiceGitStorage {
    fn open(&self, repository: &Path) -> std::result::Result<Box<dyn RefRepository>, git2::Error> {
        let repo_id = node_git::parse_cloud_repo_id(repository).ok_or_else(|| {
            git2::Error::new(
                git2::ErrorCode::NotFound,
                git2::ErrorClass::Repository,
                format!("not a managed repository path: {}", repository.display()),
            )
        })?;
        Ok(Box::new(ServiceRefRepository {
            transport: Arc::clone(&self.transport),
            tenant: self.tenant.clone(),
            repo_id: repo_id.to_owned(),
            lease_epoch: self.lease_epoch,
            runtime: self.runtime.clone(),
        }))
    }
}

struct ServiceRefRepository {
    transport: Arc<dyn ReposTransport>,
    tenant: String,
    repo_id: String,
    lease_epoch: i64,
    runtime: tokio::runtime::Handle,
}

impl ServiceRefRepository {
    fn find_ref_raw(&self, name: &str) -> std::result::Result<String, git2::Error> {
        let transport = Arc::clone(&self.transport);
        let tenant = self.tenant.clone();
        let repo_id = self.repo_id.clone();
        let prefix = name.to_owned();
        let refs = self
            .runtime
            .block_on(async move {
                transport
                    .list_refs_raw(&tenant, &repo_id, Some(&prefix))
                    .await
            })
            .map_err(|e| {
                git2::Error::new(
                    git2::ErrorCode::GenericError,
                    git2::ErrorClass::Reference,
                    format!("list refs failed: {e}"),
                )
            })?;
        refs.into_iter()
            .find(|entry| entry.name == name)
            .map(|entry| entry.target)
            .ok_or_else(|| {
                git2::Error::new(
                    git2::ErrorCode::NotFound,
                    git2::ErrorClass::Reference,
                    format!("ref {name} not found"),
                )
            })
    }
}

impl RefRepository for ServiceRefRepository {
    fn find_ref(&self, name: &str) -> std::result::Result<Option<git2::Oid>, git2::Error> {
        let target = self.find_ref_raw(name)?;
        if target.starts_with("ref:") {
            return Ok(None);
        }
        let oid = git2::Oid::from_str(target.trim()).map_err(|e| {
            git2::Error::new(
                git2::ErrorCode::InvalidSpec,
                git2::ErrorClass::Reference,
                format!("invalid oid for ref {name}: {e}"),
            )
        })?;
        Ok(Some(oid))
    }

    fn find_commit_ref(&self, name: &str) -> std::result::Result<Option<git2::Oid>, git2::Error> {
        let target = match self.find_ref_raw(name) {
            Ok(target) => target,
            Err(e) if e.code() == git2::ErrorCode::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        if let Some(sym) = target.strip_prefix("ref:") {
            let sym_name = sym.trim();
            return match self.find_ref(sym_name) {
                Ok(oid) => Ok(oid),
                Err(e) if e.code() == git2::ErrorCode::NotFound => Ok(None),
                Err(e) => Err(e),
            };
        }
        let oid = git2::Oid::from_str(target.trim()).map_err(|e| {
            git2::Error::new(
                git2::ErrorCode::InvalidSpec,
                git2::ErrorClass::Reference,
                format!("invalid oid for ref {name}: {e}"),
            )
        })?;
        Ok(Some(oid))
    }

    fn find_commit(&self, oid: git2::Oid) -> std::result::Result<(), git2::Error> {
        if oid.is_zero() {
            return Err(git2::Error::new(
                git2::ErrorCode::NotFound,
                git2::ErrorClass::Odb,
                "zero commit oid",
            ));
        }
        Ok(())
    }

    fn update_ref(
        &self,
        name: &str,
        expect: RefExpect,
        new: Option<git2::Oid>,
        _reason: &str,
    ) -> std::result::Result<(), git2::Error> {
        let expected = match expect {
            RefExpect::Any => TransportRefExpectation::Any,
            RefExpect::Absent => TransportRefExpectation::Absent,
            RefExpect::Is(oid) => TransportRefExpectation::Exact(oid.to_string()),
        };
        let update = TransportRefUpdate {
            name: name.to_owned(),
            expected,
            new_target: new.map(|o| o.to_string()),
        };
        let transport = Arc::clone(&self.transport);
        let tenant = self.tenant.clone();
        let repo_id = self.repo_id.clone();
        let epoch = self.lease_epoch;
        let res = self.runtime.block_on(async move {
            transport
                .update_refs_raw(&tenant, &repo_id, epoch, vec![update])
                .await
        });
        match res {
            Ok(()) => Ok(()),
            Err(TransportRefError::Conflict {
                message,
                actual_is_none,
            }) => {
                let code = match expect {
                    RefExpect::Absent => git2::ErrorCode::Exists,
                    RefExpect::Is(_) if actual_is_none => git2::ErrorCode::NotFound,
                    RefExpect::Is(_) => git2::ErrorCode::Modified,
                    RefExpect::Any => git2::ErrorCode::NotFound,
                };
                Err(git2::Error::new(code, git2::ErrorClass::Reference, message))
            }
            Err(TransportRefError::Fenced(message)) => Err(git2::Error::new(
                git2::ErrorCode::Locked,
                git2::ErrorClass::Reference,
                format!("fenced: {message}"),
            )),
            Err(TransportRefError::Other(message)) => Err(git2::Error::new(
                git2::ErrorCode::GenericError,
                git2::ErrorClass::Reference,
                message,
            )),
        }
    }

    fn is_descendant_of(
        &self,
        commit: git2::Oid,
        ancestor: git2::Oid,
    ) -> std::result::Result<bool, git2::Error> {
        Ok(commit == ancestor)
    }
}

impl RepositoryHost for ReposServiceHost {
    fn holds_local_mirror(&self) -> bool {
        false
    }

    fn git_storage(&self) -> Arc<dyn GitStorage> {
        Arc::new(ServiceGitStorage {
            transport: Arc::clone(&self.transport),
            tenant: self.tenant.clone(),
            lease_epoch: self.lease_epoch,
            runtime: self.runtime.clone(),
        })
    }

    fn ensure_cloud_repository<'a>(
        &'a self,
        req: &'a CloudEnsureRequest,
    ) -> BoxFuture<'a, Result<Option<CloudEnsureResponse>>> {
        Box::pin(async move {
            let res = self
                .transport
                .ensure(&self.tenant, self.lease_epoch, req)
                .await?;
            self.remote_urls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(res.repo_id.clone(), req.remote_url.as_str().to_owned());
            Ok(Some(res))
        })
    }

    fn import_cloud_bundle<'a>(
        &'a self,
        req: &'a CloudImportBundleRequest,
    ) -> BoxFuture<'a, Result<Option<CloudImportBundleResponse>>> {
        Box::pin(async move {
            let res = self
                .transport
                .import_bundle(&self.tenant, self.lease_epoch, req)
                .await?;
            if let Some(remote_url) = &req.remote_url {
                self.remote_urls
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .entry(res.repo_id.clone())
                    .or_insert_with(|| remote_url.as_str().to_owned());
            }
            Ok(Some(res))
        })
    }

    fn ensure_cached_repo<'a>(
        &'a self,
        _cache_root: &'a Path,
        _url: &'a str,
        _owner: &'a str,
        _name: &'a str,
        _token: Option<&'a str>,
        _progress: Option<CacheEnsureProgress>,
        _follow_redirects: bool,
    ) -> BoxFuture<'a, Result<PathBuf>> {
        let err = self.local_disk_refused("ensure_cached_repo");
        Box::pin(async move { Err(err) })
    }

    fn provision_worktree(
        &self,
        _repo_path: &Path,
        _worktree_name: &str,
        _worktree_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(self.local_disk_refused("provision_worktree"))
    }

    fn provision_cow_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(self.local_disk_refused("provision_cow_checkout"))
    }

    fn provision_direct_checkout(
        &self,
        _cache_path: &Path,
        _checkout_path: &Path,
        _origin_url: &str,
        _branch: &str,
        _base_ref: Option<&str>,
        _submodule_progress: Option<ProgressChunkFn>,
    ) -> Result<String> {
        Err(self.local_disk_refused("provision_direct_checkout"))
    }

    fn provision_standalone_direct_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(self.local_disk_refused("provision_standalone_direct_checkout"))
    }

    fn upload_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
    ) -> Result<tokio::process::Command> {
        Err(self.local_disk_refused("upload_pack_session"))
    }

    fn receive_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
        _policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command> {
        Err(self.local_disk_refused("receive_pack_session"))
    }

    fn forge_upload_pack_session(&self, repository: &Path) -> tokio::process::Command {
        node_git::forge::upload_pack_command(repository)
    }

    fn open_upload_pack_session<'a>(
        &'a self,
        repository: &'a Path,
        remote: &'a AgentRemote,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        Box::pin(async move {
            let repo_id = self.require_repo_id(repository)?;
            let mut visible_prefixes = vec![remote.ref_prefix()];
            // A home reads every agent's work of its workspace (matching
            // `intent_git::node_git::scope_args`).
            if remote.is_home() && remote.module_key().is_none() {
                visible_prefixes.push(format!("refs/intent/ws/{}/agents/", remote.workspace_id()));
            }
            let stream = self
                .transport
                .open_upload_pack(&self.tenant, repo_id, visible_prefixes, Vec::new())
                .await?;
            Ok(GitServiceSession::Stream(stream))
        })
    }

    fn open_receive_pack_session<'a>(
        &'a self,
        repository: &'a Path,
        _remote: &'a AgentRemote,
        policy: &'a ReceiveRefPolicy,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        Box::pin(async move {
            if node_git::is_cloud_sink_path(repository) {
                return Ok(GitServiceSession::Stream(
                    node_git::discard_receive_pack_session(),
                ));
            }
            let repo_id = self.require_repo_id(repository)?;
            let stream = self
                .transport
                .open_receive_pack(&self.tenant, repo_id, self.lease_epoch, policy)
                .await?;
            Ok(GitServiceSession::Stream(stream))
        })
    }

    fn open_forge_upload_pack_session<'a>(
        &'a self,
        repository: &'a Path,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        Box::pin(async move {
            let repo_id = self.require_repo_id(repository)?;
            let visible_prefixes = vec![
                "refs/remotes/origin/".to_owned(),
                "refs/tags/".to_owned(),
                "refs/heads/".to_owned(),
            ];
            let stream = self
                .transport
                .open_upload_pack(&self.tenant, repo_id, visible_prefixes, Vec::new())
                .await?;
            Ok(GitServiceSession::Stream(stream))
        })
    }

    fn forge_fetch<'a>(
        &'a self,
        repository: &'a Path,
        _url: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let Ok(repo_id) = self.require_repo_id(repository) else {
                return false;
            };
            match self
                .transport
                .fetch(
                    &self.tenant,
                    repo_id,
                    self.lease_epoch,
                    Vec::new(),
                    false,
                    token,
                )
                .await
            {
                Ok(()) => true,
                Err(err) => {
                    tracing::warn!(%err, repo_id, "repository forge fetch failed");
                    false
                }
            }
        })
    }

    fn forge_has_refs<'a>(&'a self, repository: &'a Path) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let Ok(repo_id) = self.require_repo_id(repository) else {
                return false;
            };
            for prefix in ["refs/remotes/origin/", "refs/heads/"] {
                if let Ok(refs) = self
                    .transport
                    .list_refs_raw(&self.tenant, repo_id, Some(prefix))
                    .await
                {
                    if !refs.is_empty() {
                        return true;
                    }
                }
            }
            false
        })
    }

    fn follow_mirror(&self, _checkout: &Path, _head: git2::Oid) -> Result<()> {
        // Object-backed tenants keep no local mirror worktree on the server.
        Ok(())
    }

    fn push_to_forge(
        &self,
        _worktree: &Path,
        _remote: &str,
        _branch: &str,
        _force: bool,
        _token: Option<&str>,
    ) -> Result<PushOutcome> {
        Err(self.local_disk_refused("push_to_forge"))
    }

    fn push_refspec_to_forge(
        &self,
        worktree: &Path,
        remote: &str,
        local_ref: &str,
        remote_branch: &str,
        force: bool,
        token: Option<&str>,
    ) -> Result<String> {
        if remote != "origin" {
            return Err(Error::InvalidParams(format!(
                "repository service only supports remote 'origin', got {remote:?}"
            )));
        }
        let repo_id = self.require_repo_id(worktree)?.to_owned();
        let transport = Arc::clone(&self.transport);
        let tenant = self.tenant.clone();
        let epoch = self.lease_epoch;
        let local_ref = local_ref.to_owned();
        let remote_branch = remote_branch.to_owned();
        let token = token.map(|t| zeroize::Zeroizing::new(t.to_owned()));
        self.runtime.block_on(async move {
            let expected = if force {
                // Force push uses `--force-with-lease` against the current remote
                // head: refresh origin refs first so the lease matches the live
                // remote branch tip (or Absent if the branch does not exist).
                transport
                    .fetch(
                        &tenant,
                        &repo_id,
                        epoch,
                        Vec::new(),
                        true,
                        token.as_deref().map(String::as_str),
                    )
                    .await?;
                let remote_ref = format!("refs/remotes/origin/{remote_branch}");
                let refs = transport
                    .list_refs_raw(&tenant, &repo_id, Some(&remote_ref))
                    .await?;
                match refs.into_iter().find(|r| r.name == remote_ref) {
                    Some(entry) => ExpectedRemoteHeadWire::Exact(entry.target),
                    None => ExpectedRemoteHeadWire::Absent,
                }
            } else {
                ExpectedRemoteHeadWire::Any
            };
            transport
                .push_to_forge(
                    &tenant,
                    &repo_id,
                    &remote_branch,
                    &local_ref,
                    expected,
                    token.as_deref().map(String::as_str),
                )
                .await
        })
    }

    fn read_git_config<'a>(&'a self, worktree: &'a Path) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            let url = self.remote_url_async(worktree, "origin").await?;
            let mut out = String::from(
                "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n",
            );
            if let Some(url) = url {
                use std::fmt::Write as _;
                let _ = write!(
                    out,
                    "[remote \"origin\"]\n\turl = {url}\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n"
                );
            }
            Ok(out)
        })
    }

    fn remote_url(&self, repo_path: &Path, remote_name: &str) -> Result<Option<String>> {
        if remote_name != "origin" {
            return Ok(None);
        }
        let repo_id = self.require_repo_id(repo_path)?;
        let cached = self
            .remote_urls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(repo_id)
            .cloned();
        if let Some(url) = cached {
            return Ok(Some(url));
        }
        #[cfg(feature = "postgres")]
        if let Some(pool) = self.pg_pool.clone() {
            let tenant = intent_store::postgres::TenantId::new(&self.tenant)?;
            let repo_id_owned = repo_id.to_owned();
            let store = intent_store::postgres::RepositoryStore::new(pool);
            let record = self
                .runtime
                .block_on(async move { store.get_repository(&tenant, &repo_id_owned).await })?;
            if let Some(rec) = record {
                self.remote_urls
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(repo_id.to_owned(), rec.remote_url.clone());
                return Ok(Some(rec.remote_url));
            }
        }
        Ok(None)
    }

    fn remove_lock_file(&self, _worktree: &Path) -> Result<bool> {
        // Object-backed tenants have no server checkout or index.lock.
        Ok(false)
    }

    fn delete_workspace_refs(&self, repository: &Path, workspace_id: &str) -> Result<usize> {
        if workspace_id.is_empty()
            || workspace_id.contains('/')
            || workspace_id.contains("..")
            || workspace_id
                .bytes()
                .any(|b| b.is_ascii_control() || b == b' ')
        {
            return Err(Error::InvalidParams(format!(
                "invalid workspace_id for ref deletion: {workspace_id:?}"
            )));
        }
        let repo_id = self.require_repo_id(repository)?;
        let prefix = format!("refs/intent/ws/{workspace_id}/");
        let transport = Arc::clone(&self.transport);
        let tenant = self.tenant.clone();
        let repo_id_owned = repo_id.to_owned();
        let epoch = self.lease_epoch;
        let deleted = self.runtime.block_on(async move {
            transport
                .delete_refs_by_prefix(&tenant, &repo_id_owned, epoch, &prefix)
                .await
        })?;
        Ok(usize::try_from(deleted).unwrap_or(usize::MAX))
    }

    fn create_home_push_sink(&self) -> Result<PathBuf> {
        Ok(PathBuf::from(node_git::CLOUD_SINK_PATH))
    }
}

/// Fail-closed [`RepositoryHost`] installed for `TenantKind::SelfHosted`
/// tenants when multi-replica mode has neither `INTENTD_REPOS_URL` nor a
/// shared object store (`INTENTD_OBJECTS_S3_BUCKET` or `INTENTD_OBJECTS_FS_DIR`)
/// configured. Refuses every repository operation instead of falling back to
/// pod-local `<data_dir>/objects` or `<tenant_dir>/workspaces`.
#[derive(Debug, Default)]
pub struct UnconfiguredOrchestratorRepositoryHost;

impl UnconfiguredOrchestratorRepositoryHost {
    fn refused(op: &str) -> Error {
        Error::InvalidParams(format!(
            "{op}: multi-replica orchestrator object storage is not configured; \
             set INTENTD_REPOS_URL, INTENTD_OBJECTS_S3_BUCKET, or INTENTD_OBJECTS_FS_DIR"
        ))
    }
}

struct UnconfiguredOrchestratorGitStorage;

impl GitStorage for UnconfiguredOrchestratorGitStorage {
    fn open(&self, _repository: &Path) -> std::result::Result<Box<dyn RefRepository>, git2::Error> {
        Err(git2::Error::new(
            git2::ErrorCode::GenericError,
            git2::ErrorClass::Repository,
            "multi-replica orchestrator object storage is not configured",
        ))
    }
}

impl RepositoryHost for UnconfiguredOrchestratorRepositoryHost {
    fn holds_local_mirror(&self) -> bool {
        false
    }

    fn git_storage(&self) -> Arc<dyn GitStorage> {
        Arc::new(UnconfiguredOrchestratorGitStorage)
    }

    fn ensure_cloud_repository<'a>(
        &'a self,
        _req: &'a CloudEnsureRequest,
    ) -> BoxFuture<'a, Result<Option<CloudEnsureResponse>>> {
        Box::pin(async { Err(Self::refused("ensure_cloud_repository")) })
    }

    fn import_cloud_bundle<'a>(
        &'a self,
        _req: &'a CloudImportBundleRequest,
    ) -> BoxFuture<'a, Result<Option<CloudImportBundleResponse>>> {
        Box::pin(async { Err(Self::refused("import_cloud_bundle")) })
    }

    fn ensure_cached_repo<'a>(
        &'a self,
        _cache_root: &'a Path,
        _url: &'a str,
        _owner: &'a str,
        _name: &'a str,
        _token: Option<&'a str>,
        _progress: Option<CacheEnsureProgress>,
        _follow_redirects: bool,
    ) -> BoxFuture<'a, Result<PathBuf>> {
        Box::pin(async { Err(Self::refused("ensure_cached_repo")) })
    }

    fn provision_worktree(
        &self,
        _repo_path: &Path,
        _worktree_name: &str,
        _worktree_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Self::refused("provision_worktree"))
    }

    fn provision_cow_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Self::refused("provision_cow_checkout"))
    }

    fn provision_direct_checkout(
        &self,
        _cache_path: &Path,
        _checkout_path: &Path,
        _origin_url: &str,
        _branch: &str,
        _base_ref: Option<&str>,
        _submodule_progress: Option<ProgressChunkFn>,
    ) -> Result<String> {
        Err(Self::refused("provision_direct_checkout"))
    }

    fn provision_standalone_direct_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Self::refused("provision_standalone_direct_checkout"))
    }

    fn upload_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
    ) -> Result<tokio::process::Command> {
        Err(Self::refused("upload_pack_session"))
    }

    fn receive_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
        _policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command> {
        Err(Self::refused("receive_pack_session"))
    }

    fn forge_upload_pack_session(&self, repository: &Path) -> tokio::process::Command {
        node_git::forge::upload_pack_command(repository)
    }

    fn open_upload_pack_session<'a>(
        &'a self,
        _repository: &'a Path,
        _remote: &'a AgentRemote,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        Box::pin(async { Err(Self::refused("open_upload_pack_session")) })
    }

    fn open_receive_pack_session<'a>(
        &'a self,
        _repository: &'a Path,
        _remote: &'a AgentRemote,
        _policy: &'a ReceiveRefPolicy,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        Box::pin(async { Err(Self::refused("open_receive_pack_session")) })
    }

    fn open_forge_upload_pack_session<'a>(
        &'a self,
        _repository: &'a Path,
    ) -> BoxFuture<'a, Result<GitServiceSession>> {
        Box::pin(async { Err(Self::refused("open_forge_upload_pack_session")) })
    }

    fn forge_fetch<'a>(
        &'a self,
        _repository: &'a Path,
        _url: &'a str,
        _token: Option<&'a str>,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async { false })
    }

    fn forge_has_refs<'a>(&'a self, _repository: &'a Path) -> BoxFuture<'a, bool> {
        Box::pin(async { false })
    }

    fn follow_mirror(&self, _checkout: &Path, _head: git2::Oid) -> Result<()> {
        Ok(())
    }

    fn push_to_forge(
        &self,
        _worktree: &Path,
        _remote: &str,
        _branch: &str,
        _force: bool,
        _token: Option<&str>,
    ) -> Result<PushOutcome> {
        Err(Self::refused("push_to_forge"))
    }

    fn push_refspec_to_forge(
        &self,
        _worktree: &Path,
        _remote: &str,
        _local_ref: &str,
        _remote_branch: &str,
        _force: bool,
        _token: Option<&str>,
    ) -> Result<String> {
        Err(Self::refused("push_refspec_to_forge"))
    }

    fn read_git_config<'a>(&'a self, _worktree: &'a Path) -> BoxFuture<'a, Result<String>> {
        Box::pin(async { Err(Self::refused("read_git_config")) })
    }

    fn remote_url(&self, _repo_path: &Path, _remote_name: &str) -> Result<Option<String>> {
        Err(Self::refused("remote_url"))
    }

    fn remove_lock_file(&self, _worktree: &Path) -> Result<bool> {
        Ok(false)
    }

    fn delete_workspace_refs(&self, _repository: &Path, _workspace_id: &str) -> Result<usize> {
        Err(Self::refused("delete_workspace_refs"))
    }

    fn create_home_push_sink(&self) -> Result<PathBuf> {
        Ok(PathBuf::from(node_git::CLOUD_SINK_PATH))
    }
}

#[cfg(feature = "postgres")]
mod in_process {
    use std::collections::HashMap;
    use std::net::IpAddr;
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    use async_trait::async_trait;
    use intent_core::{BoxFuture, Error, Result};
    use intent_git::node_git::{GitServiceStream, ReceiveRefPolicy, MAX_RECEIVE_BYTES};
    use intent_object_store::{ObjectStore, TenantId, TenantStore};
    use intent_repo_engine::jobs::{
        MaintenanceConfig, MaintenanceRunner, NoopMaintenanceMetrics, TenantDiscoverer,
    };
    use intent_repo_engine::{
        EngineConfig, EngineError, EnsureRequest, ExpectedRemoteHead, FetchRequest,
        ImportBundleRequest, PostgresRefStore, PushToForgeRequest, ReceivePackRequest,
        RefExpectation, RefStore, RefUpdate, RefUpdateOutcome, RepoEngine, UploadPackRequest,
    };
    use intent_services::repository_host::{
        CloudEnsureRequest, CloudEnsureResponse, CloudImportBundleRequest,
        CloudImportBundleResponse,
    };
    use intent_store::postgres::{PgPool, RepositoryStore};
    use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
    use tokio::sync::{OwnedSemaphorePermit, Semaphore};
    use zeroize::Zeroizing;

    use super::{
        ExpectedRemoteHeadWire, ReposTransport, TransportRefEntry, TransportRefError,
        TransportRefExpectation, TransportRefUpdate, ALLOWED_FORGE_HOSTS_ENV,
        IN_PROCESS_CACHE_BUDGET_BYTES_ENV, IN_PROCESS_CACHE_DIR_ENV,
    };

    const DEFAULT_CACHE_BUDGET_BYTES: u64 = 10 * 1024 * 1024 * 1024;
    const DEFAULT_MAX_REPO_BYTES: u64 = 5 * 1024 * 1024 * 1024;
    const DEFAULT_MAX_CONCURRENT_PER_TENANT: usize = 4;
    const DEFAULT_BUSY_WAIT: Duration = Duration::from_secs(30);

    /// Configuration for [`InProcessReposTransport`].
    #[derive(Debug, Clone)]
    pub struct InProcessReposConfig {
        pub cache_root: PathBuf,
        pub cache_budget_bytes: u64,
        /// Path to the `pre-receive` hook executable (defaults to `std::env::current_exe()`).
        pub pre_receive_bin: Option<PathBuf>,
        pub max_repo_bytes: u64,
        pub max_concurrent_per_tenant: usize,
        pub busy_wait: Duration,
        pub allowed_forge_hosts: Vec<String>,
        pub egress_allowlist: intent_core::EgressAllowlist,
        /// Allow `file://` URLs in offline tests. Must remain `false` in production.
        pub allow_file_urls_for_tests: bool,
    }

    impl InProcessReposConfig {
        /// Build a config from the environment with cache under `<data_dir>/repos-cache`.
        ///
        /// # Errors
        /// When `INTENTD_REPOS_CACHE_BUDGET_BYTES` is not a valid integer.
        pub fn from_env(
            data_dir: &std::path::Path,
            get: impl Fn(&str) -> Option<String>,
        ) -> std::result::Result<Self, String> {
            let non_empty = |k: &str| {
                get(k)
                    .map(|v| v.trim().to_owned())
                    .filter(|v| !v.is_empty())
            };
            let cache_root = non_empty(IN_PROCESS_CACHE_DIR_ENV)
                .map_or_else(|| data_dir.join("repos-cache"), PathBuf::from);
            let cache_budget_bytes = match non_empty(IN_PROCESS_CACHE_BUDGET_BYTES_ENV) {
                Some(raw) => raw.parse::<u64>().map_err(|e| {
                    format!("{IN_PROCESS_CACHE_BUDGET_BYTES_ENV}={raw:?}: invalid integer: {e}")
                })?,
                None => DEFAULT_CACHE_BUDGET_BYTES,
            };
            let allowed_forge_hosts = match non_empty(ALLOWED_FORGE_HOSTS_ENV) {
                Some(raw) => raw
                    .split(',')
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect(),
                None => vec!["github.com".to_owned()],
            };
            let egress_allowlist = intent_core::EgressAllowlist::parse(
                get(intent_core::EGRESS_ALLOWLIST_ENV).as_deref(),
            )?;
            Ok(Self {
                cache_root,
                cache_budget_bytes,
                pre_receive_bin: None,
                max_repo_bytes: DEFAULT_MAX_REPO_BYTES,
                max_concurrent_per_tenant: DEFAULT_MAX_CONCURRENT_PER_TENANT,
                busy_wait: DEFAULT_BUSY_WAIT,
                allowed_forge_hosts,
                egress_allowlist,
                allow_file_urls_for_tests: false,
            })
        }
    }

    struct SplitDuplex {
        reader: DuplexStream,
        writer: DuplexStream,
    }

    impl AsyncRead for SplitDuplex {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.reader).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for SplitDuplex {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.writer).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.writer).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.writer).poll_shutdown(cx)
        }
    }

    /// In-process [`ReposTransport`] running [`RepoEngine<PostgresRefStore>`]
    /// against the shared [`ObjectStore`] (for single-server orchestrators,
    /// dev, and CI; containers and EKS use `intentd-repos` via `INTENTD_REPOS_URL`).
    pub struct InProcessReposTransport {
        pool: PgPool,
        engine: Arc<RepoEngine<PostgresRefStore>>,
        object_store: Arc<dyn ObjectStore>,
        max_repo_bytes: u64,
        max_concurrent_per_tenant: usize,
        busy_wait: Duration,
        allowed_forge_hosts: Vec<String>,
        tenant_egress_policy: intent_repo_engine::TenantEgressPolicyResolver,
        allow_file_urls_for_tests: bool,
        tenant_semaphores: Mutex<HashMap<String, Arc<Semaphore>>>,
    }

    pub(crate) fn partition_self_hosted_placements(
        placements: &[intent_store::postgres::TenantPlacement],
        static_tenants: &[TenantId],
    ) -> (Vec<TenantId>, Vec<TenantId>) {
        let mut excluded_cloud = std::collections::HashSet::new();
        let mut seen_active = std::collections::HashSet::new();
        let mut seen_deleted = std::collections::HashSet::new();
        let mut active = Vec::new();
        let mut deleted = Vec::new();
        for p in placements {
            let Ok(tid) = TenantId::from_postgres_tenant(&p.tenant) else {
                continue;
            };
            if p.kind == intent_store::postgres::PlacementKind::Cloud {
                excluded_cloud.insert(tid.raw_id().to_owned());
                continue;
            }
            if p.status == intent_store::postgres::PlacementStatus::Deleted {
                if seen_deleted.insert(tid.raw_id().to_owned()) {
                    deleted.push(tid);
                }
            } else if seen_active.insert(tid.raw_id().to_owned()) {
                active.push(tid);
            }
        }
        for tid in static_tenants {
            if !excluded_cloud.contains(tid.raw_id())
                && !seen_deleted.contains(tid.raw_id())
                && seen_active.insert(tid.raw_id().to_owned())
            {
                active.push(tid.clone());
            }
        }
        (active, deleted)
    }

    struct SelfHostedTenantDiscoverer {
        pool: PgPool,
        static_tenants: Vec<TenantId>,
    }

    #[async_trait]
    impl TenantDiscoverer for SelfHostedTenantDiscoverer {
        async fn discover(&self) -> intent_repo_engine::Result<(Vec<TenantId>, Vec<TenantId>)> {
            let placements = intent_store::postgres::tenant_placements(&self.pool)
                .await
                .map_err(|e| intent_repo_engine::EngineError::Internal(e.to_string()))?;
            Ok(partition_self_hosted_placements(
                &placements,
                &self.static_tenants,
            ))
        }
    }

    impl InProcessReposTransport {
        /// Create an in-process repository transport.
        ///
        /// Eagerly verifies that `git` is installed on `PATH` and fails fast
        /// with an actionable message naming `INTENTD_REPOS_URL` if missing.
        ///
        /// # Errors
        /// When `git` is not available on `PATH`, `current_exe()` cannot be
        /// resolved, or [`RepoEngine::new`] fails.
        pub fn new(
            pool: PgPool,
            object_store: Arc<dyn ObjectStore>,
            config: InProcessReposConfig,
        ) -> std::result::Result<Self, String> {
            verify_git_on_path()?;
            let pre_receive_bin = match config.pre_receive_bin {
                Some(path) => path,
                None => std::env::current_exe().map_err(|e| {
                    format!("resolve current_exe for in-process pre-receive hook: {e}")
                })?,
            };
            let ref_store = Arc::new(PostgresRefStore::new(RepositoryStore::new(pool.clone())));
            let operator_allowlist = config.egress_allowlist;
            let egress_policy =
                intent_core::EgressPolicy::restricted_with_allowlist(operator_allowlist.clone());
            let max_cached_tenant_kinds: usize = 16_384;
            let placement_pool = pool.clone();
            let kind_cache: Arc<
                std::sync::RwLock<
                    std::collections::HashMap<String, intent_store::postgres::PlacementKind>,
                >,
            > = Arc::new(std::sync::RwLock::new(std::collections::HashMap::new()));
            let tenant_egress_policy: intent_repo_engine::TenantEgressPolicyResolver = Arc::new(
                move |tenant| {
                    let pool = placement_pool.clone();
                    let allowlist = operator_allowlist.clone();
                    let cache = Arc::clone(&kind_cache);
                    let tenant_str = tenant.as_str().to_owned();
                    Box::pin(async move {
                        if allowlist.is_empty() {
                            return intent_core::EgressPolicy::restricted_default();
                        }
                        let cached = cache
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .get(&tenant_str)
                            .copied();
                        if let Some(kind) = cached {
                            return intent_core::EgressPolicy::for_daemon(
                                kind.tenant_kind(),
                                true,
                                &allowlist,
                            );
                        }
                        let Ok(store_tenant) = intent_store::postgres::TenantId::new(&tenant_str)
                        else {
                            return intent_core::EgressPolicy::restricted_default();
                        };
                        match intent_store::postgres::tenant_placement_kind(&pool, &store_tenant)
                            .await
                        {
                            Ok(Some(kind)) => {
                                let mut guard = cache
                                    .write()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                if guard.len() < max_cached_tenant_kinds {
                                    guard.insert(tenant_str, kind);
                                }
                                intent_core::EgressPolicy::for_daemon(
                                    kind.tenant_kind(),
                                    true,
                                    &allowlist,
                                )
                            }
                            Ok(None) => intent_core::EgressPolicy::for_daemon(
                                intent_core::TenantKind::SelfHosted,
                                true,
                                &allowlist,
                            ),
                            Err(error) => {
                                tracing::warn!(
                                    tenant = %tenant_str,
                                    %error,
                                    "tenant_placement lookup failed; failing closed to empty egress allowlist"
                                );
                                intent_core::EgressPolicy::restricted_default()
                            }
                        }
                    })
                },
            );
            let mut engine_cfg = EngineConfig::new(config.cache_root, pre_receive_bin);
            engine_cfg.cache_budget_bytes = config.cache_budget_bytes;
            engine_cfg.allow_file_protocol_for_tests = config.allow_file_urls_for_tests;
            engine_cfg.egress_policy = egress_policy;
            engine_cfg.tenant_egress_policy = Some(Arc::clone(&tenant_egress_policy));
            let engine = RepoEngine::new(ref_store, engine_cfg)
                .map_err(|e| format!("initialize in-process repository engine: {e}"))?;
            Ok(Self {
                pool,
                engine: Arc::new(engine),
                object_store,
                max_repo_bytes: config.max_repo_bytes,
                max_concurrent_per_tenant: config.max_concurrent_per_tenant.max(1),
                busy_wait: config.busy_wait,
                allowed_forge_hosts: config.allowed_forge_hosts,
                tenant_egress_policy,
                allow_file_urls_for_tests: config.allow_file_urls_for_tests,
                tenant_semaphores: Mutex::new(HashMap::new()),
            })
        }

        /// Returns true when `git` is runnable on `PATH` for the in-process
        /// repository engine (false in distroless container images).
        #[must_use]
        pub fn git_available() -> bool {
            verify_git_on_path().is_ok()
        }

        /// Borrow the underlying [`RepoEngine`] (e.g. for maintenance or tests).
        #[must_use]
        pub fn engine(&self) -> &Arc<RepoEngine<PostgresRefStore>> {
            &self.engine
        }

        /// Spawn the shared lease-guarded [`MaintenanceRunner`] covering
        /// `tenant_placement` rows unioned with `static_tenants` (zero
        /// cross-shard scans).
        #[must_use]
        pub fn spawn_maintenance(
            &self,
            static_tenants: &[String],
            holder_id: String,
        ) -> (
            tokio::sync::oneshot::Sender<()>,
            tokio::task::JoinHandle<()>,
        ) {
            let static_ids: Vec<TenantId> = static_tenants
                .iter()
                .filter_map(|raw| TenantId::from_postgres_tenant(raw).ok())
                .collect();
            let cfg = MaintenanceConfig {
                holder_id,
                ..MaintenanceConfig::default()
            };
            let discoverer = Arc::new(SelfHostedTenantDiscoverer {
                pool: self.pool.clone(),
                static_tenants: static_ids,
            });
            let runner = Arc::new(
                MaintenanceRunner::new(
                    Arc::clone(&self.engine),
                    Arc::clone(&self.object_store),
                    Arc::new(NoopMaintenanceMetrics),
                    cfg,
                )
                .with_discoverer(discoverer),
            );
            let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
            let handle = tokio::spawn(async move {
                runner
                    .serve(async move {
                        let _ = stop_rx.await;
                    })
                    .await;
            });
            (stop_tx, handle)
        }

        fn tenant_id(raw: &str) -> Result<TenantId> {
            TenantId::from_postgres_tenant(raw)
                .map_err(|e| Error::InvalidParams(format!("invalid tenant id: {e}")))
        }

        fn tenant_store(&self, tenant: &TenantId) -> TenantStore {
            TenantStore::new(Arc::clone(&self.object_store), tenant.clone())
        }

        async fn acquire_slot(&self, tenant: &str) -> Result<OwnedSemaphorePermit> {
            let sem =
                {
                    let mut map = self
                        .tenant_semaphores
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if map.len() > 256 {
                        let cap = self.max_concurrent_per_tenant;
                        map.retain(|_, s| Arc::strong_count(s) > 1 || s.available_permits() < cap);
                    }
                    Arc::clone(map.entry(tenant.to_owned()).or_insert_with(|| {
                        Arc::new(Semaphore::new(self.max_concurrent_per_tenant))
                    }))
                };
            let started = Instant::now();
            match tokio::time::timeout(self.busy_wait, sem.acquire_owned()).await {
                Ok(Ok(permit)) => Ok(permit),
                Ok(Err(_)) => Err(Error::Internal("tenant semaphore closed".into())),
                Err(_) => Err(Error::Internal(format!(
                    "repository-busy: tenant reached concurrency limit {} after {}ms",
                    self.max_concurrent_per_tenant,
                    started.elapsed().as_millis()
                ))),
            }
        }
    }

    fn verify_git_on_path() -> std::result::Result<(), String> {
        let out = intent_git::git_command()
            .arg("--version")
            .output()
            .map_err(|e| {
                format!(
                    "in-process repository engine requires `git` on PATH \
                     (for containers and EKS, set INTENTD_REPOS_URL to use the dedicated \
                     intentd-repos service instead): {e}"
                )
            })?;
        if !out.status.success() {
            return Err(format!(
                "in-process repository engine: `git --version` failed with status {}",
                out.status
            ));
        }
        Ok(())
    }

    fn validate_clone_url_for_orchestrator(
        raw: &str,
        allowed_hosts: &[String],
        policy: &intent_core::EgressPolicy,
    ) -> Result<()> {
        let url = url::Url::parse(raw)
            .map_err(|e| Error::InvalidParams(format!("invalid clone URL: {e}")))?;
        if url.scheme() != "https" {
            return Err(Error::InvalidParams(format!(
                "clone URL scheme '{}' is not allowed; only https is permitted",
                url.scheme()
            )));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(Error::InvalidParams(
                "clone URL must not embed credentials".into(),
            ));
        }
        let host = url
            .host_str()
            .ok_or_else(|| Error::InvalidParams("clone URL has no host".into()))?;
        let host_lower = host.trim_end_matches('.').to_ascii_lowercase();
        let host_unbracketed = host_lower.trim_start_matches('[').trim_end_matches(']');
        let port = url.port_or_known_default().unwrap_or(443);
        let allowlist = policy.allowlist();
        let explicitly_allowlisted = allowlist.is_some_and(|a| {
            a.allows_host_port(host_unbracketed, Some(port))
                || host_unbracketed
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| a.allows_ip_port(ip, Some(port)))
        });
        if url.port().is_some_and(|p| p != 443) && !explicitly_allowlisted {
            return Err(Error::InvalidParams(
                "non-standard port is not allowed in clone URL".into(),
            ));
        }
        if (host_lower == "localhost" || host_lower.ends_with(".localhost"))
            && !allowlist.is_some_and(|a| a.allows_host_port(&host_lower, Some(port)))
        {
            return Err(Error::InvalidParams("loopback host is not allowed".into()));
        }
        if let Ok(ip) = host_unbracketed.parse::<IpAddr>() {
            if let Err(reason) = policy.check_ip_port(Some(host_unbracketed), ip, Some(port)) {
                return Err(Error::InvalidParams(reason.to_string()));
            }
        }
        if !explicitly_allowlisted
            && !allowed_hosts
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(&host_lower))
        {
            return Err(Error::InvalidParams(format!(
                "clone host '{host_lower}' is not in INTENTD_REPOS_ALLOWED_FORGE_HOSTS or {}",
                intent_core::EGRESS_ALLOWLIST_ENV
            )));
        }
        Ok(())
    }

    fn validate_receive_policy_prefix(prefix: &str) -> Result<()> {
        if !prefix.starts_with("refs/intent/ws/")
            || !prefix.ends_with('/')
            || prefix.contains("..")
            || prefix.bytes().any(|b| b.is_ascii_control() || b == b' ')
        {
            return Err(Error::InvalidParams(format!(
                "invalid receive policy prefix: {prefix:?}"
            )));
        }
        Ok(())
    }

    fn map_engine_err(err: EngineError) -> Error {
        match err {
            EngineError::NotFound(m) => Error::NotFound(m),
            EngineError::Fenced(m) => Error::Internal(format!("fenced: {m}")),
            EngineError::RefConflict(c) => {
                Error::Internal(format!("ref-conflict: conflict on {}", c.name))
            }
            EngineError::InvalidInput(m) => Error::InvalidParams(m),
            EngineError::PolicyRefused { ref_name, reason } => {
                Error::InvalidParams(format!("ref policy refused {ref_name}: {reason}"))
            }
            EngineError::QuotaExceeded { kind, current } => Error::Internal(format!(
                "repository-quota: {kind:?} limit reached ({current})"
            )),
            EngineError::CloneTimeout(d) => {
                Error::Internal(format!("repository-clone-timeout: timed out after {d:?}"))
            }
            EngineError::ForgeTimeout(d) => {
                Error::Internal(format!("repository-timeout: timed out after {d:?}"))
            }
            EngineError::ObjectStore(e) => Error::Internal(format!("repository-unavailable: {e}")),
            other => Error::Internal(other.to_string()),
        }
    }

    #[async_trait]
    impl ReposTransport for InProcessReposTransport {
        async fn ensure(
            &self,
            tenant: &str,
            tenant_lease_epoch: i64,
            req: &CloudEnsureRequest,
        ) -> Result<CloudEnsureResponse> {
            let tid = Self::tenant_id(tenant)?;
            if let Some(size) = req.reported_size_bytes {
                if size > self.max_repo_bytes {
                    return Err(Error::InvalidParams(format!(
                        "repository size {size} exceeds limit {}",
                        self.max_repo_bytes
                    )));
                }
            }
            if !self.allow_file_urls_for_tests {
                let policy = (self.tenant_egress_policy)(&tid).await;
                validate_clone_url_for_orchestrator(
                    req.remote_url.as_str(),
                    &self.allowed_forge_hosts,
                    &policy,
                )?;
            }
            let _slot = self.acquire_slot(tid.raw_id()).await?;
            let store = self.tenant_store(&tid);
            let token = req.token.as_deref().map(|t| Zeroizing::new(t.to_owned()));
            let engine_req = EnsureRequest {
                provider: req.provider.clone(),
                host: req.host.clone(),
                owner: req.owner.clone(),
                name: req.name.clone(),
                hub_key: req.hub_key.clone(),
                remote_url: req.remote_url.clone(),
                tenant_lease_epoch,
            };
            let res = self
                .engine
                .ensure(&store, engine_req, token)
                .await
                .map_err(map_engine_err)?;
            Ok(CloudEnsureResponse {
                repo_id: res.repo_id,
                default_branch: res.default_branch,
                bytes: res.bytes,
                created: res.created,
            })
        }

        async fn import_bundle(
            &self,
            tenant: &str,
            tenant_lease_epoch: i64,
            req: &CloudImportBundleRequest,
        ) -> Result<CloudImportBundleResponse> {
            let tid = Self::tenant_id(tenant)?;
            if let Some(remote_url) = &req.remote_url {
                if !self.allow_file_urls_for_tests {
                    let policy = (self.tenant_egress_policy)(&tid).await;
                    validate_clone_url_for_orchestrator(
                        remote_url.as_str(),
                        &self.allowed_forge_hosts,
                        &policy,
                    )?;
                }
            }
            let bundle_meta = tokio::fs::metadata(&req.bundle_path)
                .await
                .map_err(|e| Error::Internal(format!("stat transfer git bundle: {e}")))?;
            if bundle_meta.len() > self.max_repo_bytes {
                return Err(Error::InvalidParams(format!(
                    "repository bundle size {} exceeds limit {}",
                    bundle_meta.len(),
                    self.max_repo_bytes
                )));
            }
            let _slot = self.acquire_slot(tid.raw_id()).await?;
            let store = self.tenant_store(&tid);
            let engine_req = ImportBundleRequest {
                provider: req.provider.clone(),
                host: req.host.clone(),
                owner: req.owner.clone(),
                name: req.name.clone(),
                hub_key: req.hub_key.clone(),
                remote_url: req.remote_url.clone(),
                default_branch: req.default_branch.clone(),
                workspace_id: req.workspace_id.clone(),
                workspace_branch: req.workspace_branch.clone(),
                workspace_head_sha: req.workspace_head_sha.clone(),
                workspace_wip_commit_sha: req.workspace_wip_commit_sha.clone(),
                base_ref: req.base_ref.clone(),
                base_sha: req.base_sha.clone(),
                tracking_refs: req.tracking_refs.clone(),
                tenant_lease_epoch,
                max_pack_bytes: self.max_repo_bytes,
            };
            let res = self
                .engine
                .import_bundle(&store, engine_req, &req.bundle_path)
                .await
                .map_err(map_engine_err)?;
            Ok(CloudImportBundleResponse {
                repo_id: res.repo_id,
                default_branch: res.default_branch,
                bytes: res.bytes,
                created: res.created,
                refs_updated: res.refs_updated,
                head_sha: res.head_sha,
            })
        }

        async fn fetch(
            &self,
            tenant: &str,
            repo_id: &str,
            tenant_lease_epoch: i64,
            refspecs: Vec<String>,
            force: bool,
            token: Option<&str>,
        ) -> Result<()> {
            let tid = Self::tenant_id(tenant)?;
            let _slot = self.acquire_slot(tid.raw_id()).await?;
            let repo = self
                .engine
                .ref_store()
                .get_repository(&tid, repo_id)
                .await
                .map_err(map_engine_err)?
                .ok_or_else(|| Error::NotFound(format!("repository {repo_id} not found")))?;
            let store = self.tenant_store(&tid);
            let remote_url = intent_git::RemoteUrl::parse_engine(
                &repo.remote_url,
                self.allow_file_urls_for_tests,
            )
            .map_err(|e| Error::InvalidParams(format!("invalid remote_url: {e}")))?;
            let engine_req = FetchRequest {
                repo_id: repo_id.to_owned(),
                remote_url,
                refspecs,
                tenant_lease_epoch,
                force,
            };
            self.engine
                .fetch(
                    &store,
                    engine_req,
                    token.map(|t| Zeroizing::new(t.to_owned())),
                )
                .await
                .map_err(map_engine_err)?;
            Ok(())
        }

        async fn list_refs_raw(
            &self,
            tenant: &str,
            repo_id: &str,
            prefix: Option<&str>,
        ) -> Result<Vec<TransportRefEntry>> {
            let tid = Self::tenant_id(tenant)?;
            let found = self
                .engine
                .ref_store()
                .get_repository(&tid, repo_id)
                .await
                .map_err(map_engine_err)?;
            if found.is_none() {
                return Err(Error::NotFound(format!("repository {repo_id} not found")));
            }
            let refs = self
                .engine
                .ref_store()
                .list_refs_by_prefix(&tid, repo_id, prefix.unwrap_or(""))
                .await
                .map_err(map_engine_err)?;
            Ok(refs
                .into_iter()
                .map(|r| TransportRefEntry {
                    name: r.name,
                    target: r.target,
                })
                .collect())
        }

        async fn update_refs_raw(
            &self,
            tenant: &str,
            repo_id: &str,
            tenant_lease_epoch: i64,
            updates: Vec<TransportRefUpdate>,
        ) -> std::result::Result<(), TransportRefError> {
            let tid =
                Self::tenant_id(tenant).map_err(|e| TransportRefError::Other(e.to_string()))?;
            let engine_updates: Vec<RefUpdate> = updates
                .into_iter()
                .map(|u| RefUpdate {
                    name: u.name,
                    expected: match u.expected {
                        TransportRefExpectation::Absent => RefExpectation::Absent,
                        TransportRefExpectation::Exact(v) => RefExpectation::Exact(v),
                        TransportRefExpectation::Any => RefExpectation::Any,
                    },
                    new_target: u.new_target,
                })
                .collect();
            match self
                .engine
                .ref_store()
                .update_refs(&tid, repo_id, tenant_lease_epoch, &engine_updates)
                .await
            {
                Ok(RefUpdateOutcome::Applied) => Ok(()),
                Ok(RefUpdateOutcome::Conflict(c)) => Err(TransportRefError::Conflict {
                    actual_is_none: c.actual.is_none(),
                    message: format!("ref conflict on {}", c.name),
                }),
                Err(EngineError::Fenced(m)) => Err(TransportRefError::Fenced(m)),
                Err(e) => Err(TransportRefError::Other(e.to_string())),
            }
        }

        async fn delete_refs_by_prefix(
            &self,
            tenant: &str,
            repo_id: &str,
            tenant_lease_epoch: i64,
            prefix: &str,
        ) -> Result<u64> {
            let tid = Self::tenant_id(tenant)?;
            self.engine
                .ref_store()
                .delete_refs_by_prefix(&tid, repo_id, prefix, Some(tenant_lease_epoch))
                .await
                .map_err(map_engine_err)
        }

        async fn push_to_forge(
            &self,
            tenant: &str,
            repo_id: &str,
            branch: &str,
            from_ref_or_commit: &str,
            expected_remote_head: ExpectedRemoteHeadWire,
            token: Option<&str>,
        ) -> Result<String> {
            let tid = Self::tenant_id(tenant)?;
            let _slot = self.acquire_slot(tid.raw_id()).await?;
            let repo = self
                .engine
                .ref_store()
                .get_repository(&tid, repo_id)
                .await
                .map_err(map_engine_err)?
                .ok_or_else(|| Error::NotFound(format!("repository {repo_id} not found")))?;
            let store = self.tenant_store(&tid);
            let remote_url = intent_git::RemoteUrl::parse_engine(
                &repo.remote_url,
                self.allow_file_urls_for_tests,
            )
            .map_err(|e| Error::InvalidParams(format!("invalid remote_url: {e}")))?;
            let branch = intent_git::RefName::branch(branch)
                .map_err(|e| Error::InvalidParams(format!("invalid branch name: {e}")))?;
            let engine_req = PushToForgeRequest {
                repo_id: repo_id.to_owned(),
                remote_url,
                branch,
                from_ref_or_commit: from_ref_or_commit.to_owned(),
                expected_remote_head: match expected_remote_head {
                    ExpectedRemoteHeadWire::Absent => ExpectedRemoteHead::Absent,
                    ExpectedRemoteHeadWire::Exact(v) => ExpectedRemoteHead::Exact(v),
                    ExpectedRemoteHeadWire::Any => ExpectedRemoteHead::Any,
                },
            };
            let res = self
                .engine
                .push_to_forge(
                    &store,
                    engine_req,
                    token.map(|t| Zeroizing::new(t.to_owned())),
                )
                .await
                .map_err(map_engine_err)?;
            Ok(res.commit_oid)
        }

        async fn open_upload_pack(
            &self,
            tenant: &str,
            repo_id: &str,
            visible_prefixes: Vec<String>,
            visible_refs: Vec<String>,
        ) -> Result<GitServiceStream> {
            let tid = Self::tenant_id(tenant)?;
            let found = self
                .engine
                .ref_store()
                .get_repository(&tid, repo_id)
                .await
                .map_err(map_engine_err)?;
            if found.is_none() {
                return Err(Error::NotFound(format!("repository {repo_id} not found")));
            }
            let slot = self.acquire_slot(tid.raw_id()).await?;
            let store = self.tenant_store(&tid);
            let engine = Arc::clone(&self.engine);
            let engine_req = UploadPackRequest {
                repo_id: repo_id.to_owned(),
                visible_prefixes,
                visible_refs,
            };

            let (stdin_writer, stdin_reader) = tokio::io::duplex(64 * 1024);
            let (stdout_writer, stdout_reader) = tokio::io::duplex(64 * 1024);
            let (done_tx, done_rx) = tokio::sync::oneshot::channel::<bool>();
            tokio::spawn(async move {
                let _slot = slot;
                let stream = SplitDuplex {
                    reader: stdin_reader,
                    writer: stdout_writer,
                };
                let ok = match engine.upload_pack(&store, engine_req, stream).await {
                    Ok(()) => true,
                    Err(err) => {
                        tracing::warn!(%err, "in-process upload-pack failed");
                        false
                    }
                };
                let _ = done_tx.send(ok);
            });
            let finish: BoxFuture<'static, std::io::Result<bool>> =
                Box::pin(async move { Ok(done_rx.await.unwrap_or(false)) });
            Ok(GitServiceStream {
                stdin: Box::pin(stdin_writer),
                stdout: Box::pin(stdout_reader),
                finish,
            })
        }

        async fn open_receive_pack(
            &self,
            tenant: &str,
            repo_id: &str,
            tenant_lease_epoch: i64,
            policy: &ReceiveRefPolicy,
        ) -> Result<GitServiceStream> {
            let tid = Self::tenant_id(tenant)?;
            validate_receive_policy_prefix(&policy.prefix)?;
            let found = self
                .engine
                .ref_store()
                .get_repository(&tid, repo_id)
                .await
                .map_err(map_engine_err)?;
            if found.is_none() {
                return Err(Error::NotFound(format!("repository {repo_id} not found")));
            }
            let slot = self.acquire_slot(tid.raw_id()).await?;
            let store = self.tenant_store(&tid);
            let engine = Arc::clone(&self.engine);
            let mut clamped_policy = policy.clone();
            clamped_policy.max_receive_bytes =
                clamped_policy.max_receive_bytes.min(MAX_RECEIVE_BYTES);
            let engine_req = ReceivePackRequest {
                repo_id: repo_id.to_owned(),
                tenant_lease_epoch,
                policy: clamped_policy,
            };

            let (stdin_writer, stdin_reader) = tokio::io::duplex(64 * 1024);
            let (stdout_writer, stdout_reader) = tokio::io::duplex(64 * 1024);
            let (done_tx, done_rx) = tokio::sync::oneshot::channel::<bool>();
            tokio::spawn(async move {
                let _slot = slot;
                let stream = SplitDuplex {
                    reader: stdin_reader,
                    writer: stdout_writer,
                };
                let ok = match engine.receive_pack(&store, engine_req, stream).await {
                    Ok(res) => res.exit_success,
                    Err(err) => {
                        tracing::warn!(%err, "in-process receive-pack failed");
                        false
                    }
                };
                let _ = done_tx.send(ok);
            });
            let finish: BoxFuture<'static, std::io::Result<bool>> =
                Box::pin(async move { Ok(done_rx.await.unwrap_or(false)) });
            Ok(GitServiceStream {
                stdin: Box::pin(stdin_writer),
                stdout: Box::pin(stdout_reader),
                finish,
            })
        }
    }
}

#[cfg(feature = "postgres")]
pub use in_process::{InProcessReposConfig, InProcessReposTransport};

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[tokio::test]
    async fn unconfigured_orchestrator_repository_host_fails_closed() {
        let host = UnconfiguredOrchestratorRepositoryHost;
        assert!(!host.holds_local_mirror());
        assert_eq!(
            host.create_home_push_sink().expect("home sink"),
            PathBuf::from(node_git::CLOUD_SINK_PATH)
        );
        let err = host
            .read_git_config(Path::new("/cloud/repo"))
            .await
            .expect_err("read_git_config must fail closed");
        let msg = err.to_string();
        assert!(
            msg.contains(REPOS_URL_ENV)
                && !msg.contains(crate::object_storage::ORCHESTRATOR_STORAGE_MODE_ENV),
            "error should name repos URL and not mention removed storage-mode env: {msg}"
        );
        assert!(host.remote_url(Path::new("/cloud/repo"), "origin").is_err());
        assert!(host
            .delete_workspace_refs(Path::new("/cloud/repo"), "ws-1")
            .is_err());
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn partition_self_hosted_placements_excludes_cloud_tenants() {
        use intent_object_store::TenantId as ObjTenantId;
        use intent_store::postgres::{PlacementKind, PlacementStatus, TenantPlacement};

        let placements = vec![
            TenantPlacement {
                tenant: "cloud-active".to_owned(),
                kind: PlacementKind::Cloud,
                status: PlacementStatus::Active,
                holder_hint: None,
                hint_age: None,
            },
            TenantPlacement {
                tenant: "cloud-deleted".to_owned(),
                kind: PlacementKind::Cloud,
                status: PlacementStatus::Deleted,
                holder_hint: None,
                hint_age: None,
            },
            TenantPlacement {
                tenant: "static-placed".to_owned(),
                kind: PlacementKind::Static,
                status: PlacementStatus::Active,
                holder_hint: None,
                hint_age: None,
            },
            TenantPlacement {
                tenant: "static-deleted".to_owned(),
                kind: PlacementKind::Static,
                status: PlacementStatus::Deleted,
                holder_hint: None,
                hint_age: None,
            },
        ];
        let static_tenants = vec![
            ObjTenantId::from_postgres_tenant("static-only").unwrap(),
            ObjTenantId::from_postgres_tenant("cloud-active").unwrap(),
        ];
        let (active, deleted) =
            in_process::partition_self_hosted_placements(&placements, &static_tenants);
        let active_ids: Vec<&str> = active.iter().map(ObjTenantId::raw_id).collect();
        let deleted_ids: Vec<&str> = deleted.iter().map(ObjTenantId::raw_id).collect();
        assert_eq!(active_ids, vec!["static-placed", "static-only"]);
        assert_eq!(deleted_ids, vec!["static-deleted"]);
    }
}
