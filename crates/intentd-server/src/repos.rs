//! HTTP/2 mTLS client for `intentd-repos` and the cloud [`RepositoryHost`]
//! implementation (A3d-R7a).
//!
//! Selected for `TenantKind::Cloud` tenants when [`REPOS_URL_ENV`]
//! (`INTENTD_REPOS_URL`) and the server's internal mTLS cert env vars are set.
//! When unset, cloud tenants receive [`UnconfiguredCloudRepositoryHost`]
//! (fail closed with `cloud-managed`, no local disk fallback).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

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
use intent_services::repository_host::{CloudEnsureRequest, CloudEnsureResponse, RepositoryHost};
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
            remote_url: &req.remote_url,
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

/// [`RepositoryHost`] backed by the central `intentd-repos` service for one
/// cloud tenant at its current `tenant_lease_epoch`.
pub struct ReposServiceHost {
    client: Arc<ReposServiceClient>,
    tenant: String,
    lease_epoch: i64,
    runtime: tokio::runtime::Handle,
    remote_urls: Arc<Mutex<HashMap<String, String>>>,
    #[cfg(feature = "postgres")]
    pg_pool: Option<intent_store::postgres::PgPool>,
}

impl ReposServiceHost {
    /// Construct a service-backed [`RepositoryHost`] for `tenant` at `lease_epoch`.
    #[must_use]
    pub fn new(
        client: Arc<ReposServiceClient>,
        tenant: impl Into<String>,
        lease_epoch: i64,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            client,
            tenant: tenant.into(),
            lease_epoch,
            runtime,
            remote_urls: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(feature = "postgres")]
            pg_pool: None,
        }
    }

    /// Attach the tenant's Postgres pool so `remote_url` can fall back to the
    /// `repository` table after a failover onto a fresh server.
    #[cfg(feature = "postgres")]
    #[must_use]
    pub fn with_pg_pool(mut self, pool: intent_store::postgres::PgPool) -> Self {
        self.pg_pool = Some(pool);
        self
    }

    fn require_repo_id(path: &Path) -> Result<&str> {
        node_git::parse_cloud_repo_id(path).ok_or_else(|| {
            Error::CloudManaged(format!(
                "expected cloud repository id path, got {}",
                path.display()
            ))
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
        let repo_id = Self::require_repo_id(repo_path)?;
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

    fn local_disk_refused(op: &str) -> Error {
        Error::CloudManaged(format!(
            "{op} is not available on a cloud tenant using the central repository service"
        ))
    }
}

struct ServiceGitStorage {
    client: Arc<ReposServiceClient>,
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
                format!("not a cloud repository path: {}", repository.display()),
            )
        })?;
        Ok(Box::new(ServiceRefRepository {
            client: Arc::clone(&self.client),
            tenant: self.tenant.clone(),
            repo_id: repo_id.to_owned(),
            lease_epoch: self.lease_epoch,
            runtime: self.runtime.clone(),
        }))
    }
}

struct ServiceRefRepository {
    client: Arc<ReposServiceClient>,
    tenant: String,
    repo_id: String,
    lease_epoch: i64,
    runtime: tokio::runtime::Handle,
}

impl ServiceRefRepository {
    fn find_ref_raw(&self, name: &str) -> std::result::Result<String, git2::Error> {
        let client = Arc::clone(&self.client);
        let tenant = self.tenant.clone();
        let repo_id = self.repo_id.clone();
        let prefix = name.to_owned();
        let refs = self
            .runtime
            .block_on(async move { client.list_refs_raw(&tenant, &repo_id, Some(&prefix)).await })
            .map_err(|e| {
                git2::Error::new(
                    git2::ErrorCode::GenericError,
                    git2::ErrorClass::Reference,
                    format!("list refs failed: {}", e.message),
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
            RefExpect::Any => RefExpectationWire::Any,
            RefExpect::Absent => RefExpectationWire::Absent,
            RefExpect::Is(oid) => RefExpectationWire::Exact(oid.to_string()),
        };
        let update = RefUpdateWire {
            name: name.to_owned(),
            expected,
            new_target: new.map(|o| o.to_string()),
        };
        let client = Arc::clone(&self.client);
        let tenant = self.tenant.clone();
        let repo_id = self.repo_id.clone();
        let epoch = self.lease_epoch;
        let res = self.runtime.block_on(async move {
            client
                .update_refs_raw(&tenant, &repo_id, epoch, vec![update])
                .await
        });
        match res {
            Ok(()) => Ok(()),
            Err(err) if err.code == "ref-conflict" => {
                let actual_is_none = err
                    .data
                    .get("actual")
                    .is_none_or(serde_json::Value::is_null);
                let code = match expect {
                    RefExpect::Absent => git2::ErrorCode::Exists,
                    RefExpect::Is(_) if actual_is_none => git2::ErrorCode::NotFound,
                    RefExpect::Is(_) => git2::ErrorCode::Modified,
                    RefExpect::Any => git2::ErrorCode::NotFound,
                };
                Err(git2::Error::new(
                    code,
                    git2::ErrorClass::Reference,
                    err.message,
                ))
            }
            Err(err) if err.code == "fenced" => Err(git2::Error::new(
                git2::ErrorCode::Locked,
                git2::ErrorClass::Reference,
                format!("fenced: {}", err.message),
            )),
            Err(err) => Err(git2::Error::new(
                git2::ErrorCode::GenericError,
                git2::ErrorClass::Reference,
                err.message,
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
            client: Arc::clone(&self.client),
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
                .client
                .ensure(&self.tenant, self.lease_epoch, req)
                .await?;
            self.remote_urls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(res.repo_id.clone(), req.remote_url.clone());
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
        Box::pin(async { Err(Self::local_disk_refused("ensure_cached_repo")) })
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
        Err(Self::local_disk_refused("provision_worktree"))
    }

    fn provision_cow_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Self::local_disk_refused("provision_cow_checkout"))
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
        Err(Self::local_disk_refused("provision_direct_checkout"))
    }

    fn provision_standalone_direct_checkout(
        &self,
        _source_repo: &Path,
        _checkout_path: &Path,
        _branch: &str,
        _base_ref: Option<&str>,
        _remote: &str,
    ) -> Result<String> {
        Err(Self::local_disk_refused(
            "provision_standalone_direct_checkout",
        ))
    }

    fn upload_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
    ) -> Result<tokio::process::Command> {
        Err(Self::local_disk_refused("upload_pack_session"))
    }

    fn receive_pack_session(
        &self,
        _repository: &Path,
        _remote: &AgentRemote,
        _policy: &ReceiveRefPolicy,
    ) -> Result<tokio::process::Command> {
        Err(Self::local_disk_refused("receive_pack_session"))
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
            let repo_id = Self::require_repo_id(repository)?;
            let mut visible_prefixes = vec![remote.ref_prefix()];
            // A home reads every agent's work of its workspace (matching
            // `intent_git::node_git::scope_args`).
            if remote.is_home() && remote.module_key().is_none() {
                visible_prefixes.push(format!("refs/intent/ws/{}/agents/", remote.workspace_id()));
            }
            let stream = self
                .client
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
            let repo_id = Self::require_repo_id(repository)?;
            let stream = self
                .client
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
            let repo_id = Self::require_repo_id(repository)?;
            let visible_prefixes = vec![
                "refs/remotes/origin/".to_owned(),
                "refs/tags/".to_owned(),
                "refs/heads/".to_owned(),
            ];
            let stream = self
                .client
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
            let Ok(repo_id) = Self::require_repo_id(repository) else {
                return false;
            };
            match self
                .client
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
                    tracing::warn!(%err, repo_id, "cloud forge fetch failed");
                    false
                }
            }
        })
    }

    fn forge_has_refs<'a>(&'a self, repository: &'a Path) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let Ok(repo_id) = Self::require_repo_id(repository) else {
                return false;
            };
            for prefix in ["refs/remotes/origin/", "refs/heads/"] {
                if let Ok(refs) = self
                    .client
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
        // Cloud tenants keep no local mirror worktree on the server.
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
        Err(Self::local_disk_refused("push_to_forge"))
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
                "cloud repository service only supports remote 'origin', got {remote:?}"
            )));
        }
        let repo_id = Self::require_repo_id(worktree)?.to_owned();
        let client = Arc::clone(&self.client);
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
                client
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
                let refs = client
                    .list_refs_raw(&tenant, &repo_id, Some(&remote_ref))
                    .await
                    .map_err(ReposApiError::into_core_error)?;
                match refs.into_iter().find(|r| r.name == remote_ref) {
                    Some(entry) => ExpectedRemoteHeadWire::Exact(entry.target),
                    None => ExpectedRemoteHeadWire::Absent,
                }
            } else {
                ExpectedRemoteHeadWire::Any
            };
            client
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
        let repo_id = Self::require_repo_id(repo_path)?;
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
        // Cloud tenants have no server checkout or index.lock.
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
        let repo_id = Self::require_repo_id(repository)?;
        let prefix = format!("refs/intent/ws/{workspace_id}/");
        let client = Arc::clone(&self.client);
        let tenant = self.tenant.clone();
        let repo_id_owned = repo_id.to_owned();
        let epoch = self.lease_epoch;
        let deleted = self.runtime.block_on(async move {
            client
                .delete_refs_by_prefix(&tenant, &repo_id_owned, epoch, &prefix)
                .await
        })?;
        Ok(usize::try_from(deleted).unwrap_or(usize::MAX))
    }

    fn create_home_push_sink(&self) -> Result<PathBuf> {
        Ok(PathBuf::from(node_git::CLOUD_SINK_PATH))
    }
}
