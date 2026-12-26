//! Internal HTTP/2 mTLS API for `intentd-repos` (A3d design §6.1).
//!
//! Endpoints:
//! - `POST /v1/tenants/{t}/repos:ensure`
//! - `POST /v1/tenants/{t}/repos:importBundle`
//! - `POST /v1/tenants/{t}/repos/{r}:fetch`
//! - `POST /v1/tenants/{t}/repos/{r}:uploadPack` (full-duplex HTTP/2 git stream)
//! - `POST /v1/tenants/{t}/repos/{r}:receivePack` (full-duplex HTTP/2 git stream)
//! - `GET  /v1/tenants/{t}/repos/{r}/refs?prefix=`
//! - `POST /v1/tenants/{t}/repos/{r}/refs:update`
//! - `POST /v1/tenants/{t}/repos/{r}:pushToForge`
//! - `DELETE /v1/tenants/{t}/repos/{r}/refs?prefix=`

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt as _, Full, Limited, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::header::{HeaderMap, HeaderValue, CACHE_CONTROL, CONTENT_TYPE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use intent_git::node_git::{ReceiveRefAllow, ReceiveRefPolicy, MAX_RECEIVE_BYTES};
use intent_object_store::TenantId;
use intent_repo_engine::{ImportRemoteUrl, ValidatedRemoteUrl};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Semaphore};
use zeroize::Zeroizing;

use crate::config::LimitsConfig;
use crate::error::ApiError;
use crate::limits::{check_repo_size, validate_clone_url_with_policy, TenantConcurrencyLimiter};
use crate::metrics::ReposMetrics;
use crate::tls::peer_is_server;

/// Open internal HTTP/2 connections at once.
pub const MAX_CONNECTIONS: usize = 256;
/// TLS handshakes in progress at once.
pub const MAX_HANDSHAKES: usize = 32;
/// Maximum JSON control-plane request body size (1 MiB).
const MAX_JSON_BODY_BYTES: usize = 1024 * 1024;
/// TLS handshake timeout.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// Shutdown drain grace period.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(30);
/// Header carrying JSON parameters for `POST ...:uploadPack`.
pub const UPLOAD_PACK_HEADER: &str = "x-intent-upload-pack";
/// Header carrying JSON parameters for `POST ...:receivePack`.
pub const RECEIVE_PACK_HEADER: &str = "x-intent-receive-pack";
/// Optional header carrying `tenantLeaseEpoch` for `DELETE .../refs`.
pub const TENANT_LEASE_EPOCH_HEADER: &str = "x-intent-tenant-lease-epoch";

/// Response body type supporting both JSON responses and fallible streaming git responses.
pub type ApiBody = BoxBody<Bytes, std::io::Error>;
/// Type-erased async reader for git protocol streams.
pub type BoxAsyncRead = Pin<Box<dyn AsyncRead + Send + Unpin>>;
/// Type-erased async writer for git protocol streams.
pub type BoxAsyncWrite = Pin<Box<dyn AsyncWrite + Send + Unpin>>;

/// Per-call secret token that zeroizes on drop and redacts itself in `Debug`.
#[derive(Clone)]
pub struct SecretToken(Zeroizing<String>);

impl<'de> Deserialize<'de> for SecretToken {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        String::deserialize(deserializer).map(Self::new)
    }
}

impl SecretToken {
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    #[must_use]
    pub fn into_zeroizing(self) -> Zeroizing<String> {
        self.0
    }
}

impl fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Wire JSON body for `POST /v1/tenants/{t}/repos:ensure` before URL policy validation.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EnsureApiWireRequest {
    provider: String,
    host: String,
    owner: String,
    name: String,
    hub_key: String,
    remote_url: String,
    #[serde(default)]
    reported_size_bytes: Option<u64>,
    tenant_lease_epoch: i64,
    #[serde(default)]
    token: Option<SecretToken>,
}

/// Validated request for [`ReposBackend::ensure`].
#[derive(Debug)]
pub struct EnsureApiRequest {
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: ValidatedRemoteUrl,
    /// Optional repository size reported by the forge (bytes) for the 5 GiB check.
    pub reported_size_bytes: Option<u64>,
    pub tenant_lease_epoch: i64,
    pub token: Option<SecretToken>,
}

/// Response body for `POST /v1/tenants/{t}/repos:ensure`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnsureApiResponse {
    pub repo_id: String,
    pub default_branch: Option<String>,
    pub bytes: i64,
    pub created: bool,
}

/// Wire JSON metadata frame for `POST /v1/tenants/{t}/repos:importBundle`
/// before URL policy validation.
///
/// Request body framing: `[u32 BE json_len][JSON][raw git/repo.bundle bytes]`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImportBundleApiWireRequest {
    provider: String,
    host: String,
    owner: String,
    name: String,
    hub_key: String,
    #[serde(default)]
    remote_url: String,
    #[serde(default)]
    default_branch: Option<String>,
    workspace_id: String,
    workspace_branch: String,
    workspace_head_sha: String,
    #[serde(default)]
    workspace_wip_commit_sha: Option<String>,
    #[serde(default)]
    base_ref: Option<String>,
    #[serde(default)]
    base_sha: Option<String>,
    #[serde(default)]
    tracking_refs: Vec<RefEntry>,
    tenant_lease_epoch: i64,
}

/// Validated request for [`ReposBackend::import_bundle`].
#[derive(Debug, Clone)]
pub struct ImportBundleApiRequest {
    pub provider: String,
    pub host: String,
    pub owner: String,
    pub name: String,
    pub hub_key: String,
    pub remote_url: ImportRemoteUrl,
    pub default_branch: Option<String>,
    pub workspace_id: String,
    pub workspace_branch: String,
    pub workspace_head_sha: String,
    pub workspace_wip_commit_sha: Option<String>,
    pub base_ref: Option<String>,
    pub base_sha: Option<String>,
    pub tracking_refs: Vec<RefEntry>,
    pub tenant_lease_epoch: i64,
}

/// Response body for `POST /v1/tenants/{t}/repos:importBundle`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportBundleApiResponse {
    pub repo_id: String,
    pub default_branch: Option<String>,
    pub bytes: i64,
    pub created: bool,
    pub refs_updated: usize,
    pub head_sha: String,
}

/// Request body for `POST /v1/tenants/{t}/repos/{r}:fetch`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchApiRequest {
    #[serde(default)]
    pub refspecs: Vec<String>,
    pub tenant_lease_epoch: i64,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub token: Option<SecretToken>,
}

/// Response body for `POST /v1/tenants/{t}/repos/{r}:fetch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchApiResponse {
    pub coalesced: bool,
    pub pack_sha: Option<String>,
    pub refs_updated: usize,
}

/// JSON header payload for `POST /v1/tenants/{t}/repos/{r}:uploadPack`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadPackHeader {
    #[serde(default)]
    pub visible_prefixes: Vec<String>,
    #[serde(default)]
    pub visible_refs: Vec<String>,
}

/// Wire representation of [`ReceiveRefAllow`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ReceiveRefAllowDto {
    Standard,
    PinsOnly,
    Orphaned {
        #[serde(rename = "orphanedAt")]
        orphaned_at: String,
    },
}

/// Wire representation of [`ReceiveRefPolicy`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiveRefPolicyDto {
    pub prefix: String,
    pub allow: ReceiveRefAllowDto,
    #[serde(default)]
    pub pin_rewritten: bool,
    #[serde(default = "default_max_receive_bytes")]
    pub max_receive_bytes: u64,
}

const fn default_max_receive_bytes() -> u64 {
    MAX_RECEIVE_BYTES
}

impl ReceiveRefPolicyDto {
    /// Convert to `intent_git::node_git::ReceiveRefPolicy`, clamping `max_receive_bytes`
    /// to at most [`MAX_RECEIVE_BYTES`].
    #[must_use]
    pub fn into_policy(self) -> ReceiveRefPolicy {
        let allow = match self.allow {
            ReceiveRefAllowDto::Standard => ReceiveRefAllow::Standard,
            ReceiveRefAllowDto::PinsOnly => ReceiveRefAllow::PinsOnly,
            ReceiveRefAllowDto::Orphaned { orphaned_at } => {
                ReceiveRefAllow::Orphaned { orphaned_at }
            }
        };
        ReceiveRefPolicy {
            prefix: self.prefix,
            allow,
            pin_rewritten: self.pin_rewritten,
            max_receive_bytes: self.max_receive_bytes.min(MAX_RECEIVE_BYTES),
        }
    }
}

/// JSON header payload for `POST /v1/tenants/{t}/repos/{r}:receivePack`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceivePackHeader {
    pub tenant_lease_epoch: i64,
    pub policy: ReceiveRefPolicyDto,
}

/// One ref entry returned by `GET /v1/tenants/{t}/repos/{r}/refs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RefEntry {
    pub name: String,
    pub target: String,
}

/// Precondition on one ref inside `POST .../refs:update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "camelCase")]
pub enum RefExpectationDto {
    Absent,
    Exact(String),
    Any,
}

/// One ref update inside `POST .../refs:update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RefUpdateDto {
    pub name: String,
    pub expected: RefExpectationDto,
    /// `Some(target)` creates/updates; `None` deletes.
    #[serde(rename = "new", default)]
    pub new_target: Option<String>,
}

/// Request body for `POST /v1/tenants/{t}/repos/{r}/refs:update`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRefsRequest {
    pub tenant_lease_epoch: i64,
    pub updates: Vec<RefUpdateDto>,
}

/// Expected remote head precondition for `POST ...:pushToForge`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "camelCase")]
pub enum ExpectedRemoteHeadDto {
    Absent,
    Exact(String),
    Any,
}

/// Request body for `POST /v1/tenants/{t}/repos/{r}:pushToForge`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushToForgeApiRequest {
    pub branch: String,
    pub from_ref_or_commit: String,
    pub expected_remote_head: ExpectedRemoteHeadDto,
    #[serde(default)]
    pub token: Option<SecretToken>,
}

/// Response body for `POST /v1/tenants/{t}/repos/{r}:pushToForge`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushToForgeApiResponse {
    pub commit_oid: String,
    pub branch: String,
}

/// Optional JSON body for `DELETE /v1/tenants/{t}/repos/{r}/refs?prefix=`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteRefsBody {
    tenant_lease_epoch: i64,
}

/// Storage and git-engine backend behind the HTTP/2 API.
#[async_trait]
pub trait ReposBackend: Send + Sync + 'static {
    async fn ensure(
        &self,
        tenant: &TenantId,
        req: EnsureApiRequest,
    ) -> Result<EnsureApiResponse, ApiError>;

    async fn import_bundle(
        &self,
        tenant: &TenantId,
        req: ImportBundleApiRequest,
        bundle_path: &Path,
    ) -> Result<ImportBundleApiResponse, ApiError>;

    async fn fetch(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: FetchApiRequest,
    ) -> Result<FetchApiResponse, ApiError>;

    /// Verify `(tenant, repo_id)` exists in `tenant`'s scope; returns `ApiError::NotFound` otherwise.
    async fn verify_repo_access(&self, tenant: &TenantId, repo_id: &str) -> Result<(), ApiError>;

    async fn upload_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: UploadPackHeader,
        stdin: BoxAsyncRead,
        stdout: BoxAsyncWrite,
    ) -> Result<(), ApiError>;

    async fn receive_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: ReceivePackHeader,
        stdin: BoxAsyncRead,
        stdout: BoxAsyncWrite,
    ) -> Result<(), ApiError>;

    async fn list_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<RefEntry>, ApiError>;

    async fn update_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: UpdateRefsRequest,
    ) -> Result<(), ApiError>;

    async fn push_to_forge(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: PushToForgeApiRequest,
    ) -> Result<PushToForgeApiResponse, ApiError>;

    async fn delete_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: i64,
    ) -> Result<u64, ApiError>;

    async fn ready(&self) -> Result<(), ApiError>;
}

/// Shared state for the internal HTTP/2 API listener.
pub struct ReposApiState {
    pub backend: Arc<dyn ReposBackend>,
    pub limits: LimitsConfig,
    pub concurrency: Arc<TenantConcurrencyLimiter>,
    pub metrics: Arc<ReposMetrics>,
    /// Test-only escape hatch allowing `file://` URLs when explicitly enabled.
    pub allow_file_urls_for_tests: bool,
    /// Optional per-tenant egress policy resolver (enforces empty allowlist
    /// for `TenantKind::Cloud` tenants even when `INTENTD_EGRESS_ALLOWLIST` is set).
    pub tenant_egress_policy: Option<intent_repo_engine::TenantEgressPolicyResolver>,
}

impl ReposApiState {
    #[must_use]
    pub fn new(
        backend: Arc<dyn ReposBackend>,
        limits: LimitsConfig,
        metrics: Arc<ReposMetrics>,
    ) -> Self {
        let concurrency = Arc::new(TenantConcurrencyLimiter::new(
            limits.max_concurrent_per_tenant,
            limits.busy_wait,
        ));
        Self {
            backend,
            limits,
            concurrency,
            metrics,
            allow_file_urls_for_tests: false,
            tenant_egress_policy: None,
        }
    }

    /// Install a per-tenant egress policy resolver.
    #[must_use]
    pub fn with_tenant_egress_policy(
        mut self,
        resolver: intent_repo_engine::TenantEgressPolicyResolver,
    ) -> Self {
        self.tenant_egress_policy = Some(resolver);
        self
    }

    async fn egress_policy_for(&self, tenant: &TenantId) -> intent_git::egress_proxy::EgressPolicy {
        match &self.tenant_egress_policy {
            Some(resolver) => resolver(tenant).await,
            None => intent_git::egress_proxy::EgressPolicy::restricted_with_allowlist(
                self.limits.egress_allowlist.clone(),
            ),
        }
    }

    async fn parse_remote_url(
        &self,
        tenant: &TenantId,
        raw: &str,
    ) -> Result<ValidatedRemoteUrl, ApiError> {
        if self.allow_file_urls_for_tests && raw.starts_with("file://") {
            return ValidatedRemoteUrl::parse_file_for_tests(raw)
                .map_err(|e| ApiError::CloudManaged(e.to_string()));
        }
        let policy = self.egress_policy_for(tenant).await;
        validate_clone_url_with_policy(raw, &self.limits.allowed_forge_hosts, &policy)
    }

    async fn parse_import_remote_url(
        &self,
        tenant: &TenantId,
        raw: &str,
    ) -> Result<ImportRemoteUrl, ApiError> {
        if raw.is_empty() {
            return Ok(ImportRemoteUrl::LocalOnly);
        }
        self.parse_remote_url(tenant, raw)
            .await
            .map(ImportRemoteUrl::Remote)
    }
}

/// Serve the internal HTTP/2 mTLS API on `listener` until `shutdown`.
pub async fn serve_internal_h2(
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    state: Arc<ReposApiState>,
    shutdown: impl Future<Output = ()>,
) {
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let handshakes = Arc::new(Semaphore::new(MAX_HANDSHAKES));
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let mut tasks = tokio::task::JoinSet::new();
    tokio::pin!(shutdown);

    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(error) => {
                    tracing::warn!(%error, "repos internal accept failed");
                    // timing-guard: prevents tight spin on transient accept error.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
            Some(_) = tasks.join_next(), if !tasks.is_empty() => continue,
            () = &mut shutdown => break,
        };

        let Ok(handshake_permit) = Arc::clone(&handshakes).try_acquire_owned() else {
            tracing::debug!("repos internal handshakes full; closing connection");
            continue;
        };
        let (acceptor, state, connections, mut stopping) = (
            acceptor.clone(),
            Arc::clone(&state),
            Arc::clone(&connections),
            stopping.clone(),
        );
        tasks.spawn(async move {
            let accepted = tokio::select! {
                res = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)) => res,
                () = wait_stopped(&mut stopping) => return,
            };
            drop(handshake_permit);
            let tls_stream = match accepted {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => {
                    state.metrics.record_tls_rejected();
                    tracing::debug!(%error, "repos internal mTLS handshake refused");
                    return;
                }
                Err(_) => {
                    state.metrics.record_tls_rejected();
                    return;
                }
            };
            // Defense in depth: re-verify the verified client cert carries urn:intent:peer:server.
            let is_server = tls_stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .is_some_and(|leaf| peer_is_server(leaf.as_ref()));
            if !is_server {
                state.metrics.record_tls_rejected();
                return;
            }
            let Ok(_conn_permit) = connections.try_acquire_owned() else {
                tracing::debug!("repos internal connections full; closing connection");
                return;
            };

            let handler = hyper::service::service_fn(move |req| {
                let state = Arc::clone(&state);
                async move { Ok::<_, Infallible>(handle_request(state, req).await) }
            });
            let builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
            let conn = builder.serve_connection(TokioIo::new(tls_stream), handler);
            tokio::pin!(conn);
            let ended = tokio::select! {
                ended = conn.as_mut() => ended,
                () = wait_stopped(&mut stopping) => {
                    conn.as_mut().graceful_shutdown();
                    conn.await
                }
            };
            if let Err(error) = ended {
                tracing::debug!(%error, "repos internal HTTP/2 connection ended");
            }
        });
    }

    drop(listener);
    stop.send_replace(true);
    let drained = tokio::time::timeout(SHUTDOWN_GRACE, async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        tracing::warn!("repos internal shutdown grace over; dropping open connections");
        tasks.shutdown().await;
    }
}

async fn wait_stopped(stopping: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = stopping.wait_for(|s| *s).await;
}

/// Dispatch one internal API request.
pub async fn handle_request(
    state: Arc<ReposApiState>,
    req: Request<Incoming>,
) -> Response<ApiBody> {
    let response = match dispatch(Arc::clone(&state), req).await {
        Ok(resp) => resp,
        Err(err) => {
            record_error_metrics(&state.metrics, &err);
            error_response(&err)
        }
    };
    state.metrics.record_status(response.status().as_u16());
    let mut response = response;
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn record_error_metrics(metrics: &ReposMetrics, err: &ApiError) {
    match err {
        ApiError::RepositoryBusy { .. } => metrics.record_busy(),
        ApiError::RepositoryQuota { .. } | ApiError::RepositoryTooLarge { .. } => {
            metrics.record_quota();
        }
        ApiError::Fenced(_) => metrics.record_fenced(),
        _ => {}
    }
}

async fn dispatch(
    state: Arc<ReposApiState>,
    req: Request<Incoming>,
) -> Result<Response<ApiBody>, ApiError> {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path();
    let query = parts.uri.query().unwrap_or_default();
    let segments: Vec<&str> = path.strip_prefix('/').unwrap_or("").split('/').collect();

    match (&parts.method, segments.as_slice()) {
        (&Method::POST, ["v1", "tenants", raw_tenant, "repos:ensure"]) => {
            let tenant = parse_tenant(raw_tenant)?;
            let wire: EnsureApiWireRequest = read_json_body(body).await?;
            if let Some(size) = wire.reported_size_bytes {
                check_repo_size(size, state.limits.max_repo_bytes)?;
            }
            let remote_url = state.parse_remote_url(&tenant, &wire.remote_url).await?;
            let payload = EnsureApiRequest {
                provider: wire.provider,
                host: wire.host,
                owner: wire.owner,
                name: wire.name,
                hub_key: wire.hub_key,
                remote_url,
                reported_size_bytes: wire.reported_size_bytes,
                tenant_lease_epoch: wire.tenant_lease_epoch,
                token: wire.token,
            };
            let _slot = state.concurrency.acquire(tenant.as_str()).await?;
            let _active = state.metrics.track_active_op();
            let result = state.backend.ensure(&tenant, payload).await?;
            Ok(json_response(StatusCode::OK, &result))
        }
        (&Method::POST, ["v1", "tenants", raw_tenant, "repos:importBundle"]) => {
            let tenant = parse_tenant(raw_tenant)?;
            let _slot = state.concurrency.acquire(tenant.as_str()).await?;
            let _active = state.metrics.track_active_op();
            let (wire, bundle_file) =
                read_import_bundle_body(body, state.limits.max_repo_bytes).await?;
            let remote_url = state
                .parse_import_remote_url(&tenant, &wire.remote_url)
                .await?;
            let payload = ImportBundleApiRequest {
                provider: wire.provider,
                host: wire.host,
                owner: wire.owner,
                name: wire.name,
                hub_key: wire.hub_key,
                remote_url,
                default_branch: wire.default_branch,
                workspace_id: wire.workspace_id,
                workspace_branch: wire.workspace_branch,
                workspace_head_sha: wire.workspace_head_sha,
                workspace_wip_commit_sha: wire.workspace_wip_commit_sha,
                base_ref: wire.base_ref,
                base_sha: wire.base_sha,
                tracking_refs: wire.tracking_refs,
                tenant_lease_epoch: wire.tenant_lease_epoch,
            };
            let result = state
                .backend
                .import_bundle(&tenant, payload, bundle_file.path())
                .await?;
            Ok(json_response(StatusCode::OK, &result))
        }
        (&Method::POST, ["v1", "tenants", raw_tenant, "repos", action]) => {
            let tenant = parse_tenant(raw_tenant)?;
            if let Some(repo_id) = action.strip_suffix(":fetch") {
                validate_repo_id(repo_id)?;
                let payload: FetchApiRequest = read_json_body(body).await?;
                let _slot = state.concurrency.acquire(tenant.as_str()).await?;
                let _active = state.metrics.track_active_op();
                let result = state.backend.fetch(&tenant, repo_id, payload).await?;
                Ok(json_response(StatusCode::OK, &result))
            } else if let Some(repo_id) = action.strip_suffix(":uploadPack") {
                validate_repo_id(repo_id)?;
                let repo_id = repo_id.to_owned();
                let header: UploadPackHeader =
                    parse_json_header(&parts.headers, UPLOAD_PACK_HEADER)?;
                state.backend.verify_repo_access(&tenant, &repo_id).await?;
                let slot = state.concurrency.acquire(tenant.as_str()).await?;
                Ok(spawn_git_stream(
                    Arc::clone(&state),
                    slot,
                    body,
                    move |backend, stdin, stdout| async move {
                        backend
                            .upload_pack(&tenant, &repo_id, header, stdin, stdout)
                            .await
                    },
                ))
            } else if let Some(repo_id) = action.strip_suffix(":receivePack") {
                validate_repo_id(repo_id)?;
                let repo_id = repo_id.to_owned();
                let header: ReceivePackHeader =
                    parse_json_header(&parts.headers, RECEIVE_PACK_HEADER)?;
                validate_receive_policy_prefix(&header.policy.prefix)?;
                state.backend.verify_repo_access(&tenant, &repo_id).await?;
                let slot = state.concurrency.acquire(tenant.as_str()).await?;
                Ok(spawn_git_stream(
                    Arc::clone(&state),
                    slot,
                    body,
                    move |backend, stdin, stdout| async move {
                        backend
                            .receive_pack(&tenant, &repo_id, header, stdin, stdout)
                            .await
                    },
                ))
            } else if let Some(repo_id) = action.strip_suffix(":pushToForge") {
                validate_repo_id(repo_id)?;
                let payload: PushToForgeApiRequest = read_json_body(body).await?;
                let _slot = state.concurrency.acquire(tenant.as_str()).await?;
                let _active = state.metrics.track_active_op();
                let result = state
                    .backend
                    .push_to_forge(&tenant, repo_id, payload)
                    .await?;
                Ok(json_response(StatusCode::OK, &result))
            } else {
                Err(ApiError::NotFound(format!("unknown endpoint: {path}")))
            }
        }
        (&Method::GET, ["v1", "tenants", raw_tenant, "repos", repo_id, "refs"]) => {
            let tenant = parse_tenant(raw_tenant)?;
            validate_repo_id(repo_id)?;
            let prefix = query_param(query, "prefix");
            let refs = state
                .backend
                .list_refs(&tenant, repo_id, prefix.as_deref())
                .await?;
            Ok(json_response(StatusCode::OK, &json!({ "refs": refs })))
        }
        (&Method::POST, ["v1", "tenants", raw_tenant, "repos", repo_id, "refs:update"]) => {
            let tenant = parse_tenant(raw_tenant)?;
            validate_repo_id(repo_id)?;
            let payload: UpdateRefsRequest = read_json_body(body).await?;
            state.backend.update_refs(&tenant, repo_id, payload).await?;
            Ok(json_response(StatusCode::OK, &json!({ "applied": true })))
        }
        (&Method::DELETE, ["v1", "tenants", raw_tenant, "repos", repo_id, "refs"]) => {
            let tenant = parse_tenant(raw_tenant)?;
            validate_repo_id(repo_id)?;
            let prefix = query_param(query, "prefix")
                .filter(|p| !p.is_empty())
                .ok_or_else(|| {
                    ApiError::InvalidInput("query parameter 'prefix' is required".into())
                })?;
            let epoch = parse_delete_lease_epoch(query, &parts.headers, body).await?;
            let deleted = state
                .backend
                .delete_refs_by_prefix(&tenant, repo_id, &prefix, epoch)
                .await?;
            Ok(json_response(
                StatusCode::OK,
                &json!({ "deleted": deleted }),
            ))
        }
        _ => Err(ApiError::NotFound(format!("unknown endpoint: {path}"))),
    }
}

fn spawn_git_stream<F, Fut>(
    state: Arc<ReposApiState>,
    slot: crate::limits::TenantSlotGuard,
    mut req_body: Incoming,
    run_op: F,
) -> Response<ApiBody>
where
    F: FnOnce(Arc<dyn ReposBackend>, BoxAsyncRead, BoxAsyncWrite) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), ApiError>> + Send + 'static,
{
    let (stdin_client, stdin_server) = tokio::io::duplex(64 * 1024);
    let (stdout_server, mut stdout_client) = tokio::io::duplex(64 * 1024);
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(16);

    // Pump incoming HTTP/2 request body frames into git stdin.
    tokio::spawn(async move {
        let mut writer = stdin_client;
        while let Some(frame_res) = req_body.frame().await {
            match frame_res {
                Ok(frame) => {
                    if let Ok(data) = frame.into_data() {
                        if !data.is_empty() && writer.write_all(&data).await.is_err() {
                            break;
                        }
                    }
                }
                Err(_) => break,
            }
        }
        let _ = writer.shutdown().await;
    });

    // Pump git stdout into the outgoing HTTP/2 response body stream.
    let stdout_tx = tx.clone();
    let stdout_pump = tokio::spawn(async move {
        let mut buf = vec![0u8; 32 * 1024];
        loop {
            match stdout_client.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if stdout_tx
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

    // Execute the git engine operation while holding the concurrency slot and
    // active-op gauge. On failure, send an I/O error into the response stream
    // so hyper resets the HTTP/2 stream instead of delivering a silent 200 EOF.
    tokio::spawn(async move {
        let _slot = slot;
        let _active = state.metrics.track_active_op();
        let outcome = run_op(
            Arc::clone(&state.backend),
            Box::pin(stdin_server),
            Box::pin(stdout_server),
        )
        .await;
        // Ensure all buffered stdout bytes are forwarded before closing or aborting.
        let _ = stdout_pump.await;
        if let Err(err) = outcome {
            record_error_metrics(&state.metrics, &err);
            tracing::warn!(code = err.code(), %err, "streaming git operation failed");
            let _ = tx
                .send(Err(std::io::Error::other(format!("{}: {err}", err.code()))))
                .await;
        }
    });

    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    let body = StreamBody::new(stream).boxed();
    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    resp
}

fn validate_receive_policy_prefix(prefix: &str) -> Result<(), ApiError> {
    if !prefix.starts_with("refs/intent/ws/")
        || !prefix.ends_with('/')
        || prefix.contains("..")
        || prefix.bytes().any(|b| b.is_ascii_control() || b == b' ')
    {
        return Err(ApiError::InvalidInput(format!(
            "invalid receive policy prefix: {prefix:?}"
        )));
    }
    Ok(())
}

fn parse_tenant(raw: &str) -> Result<TenantId, ApiError> {
    if raw == "." || raw == ".." {
        return Err(ApiError::InvalidInput(format!(
            "invalid tenant id: {raw:?}"
        )));
    }
    TenantId::from_postgres_tenant(raw)
        .map_err(|e| ApiError::InvalidInput(format!("invalid tenant id: {e}")))
}

fn validate_repo_id(repo_id: &str) -> Result<(), ApiError> {
    if repo_id.is_empty()
        || repo_id.len() > 128
        || repo_id.contains('/')
        || repo_id.contains("..")
        || !repo_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(ApiError::InvalidInput(format!(
            "invalid repo id: {repo_id}"
        )));
    }
    Ok(())
}

fn query_param(query: &str, name: &str) -> Option<String> {
    url::form_urlencoded::parse(query.as_bytes())
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

async fn parse_delete_lease_epoch(
    query: &str,
    headers: &HeaderMap,
    body: Incoming,
) -> Result<i64, ApiError> {
    if let Some(raw) = query_param(query, "tenantLeaseEpoch") {
        return raw.parse::<i64>().map_err(|e| {
            ApiError::InvalidInput(format!("invalid tenantLeaseEpoch query param: {e}"))
        });
    }
    if let Some(val) = headers.get(TENANT_LEASE_EPOCH_HEADER) {
        let s = val.to_str().map_err(|e| {
            ApiError::InvalidInput(format!("invalid {TENANT_LEASE_EPOCH_HEADER} header: {e}"))
        })?;
        return s.trim().parse::<i64>().map_err(|e| {
            ApiError::InvalidInput(format!("invalid {TENANT_LEASE_EPOCH_HEADER} value: {e}"))
        });
    }
    let collected = Limited::new(body, MAX_JSON_BODY_BYTES)
        .collect()
        .await
        .map_err(|e| ApiError::InvalidInput(format!("read request body: {e}")))?
        .to_bytes();
    if collected.is_empty() {
        return Err(ApiError::InvalidInput(
            "tenantLeaseEpoch is required (query param, header, or JSON body)".into(),
        ));
    }
    let parsed: DeleteRefsBody = serde_json::from_slice(&collected)
        .map_err(|e| ApiError::InvalidInput(format!("invalid JSON body: {e}")))?;
    Ok(parsed.tenant_lease_epoch)
}

fn parse_json_header<T: serde::de::DeserializeOwned>(
    headers: &HeaderMap,
    name: &str,
) -> Result<T, ApiError> {
    let val = headers
        .get(name)
        .ok_or_else(|| ApiError::InvalidInput(format!("missing required header '{name}'")))?;
    let text = val
        .to_str()
        .map_err(|e| ApiError::InvalidInput(format!("header '{name}' is not UTF-8: {e}")))?;
    serde_json::from_str(text)
        .map_err(|e| ApiError::InvalidInput(format!("invalid JSON in header '{name}': {e}")))
}

async fn read_import_bundle_body(
    mut body: Incoming,
    max_bundle_bytes: u64,
) -> Result<(ImportBundleApiWireRequest, tempfile::NamedTempFile), ApiError> {
    let mut len_buf = Vec::with_capacity(4);
    let mut json_len: Option<usize> = None;
    let mut json_buf: Vec<u8> = Vec::new();
    let mut bundle_file: Option<(tempfile::NamedTempFile, tokio::fs::File)> = None;
    let mut bundle_written: u64 = 0;

    while let Some(frame_res) = body.frame().await {
        let frame = frame_res
            .map_err(|e| ApiError::InvalidInput(format!("read importBundle body: {e}")))?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let mut slice = data.as_ref();
        while !slice.is_empty() {
            if json_len.is_none() {
                let need = 4 - len_buf.len();
                let take = need.min(slice.len());
                len_buf.extend_from_slice(&slice[..take]);
                slice = &slice[take..];
                if len_buf.len() == 4 {
                    let declared =
                        u32::from_be_bytes([len_buf[0], len_buf[1], len_buf[2], len_buf[3]])
                            as usize;
                    if declared == 0 || declared > MAX_JSON_BODY_BYTES {
                        return Err(ApiError::InvalidInput(format!(
                            "importBundle metadata frame length {declared} is out of range (1..={MAX_JSON_BODY_BYTES})"
                        )));
                    }
                    json_len = Some(declared);
                    json_buf = Vec::with_capacity(declared);
                }
                continue;
            }
            let target_len = json_len.expect("json_len set");
            if json_buf.len() < target_len {
                let need = target_len - json_buf.len();
                let take = need.min(slice.len());
                json_buf.extend_from_slice(&slice[..take]);
                slice = &slice[take..];
                continue;
            }
            let next_total = bundle_written.saturating_add(slice.len() as u64);
            if next_total > max_bundle_bytes {
                return Err(ApiError::RepositoryTooLarge {
                    size_bytes: next_total,
                    limit_bytes: max_bundle_bytes,
                });
            }
            let (_, writer) = if let Some(pair) = &mut bundle_file {
                pair
            } else {
                let tmp = tempfile::NamedTempFile::new().map_err(|e| {
                    ApiError::Internal(format!("create importBundle temp file: {e}"))
                })?;
                let reopened = tmp.reopen().map_err(|e| {
                    ApiError::Internal(format!("reopen importBundle temp file: {e}"))
                })?;
                bundle_file.insert((tmp, tokio::fs::File::from_std(reopened)))
            };
            writer
                .write_all(slice)
                .await
                .map_err(|e| ApiError::Internal(format!("write importBundle temp file: {e}")))?;
            bundle_written = next_total;
            slice = &[];
        }
    }

    let Some(target_len) = json_len else {
        return Err(ApiError::InvalidInput(
            "importBundle body ended before 4-byte metadata length prefix".into(),
        ));
    };
    if json_buf.len() != target_len {
        return Err(ApiError::InvalidInput(format!(
            "importBundle metadata frame truncated: got {} of {target_len} bytes",
            json_buf.len()
        )));
    }
    let payload: ImportBundleApiWireRequest = serde_json::from_slice(&json_buf)
        .map_err(|e| ApiError::InvalidInput(format!("invalid importBundle metadata JSON: {e}")))?;
    let Some((tmp, mut writer)) = bundle_file else {
        return Err(ApiError::InvalidInput(
            "importBundle body carries no git bundle bytes".into(),
        ));
    };
    if bundle_written == 0 {
        return Err(ApiError::InvalidInput(
            "importBundle body carries no git bundle bytes".into(),
        ));
    }
    writer
        .flush()
        .await
        .map_err(|e| ApiError::Internal(format!("flush importBundle temp file: {e}")))?;
    drop(writer);
    Ok((payload, tmp))
}

async fn read_json_body<T: serde::de::DeserializeOwned>(body: Incoming) -> Result<T, ApiError> {
    let bytes = Limited::new(body, MAX_JSON_BODY_BYTES)
        .collect()
        .await
        .map_err(|e| ApiError::InvalidInput(format!("read request body: {e}")))?
        .to_bytes();
    serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::InvalidInput(format!("invalid JSON body: {e}")))
}

fn json_response(status: StatusCode, value: &impl Serialize) -> Response<ApiBody> {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let mut resp = Response::new(
        Full::new(Bytes::from(bytes))
            .map_err(|never| match never {})
            .boxed(),
    );
    *resp.status_mut() = status;
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    resp
}

fn error_response(err: &ApiError) -> Response<ApiBody> {
    if matches!(err, ApiError::Internal(_)) {
        tracing::error!(%err, "internal repos API error");
    }
    json_response(err.status_code(), &err.to_json_body())
}
