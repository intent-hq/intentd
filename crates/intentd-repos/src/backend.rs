//! [`ReposBackend`] implementation backed by [`intent_repo_engine::RepoEngine`]
//! and [`intent_object_store::ObjectStore`].

use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use intent_object_store::{ObjectStore, TenantId, TenantStore};
use intent_repo_engine::{
    EngineError, EnsureRequest, ExpectedRemoteHead, FetchRequest, ImportBundleRequest,
    PushToForgeRequest, QuotaKind, ReceivePackRequest, RefExpectation, RefName, RefStore,
    RefUpdate, RefUpdateOutcome, RepoEngine, UploadPackRequest, ValidatedRemoteUrl,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::api::{
    BoxAsyncRead, BoxAsyncWrite, EnsureApiRequest, EnsureApiResponse, ExpectedRemoteHeadDto,
    FetchApiRequest, FetchApiResponse, ImportBundleApiRequest, ImportBundleApiResponse,
    PushToForgeApiRequest, PushToForgeApiResponse, ReceivePackHeader, RefEntry, RefExpectationDto,
    ReposBackend, UpdateRefsRequest, UploadPackHeader,
};
use crate::config::LimitsConfig;
use crate::error::{ApiError, ForgeOperation, QuotaLimitKind};
use crate::limits::validate_clone_url_with_policy;

/// Combines a separate reader and writer into one bidirectional `AsyncRead + AsyncWrite`
/// stream for [`RepoEngine::upload_pack`] and [`RepoEngine::receive_pack`].
struct SplitStream {
    reader: BoxAsyncRead,
    writer: BoxAsyncWrite,
}

impl AsyncRead for SplitStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.reader).poll_read(cx, buf)
    }
}

impl AsyncWrite for SplitStream {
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

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}

/// Optional async readiness probe (e.g., Postgres `SELECT 1`).
pub type BackendReadyCheck = Arc<
    dyn Fn() -> Pin<Box<dyn std::future::Future<Output = Result<(), ApiError>> + Send>>
        + Send
        + Sync,
>;

/// Production [`ReposBackend`] wiring [`RepoEngine`] and [`ObjectStore`].
pub struct EngineBackend<R: RefStore> {
    engine: Arc<RepoEngine<R>>,
    object_store: Arc<dyn ObjectStore>,
    limits: LimitsConfig,
    ready_check: Option<BackendReadyCheck>,
}

impl<R: RefStore> EngineBackend<R> {
    #[must_use]
    pub fn new(
        engine: Arc<RepoEngine<R>>,
        object_store: Arc<dyn ObjectStore>,
        limits: LimitsConfig,
        ready_check: Option<BackendReadyCheck>,
    ) -> Self {
        Self {
            engine,
            object_store,
            limits,
            ready_check,
        }
    }

    fn tenant_store(&self, tenant: &TenantId) -> TenantStore {
        TenantStore::new(Arc::clone(&self.object_store), tenant.clone())
    }

    async fn parse_stored_remote_url(
        &self,
        tenant: &TenantId,
        raw: &str,
    ) -> Result<ValidatedRemoteUrl, ApiError>
    where
        R: 'static,
    {
        if raw.is_empty() {
            return Err(ApiError::InvalidInput(
                "repository has no remote URL".into(),
            ));
        }
        if self.engine.allows_file_protocol_for_tests() && raw.starts_with("file://") {
            return ValidatedRemoteUrl::parse_file_for_tests(raw)
                .map_err(|e| ApiError::CloudManaged(e.to_string()));
        }
        let policy = self.engine.egress_policy_for(tenant).await;
        validate_clone_url_with_policy(raw, &self.limits.allowed_forge_hosts, &policy)
    }

    fn map_engine_error(&self, err: EngineError, forge_op: Option<ForgeOperation>) -> ApiError {
        match err {
            EngineError::NotFound(m) => ApiError::NotFound(m),
            EngineError::Fenced(m) => ApiError::Fenced(m),
            EngineError::LeaseLost(m) => ApiError::Internal(format!("lease lost: {m}")),
            EngineError::QuotaExceeded { kind, current } => match kind {
                QuotaKind::Count => ApiError::RepositoryQuota {
                    limit: QuotaLimitKind::Count,
                    current,
                    max: self.limits.max_repos_per_tenant,
                },
                QuotaKind::Bytes => ApiError::RepositoryQuota {
                    limit: QuotaLimitKind::Bytes,
                    current,
                    max: self.limits.max_tenant_bytes,
                },
            },
            EngineError::RefConflict(c) => ApiError::RefConflict {
                name: c.name,
                expected: match c.expected {
                    RefExpectation::Exact(v) => Some(v),
                    RefExpectation::Absent | RefExpectation::Any => None,
                },
                actual: c.actual,
            },
            EngineError::PolicyRefused { ref_name, reason } => {
                ApiError::InvalidInput(format!("ref policy refused {ref_name}: {reason}"))
            }
            EngineError::CloneTimeout(_) => ApiError::RepositoryCloneTimeout {
                timeout_seconds: self.limits.clone_timeout.as_secs(),
            },
            EngineError::ForgeTimeout(_) => ApiError::RepositoryTimeout {
                operation: forge_op.unwrap_or(ForgeOperation::Fetch),
                timeout_seconds: self.limits.forge_timeout.as_secs(),
            },
            EngineError::InvalidInput(m) => ApiError::InvalidInput(m),
            EngineError::ObjectStore(e) => ApiError::RepositoryUnavailable(e.to_string()),
            EngineError::GitFailed(m) => ApiError::Internal(format!("git failed: {m}")),
            EngineError::Io(e) => ApiError::Internal(format!("io: {e}")),
            EngineError::Internal(m) => ApiError::Internal(m),
        }
    }
}

#[async_trait]
impl<R: RefStore + 'static> ReposBackend for EngineBackend<R> {
    async fn ensure(
        &self,
        tenant: &TenantId,
        req: EnsureApiRequest,
    ) -> Result<EnsureApiResponse, ApiError> {
        let store = self.tenant_store(tenant);
        let token = req.token.map(crate::api::SecretToken::into_zeroizing);
        let engine_req = EnsureRequest {
            provider: req.provider,
            host: req.host,
            owner: req.owner,
            name: req.name,
            hub_key: req.hub_key,
            remote_url: req.remote_url,
            tenant_lease_epoch: req.tenant_lease_epoch,
        };
        let res = self
            .engine
            .ensure(&store, engine_req, token)
            .await
            .map_err(|e| self.map_engine_error(e, None))?;
        Ok(EnsureApiResponse {
            repo_id: res.repo_id,
            default_branch: res.default_branch,
            bytes: res.bytes,
            created: res.created,
        })
    }

    async fn import_bundle(
        &self,
        tenant: &TenantId,
        req: ImportBundleApiRequest,
        bundle_path: &Path,
    ) -> Result<ImportBundleApiResponse, ApiError> {
        let store = self.tenant_store(tenant);
        let default_branch = req
            .default_branch
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|b| {
                RefName::branch(b)
                    .map_err(|e| ApiError::InvalidInput(format!("invalid default_branch: {e}")))
            })
            .transpose()?;
        let workspace_branch = RefName::branch(&req.workspace_branch)
            .map_err(|e| ApiError::InvalidInput(format!("invalid workspace_branch: {e}")))?;
        let base_ref = req
            .base_ref
            .as_deref()
            .map(|b| {
                RefName::branch(b)
                    .map_err(|e| ApiError::InvalidInput(format!("invalid base_ref: {e}")))
            })
            .transpose()?;
        let tracking_refs = req
            .tracking_refs
            .into_iter()
            .map(|r| {
                let name = RefName::parse_under(&r.name, "refs/remotes/origin/").map_err(|e| {
                    ApiError::InvalidInput(format!("invalid tracking ref {:?}: {e}", r.name))
                })?;
                Ok((name, r.target))
            })
            .collect::<Result<Vec<_>, ApiError>>()?;
        let engine_req = ImportBundleRequest {
            provider: req.provider,
            host: req.host,
            owner: req.owner,
            name: req.name,
            hub_key: req.hub_key,
            remote_url: req.remote_url,
            default_branch,
            workspace_id: req.workspace_id,
            workspace_branch,
            workspace_head_sha: req.workspace_head_sha,
            workspace_wip_commit_sha: req.workspace_wip_commit_sha,
            base_ref,
            base_sha: req.base_sha,
            tracking_refs,
            tenant_lease_epoch: req.tenant_lease_epoch,
            max_pack_bytes: self.limits.max_repo_bytes,
        };
        let res = self
            .engine
            .import_bundle(&store, engine_req, bundle_path)
            .await
            .map_err(|e| self.map_engine_error(e, None))?;
        Ok(ImportBundleApiResponse {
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
        tenant: &TenantId,
        repo_id: &str,
        req: FetchApiRequest,
    ) -> Result<FetchApiResponse, ApiError> {
        let repo = self
            .engine
            .ref_store()
            .get_repository(tenant, repo_id)
            .await
            .map_err(|e| self.map_engine_error(e, Some(ForgeOperation::Fetch)))?
            .ok_or_else(|| ApiError::NotFound(format!("repository {repo_id} not found")))?;
        let remote_url = self
            .parse_stored_remote_url(tenant, &repo.remote_url)
            .await?;
        let store = self.tenant_store(tenant);
        let token = req.token.map(crate::api::SecretToken::into_zeroizing);
        let engine_req = FetchRequest {
            repo_id: repo_id.to_owned(),
            remote_url,
            refspecs: req.refspecs,
            tenant_lease_epoch: req.tenant_lease_epoch,
            force: req.force,
        };
        let res = self
            .engine
            .fetch(&store, engine_req, token)
            .await
            .map_err(|e| self.map_engine_error(e, Some(ForgeOperation::Fetch)))?;
        Ok(FetchApiResponse {
            coalesced: res.coalesced,
            pack_sha: res.pack_sha,
            refs_updated: res.refs_updated,
        })
    }

    async fn verify_repo_access(&self, tenant: &TenantId, repo_id: &str) -> Result<(), ApiError> {
        let found = self
            .engine
            .ref_store()
            .get_repository(tenant, repo_id)
            .await
            .map_err(|e| self.map_engine_error(e, None))?;
        if found.is_none() {
            return Err(ApiError::NotFound(format!(
                "repository {repo_id} not found"
            )));
        }
        Ok(())
    }

    async fn upload_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: UploadPackHeader,
        stdin: BoxAsyncRead,
        stdout: BoxAsyncWrite,
    ) -> Result<(), ApiError> {
        let store = self.tenant_store(tenant);
        let engine_req = UploadPackRequest {
            repo_id: repo_id.to_owned(),
            visible_prefixes: req.visible_prefixes,
            visible_refs: req.visible_refs,
        };
        let stream = SplitStream {
            reader: stdin,
            writer: stdout,
        };
        self.engine
            .upload_pack(&store, engine_req, stream)
            .await
            .map_err(|e| self.map_engine_error(e, None))
    }

    async fn receive_pack(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: ReceivePackHeader,
        stdin: BoxAsyncRead,
        stdout: BoxAsyncWrite,
    ) -> Result<(), ApiError> {
        let store = self.tenant_store(tenant);
        let engine_req = ReceivePackRequest {
            repo_id: repo_id.to_owned(),
            tenant_lease_epoch: req.tenant_lease_epoch,
            policy: req.policy.into_policy(),
        };
        let stream = SplitStream {
            reader: stdin,
            writer: stdout,
        };
        self.engine
            .receive_pack(&store, engine_req, stream)
            .await
            .map(|_| ())
            .map_err(|e| self.map_engine_error(e, None))
    }

    async fn list_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<RefEntry>, ApiError> {
        self.verify_repo_access(tenant, repo_id).await?;
        let refs = self
            .engine
            .ref_store()
            .list_refs_by_prefix(tenant, repo_id, prefix.unwrap_or(""))
            .await
            .map_err(|e| self.map_engine_error(e, None))?;
        Ok(refs
            .into_iter()
            .map(|r| RefEntry {
                name: r.name,
                target: r.target,
            })
            .collect())
    }

    async fn update_refs(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: UpdateRefsRequest,
    ) -> Result<(), ApiError> {
        let updates: Vec<RefUpdate> = req
            .updates
            .into_iter()
            .map(|u| RefUpdate {
                name: u.name,
                expected: match u.expected {
                    RefExpectationDto::Absent => RefExpectation::Absent,
                    RefExpectationDto::Exact(v) => RefExpectation::Exact(v),
                    RefExpectationDto::Any => RefExpectation::Any,
                },
                new_target: u.new_target,
            })
            .collect();
        let outcome = self
            .engine
            .ref_store()
            .update_refs(tenant, repo_id, req.tenant_lease_epoch, &updates)
            .await
            .map_err(|e| self.map_engine_error(e, None))?;
        match outcome {
            RefUpdateOutcome::Applied => Ok(()),
            RefUpdateOutcome::Conflict(c) => Err(ApiError::RefConflict {
                name: c.name,
                expected: match c.expected {
                    RefExpectation::Exact(v) => Some(v),
                    RefExpectation::Absent | RefExpectation::Any => None,
                },
                actual: c.actual,
            }),
        }
    }

    async fn push_to_forge(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        req: PushToForgeApiRequest,
    ) -> Result<PushToForgeApiResponse, ApiError> {
        let repo = self
            .engine
            .ref_store()
            .get_repository(tenant, repo_id)
            .await
            .map_err(|e| self.map_engine_error(e, Some(ForgeOperation::Push)))?
            .ok_or_else(|| ApiError::NotFound(format!("repository {repo_id} not found")))?;
        let remote_url = self
            .parse_stored_remote_url(tenant, &repo.remote_url)
            .await?;
        let store = self.tenant_store(tenant);
        let token = req.token.map(crate::api::SecretToken::into_zeroizing);
        let branch = RefName::branch(&req.branch)
            .map_err(|e| ApiError::InvalidInput(format!("invalid branch name: {e}")))?;
        let engine_req = PushToForgeRequest {
            repo_id: repo_id.to_owned(),
            remote_url,
            branch,
            from_ref_or_commit: req.from_ref_or_commit,
            expected_remote_head: match req.expected_remote_head {
                ExpectedRemoteHeadDto::Absent => ExpectedRemoteHead::Absent,
                ExpectedRemoteHeadDto::Exact(v) => ExpectedRemoteHead::Exact(v),
                ExpectedRemoteHeadDto::Any => ExpectedRemoteHead::Any,
            },
        };
        let res = self
            .engine
            .push_to_forge(&store, engine_req, token)
            .await
            .map_err(|e| self.map_engine_error(e, Some(ForgeOperation::Push)))?;
        Ok(PushToForgeApiResponse {
            commit_oid: res.commit_oid,
            branch: res.branch,
        })
    }

    async fn delete_refs_by_prefix(
        &self,
        tenant: &TenantId,
        repo_id: &str,
        prefix: &str,
        tenant_lease_epoch: i64,
    ) -> Result<u64, ApiError> {
        self.verify_repo_access(tenant, repo_id).await?;
        self.engine
            .ref_store()
            .delete_refs_by_prefix(tenant, repo_id, prefix, Some(tenant_lease_epoch))
            .await
            .map_err(|e| self.map_engine_error(e, None))
    }

    async fn ready(&self) -> Result<(), ApiError> {
        if let Some(check) = &self.ready_check {
            check().await
        } else {
            Ok(())
        }
    }
}
