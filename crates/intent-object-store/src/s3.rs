//! S3-backed [`ObjectStore`] using `aws-sdk-s3` and optional per-tenant STS
//! `AssumeRole` with session tag `tenant=<id>`.

use std::collections::HashMap;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_credential_types::Credentials;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, CompletedMultipartUpload, CompletedPart, Delete,
    ObjectIdentifier,
};
use aws_sdk_s3::Client as S3Client;
use aws_sdk_sts::types::Tag;
use aws_sdk_sts::Client as StsClient;
use aws_smithy_http_client::tls::{rustls_provider::CryptoMode, Provider as TlsProvider};
use base64::Engine as _;
use bytes::{Bytes, BytesMut};
use futures_util::stream::{self, StreamExt as _, TryStreamExt as _};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
use tokio::sync::Mutex;

use crate::error::{ObjectStoreError, Result};
use crate::key::{KeyPrefix, ObjectKey};
use crate::store::{
    BoxByteStream, ByteRange, GetResponse, ListOptions, ListPage, ListedObject, ObjectMeta,
    ObjectStore, PresignedUrl, PutBody, PutCondition, PutOptions, PutResult,
};

/// Minimum S3 multipart upload part size (5 MiB, per S3 specification).
pub const MIN_MULTIPART_PART_SIZE: u64 = 5 * 1024 * 1024;
/// Default threshold above which uploads use S3 multipart upload (16 MiB).
pub const DEFAULT_MULTIPART_THRESHOLD: u64 = 16 * 1024 * 1024;
/// Default part size for S3 multipart uploads (8 MiB).
pub const DEFAULT_MULTIPART_PART_SIZE: u64 = 8 * 1024 * 1024;
/// Default maximum concurrent part uploads.
pub const DEFAULT_MAX_CONCURRENCY: usize = 8;
/// Maximum STS session cache duration (1 hour).
pub const MAX_TENANT_SESSION_DURATION: Duration = Duration::from_secs(3600);
/// Default refresh margin before a cached STS session expires (5 minutes).
pub const DEFAULT_SESSION_REFRESH_MARGIN: Duration = Duration::from_secs(300);

/// Static access key credentials (used for `MinIO` and local tests).
#[derive(Debug, Clone)]
pub struct StaticCredentials {
    /// AWS access key ID.
    pub access_key_id: String,
    /// AWS secret access key.
    pub secret_access_key: String,
    /// Optional session token.
    pub session_token: Option<String>,
}

/// Optional per-tenant STS `AssumeRole` configuration.
///
/// When configured, each S3 operation assumes `role_arn` with session tag
/// `tenant=<id>` and caches the resulting tenant-scoped S3 client for up to
/// `session_duration` (capped at 1 hour).
#[derive(Debug, Clone)]
pub struct TenantRoleConfig {
    /// ARN of the IAM role to assume per tenant (e.g. `repos-tenant` or `server-tenant`).
    pub role_arn: String,
    /// Prefix for the STS `RoleSessionName` (e.g. `"intentd-repos"` or `"intentd-server"`).
    pub session_name_prefix: String,
    /// Requested session duration (capped at 1 hour).
    pub session_duration: Duration,
    /// Refresh cached credentials this long before expiry.
    pub refresh_margin: Duration,
    /// Optional STS endpoint URL override (for tests).
    pub sts_endpoint_url: Option<String>,
}

impl TenantRoleConfig {
    /// Create a tenant role config with the default `"intentd-obj"` session-name
    /// prefix, 1-hour session duration, and 5-minute refresh margin.
    #[must_use]
    pub fn new(role_arn: impl Into<String>) -> Self {
        Self {
            role_arn: role_arn.into(),
            session_name_prefix: "intentd-obj".to_owned(),
            session_duration: MAX_TENANT_SESSION_DURATION,
            refresh_margin: DEFAULT_SESSION_REFRESH_MARGIN,
            sts_endpoint_url: None,
        }
    }

    /// Set a custom prefix for the STS `RoleSessionName`.
    #[must_use]
    pub fn with_session_name_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.session_name_prefix = prefix.into();
        self
    }
}

/// Configuration for [`S3ObjectStore`].
#[derive(Debug, Clone)]
pub struct S3ObjectStoreConfig {
    /// Target S3 bucket name.
    pub bucket: String,
    /// Optional AWS region override (defaults to the AWS config chain).
    pub region: Option<String>,
    /// Optional S3 endpoint URL override (e.g. `MinIO` in tests).
    pub endpoint_url: Option<String>,
    /// Use path-style addressing (`http://host/bucket/key`; required for `MinIO`).
    pub force_path_style: bool,
    /// Optional static credentials; when `None`, uses the default AWS credential chain.
    pub static_credentials: Option<StaticCredentials>,
    /// Optional per-tenant STS `AssumeRole` with session tag `tenant=<id>`.
    pub tenant_role: Option<TenantRoleConfig>,
    /// Threshold in bytes above which uploads switch to multipart upload.
    pub multipart_threshold: u64,
    /// Part size in bytes for multipart uploads (clamped to at least 5 MiB).
    pub multipart_part_size: u64,
    /// Maximum concurrent part uploads per multipart put.
    pub max_concurrency: usize,
}

impl S3ObjectStoreConfig {
    /// Create a config for `bucket` using the default AWS credential chain and
    /// standard production defaults.
    #[must_use]
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            region: None,
            endpoint_url: None,
            force_path_style: false,
            static_credentials: None,
            tenant_role: None,
            multipart_threshold: DEFAULT_MULTIPART_THRESHOLD,
            multipart_part_size: DEFAULT_MULTIPART_PART_SIZE,
            max_concurrency: DEFAULT_MAX_CONCURRENCY,
        }
    }
}

#[derive(Clone)]
struct CachedTenantClient {
    client: S3Client,
    expires_at: SystemTime,
}

struct TenantSessionManager {
    sts_client: StsClient,
    role_config: TenantRoleConfig,
    base_sdk_config: aws_config::SdkConfig,
    endpoint_url: Option<String>,
    force_path_style: bool,
    cache: Mutex<HashMap<String, CachedTenantClient>>,
}

impl TenantSessionManager {
    async fn client_for_tenant(&self, tenant: &str) -> Result<S3Client> {
        let now = SystemTime::now();
        {
            let guard = self.cache.lock().await;
            if let Some(entry) = guard.get(tenant) {
                let refresh_at = entry
                    .expires_at
                    .checked_sub(self.role_config.refresh_margin)
                    .unwrap_or(SystemTime::UNIX_EPOCH);
                if now < refresh_at {
                    return Ok(entry.client.clone());
                }
            }
        }

        let capped_secs = self
            .role_config
            .session_duration
            .min(MAX_TENANT_SESSION_DURATION)
            .as_secs();
        let duration_secs = i32::try_from(capped_secs).unwrap_or(3600).max(900);
        let session_name = build_role_session_name(&self.role_config.session_name_prefix, tenant);
        let tenant_tag = Tag::builder()
            .key("tenant")
            .value(tenant)
            .build()
            .map_err(|err| ObjectStoreError::Sts {
                tenant: tenant.to_owned(),
                message: err.to_string(),
            })?;

        let response = self
            .sts_client
            .assume_role()
            .role_arn(&self.role_config.role_arn)
            .role_session_name(session_name)
            .duration_seconds(duration_secs)
            .tags(tenant_tag)
            .send()
            .await
            .map_err(|err| ObjectStoreError::Sts {
                tenant: tenant.to_owned(),
                message: err.to_string(),
            })?;

        let creds = response
            .credentials()
            .ok_or_else(|| ObjectStoreError::Sts {
                tenant: tenant.to_owned(),
                message: "STS AssumeRole returned no credentials".to_owned(),
            })?;

        let sts_expiry = SystemTime::try_from(*creds.expiration()).unwrap_or_else(|_| {
            now + Duration::from_secs(u64::try_from(duration_secs).unwrap_or(3600))
        });
        let max_expiry = now + MAX_TENANT_SESSION_DURATION;
        let expires_at = sts_expiry.min(max_expiry);

        let aws_creds = Credentials::new(
            creds.access_key_id(),
            creds.secret_access_key(),
            Some(creds.session_token().to_owned()),
            Some(expires_at),
            "intent-object-store-sts",
        );

        let mut s3_builder = aws_sdk_s3::config::Builder::from(&self.base_sdk_config)
            .credentials_provider(aws_creds)
            .force_path_style(self.force_path_style);
        if let Some(ref endpoint) = self.endpoint_url {
            s3_builder = s3_builder.endpoint_url(endpoint);
        }
        let client = S3Client::from_conf(s3_builder.build());

        let mut guard = self.cache.lock().await;
        guard.insert(
            tenant.to_owned(),
            CachedTenantClient {
                client: client.clone(),
                expires_at,
            },
        );
        Ok(client)
    }
}

/// Sanitize a role session name for AWS STS (`[\w+=,.@-]{2,64}`).
fn build_role_session_name(prefix: &str, tenant: &str) -> String {
    let mut name = String::new();
    let effective_prefix = if prefix.is_empty() {
        "intentd-obj"
    } else {
        prefix
    };
    for ch in effective_prefix.chars() {
        if name.len() >= 40 {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '+' | '=' | ',' | '.' | '@' | '-') {
            name.push(ch);
        } else {
            name.push('_');
        }
    }
    if name.len() < 63 {
        name.push('-');
    }
    for ch in tenant.chars() {
        if name.len() >= 64 {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '+' | '=' | ',' | '.' | '@' | '-') {
            name.push(ch);
        } else {
            name.push('_');
        }
    }
    name
}

/// S3-backed [`ObjectStore`].
pub struct S3ObjectStore {
    bucket: String,
    default_client: S3Client,
    tenant_sessions: Option<Arc<TenantSessionManager>>,
    multipart_threshold: u64,
    multipart_part_size: u64,
    max_concurrency: usize,
}

impl S3ObjectStore {
    /// Build an S3 object store from `config`.
    ///
    /// Uses `rustls` with the `ring` crypto provider (avoiding `aws-lc-sys`).
    /// Credentials come from `config.static_credentials` when set, otherwise
    /// from the default AWS credential chain.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP client or AWS SDK configuration fails.
    pub async fn new(config: S3ObjectStoreConfig) -> Result<Self> {
        let http_client = aws_smithy_http_client::Builder::new()
            .tls_provider(TlsProvider::Rustls(CryptoMode::Ring))
            .build_https();

        let mut loader = aws_config::defaults(BehaviorVersion::latest()).http_client(http_client);
        if let Some(ref region) = config.region {
            loader = loader.region(Region::new(region.clone()));
        }
        if let Some(ref static_creds) = config.static_credentials {
            loader = loader.credentials_provider(Credentials::new(
                &static_creds.access_key_id,
                &static_creds.secret_access_key,
                static_creds.session_token.clone(),
                None,
                "intent-object-store-static",
            ));
        }
        let sdk_config = loader.load().await;

        let mut s3_builder = aws_sdk_s3::config::Builder::from(&sdk_config)
            .force_path_style(config.force_path_style);
        if let Some(ref endpoint) = config.endpoint_url {
            s3_builder = s3_builder.endpoint_url(endpoint);
        }
        let default_client = S3Client::from_conf(s3_builder.build());

        let tenant_sessions = config.tenant_role.map(|role_config| {
            let mut sts_builder = aws_sdk_sts::config::Builder::from(&sdk_config);
            if let Some(ref sts_endpoint) = role_config.sts_endpoint_url {
                sts_builder = sts_builder.endpoint_url(sts_endpoint);
            }
            let sts_client = StsClient::from_conf(sts_builder.build());
            Arc::new(TenantSessionManager {
                sts_client,
                role_config,
                base_sdk_config: sdk_config,
                endpoint_url: config.endpoint_url.clone(),
                force_path_style: config.force_path_style,
                cache: Mutex::new(HashMap::new()),
            })
        });

        Ok(Self {
            bucket: config.bucket,
            default_client,
            tenant_sessions,
            multipart_threshold: config.multipart_threshold.max(MIN_MULTIPART_PART_SIZE),
            multipart_part_size: config.multipart_part_size.max(MIN_MULTIPART_PART_SIZE),
            max_concurrency: config.max_concurrency.max(1),
        })
    }

    /// Create the configured bucket if it does not already exist (intended for
    /// `MinIO` / local dev and tests).
    ///
    /// # Errors
    ///
    /// Returns an error if bucket creation fails for a reason other than the
    /// bucket already existing.
    pub async fn ensure_bucket(&self) -> Result<()> {
        match self
            .default_client
            .create_bucket()
            .bucket(&self.bucket)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(SdkError::ServiceError(service_err)) => {
                let code = service_err.err().meta().code().unwrap_or("");
                if matches!(code, "BucketAlreadyOwnedByYou" | "BucketAlreadyExists") {
                    Ok(())
                } else {
                    Err(ObjectStoreError::Backend(format!(
                        "create_bucket({}): {service_err:?}",
                        self.bucket
                    )))
                }
            }
            Err(err) => Err(map_sdk_error("create_bucket", err)),
        }
    }

    async fn client_for_tenant(&self, tenant: &str) -> Result<S3Client> {
        if let Some(ref mgr) = self.tenant_sessions {
            mgr.client_for_tenant(tenant).await
        } else {
            Ok(self.default_client.clone())
        }
    }

    async fn put_single(
        &self,
        client: &S3Client,
        key: &ObjectKey,
        bytes: Bytes,
        sha256: [u8; 32],
        opts: &PutOptions,
    ) -> Result<PutResult> {
        let len = bytes.len() as u64;
        let checksum_b64 = base64::engine::general_purpose::STANDARD.encode(sha256);
        let mut req = client
            .put_object()
            .bucket(&self.bucket)
            .key(key.as_str())
            .checksum_algorithm(ChecksumAlgorithm::Sha256)
            .checksum_sha256(checksum_b64)
            .body(ByteStream::from(bytes));
        if let Some(ref ct) = opts.content_type {
            req = req.content_type(ct);
        }
        match &opts.condition {
            PutCondition::None => {}
            PutCondition::IfNoneMatchAny => {
                req = req.if_none_match("*");
            }
            PutCondition::IfMatch(etag) => {
                req = req.if_match(etag);
            }
        }
        let out = req
            .send()
            .await
            .map_err(|err| map_put_error(key, "put_object", err))?;
        let etag = out.e_tag().unwrap_or_default().to_owned();
        Ok(PutResult {
            bytes: len,
            sha256,
            etag,
        })
    }

    async fn put_multipart_fixed(
        &self,
        client: &S3Client,
        key: &ObjectKey,
        body: &FixedBody,
        total_bytes: u64,
        full_sha256: [u8; 32],
        opts: &PutOptions,
    ) -> Result<PutResult> {
        let mut create_req = client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(key.as_str())
            .checksum_algorithm(ChecksumAlgorithm::Sha256);
        if let Some(ref ct) = opts.content_type {
            create_req = create_req.content_type(ct);
        }
        let created = create_req
            .send()
            .await
            .map_err(|err| map_sdk_error("create_multipart_upload", err))?;

        let upload_id = created
            .upload_id()
            .ok_or_else(|| {
                ObjectStoreError::Backend(
                    "create_multipart_upload returned no upload_id".to_owned(),
                )
            })?
            .to_owned();

        let part_ranges = compute_part_ranges(total_bytes, self.multipart_part_size);
        let upload_result: Result<Vec<CompletedPart>> = stream::iter(part_ranges)
            .map(|(part_number, offset, len)| {
                let client = client.clone();
                let bucket = self.bucket.clone();
                let key_str = key.as_str().to_owned();
                let upload_id = upload_id.clone();
                async move {
                    let chunk = body.read_range(offset, len).await?;
                    upload_one_part(&client, &bucket, &key_str, &upload_id, part_number, chunk)
                        .await
                }
            })
            .buffer_unordered(self.max_concurrency)
            .try_collect()
            .await;

        let mut parts = match upload_result {
            Ok(parts) => parts,
            Err(err) => {
                abort_multipart(client, &self.bucket, key.as_str(), &upload_id).await;
                return Err(err);
            }
        };
        parts.sort_by_key(|p| p.part_number().unwrap_or(0));

        let etag = complete_multipart(
            client,
            &self.bucket,
            key,
            &upload_id,
            parts,
            &opts.condition,
        )
        .await?;

        Ok(PutResult {
            bytes: total_bytes,
            sha256: full_sha256,
            etag,
        })
    }

    async fn put_stream(
        &self,
        client: &S3Client,
        key: &ObjectKey,
        mut body_stream: BoxByteStream,
        opts: &PutOptions,
    ) -> Result<PutResult> {
        let part_size = usize::try_from(self.multipart_part_size).unwrap_or(8 * 1024 * 1024);
        let threshold = usize::try_from(self.multipart_threshold).unwrap_or(16 * 1024 * 1024);

        let mut buf = BytesMut::new();
        let mut full_hasher = Sha256::new();
        let mut total_bytes = 0u64;
        let mut upload_id: Option<String> = None;
        let mut completed_parts: Vec<CompletedPart> = Vec::new();
        let mut part_number = 1i32;

        let stream_res = async {
            while let Some(chunk) = body_stream.next().await {
                let chunk = chunk?;
                if chunk.is_empty() {
                    continue;
                }
                full_hasher.update(&chunk);
                total_bytes += chunk.len() as u64;
                buf.extend_from_slice(&chunk);

                if upload_id.is_none() && buf.len() > threshold {
                    let mut create_req = client
                        .create_multipart_upload()
                        .bucket(&self.bucket)
                        .key(key.as_str())
                        .checksum_algorithm(ChecksumAlgorithm::Sha256);
                    if let Some(ref ct) = opts.content_type {
                        create_req = create_req.content_type(ct);
                    }
                    let created = create_req
                        .send()
                        .await
                        .map_err(|err| map_sdk_error("create_multipart_upload", err))?;
                    upload_id = Some(
                        created
                            .upload_id()
                            .ok_or_else(|| {
                                ObjectStoreError::Backend(
                                    "create_multipart_upload returned no upload_id".to_owned(),
                                )
                            })?
                            .to_owned(),
                    );
                }

                if let Some(ref uid) = upload_id {
                    while buf.len() >= part_size {
                        let part_bytes = buf.split_to(part_size).freeze();
                        let part = upload_one_part(
                            client,
                            &self.bucket,
                            key.as_str(),
                            uid,
                            part_number,
                            part_bytes,
                        )
                        .await?;
                        completed_parts.push(part);
                        part_number += 1;
                    }
                }
            }

            if let Some(expected_len) = opts.content_length {
                if total_bytes != expected_len {
                    return Err(ObjectStoreError::ChecksumMismatch {
                        key: key.as_str().to_owned(),
                        expected: format!("{expected_len} bytes"),
                        actual: format!("{total_bytes} bytes"),
                    });
                }
            }

            let sha256: [u8; 32] = full_hasher.finalize().into();
            if let Some(ref uid) = upload_id {
                if !buf.is_empty() {
                    let part_bytes = buf.freeze();
                    let part = upload_one_part(
                        client,
                        &self.bucket,
                        key.as_str(),
                        uid,
                        part_number,
                        part_bytes,
                    )
                    .await?;
                    completed_parts.push(part);
                }
                let etag = complete_multipart(
                    client,
                    &self.bucket,
                    key,
                    uid,
                    completed_parts,
                    &opts.condition,
                )
                .await?;
                Ok(PutResult {
                    bytes: total_bytes,
                    sha256,
                    etag,
                })
            } else {
                self.put_single(client, key, buf.freeze(), sha256, opts)
                    .await
            }
        }
        .await;

        if stream_res.is_err() {
            if let Some(ref uid) = upload_id {
                abort_multipart(client, &self.bucket, key.as_str(), uid).await;
            }
        }
        stream_res
    }
}

async fn upload_one_part(
    client: &S3Client,
    bucket: &str,
    key_str: &str,
    upload_id: &str,
    part_number: i32,
    chunk: Bytes,
) -> Result<CompletedPart> {
    let part_digest: [u8; 32] = Sha256::digest(&chunk).into();
    let part_checksum = base64::engine::general_purpose::STANDARD.encode(part_digest);
    let out = client
        .upload_part()
        .bucket(bucket)
        .key(key_str)
        .upload_id(upload_id)
        .part_number(part_number)
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .checksum_sha256(&part_checksum)
        .body(ByteStream::from(chunk))
        .send()
        .await
        .map_err(|err| map_sdk_error("upload_part", err))?;

    let mut completed = CompletedPart::builder()
        .part_number(part_number)
        .checksum_sha256(part_checksum);
    if let Some(etag) = out.e_tag() {
        completed = completed.e_tag(etag);
    }
    Ok(completed.build())
}

async fn complete_multipart(
    client: &S3Client,
    bucket: &str,
    key: &ObjectKey,
    upload_id: &str,
    parts: Vec<CompletedPart>,
    condition: &PutCondition,
) -> Result<String> {
    let completed_upload = CompletedMultipartUpload::builder()
        .set_parts(Some(parts))
        .build();
    let mut req = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key.as_str())
        .upload_id(upload_id)
        .multipart_upload(completed_upload);
    match condition {
        PutCondition::None => {}
        PutCondition::IfNoneMatchAny => {
            req = req.if_none_match("*");
        }
        PutCondition::IfMatch(etag) => {
            req = req.if_match(etag);
        }
    }
    match req.send().await {
        Ok(out) => Ok(out.e_tag().unwrap_or_default().to_owned()),
        Err(err) => {
            abort_multipart(client, bucket, key.as_str(), upload_id).await;
            Err(map_put_error(key, "complete_multipart_upload", err))
        }
    }
}

async fn abort_multipart(client: &S3Client, bucket: &str, key_str: &str, upload_id: &str) {
    let _ = client
        .abort_multipart_upload()
        .bucket(bucket)
        .key(key_str)
        .upload_id(upload_id)
        .send()
        .await;
}

enum FixedBody {
    Bytes(Bytes),
    File(PathBuf),
}

impl FixedBody {
    async fn measure_and_hash(&self) -> Result<(u64, [u8; 32])> {
        match self {
            Self::Bytes(bytes) => {
                let mut hasher = Sha256::new();
                hasher.update(bytes);
                Ok((bytes.len() as u64, hasher.finalize().into()))
            }
            Self::File(path) => {
                let mut file = tokio::fs::File::open(path).await?;
                let mut hasher = Sha256::new();
                let mut total = 0u64;
                let mut buf = vec![0u8; 256 * 1024];
                loop {
                    let n = file.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    hasher.update(&buf[..n]);
                    total += n as u64;
                }
                Ok((total, hasher.finalize().into()))
            }
        }
    }

    async fn read_range(&self, offset: u64, len: usize) -> Result<Bytes> {
        match self {
            Self::Bytes(bytes) => {
                let start = usize::try_from(offset).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "offset overflow")
                })?;
                let end = start.checked_add(len).ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "range overflow")
                })?;
                Ok(bytes.slice(start..end))
            }
            Self::File(path) => {
                let mut file = tokio::fs::File::open(path).await?;
                file.seek(SeekFrom::Start(offset)).await?;
                let mut buf = vec![0u8; len];
                file.read_exact(&mut buf).await?;
                Ok(Bytes::from(buf))
            }
        }
    }
}

#[async_trait]
impl ObjectStore for S3ObjectStore {
    async fn put(&self, key: &ObjectKey, body: PutBody, opts: PutOptions) -> Result<PutResult> {
        let client = self.client_for_tenant(key.tenant().as_str()).await?;
        let fixed = match body {
            PutBody::Stream(stream) => return self.put_stream(&client, key, stream, &opts).await,
            PutBody::Bytes(b) => FixedBody::Bytes(b),
            PutBody::File(p) => FixedBody::File(p),
        };
        let (total_bytes, full_sha256) = fixed.measure_and_hash().await?;
        if let Some(expected_len) = opts.content_length {
            if total_bytes != expected_len {
                return Err(ObjectStoreError::ChecksumMismatch {
                    key: key.as_str().to_owned(),
                    expected: format!("{expected_len} bytes"),
                    actual: format!("{total_bytes} bytes"),
                });
            }
        }
        if total_bytes <= self.multipart_threshold {
            let bytes = match fixed {
                FixedBody::Bytes(b) => b,
                FixedBody::File(path) => Bytes::from(tokio::fs::read(path).await?),
            };
            self.put_single(&client, key, bytes, full_sha256, &opts)
                .await
        } else {
            self.put_multipart_fixed(&client, key, &fixed, total_bytes, full_sha256, &opts)
                .await
        }
    }

    async fn get(&self, key: &ObjectKey, range: Option<ByteRange>) -> Result<GetResponse> {
        let client = self.client_for_tenant(key.tenant().as_str()).await?;
        let mut req = client
            .get_object()
            .bucket(&self.bucket)
            .key(key.as_str())
            .checksum_mode(ChecksumMode::Enabled);
        if let Some(r) = range {
            req = req.range(r.to_http_header());
        }
        let resp = req
            .send()
            .await
            .map_err(|err| map_head_or_get_error(key, err))?;

        let size = resp
            .content_length()
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or(0);
        let etag = resp.e_tag().unwrap_or_default().to_owned();
        let sha256 = resp.checksum_sha256().and_then(decode_base64_sha256);
        let last_modified = resp
            .last_modified()
            .and_then(|dt| SystemTime::try_from(*dt).ok())
            .unwrap_or(SystemTime::UNIX_EPOCH);

        let body_stream = stream::unfold(resp.body, |mut body| async move {
            match body.try_next().await {
                Ok(Some(chunk)) => Some((Ok(chunk), body)),
                Ok(None) => None,
                Err(err) => Some((
                    Err(ObjectStoreError::Unavailable(format!(
                        "read S3 body stream: {err}"
                    ))),
                    body,
                )),
            }
        });

        Ok(GetResponse {
            meta: ObjectMeta {
                key: key.clone(),
                size,
                etag,
                sha256,
                last_modified,
            },
            body: Box::pin(body_stream),
        })
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta> {
        let client = self.client_for_tenant(key.tenant().as_str()).await?;
        let head = client
            .head_object()
            .bucket(&self.bucket)
            .key(key.as_str())
            .checksum_mode(ChecksumMode::Enabled)
            .send()
            .await
            .map_err(|err| map_head_or_get_error(key, err))?;

        let size = head
            .content_length()
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| {
                ObjectStoreError::Backend(format!(
                    "head_object({}) returned missing/negative content_length",
                    key.as_str()
                ))
            })?;
        let etag = head.e_tag().unwrap_or_default().to_owned();
        let sha256 = head.checksum_sha256().and_then(decode_base64_sha256);
        let last_modified = head
            .last_modified()
            .and_then(|dt| SystemTime::try_from(*dt).ok())
            .unwrap_or(SystemTime::UNIX_EPOCH);

        Ok(ObjectMeta {
            key: key.clone(),
            size,
            etag,
            sha256,
            last_modified,
        })
    }

    async fn list(&self, prefix: &KeyPrefix, opts: ListOptions) -> Result<ListPage> {
        let client = self.client_for_tenant(prefix.tenant().as_str()).await?;
        let mut req = client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix.as_str());
        if let Some(max) = opts.max_keys {
            req = req.max_keys(i32::try_from(max).unwrap_or(i32::MAX));
        }
        if let Some(ref token) = opts.continuation_token {
            req = req.continuation_token(token);
        }
        let resp = req
            .send()
            .await
            .map_err(|err| map_sdk_error("list_objects_v2", err))?;

        let mut objects = Vec::new();
        for obj in resp.contents() {
            let Some(raw_key) = obj.key() else {
                continue;
            };
            let Ok(key) = ObjectKey::parse_for_tenant(prefix.tenant(), raw_key) else {
                continue;
            };
            let size = obj.size().and_then(|n| u64::try_from(n).ok()).unwrap_or(0);
            let last_modified = obj
                .last_modified()
                .and_then(|dt| SystemTime::try_from(*dt).ok())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            objects.push(ListedObject {
                key,
                size,
                etag: obj.e_tag().map(ToOwned::to_owned),
                last_modified,
            });
        }
        objects.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));

        let next_continuation_token = if resp.is_truncated() == Some(true) {
            resp.next_continuation_token().map(ToOwned::to_owned)
        } else {
            None
        };

        Ok(ListPage {
            objects,
            next_continuation_token,
        })
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        let client = self.client_for_tenant(key.tenant().as_str()).await?;
        client
            .delete_object()
            .bucket(&self.bucket)
            .key(key.as_str())
            .send()
            .await
            .map_err(|err| map_sdk_error("delete_object", err))?;
        Ok(())
    }

    async fn delete_prefix(&self, prefix: &KeyPrefix) -> Result<u64> {
        let client = self.client_for_tenant(prefix.tenant().as_str()).await?;
        let mut total_deleted = 0u64;
        let mut continuation_token: Option<String> = None;

        loop {
            let mut req = client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix.as_str())
                .max_keys(1000);
            if let Some(ref token) = continuation_token {
                req = req.continuation_token(token);
            }
            let resp = req
                .send()
                .await
                .map_err(|err| map_sdk_error("list_objects_v2", err))?;

            let ids: Vec<ObjectIdentifier> = resp
                .contents()
                .iter()
                .filter_map(|obj| obj.key())
                .map(|k| {
                    ObjectIdentifier::builder()
                        .key(k)
                        .build()
                        .map_err(|err| ObjectStoreError::Backend(err.to_string()))
                })
                .collect::<Result<Vec<_>>>()?;

            for batch in ids.chunks(1000) {
                if batch.is_empty() {
                    continue;
                }
                let delete_req = Delete::builder()
                    .set_objects(Some(batch.to_vec()))
                    .quiet(false)
                    .build()
                    .map_err(|err| ObjectStoreError::Backend(err.to_string()))?;
                let out = client
                    .delete_objects()
                    .bucket(&self.bucket)
                    .delete(delete_req)
                    .send()
                    .await
                    .map_err(|err| map_sdk_error("delete_objects", err))?;
                if let Some(first_err) = out.errors().first() {
                    return Err(ObjectStoreError::Backend(format!(
                        "delete_objects failed for {}: {} ({})",
                        first_err.key().unwrap_or("<unknown>"),
                        first_err.message().unwrap_or("unknown error"),
                        first_err.code().unwrap_or("unknown")
                    )));
                }
                total_deleted += batch.len() as u64;
            }

            if resp.is_truncated() == Some(true) {
                continuation_token = resp.next_continuation_token().map(ToOwned::to_owned);
                if continuation_token.is_none() {
                    break;
                }
            } else {
                break;
            }
        }

        Ok(total_deleted)
    }

    async fn presign_get(&self, key: &ObjectKey, expires_in: Duration) -> Result<PresignedUrl> {
        let client = self.client_for_tenant(key.tenant().as_str()).await?;
        let presign_cfg = PresigningConfig::expires_in(expires_in)
            .map_err(|err| ObjectStoreError::Backend(format!("invalid presign expiry: {err}")))?;
        let expires_at = SystemTime::now() + expires_in;
        let presigned = client
            .get_object()
            .bucket(&self.bucket)
            .key(key.as_str())
            .presigned(presign_cfg)
            .await
            .map_err(|err| map_sdk_error("presign_get", err))?;
        Ok(PresignedUrl {
            url: presigned.uri().to_owned(),
            expires_at,
        })
    }
}

fn decode_base64_sha256(encoded: &str) -> Option<[u8; 32]> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    bytes.try_into().ok()
}

/// Partition `total_bytes` into `(part_number_1based, offset, len)` tuples.
fn compute_part_ranges(total_bytes: u64, part_size: u64) -> Vec<(i32, u64, usize)> {
    let mut parts = Vec::new();
    let mut offset = 0u64;
    let mut part_number = 1i32;
    while offset < total_bytes {
        let remaining = total_bytes - offset;
        let len_u64 = remaining.min(part_size);
        let len = usize::try_from(len_u64).unwrap_or(usize::MAX);
        parts.push((part_number, offset, len));
        offset += len_u64;
        part_number += 1;
    }
    parts
}

fn map_put_error<E, R>(key: &ObjectKey, op: &str, err: SdkError<E, R>) -> ObjectStoreError
where
    E: std::fmt::Debug + aws_sdk_s3::error::ProvideErrorMetadata,
    R: std::fmt::Debug,
{
    if let SdkError::ServiceError(ref service_err) = err {
        let code = service_err.err().meta().code().unwrap_or("");
        if matches!(
            code,
            "PreconditionFailed" | "ConditionalRequestConflict" | "412" | "409"
        ) {
            return ObjectStoreError::PreconditionFailed {
                key: key.as_str().to_owned(),
                message: service_err
                    .err()
                    .meta()
                    .message()
                    .unwrap_or(code)
                    .to_owned(),
            };
        }
    }
    map_sdk_error(op, err)
}

fn map_head_or_get_error<E, R>(key: &ObjectKey, err: SdkError<E, R>) -> ObjectStoreError
where
    E: std::fmt::Debug + aws_sdk_s3::error::ProvideErrorMetadata,
    R: std::fmt::Debug,
{
    if let SdkError::ServiceError(ref service_err) = err {
        let code = service_err.err().meta().code().unwrap_or("");
        if matches!(code, "NotFound" | "NoSuchKey" | "404") {
            return ObjectStoreError::NotFound {
                key: key.as_str().to_owned(),
            };
        }
        if matches!(code, "InvalidRange" | "416") {
            return ObjectStoreError::InvalidRange {
                key: key.as_str().to_owned(),
                message: service_err
                    .err()
                    .meta()
                    .message()
                    .unwrap_or(code)
                    .to_owned(),
            };
        }
    }
    map_sdk_error("get/head", err)
}

fn map_sdk_error<E: std::fmt::Debug, R: std::fmt::Debug>(
    op: &str,
    err: SdkError<E, R>,
) -> ObjectStoreError {
    match err {
        SdkError::DispatchFailure(d) => {
            ObjectStoreError::Unavailable(format!("{op} dispatch failure: {d:?}"))
        }
        SdkError::TimeoutError(t) => ObjectStoreError::Unavailable(format!("{op} timeout: {t:?}")),
        SdkError::ResponseError(r) => {
            ObjectStoreError::Unavailable(format!("{op} response error: {r:?}"))
        }
        other => ObjectStoreError::Backend(format!("{op} failed: {other:?}")),
    }
}
