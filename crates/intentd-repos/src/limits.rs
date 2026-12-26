//! Per-tenant concurrency limits, clone URL policy, and repository size checks
//! (A3d design §8).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use intent_repo_engine::ValidatedRemoteUrl;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::ApiError;

/// Per-tenant concurrency limiter for git operations on one replica.
///
/// Each tenant gets at most `max_concurrent` concurrent slots; additional
/// callers wait up to `busy_wait` before failing with
/// [`ApiError::RepositoryBusy`].
#[derive(Debug)]
pub struct TenantConcurrencyLimiter {
    max_concurrent: usize,
    busy_wait: Duration,
    tenants: Mutex<HashMap<String, Arc<Semaphore>>>,
}

/// Active concurrency permit for one tenant operation.
#[derive(Debug)]
pub struct TenantSlotGuard {
    _permit: OwnedSemaphorePermit,
}

impl TenantConcurrencyLimiter {
    /// Create a new limiter with the given per-tenant concurrency cap and wait bound.
    #[must_use]
    pub fn new(max_concurrent: usize, busy_wait: Duration) -> Self {
        Self {
            max_concurrent: max_concurrent.max(1),
            busy_wait,
            tenants: Mutex::new(HashMap::new()),
        }
    }

    /// Acquire a concurrency slot for `tenant`, waiting up to `busy_wait`.
    ///
    /// # Errors
    /// Returns [`ApiError::RepositoryBusy`] if no slot opens within `busy_wait`.
    pub async fn acquire(&self, tenant: &str) -> Result<TenantSlotGuard, ApiError> {
        let sem = {
            let mut map = self
                .tenants
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Opportunistically prune idle entries so the map stays bounded.
            if map.len() > 256 {
                let cap = self.max_concurrent;
                map.retain(|_, s| Arc::strong_count(s) > 1 || s.available_permits() < cap);
            }
            Arc::clone(
                map.entry(tenant.to_owned())
                    .or_insert_with(|| Arc::new(Semaphore::new(self.max_concurrent))),
            )
        };

        let started = Instant::now();
        match tokio::time::timeout(self.busy_wait, sem.acquire_owned()).await {
            Ok(Ok(permit)) => Ok(TenantSlotGuard { _permit: permit }),
            Ok(Err(_)) => Err(ApiError::Internal("tenant semaphore closed".into())),
            Err(_) => Err(ApiError::RepositoryBusy {
                limit: self.max_concurrent,
                waited_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            }),
        }
    }
}

/// Check that a repository's reported size is within `limit_bytes`.
///
/// # Errors
/// Returns [`ApiError::RepositoryTooLarge`] if `reported_size_bytes > limit_bytes`.
pub fn check_repo_size(reported_size_bytes: u64, limit_bytes: u64) -> Result<(), ApiError> {
    if reported_size_bytes > limit_bytes {
        return Err(ApiError::RepositoryTooLarge {
            size_bytes: reported_size_bytes,
            limit_bytes,
        });
    }
    Ok(())
}

/// Validate a clone / remote URL against A3b and A3d §8 rules using the
/// default restricted egress policy:
/// - `https://` scheme only
/// - no embedded credentials (`user:pass@`)
/// - no loopback, private, link-local, metadata, or special-use IP addresses
/// - host must match `allowed_hosts` (for cloud v1: `github.com`)
///
/// # Errors
/// Returns [`ApiError::CloudManaged`] on any policy violation.
pub fn validate_clone_url(
    raw: &str,
    allowed_hosts: &[String],
) -> Result<ValidatedRemoteUrl, ApiError> {
    validate_clone_url_with_policy(
        raw,
        allowed_hosts,
        &intent_git::egress_proxy::EgressPolicy::restricted_default(),
    )
}

/// Validate a clone / remote URL against `allowed_hosts` and an operator
/// [`intent_git::egress_proxy::EgressPolicy`].
///
/// # Errors
/// Returns [`ApiError::CloudManaged`] on any policy violation.
pub fn validate_clone_url_with_policy(
    raw: &str,
    allowed_hosts: &[String],
    policy: &intent_git::egress_proxy::EgressPolicy,
) -> Result<ValidatedRemoteUrl, ApiError> {
    ValidatedRemoteUrl::parse(raw, allowed_hosts, policy)
        .map_err(|e| ApiError::CloudManaged(e.to_string()))
}
