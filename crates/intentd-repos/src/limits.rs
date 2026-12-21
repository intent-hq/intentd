//! Per-tenant concurrency limits, clone URL policy, and repository size checks
//! (A3d design §8).

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use url::Url;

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

/// Validate a clone / remote URL against A3b and A3d §8 rules:
/// - `https://` scheme only
/// - no embedded credentials (`user:pass@`)
/// - no loopback, private, link-local, or unspecified IP addresses, nor `localhost`
/// - host must match `allowed_hosts` (for cloud v1: `github.com`)
///
/// # Errors
/// Returns [`ApiError::CloudManaged`] on any policy violation.
pub fn validate_clone_url(raw: &str, allowed_hosts: &[String]) -> Result<(), ApiError> {
    let url =
        Url::parse(raw).map_err(|e| ApiError::CloudManaged(format!("invalid clone URL: {e}")))?;
    if url.scheme() != "https" {
        return Err(ApiError::CloudManaged(format!(
            "clone URL scheme '{}' is not allowed; only https is permitted",
            url.scheme()
        )));
    }
    if url.port().is_some_and(|p| p != 443) {
        return Err(ApiError::CloudManaged(
            "non-standard port is not allowed in clone URL".into(),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ApiError::CloudManaged(
            "clone URL must not embed credentials".into(),
        ));
    }
    let host = url
        .host_str()
        .ok_or_else(|| ApiError::CloudManaged("clone URL has no host".into()))?;
    let host_lower = host.trim_end_matches('.').to_ascii_lowercase();
    if host_lower == "localhost" || host_lower.ends_with(".localhost") {
        return Err(ApiError::CloudManaged(
            "loopback host is not allowed".into(),
        ));
    }
    if let Ok(ip) = host_lower
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
    {
        if is_disallowed_ip(ip) {
            return Err(ApiError::CloudManaged(
                "private, loopback, or link-local IP is not allowed".into(),
            ));
        }
    }
    if !allowed_hosts
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(&host_lower))
    {
        return Err(ApiError::CloudManaged(format!(
            "clone host '{host_lower}' is not permitted for cloud tenants"
        )));
    }
    Ok(())
}

fn is_disallowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                // Carrier-grade NAT 100.64.0.0/10
                || (v4.octets()[0] == 100 && (v4.octets()[1] & 0b1100_0000) == 64)
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                // Unique local fc00::/7 or link-local fe80::/10
                || (v6.segments()[0] & 0xfe00) == 0xfc00
                || (v6.segments()[0] & 0xffc0) == 0xfe80
                || v6
                    .to_ipv4_mapped()
                    .is_some_and(|v4| is_disallowed_ip(IpAddr::V4(v4)))
        }
    }
}
