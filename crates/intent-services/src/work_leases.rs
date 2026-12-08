//! The store leases that make single-flight work single-flight across the
//! processes of one tenant (see `intent_store::LeaseKeeper`): their scopes,
//! keys and TTL.

use std::time::Duration;

/// How long a work lease lasts without renewal. Its [`LeaseKeeper`]
/// renews it at half this while the work runs; a crashed holder's lease
/// lapses after it.
///
/// [`LeaseKeeper`]: intent_store::LeaseKeeper
pub(crate) const WORK_LEASE_TTL: Duration = Duration::from_secs(30);

/// One PR monitor's poll (legacy and qualified monitors alike; monitor ids
/// are unique).
pub(crate) const PR_MONITOR_POLL_SCOPE: &str = "pr-monitor-poll";

/// The GitLab credential refresh of one host: the exchange of the stored
/// refresh token and the persist of the new pair.
pub(crate) const GITLAB_REFRESH_SCOPE: &str = "gitlab-credential-refresh";
