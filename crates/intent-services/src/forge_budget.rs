//! The policy of the shared forge-call budget (`intent_store`
//! `forge_budget_repo`): which bucket a forge call draws from, how fast it
//! refills, how much it holds, and what each background forge job costs.
//!
//! - **Scope.** One bucket per tenant per forge instance
//!   ([`forge_budget_key`]): a tenant has one connection per instance, and
//!   the account identity (`CacheScope`) is process-local, so it is not a
//!   key.
//! - **Rate.** `prMonitor.hourlyRequestBudget` tokens an hour for every
//!   background forge job, lowered while a fresh quota probe says the
//!   forge's remaining quota cannot serve it: at most
//!   `prMonitor.quotaSharePercent` of the probed `remaining` until its
//!   reset. Capacity is a tenth of the hourly rate, at least
//!   [`FORGE_BUDGET_MIN_CAPACITY`].
//! - **Costs.** Reserved before a run and settled after it with the run's
//!   counted requests: a PR monitor poll [`PR_MONITOR_POLL_COST`], a
//!   workspace refresh [`workspace_refresh_cost`], a repository list
//!   [`REPOSITORY_LIST_COST`].
//! - On-demand (user) forge calls take no tokens. The probe's `remaining`
//!   counts them, so the refill slows when users spend quota.
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the background forge jobs take from the budget once they move to it"
    )
)]

use std::time::Duration;

use intent_core::config::{
    MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET, MAX_PR_MONITOR_QUOTA_SHARE_PERCENT,
    MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET, MIN_PR_MONITOR_QUOTA_SHARE_PERCENT,
};
use intent_store::ForgeBudgetPolicy;

use crate::Services;

/// The smallest bucket: enough for a repository list plus a few polls.
pub(crate) const FORGE_BUDGET_MIN_CAPACITY: u64 = 50;

/// How long a recorded quota probe lowers the refill rate. GitHub's probe
/// runs at most once a minute; a probe older than this no longer describes
/// the window.
pub(crate) const FORGE_PROBE_FRESH_FOR: Duration = Duration::from_secs(5 * 60);

/// One PR monitor poll: the PR read, its reviews and its comments.
pub(crate) const PR_MONITOR_POLL_COST: u64 = crate::pr_monitor::PR_MONITOR_REQUESTS_PER_POLL;

/// A workspace refresh's own reads, and those of each git root with a PR.
pub(crate) const WORKSPACE_REFRESH_COST: u64 = 4;
pub(crate) const ROOT_REFRESH_COST: u64 = 4;

/// A capped repository-wide PR list (every page).
pub(crate) const REPOSITORY_LIST_COST: u64 = crate::pr_discovery::LIST_RESERVATION as u64;

/// The cost of refreshing a workspace with `roots_with_pr` git roots that
/// carry a PR.
pub(crate) fn workspace_refresh_cost(roots_with_pr: usize) -> u64 {
    let roots = u64::try_from(roots_with_pr).unwrap_or(u64::MAX);
    WORKSPACE_REFRESH_COST.saturating_add(roots.saturating_mul(ROOT_REFRESH_COST))
}

/// The bucket of a forge instance: `<provider>:<instance base URL>`, the
/// provider and the URL's scheme and host lowercased, without a trailing
/// slash, so spellings of one instance share a bucket.
pub(crate) fn forge_budget_key(provider: &str, instance_base_url: &str) -> String {
    let url = instance_base_url.trim().trim_end_matches('/');
    let (origin, path) = match url.find("://") {
        Some(scheme_end) => {
            let rest = &url[scheme_end + 3..];
            let split = scheme_end + 3 + rest.find('/').unwrap_or(rest.len());
            url.split_at(split)
        }
        None => (url, ""),
    };
    format!(
        "{}:{}{path}",
        provider.trim().to_ascii_lowercase(),
        origin.to_ascii_lowercase()
    )
}

/// The budget policy for an hourly rate and a quota share, each clamped
/// into its setting's range.
pub(crate) fn forge_budget_policy(rate_per_hour: u64, share_percent: u64) -> ForgeBudgetPolicy {
    let rate_per_hour = rate_per_hour.clamp(
        MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET,
        MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET,
    );
    ForgeBudgetPolicy {
        rate_per_hour,
        capacity: (rate_per_hour / 10).max(FORGE_BUDGET_MIN_CAPACITY),
        share_percent: share_percent.clamp(
            MIN_PR_MONITOR_QUOTA_SHARE_PERCENT,
            MAX_PR_MONITOR_QUOTA_SHARE_PERCENT,
        ),
        probe_fresh_for: FORGE_PROBE_FRESH_FOR,
    }
}

impl Services {
    /// The forge budget policy from the live settings
    /// (`prMonitor.hourlyRequestBudget`, `prMonitor.quotaSharePercent`).
    pub(crate) fn forge_budget_policy(&self) -> ForgeBudgetPolicy {
        forge_budget_policy(
            self.pr_monitor_hourly_request_budget(),
            self.pr_monitor_quota_share_percent(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_policy_follows_the_settings_within_their_ranges() {
        let default = forge_budget_policy(1500, 50);
        assert_eq!(default.rate_per_hour, 1500);
        assert_eq!(default.capacity, 150, "a tenth of the hourly rate");
        assert_eq!(default.share_percent, 50);
        assert_eq!(default.probe_fresh_for, FORGE_PROBE_FRESH_FOR);
        let small = forge_budget_policy(0, 0);
        assert_eq!(small.rate_per_hour, MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET);
        assert_eq!(small.capacity, FORGE_BUDGET_MIN_CAPACITY, "at least 50");
        assert_eq!(small.share_percent, MIN_PR_MONITOR_QUOTA_SHARE_PERCENT);
        let large = forge_budget_policy(u64::MAX, 1000);
        assert_eq!(large.rate_per_hour, MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET);
        assert_eq!(large.capacity, 500);
        assert_eq!(large.share_percent, 100);
    }

    #[test]
    fn every_job_cost_fits_the_smallest_bucket() {
        for cost in [
            PR_MONITOR_POLL_COST,
            REPOSITORY_LIST_COST,
            workspace_refresh_cost(1),
        ] {
            assert!(cost <= FORGE_BUDGET_MIN_CAPACITY, "cost {cost}");
        }
        assert_eq!(PR_MONITOR_POLL_COST, 3);
        assert_eq!(REPOSITORY_LIST_COST, 40);
        assert_eq!(workspace_refresh_cost(0), 4);
        assert_eq!(workspace_refresh_cost(3), 16);
    }

    #[test]
    fn spellings_of_one_instance_share_a_key() {
        let key = forge_budget_key("github", "https://api.github.com");
        assert_eq!(key, "github:https://api.github.com");
        assert_eq!(forge_budget_key("GitHub", "HTTPS://API.GitHub.com/"), key);
        assert_eq!(
            forge_budget_key("gitlab", "https://Git.Example.com/GitLab/"),
            "gitlab:https://git.example.com/GitLab",
            "a path keeps its case"
        );
        assert_ne!(forge_budget_key("gitlab", "https://api.github.com"), key);
    }

    #[tokio::test]
    async fn the_services_policy_reads_the_live_settings() {
        let dir = tempfile::tempdir().unwrap();
        let store = intent_store::Store::open(&dir.path().join("test.db"))
            .await
            .unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            "[prMonitor]\nhourlyRequestBudget = 3000\nquotaSharePercent = 20\n",
        )
        .unwrap();
        let registry =
            std::sync::Arc::new(crate::settings_registry::SettingsRegistry::load(&path).unwrap());
        let svc = Services::new(store).with_settings_registry(registry);
        let policy = svc.forge_budget_policy();
        assert_eq!(
            (policy.rate_per_hour, policy.capacity, policy.share_percent),
            (3000, 300, 20)
        );
    }
}
