//! What kind of tenant a server serves: a cloud tenant (an Intent cloud
//! account's tenant, run on shared server pods) or a self-hosted one (the
//! desktop daemon's single tenant, or a tenant of a self-hosted server).
//!
//! A cloud tenant turns off every credential path and every path that runs
//! a process or reads host paths on the server (the "head"): its users sign
//! in through the account API, and its work runs on machines (monorepo
//! cloud accounts design, §6.8). The kind is fixed when the tenant opens,
//! before any of its work starts, and never changes while it is served.

/// The kind of a served tenant. [`TenantKind::SelfHosted`] by default, so
/// the desktop daemon and self-hosted servers behave as before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TenantKind {
    /// An Intent cloud tenant on shared server pods.
    Cloud,
    /// The desktop daemon's tenant, or a self-hosted server's.
    #[default]
    SelfHosted,
}

impl TenantKind {
    /// Whether this is a cloud tenant.
    #[must_use]
    pub const fn is_cloud(self) -> bool {
        matches!(self, Self::Cloud)
    }

    /// The kind's wire and storage spelling (`cloud`, `self-hosted`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cloud => "cloud",
            Self::SelfHosted => "self-hosted",
        }
    }
}

/// Whether a daemon reads, mutates, and watches the host process's `$HOME`
/// plugin and user-skill catalogs.
///
/// Desktop (`intentd`) runs for a single local user and uses
/// [`Self::HostLocal`]. Every `intentd-server` tenant (`TenantKind::Cloud`
/// and `TenantKind::SelfHosted` orchestrators) uses [`Self::TenantIsolated`]
/// so no tenant can read, mutate, or open OS `inotify` watches on the server
/// process's shared `$HOME` plugin or user-skill directories.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum HostCatalogPolicy {
    /// Desktop / single-user daemon: reads and watches local `$HOME` plugins
    /// and user skills.
    #[default]
    HostLocal,
    /// Multi-tenant or orchestrator server (`intentd-server`): never reads,
    /// mutates, or watches the server process's `$HOME` plugin or user-skill
    /// folders; keeps only workspace project skills and Intent's bundled skills.
    TenantIsolated,
}

impl HostCatalogPolicy {
    /// Whether server `$HOME` plugin/skill catalogs and host watchers are disabled.
    #[must_use]
    pub const fn is_isolated(self) -> bool {
        matches!(self, Self::TenantIsolated)
    }

    /// Derive the policy for a daemon with `(kind, orchestrator_mode)`.
    #[must_use]
    pub const fn for_daemon(kind: TenantKind, orchestrator_mode: bool) -> Self {
        if kind.is_cloud() || orchestrator_mode {
            Self::TenantIsolated
        } else {
            Self::HostLocal
        }
    }
}

/// Typed host-isolation policy for a daemon or `intentd-server` tenant.
///
/// Replaces scattered `tenant_kind().is_cloud()` / `orchestrator_mode()` checks
/// with explicit capabilities:
/// - `catalog`: whether server `$HOME` plugins, user skills, plugin MCP
///   servers, and host skill watchers are isolated ([`HostCatalogPolicy`]).
/// - `allow_head_execution`: whether work may fall back to running or reading
///   paths on the server host (`false` for `TenantKind::Cloud`).
/// - `allow_host_credentials`: whether the daemon may sync into `$HOME/.config/gh`
///   or fall back to ambient host env/`gh` credentials (`false` for all
///   orchestrator and cloud tenants).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct HostIsolationPolicy {
    pub catalog: HostCatalogPolicy,
    pub allow_head_execution: bool,
    pub allow_host_credentials: bool,
}

impl HostIsolationPolicy {
    /// Derive the policy for a daemon with `(kind, orchestrator_mode)`.
    #[must_use]
    pub const fn for_daemon(kind: TenantKind, orchestrator_mode: bool) -> Self {
        Self {
            catalog: HostCatalogPolicy::for_daemon(kind, orchestrator_mode),
            allow_head_execution: !kind.is_cloud(),
            allow_host_credentials: !kind.is_cloud() && !orchestrator_mode,
        }
    }
}

/// `error.data.code` of a cloud-tenant refusal: the path is managed by the
/// Intent cloud (the account API, or a machine) rather than this server.
pub const CLOUD_MANAGED_CODE: &str = "cloud-managed";

#[cfg(test)]
mod tests {
    use super::{HostCatalogPolicy, HostIsolationPolicy, TenantKind};

    #[test]
    fn default_is_self_hosted() {
        assert_eq!(TenantKind::default(), TenantKind::SelfHosted);
        assert!(!TenantKind::default().is_cloud());
        assert!(TenantKind::Cloud.is_cloud());
        assert_eq!(TenantKind::Cloud.as_str(), "cloud");
        assert_eq!(TenantKind::SelfHosted.as_str(), "self-hosted");
    }

    #[test]
    fn host_isolation_policy_isolates_cloud_and_self_hosted_orchestrators() {
        let desktop = HostIsolationPolicy::for_daemon(TenantKind::SelfHosted, false);
        assert_eq!(desktop.catalog, HostCatalogPolicy::HostLocal);
        assert!(!desktop.catalog.is_isolated());
        assert!(desktop.allow_head_execution);
        assert!(desktop.allow_host_credentials);

        let orchestrator = HostIsolationPolicy::for_daemon(TenantKind::SelfHosted, true);
        assert_eq!(orchestrator.catalog, HostCatalogPolicy::TenantIsolated);
        assert!(orchestrator.catalog.is_isolated());
        assert!(orchestrator.allow_head_execution);
        assert!(!orchestrator.allow_host_credentials);

        for orch in [false, true] {
            let cloud = HostIsolationPolicy::for_daemon(TenantKind::Cloud, orch);
            assert_eq!(cloud.catalog, HostCatalogPolicy::TenantIsolated);
            assert!(cloud.catalog.is_isolated());
            assert!(!cloud.allow_head_execution);
            assert!(!cloud.allow_host_credentials);
        }
    }
}
