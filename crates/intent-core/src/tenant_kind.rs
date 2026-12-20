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

/// `error.data.code` of a cloud-tenant refusal: the path is managed by the
/// Intent cloud (the account API, or a machine) rather than this server.
pub const CLOUD_MANAGED_CODE: &str = "cloud-managed";

#[cfg(test)]
mod tests {
    use super::TenantKind;

    #[test]
    fn default_is_self_hosted() {
        assert_eq!(TenantKind::default(), TenantKind::SelfHosted);
        assert!(!TenantKind::default().is_cloud());
        assert!(TenantKind::Cloud.is_cloud());
        assert_eq!(TenantKind::Cloud.as_str(), "cloud");
        assert_eq!(TenantKind::SelfHosted.as_str(), "self-hosted");
    }
}
