//! What kind of tenant a server serves: a cloud tenant (an Intent cloud
//! account's tenant, run on shared server pods) or a self-hosted one (the
//! desktop daemon's single tenant, or a tenant of a self-hosted server).
//!
//! A cloud tenant turns off every credential path and every path that runs
//! a process or reads host paths on the server (the "head"): its users sign
//! in through the account API, and its work runs on machines (monorepo
//! cloud accounts design, §6.8). The kind is fixed when the tenant opens,
//! before any of its work starts, and never changes while it is served.

use std::path::{Path, PathBuf};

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

/// Host-catalog isolation mode paired with the isolated bundled-skills root.
///
/// Combines [`HostCatalogPolicy`] and the per-tenant/per-server bundled-skills
/// path into one required value so callers cannot pass
/// [`HostCatalogPolicy::TenantIsolated`] while silently forgetting the tenant's
/// bundled-skills directory.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CatalogScope {
    /// Desktop / single-user daemon: reads and watches local `$HOME` plugins,
    /// user skills, user specialists, and `$HOME/.intent/bundled-skills`.
    HostLocal,
    /// Multi-tenant or orchestrator server (`intentd-server` or
    /// `intentd serve --orchestrator`): never reads, mutates, or watches the
    /// server process's `$HOME`; resolves Intent's bundled skills under
    /// `bundled_skills` (or a process-scoped isolated cache dir when `None`).
    TenantIsolated {
        /// Per-tenant or per-server bundled-skills directory (e.g.
        /// `<tenant>/scratch/bundled-skills` or `<data_dir>/bundled-skills`),
        /// or `None` to fall back to a process-scoped isolated cache dir.
        bundled_skills: Option<PathBuf>,
    },
}

impl CatalogScope {
    /// Construct a [`Self::TenantIsolated`] scope with an explicit per-tenant
    /// or per-server bundled-skills directory.
    #[must_use]
    pub const fn tenant_isolated(bundled_skills: Option<PathBuf>) -> Self {
        Self::TenantIsolated { bundled_skills }
    }

    /// Construct a [`CatalogScope`] from a [`HostCatalogPolicy`] and an
    /// optional isolated bundled-skills directory (ignored for
    /// [`HostCatalogPolicy::HostLocal`]).
    #[must_use]
    pub fn from_policy(policy: HostCatalogPolicy, bundled_skills: Option<PathBuf>) -> Self {
        match policy {
            HostCatalogPolicy::HostLocal => Self::HostLocal,
            HostCatalogPolicy::TenantIsolated => Self::TenantIsolated { bundled_skills },
        }
    }

    /// Underlying [`HostCatalogPolicy`].
    #[must_use]
    pub const fn policy(&self) -> HostCatalogPolicy {
        match self {
            Self::HostLocal => HostCatalogPolicy::HostLocal,
            Self::TenantIsolated { .. } => HostCatalogPolicy::TenantIsolated,
        }
    }

    /// Whether server `$HOME` plugin/skill catalogs and host watchers are disabled.
    #[must_use]
    pub const fn is_isolated(&self) -> bool {
        matches!(self, Self::TenantIsolated { .. })
    }

    /// Explicit bundled-skills root for isolated servers, or `None` for
    /// [`Self::HostLocal`] or when using the process-scoped isolated fallback.
    #[must_use]
    pub fn bundled_skills(&self) -> Option<&Path> {
        match self {
            Self::HostLocal => None,
            Self::TenantIsolated { bundled_skills } => bundled_skills.as_deref(),
        }
    }
}

/// Whether a daemon or listener permits pod-local head execution and `/tunnel`
/// to pod loopback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum HeadExecutionPolicy {
    /// Refused (default for `TenantKind::Cloud` always, and for
    /// `TenantKind::SelfHosted` orchestrators unless opted in).
    #[default]
    Refused,
    /// Allowed (desktop `intentd`, or single-host self-hosted orchestrators
    /// started with `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1`).
    Allowed,
}

impl HeadExecutionPolicy {
    /// Whether pod-local head execution and `/tunnel` are allowed.
    #[must_use]
    pub const fn is_allowed(self) -> bool {
        matches!(self, Self::Allowed)
    }

    /// Construct from a boolean flag.
    #[must_use]
    pub const fn from_allowed(allowed: bool) -> Self {
        if allowed {
            Self::Allowed
        } else {
            Self::Refused
        }
    }
}

/// Typed host-isolation policy for a daemon or `intentd-server` tenant.
///
/// Replaces scattered `tenant_kind().is_cloud()` / `orchestrator_mode()` checks
/// with explicit capabilities:
/// - `catalog`: whether server `$HOME` plugins, user skills, plugin MCP
///   servers, and host skill watchers are isolated ([`HostCatalogPolicy`]).
/// - `allow_head_execution`: whether work may fall back to running processes,
///   reading host paths, or opening `/tunnel` loopback forwards on the server
///   host (`false` for `TenantKind::Cloud` always; `false` by default for
///   `TenantKind::SelfHosted` orchestrators unless explicitly opted in via
///   [`ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV`]; `true` for desktop `intentd`).
/// - `allow_host_credentials`: whether the daemon may sync into `$HOME/.config/gh`
///   or fall back to ambient host env/`gh` credentials (`false` for all
///   orchestrator and cloud tenants).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct HostIsolationPolicy {
    pub catalog: HostCatalogPolicy,
    pub allow_head_execution: bool,
    pub allow_host_credentials: bool,
}

/// Explicit opt-in environment variable allowing single-host self-hosted
/// orchestrators to run pod-local head execution (`host.exec`, `host.execStream`,
/// `terminal.create`, local script fallbacks, `app.exec.run`, `app.fs.*`, local
/// attachment `sourcePath`, and local checkout fallbacks) and `/tunnel` to pod
/// loopback.
///
/// Defaults to `false` (off) on orchestrators so multi-replica pods do not
/// expose pod-local execution or loopback services. Ignored for
/// [`TenantKind::Cloud`], which always refuses head execution and `/tunnel`.
pub const ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV: &str = "INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION";

/// Plain-text HTTP 403 body returned when `/tunnel` is refused on a
/// self-hosted orchestrator whose head execution opt-in is disabled.
pub const TUNNEL_ORCHESTRATOR_REFUSAL_BODY: &str = "/tunnel to pod loopback is disabled on orchestrators by default; set INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1 for single-host deployments\n";

/// Parse [`ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV`].
///
/// Unset, blank, `0`, or `false` (case-insensitive) disables head execution and
/// `/tunnel` on orchestrators (the safe default). `1` or `true` enables them
/// for single-host self-hosted orchestrators. Any other value fails closed.
///
/// # Errors
/// When a non-empty value is not `1`/`true`/`0`/`false`.
pub fn parse_orchestrator_allow_head_execution(raw: Option<&str>) -> Result<bool, String> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(false);
    };
    if trimmed.eq_ignore_ascii_case("1") || trimmed.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if trimmed.eq_ignore_ascii_case("0") || trimmed.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(format!(
            "{ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV}: {trimmed:?} is not 1/true/0/false"
        ))
    }
}

/// User- and operator-facing refusal detail for head execution on a
/// self-hosted orchestrator when [`ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV`] is
/// not set.
#[must_use]
pub fn orchestrator_head_execution_refusal_message(what: &str) -> String {
    format!(
        "{what} is disabled on the orchestrator host by default; run it on a connected \
         machine or set {ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV}=1 for single-host deployments"
    )
}

impl HostIsolationPolicy {
    /// Derive the default policy for a daemon with `(kind, orchestrator_mode)`.
    ///
    /// Self-hosted orchestrators default to `allow_head_execution = false`;
    /// pass the validated [`ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV`] opt-in to
    /// [`Self::for_daemon_with_head_execution`] when explicitly enabled.
    #[must_use]
    pub const fn for_daemon(kind: TenantKind, orchestrator_mode: bool) -> Self {
        Self::for_daemon_with_head_execution(kind, orchestrator_mode, false)
    }

    /// Derive the policy for `(kind, orchestrator_mode)` with an explicit
    /// single-host orchestrator opt-in for head execution and `/tunnel`.
    ///
    /// - Desktop (`TenantKind::SelfHosted`, `orchestrator_mode == false`):
    ///   `allow_head_execution` is always `true`.
    /// - Cloud (`TenantKind::Cloud`): `allow_head_execution` is always `false`,
    ///   even if `orchestrator_allow_head_execution` is `true`.
    /// - Self-hosted orchestrator (`TenantKind::SelfHosted`,
    ///   `orchestrator_mode == true`): `allow_head_execution` equals
    ///   `orchestrator_allow_head_execution`.
    #[must_use]
    pub const fn for_daemon_with_head_execution(
        kind: TenantKind,
        orchestrator_mode: bool,
        orchestrator_allow_head_execution: bool,
    ) -> Self {
        Self {
            catalog: HostCatalogPolicy::for_daemon(kind, orchestrator_mode),
            allow_head_execution: !kind.is_cloud()
                && (!orchestrator_mode || orchestrator_allow_head_execution),
            allow_host_credentials: !kind.is_cloud() && !orchestrator_mode,
        }
    }
}

/// `error.data.code` of a cloud-tenant refusal: the path is managed by the
/// Intent cloud (the account API, or a machine) rather than this server.
pub const CLOUD_MANAGED_CODE: &str = "cloud-managed";

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::{
        parse_orchestrator_allow_head_execution, CatalogScope, HostCatalogPolicy,
        HostIsolationPolicy, TenantKind,
    };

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
        assert!(!orchestrator.allow_head_execution);
        assert!(!orchestrator.allow_host_credentials);

        let single_host_orch =
            HostIsolationPolicy::for_daemon_with_head_execution(TenantKind::SelfHosted, true, true);
        assert_eq!(single_host_orch.catalog, HostCatalogPolicy::TenantIsolated);
        assert!(single_host_orch.allow_head_execution);
        assert!(!single_host_orch.allow_host_credentials);

        for orch in [false, true] {
            for allow in [false, true] {
                let cloud = HostIsolationPolicy::for_daemon_with_head_execution(
                    TenantKind::Cloud,
                    orch,
                    allow,
                );
                assert_eq!(cloud.catalog, HostCatalogPolicy::TenantIsolated);
                assert!(cloud.catalog.is_isolated());
                assert!(!cloud.allow_head_execution);
                assert!(!cloud.allow_host_credentials);
            }
        }
    }

    #[test]
    fn parse_orchestrator_allow_head_execution_accepts_bools_and_rejects_invalid() {
        assert_eq!(parse_orchestrator_allow_head_execution(None), Ok(false));
        assert_eq!(parse_orchestrator_allow_head_execution(Some("")), Ok(false));
        assert_eq!(
            parse_orchestrator_allow_head_execution(Some("  ")),
            Ok(false)
        );
        assert_eq!(
            parse_orchestrator_allow_head_execution(Some("0")),
            Ok(false)
        );
        assert_eq!(
            parse_orchestrator_allow_head_execution(Some("false")),
            Ok(false)
        );
        assert_eq!(
            parse_orchestrator_allow_head_execution(Some("FALSE")),
            Ok(false)
        );
        assert_eq!(parse_orchestrator_allow_head_execution(Some("1")), Ok(true));
        assert_eq!(
            parse_orchestrator_allow_head_execution(Some("true")),
            Ok(true)
        );
        assert_eq!(
            parse_orchestrator_allow_head_execution(Some(" TRUE ")),
            Ok(true)
        );
        assert!(parse_orchestrator_allow_head_execution(Some("yes")).is_err());
        assert!(parse_orchestrator_allow_head_execution(Some("2")).is_err());
    }

    #[test]
    fn catalog_scope_pairs_isolation_mode_with_bundled_skills_root() {
        let local = CatalogScope::from_policy(
            HostCatalogPolicy::HostLocal,
            Some(PathBuf::from("/ignored/bundled-skills")),
        );
        assert_eq!(local, CatalogScope::HostLocal);
        assert_eq!(local.policy(), HostCatalogPolicy::HostLocal);
        assert!(!local.is_isolated());
        assert_eq!(local.bundled_skills(), None);

        let root = PathBuf::from("/tenant/scratch/bundled-skills");
        let isolated =
            CatalogScope::from_policy(HostCatalogPolicy::TenantIsolated, Some(root.clone()));
        assert_eq!(
            isolated,
            CatalogScope::TenantIsolated {
                bundled_skills: Some(root.clone())
            }
        );
        assert_eq!(isolated.policy(), HostCatalogPolicy::TenantIsolated);
        assert!(isolated.is_isolated());
        assert_eq!(isolated.bundled_skills(), Some(Path::new(&root)));

        let isolated_fallback = CatalogScope::tenant_isolated(None);
        assert_eq!(
            isolated_fallback.policy(),
            HostCatalogPolicy::TenantIsolated
        );
        assert!(isolated_fallback.is_isolated());
        assert_eq!(isolated_fallback.bundled_skills(), None);
    }
}
