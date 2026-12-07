//! Composition root for intentd.
//!
//! `intent-services` (core) owns the [`Services`] state and the feature ports;
//! the feature crates (`intent-svc-*`) implement those ports above it. This
//! crate is the one place that wires them together: [`compose`] registers
//! every feature on a core [`Services`], and [`StartupExt`] carries the
//! feature-owned entry points the daemon calls once at boot.
//!
//! intentd builds its `Services` through [`compose`] and reaches the feature
//! crates only through this crate. Tests that need several features at once
//! (or a feature plus `intent-transport`) live in this crate's `tests/`, so
//! core and `intent-transport` never depend on a feature crate, not even as
//! a dev-dependency.

use std::future::Future;

use intent_services::Services;

pub mod agents;
pub mod resume;
pub mod shutdown;
pub mod tenant;

/// Workspace transfer (plan, export, import), re-exported for the daemon and
/// its integration tests.
pub use intent_svc_transfer as transfer;

/// Remote agents on a configured execution node, re-exported for the daemon
/// and its integration tests.
pub use intent_svc_remote as remote;

/// Runtime (scripts, hooks, terminals, browser tabs, sandboxes) entry points
/// the daemon calls on [`Services`] at startup.
pub use intent_svc_runtime::RuntimeServicesExt;

/// Register every feature crate on `services`, then run the startup check.
///
/// Call this on the freshly built core services, before the daemon hands
/// them out.
///
/// # Panics
///
/// If a feature port declared in core is still unregistered (see
/// [`assert_feature_ports_registered`]): the daemon fails at boot instead of
/// answering that feature's calls with its "unavailable" error.
#[must_use]
pub fn compose(services: Services) -> Services {
    let services = intent_svc_runtime::register(services);
    let services = intent_svc_transfer::register(services);
    let services = intent_svc_remote::register(services);
    assert_feature_ports_registered(&services);
    services
}

/// The startup check [`compose`] runs: every feature port core declares has
/// a registered implementation.
///
/// # Panics
///
/// Naming the unregistered ports, if any.
pub fn assert_feature_ports_registered(services: &Services) {
    let missing = services.unregistered_feature_ports();
    assert!(
        missing.is_empty(),
        "intent_app::compose: feature ports not registered: {}",
        missing.join(", ")
    );
}

/// Feature-owned entry points the daemon calls on [`Services`] at startup.
pub trait StartupExt {
    /// Delete export staging directories left behind by a previous daemon
    /// run. Called once at boot.
    fn sweep_stale_export_staging(&self) -> impl Future<Output = ()> + Send;

    /// Give the remote feature the tailcat binary used to reach exposed
    /// machines over their tailcat address. Nothing is dialed until a
    /// machine is needed.
    fn configure_remote_machines(&self, tailcat_bin: Option<std::path::PathBuf>);

    /// Keep the local runner, which gives isolated agents their own
    /// checkout on this computer, under `data_dir` (regular daemons only).
    fn configure_local_runner(&self, data_dir: &std::path::Path);

    /// Orchestrator mode: own machine links through store leases, so any
    /// process of the tenant can hold any link. The desktop never calls it
    /// and keeps owning every link it dials.
    fn use_leased_link_ownership(&self);

    /// Start the connector to every exposed machine that may still run this
    /// backend's agents, so it reconnects in the background and claims them.
    fn resume_exposed_machines(&self) -> impl Future<Output = Vec<String>> + Send;
}

impl StartupExt for Services {
    fn sweep_stale_export_staging(&self) -> impl Future<Output = ()> + Send {
        intent_svc_transfer::TransferServicesExt::sweep_stale_export_staging(self)
    }

    fn configure_remote_machines(&self, tailcat_bin: Option<std::path::PathBuf>) {
        intent_svc_remote::RemoteServicesExt::configure_remote_machines(self, tailcat_bin);
    }

    fn configure_local_runner(&self, data_dir: &std::path::Path) {
        intent_svc_remote::RemoteServicesExt::configure_local_runner(self, data_dir);
    }

    fn use_leased_link_ownership(&self) {
        intent_svc_remote::RemoteServicesExt::use_leased_link_ownership(self);
    }

    fn resume_exposed_machines(&self) -> impl Future<Output = Vec<String>> + Send {
        intent_svc_remote::RemoteServicesExt::resume_exposed_machines(self)
    }
}
