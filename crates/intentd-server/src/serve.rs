//! Serving one tenant: open it under its lease, build its `Services`, and
//! start its work under its self-fence (see the crate docs for the order).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use intent_app::tenant::{Admission, ClientConnections, TenantRuntime};
use intent_app::{RuntimeServicesExt as _, StartupExt as _};
use intent_core::tenant_fence::{SelfFenceReport, TenantFence, SELF_FENCE_STEP_BUDGET};
use intent_core::{Error, Result, TenantKind};
use intent_services::host_exec_stream::HostExecStreamRegistry;
use intent_services::replica::ReplicaState;
use intent_services::retention::TenantSweepTiming;
use intent_services::settings_store_follower::{
    StoreSettingsFollower, DEFAULT_POLL_INTERVAL, NETWORKED_FALLBACK_POLL_INTERVAL,
};
use intent_services::{AgentManager, EventBus, Services, SettingsRegistry};
use intent_store::postgres::{
    LeaseHeld, OpenClaim, PgPool, PostgresOptions, SecretKeyring, TenantId, TenantLeaseKeeper,
    LEASE_FENCE_MARGIN, LEASE_TTL,
};
use intent_store::{OrchestratorOnly, Store, TenantState, TenantStateMove};
use intent_transport::PrimaryReverseRegistry;

/// How a tenant's lease is held: claimed and renewed for `ttl`, with the
/// fence firing `margin` before the lease's local deadline when no renewal
/// succeeded ([`TenantLeaseKeeper::spawn_with_margin`]). Once it fires, each
/// self-fence step may take `step_budget` before the runner moves on
/// ([`SELF_FENCE_STEP_BUDGET`] by default, sized to fit `margin`).
#[derive(Debug, Clone, Copy)]
pub struct LeaseTiming {
    pub ttl: Duration,
    pub margin: Duration,
    pub step_budget: Duration,
    /// How often the owner republishes its unchanged agent counts for its
    /// replicas (`crate::agent_counts`); they go stale after three.
    pub agent_counts_heartbeat: Duration,
}

impl Default for LeaseTiming {
    fn default() -> Self {
        Self {
            ttl: LEASE_TTL,
            margin: LEASE_FENCE_MARGIN,
            step_budget: SELF_FENCE_STEP_BUDGET,
            agent_counts_heartbeat: crate::agent_counts::HEARTBEAT,
        }
    }
}

/// One tenant this process serves.
pub struct ServedTenant {
    tenant: String,
    dir: PathBuf,
    services: Services,
    secrets: Arc<crate::secrets::TenantSecrets>,
    bus: EventBus,
    runtime: TenantRuntime,
    /// The tenant's reverse registry: installed in `services` before any
    /// clone of it exists, and shared by its client listeners, so agent
    /// browser actions reach the desktops those listeners connect.
    reverse: Arc<PrimaryReverseRegistry>,
    fence: TenantFence,
    /// Keeps (renews) the lease; dropping it fires the fence.
    lease: TenantLeaseKeeper,
    /// The tenant's agent manager: `services` holds only a weak handle, so
    /// this one keeps every `agent.*` turn running while the tenant serves.
    agents: Arc<AgentManager>,
    /// The tenant's settings follower ([`follow_settings`]): stopped by the
    /// fence, and joined by [`ServedTenant::drain`] and
    /// [`ServedTenant::stopped`] before they return.
    settings_follower: SettingsFollowerSlot,
    report: Option<tokio::task::JoinHandle<SelfFenceReport>>,
}

/// The running settings follower, until someone stops it. Whoever stops it
/// first joins it; a second caller waits on the lock until that join ends,
/// so every caller returns only once the follower has ended.
#[derive(Clone, Default)]
struct SettingsFollowerSlot(Arc<tokio::sync::Mutex<Option<StoreSettingsFollower>>>);

impl SettingsFollowerSlot {
    async fn stop(&self) {
        let mut slot = self.0.lock().await;
        if let Some(follower) = slot.as_mut() {
            follower.shutdown().await;
        }
        *slot = None;
    }

    async fn stop_with_budget(&self, budget: Duration) -> bool {
        let Ok(mut slot) = tokio::time::timeout(budget, self.0.lock()).await else {
            return true;
        };
        let timed_out = if let Some(follower) = slot.as_mut() {
            follower.shutdown_with_budget(budget).await
        } else {
            false
        };
        *slot = None;
        timed_out
    }

    fn running(&self) -> bool {
        self.0
            .try_lock()
            .map_or(true, |slot| slot.as_ref().is_some_and(|f| !f.is_finished()))
    }
}

/// Releases the tenant's machine-run hooks when dropped: they hold the
/// tenant's `Services`, which hold the machine runs.
struct ReleaseMachineRuns(Services);

impl Drop for ReleaseMachineRuns {
    fn drop(&mut self) {
        self.0.release_machine_runs();
    }
}

/// The tenant's work is admitted until its fence fires.
struct Unfenced(TenantFence);

impl Admission for Unfenced {
    fn allowed(&self) -> bool {
        !self.0.is_fenced()
    }
}

/// Open tenant `tenant` on `pool` as `instance` and start serving it, with
/// its files under [`crate::tenant_dir`] of `data_dir`, its secrets in its
/// Postgres rows, sealed with `keyring` ([`crate::secrets`]), and its
/// settings in its Postgres row ([`crate::settings`]). Call it on the
/// multi-thread runtime: the secret and settings stores need it.
///
/// # Errors
/// For an invalid tenant id; `Error::SchemaMismatch` when the schema does
/// not match this build; `Error::NotOwner` when another instance holds a
/// live lease (nothing was written); when head's git receive hooks, the
/// tenant's directory or its settings cannot be set up; when the runtime is
/// not multi-thread.
pub async fn serve_tenant(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
) -> Result<ServedTenant> {
    serve_tenant_with(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        TenantSweepTiming::default(),
        keyring,
        orchestrator,
    )
    .await
}

/// [`serve_tenant`], with the tenant's store sweep jobs (event retention and
/// the idempotency reaper) on `sweeps`' timing.
///
/// # Errors
/// As [`serve_tenant`].
#[expect(clippy::too_many_arguments)]
pub async fn serve_tenant_with(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    sweeps: TenantSweepTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
) -> Result<ServedTenant> {
    serve_tenant_with_kind(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        sweeps,
        keyring,
        orchestrator,
        TenantKind::SelfHosted,
    )
    .await
}

/// [`serve_tenant_with`] for a tenant of `kind` ([`TenantKind`]): a cloud
/// tenant's `Services` refuse every credential path and every path that
/// runs on this host from before any of its work starts.
///
/// # Errors
/// As [`serve_tenant`].
#[expect(clippy::too_many_arguments)]
pub async fn serve_tenant_with_kind(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    sweeps: TenantSweepTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    kind: TenantKind,
) -> Result<ServedTenant> {
    let claimed = try_serve_tenant_with(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        &sweeps,
        keyring,
        orchestrator,
        ClaimMode::Start,
        kind,
        default_repos_transport(kind),
        crate::object_storage::object_storage_for_tenant(kind),
    )
    .await?;
    match claimed {
        Claimed::Served(served) => Ok(*served),
        Claimed::Held(held) => Err(held.into_error()),
        Claimed::NotOpen(state) => Err(not_open(tenant, state)),
    }
}

/// [`serve_tenant_with_kind`] with an explicit [`crate::repos::ReposTransport`]
/// (`ReposServiceClient` or `InProcessReposTransport`).
///
/// # Errors
/// As [`serve_tenant`].
#[expect(clippy::too_many_arguments)]
pub async fn serve_tenant_with_kind_and_repos_transport(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    sweeps: TenantSweepTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    kind: TenantKind,
    repos_transport: Option<Arc<dyn crate::repos::ReposTransport>>,
) -> Result<ServedTenant> {
    let claimed = try_serve_tenant_with(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        &sweeps,
        keyring,
        orchestrator,
        ClaimMode::Start,
        kind,
        repos_transport,
        crate::object_storage::object_storage_for_tenant(kind),
    )
    .await?;
    match claimed {
        Claimed::Served(served) => Ok(*served),
        Claimed::Held(held) => Err(held.into_error()),
        Claimed::NotOpen(state) => Err(not_open(tenant, state)),
    }
}

/// [`serve_tenant_with_kind`] with an explicit `intentd-repos` client
/// (`None` installs [`intent_services::repository_host::UnconfiguredCloudRepositoryHost`]
/// for cloud tenants, failing closed with `cloud-managed`).
///
/// # Errors
/// As [`serve_tenant`].
#[expect(clippy::too_many_arguments)]
pub async fn serve_tenant_with_kind_and_repos(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    sweeps: TenantSweepTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    kind: TenantKind,
    repos_client: Option<Arc<crate::repos::ReposServiceClient>>,
) -> Result<ServedTenant> {
    serve_tenant_with_kind_and_repos_transport(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        sweeps,
        keyring,
        orchestrator,
        kind,
        repos_client.map(|c| c as Arc<dyn crate::repos::ReposTransport>),
    )
    .await
}

/// [`serve_tenant_with_kind`] with explicit [`crate::repos::ReposTransport`]
/// and [`crate::object_storage::ObjectStorageBackend`].
///
/// # Errors
/// As [`serve_tenant`].
#[expect(clippy::too_many_arguments)]
pub async fn serve_tenant_with_kind_and_transports(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    sweeps: TenantSweepTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    kind: TenantKind,
    repos_transport: Option<Arc<dyn crate::repos::ReposTransport>>,
    object_storage: Option<Arc<crate::object_storage::ObjectStorageBackend>>,
) -> Result<ServedTenant> {
    let claimed = try_serve_tenant_with(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        &sweeps,
        keyring,
        orchestrator,
        ClaimMode::Start,
        kind,
        repos_transport,
        object_storage,
    )
    .await?;
    match claimed {
        Claimed::Served(served) => Ok(*served),
        Claimed::Held(held) => Err(held.into_error()),
        Claimed::NotOpen(state) => Err(not_open(tenant, state)),
    }
}

/// [`serve_tenant_with_kind`] with explicit `intentd-repos` client and object
/// storage backend (`None` fails closed with `cloud-managed` for cloud tenants).
///
/// # Errors
/// As [`serve_tenant`].
#[expect(clippy::too_many_arguments)]
pub async fn serve_tenant_with_kind_and_deps(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    sweeps: TenantSweepTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    kind: TenantKind,
    repos_client: Option<Arc<crate::repos::ReposServiceClient>>,
    object_storage: Option<Arc<crate::object_storage::ObjectStorageBackend>>,
) -> Result<ServedTenant> {
    serve_tenant_with_kind_and_transports(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        sweeps,
        keyring,
        orchestrator,
        kind,
        repos_client.map(|c| c as Arc<dyn crate::repos::ReposTransport>),
        object_storage,
    )
    .await
}

/// A start never refuses a tenant's state (it reopens it): an internal
/// error if one did.
fn not_open(tenant: &str, state: TenantState) -> Error {
    Error::Internal(format!(
        "tenant {tenant}: a start refused the {state} tenant"
    ))
}

/// What [`try_serve_tenant`] found.
pub enum Serving {
    /// This process serves the tenant (boxed: it is large).
    Served(Box<ServedTenant>),
    /// Another instance holds a live lease on the tenant: nothing was
    /// claimed, written or started.
    Held(LeaseHeld),
}

/// [`serve_tenant`], with another instance's live lease as
/// [`Serving::Held`] instead of `Error::NotOwner`, so a caller can tell
/// that refusal from a failure after the claim.
///
/// # Errors
/// As [`serve_tenant`], except a live lease.
pub async fn try_serve_tenant(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
) -> Result<Serving> {
    try_serve_tenant_with_kind(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        keyring,
        orchestrator,
        TenantKind::SelfHosted,
    )
    .await
}

/// [`try_serve_tenant`] for a tenant of `kind`: the kind is set on the
/// tenant's services before any of its work starts (the mount reads it
/// from them). Dynamic placement passes the `tenant_placement` row's kind.
///
/// # Errors
///
/// As [`try_serve_tenant`].
#[expect(clippy::too_many_arguments)]
pub async fn try_serve_tenant_with_kind(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    kind: TenantKind,
) -> Result<Serving> {
    try_serve_tenant_with(
        pool,
        tenant,
        data_dir,
        instance,
        timing,
        &TenantSweepTiming::default(),
        keyring,
        orchestrator,
        ClaimMode::Start,
        kind,
        default_repos_transport(kind),
        crate::object_storage::object_storage_for_tenant(kind),
    )
    .await
    .and_then(|claimed| match claimed {
        Claimed::Served(served) => Ok(Serving::Served(served)),
        Claimed::Held(held) => Ok(Serving::Held(held)),
        Claimed::NotOpen(state) => Err(not_open(tenant, state)),
    })
}

/// How [`try_serve_tenant_with`] claims the tenant.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ClaimMode {
    /// A start: claim and open the tenant
    /// (`Store::try_open_postgres_owned`), reopening a closed one.
    Start,
    /// A replica's claim of a lease it saw free
    /// (`Store::try_reclaim_postgres_owned`): claim only an open tenant,
    /// never moving its state.
    Reclaim,
}

/// What [`try_serve_tenant_with`] found: [`Serving`], plus a refused
/// reclaim.
enum Claimed {
    Served(Box<ServedTenant>),
    Held(LeaseHeld),
    /// A reclaim found the tenant not open: nothing was claimed, written or
    /// started.
    NotOpen(TenantState),
}

/// Fire `fence` and give the lease back, when an open fails after the
/// claim and before the tenant's work started: another instance can claim
/// the tenant at once instead of after the TTL. `error`, for the caller.
async fn give_back(
    tenant: &str,
    fence: &TenantFence,
    lease: &TenantLeaseKeeper,
    error: Error,
) -> Error {
    fence.fire(format!("the tenant did not open: {error}"));
    if let Err(release) = lease.release().await {
        tracing::warn!(tenant, %release, "could not release the tenant lease");
    }
    error
}

/// Resolve the process-wide [`crate::repos::ReposTransport`] for `kind`.
///
/// - `TenantKind::Cloud` only ever uses the remote `intentd-repos` client
///   (`INTENTD_REPOS_URL`), never the in-process engine.
/// - `TenantKind::SelfHosted` returns `None` unless `INTENTD_ORCHESTRATOR_STORAGE_MODE=object`
///   is active; when active, prefers `INTENTD_REPOS_URL` and falls back to `in_process_repos()`.
fn default_repos_transport(kind: TenantKind) -> Option<Arc<dyn crate::repos::ReposTransport>> {
    if kind.is_cloud() {
        return crate::repos::repos_client().map(|c| c as Arc<dyn crate::repos::ReposTransport>);
    }
    if crate::object_storage::orchestrator_storage_mode_if_installed()
        != Some(crate::object_storage::OrchestratorStorageMode::Object)
    {
        return None;
    }
    if let Some(client) = crate::repos::repos_client() {
        return Some(client as Arc<dyn crate::repos::ReposTransport>);
    }
    crate::repos::in_process_repos().map(|t| t as Arc<dyn crate::repos::ReposTransport>)
}

/// Whether opening a tenant of `kind` with `repos_transport` keeps a local
/// hub mirror under `<tenant_dir>/workspaces`.
fn uses_local_mirror(
    kind: TenantKind,
    repos_transport: Option<&Arc<dyn crate::repos::ReposTransport>>,
) -> bool {
    if kind.is_cloud() || repos_transport.is_some() {
        return false;
    }
    crate::object_storage::orchestrator_storage_mode_if_installed()
        != Some(crate::object_storage::OrchestratorStorageMode::Object)
}

/// Whether a tenant of `kind` with `object_storage` uses object-backed A7
/// storage ports rather than legacy tenant-dir disk roots.
fn uses_object_backed_storage(
    kind: TenantKind,
    object_storage: Option<&Arc<crate::object_storage::ObjectStorageBackend>>,
) -> bool {
    kind.is_cloud()
        || object_storage.is_some()
        || crate::object_storage::orchestrator_storage_mode_if_installed()
            == Some(crate::object_storage::OrchestratorStorageMode::Object)
}

/// Preflight guard for `TenantKind::SelfHosted` tenants opening in object mode:
/// refuse to open if legacy on-disk repositories or A7 files/rows exist so
/// existing data is never silently hidden (R22, R23).
async fn check_legacy_storage_preflight(
    store: &Store,
    dir: &Path,
    tenant: &str,
    check_repos: bool,
    check_a7: bool,
) -> Result<()> {
    let mut findings = Vec::new();
    if check_repos {
        let workspaces_dir = dir.join("workspaces");
        if crate::startup_migration::dir_is_non_empty(&workspaces_dir).await? {
            findings.push(format!("non-empty {}", workspaces_dir.display()));
        }
        let workspaces = store
            .list_workspaces(intent_core::WorkspaceListFilter {
                include_archived: true,
                include_retired: true,
            })
            .await?;
        let unmigrated_rows = workspaces
            .iter()
            .filter(|ws| crate::startup_migration::workspace_has_legacy_paths(ws))
            .count();
        if unmigrated_rows > 0 {
            findings.push(format!(
                "{unmigrated_rows} workspace row(s) with repo_id IS NULL and local repo/worktree path set"
            ));
        }
    }
    if check_a7 {
        for legacy_dir in [
            dir.join("assets"),
            dir.join("apps"),
            dir.join("script-output"),
            chief_cwd_root(dir).join(".intent").join("attachments"),
        ] {
            if crate::startup_migration::dir_is_non_empty(&legacy_dir).await? {
                findings.push(format!("non-empty {}", legacy_dir.display()));
            }
        }
        let obj_store = intent_store::postgres::TenantObjectStore::new(store)?;
        let unmigrated_attachments = obj_store.count_unmigrated_attachments().await?;
        if unmigrated_attachments > 0 {
            findings.push(format!(
                "{unmigrated_attachments} attachment row(s) with object_key IS NULL"
            ));
        }
        let app_records = store.list_app_records().await?;
        let unmigrated_apps = app_records
            .iter()
            .filter(|json| crate::startup_migration::app_record_missing_bundle_files(json))
            .count();
        if unmigrated_apps > 0 {
            findings.push(format!(
                "{unmigrated_apps} installed app(s) without object-backed bundleFiles"
            ));
        }
    }
    if findings.is_empty() {
        return Ok(());
    }
    Err(Error::Internal(format!(
        "tenant {tenant}: unmigrated legacy on-disk storage detected ({}); \
         set {}=legacy to keep serving on-disk storage until migration runs",
        findings.join("; "),
        crate::object_storage::ORCHESTRATOR_STORAGE_MODE_ENV,
    )))
}

#[expect(clippy::too_many_arguments)]
async fn try_serve_tenant_with(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    timing: LeaseTiming,
    sweeps: &TenantSweepTiming,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    mode: ClaimMode,
    kind: TenantKind,
    repos_transport: Option<Arc<dyn crate::repos::ReposTransport>>,
    object_storage: Option<Arc<crate::object_storage::ObjectStorageBackend>>,
) -> Result<Claimed> {
    let pool_for_repos = pool.clone();
    let id = TenantId::new(tenant)?;
    let local_mirror = uses_local_mirror(kind, repos_transport.as_ref());
    // The tenant's secret store blocks on the multi-thread runtime; refuse
    // any other before the lease is claimed, so nothing is set up.
    if tokio::runtime::Handle::current().runtime_flavor()
        != tokio::runtime::RuntimeFlavor::MultiThread
    {
        return Err(Error::Internal(format!(
            "tenant {tenant}: serving needs the multi-thread Tokio runtime"
        )));
    }
    // Machines push their agents' and homes' work into this head: in legacy
    // local-mirror mode, without the hooks every push is refused. In object
    // mode `RepoEngine` / `intentd-repos` installs its own `pre-receive` hook
    // per scratch repo. Before the claim, so a failure claims nothing.
    if local_mirror {
        install_receive_hooks(data_dir).map_err(|e| {
            Error::Internal(format!("tenant {tenant}: node git receive hooks: {e}"))
        })?;
    }
    let (store, lease) = match mode {
        ClaimMode::Start => {
            let opened = Store::try_open_postgres_owned(
                pool,
                id,
                PostgresOptions::default(),
                instance,
                timing.ttl,
                orchestrator,
            )
            .await?;
            match opened {
                Ok(opened) => opened,
                Err(held) => return Ok(Claimed::Held(held)),
            }
        }
        ClaimMode::Reclaim => {
            let claimed = Store::try_reclaim_postgres_owned(
                pool,
                id,
                PostgresOptions::default(),
                instance,
                timing.ttl,
                orchestrator,
            )
            .await?;
            match claimed {
                OpenClaim::Owned(store, lease) => (*store, lease),
                OpenClaim::Held(held) => return Ok(Claimed::Held(held)),
                OpenClaim::NotOpen(state) => return Ok(Claimed::NotOpen(state)),
            }
        }
    };
    let epoch = lease.epoch;
    let lease = TenantLeaseKeeper::spawn_with_margin(store.clone(), lease, timing.margin);
    let fence = lease.fence();
    let dir = crate::tenant_dir(data_dir, tenant);
    // Until the tenant's work starts, a failure gives the lease back and
    // cleans up any scratch directory created during open.
    macro_rules! or_give_back {
        ($result:expr) => {
            match $result {
                Ok(value) => value,
                Err(error) => {
                    crate::remove_tenant_scratch(&dir);
                    return Err(give_back(tenant, &fence, &lease, error).await);
                }
            }
        };
    }
    or_give_back!(std::fs::create_dir_all(&dir)
        .map_err(|e| Error::Internal(format!("tenant {tenant}: create {}: {e}", dir.display()))));
    let scratch = or_give_back!(crate::reset_tenant_scratch(&dir).map_err(|e| {
        Error::Internal(format!(
            "tenant {tenant}: reset scratch {}: {e}",
            crate::tenant_scratch_dir(&dir).display()
        ))
    }));
    let object_backed = uses_object_backed_storage(kind, object_storage.as_ref());
    if local_mirror {
        crate::process::probe_cow(dir.join("workspaces"));
    }
    if !kind.is_cloud() {
        if !local_mirror || object_backed {
            let report = or_give_back!(
                crate::startup_migration::migrate_tenant_on_startup(
                    crate::startup_migration::MigrationParams {
                        pool: &pool_for_repos,
                        store: &store,
                        dir: &dir,
                        scratch: &scratch,
                        tenant,
                        lease_epoch: epoch,
                        fence: &fence,
                        migrate_repos: !local_mirror,
                        migrate_a7: object_backed,
                        object_storage: object_storage.as_ref(),
                    }
                )
                .await
            );
            // Skip redundant table scans when the O(1) marker + empty-dirs fast
            // path already proved the tenant clean (R25).
            if !report.fast_path {
                or_give_back!(
                    check_legacy_storage_preflight(
                        &store,
                        &dir,
                        tenant,
                        !local_mirror,
                        object_backed
                    )
                    .await
                );
            }
        }
        // Any legacy-mode open (repos or A7) can create new legacy rows/files
        // on disk: clear the O(1) migration marker so a subsequent upgrade to
        // `object` mode runs migration + preflight in full instead of skipping.
        if local_mirror || !object_backed {
            or_give_back!(
                store
                    .delete_setting(crate::startup_migration::MIGRATION_VERSION_SETTING_KEY)
                    .await
            );
        }
    }
    let bus = or_give_back!(crate::tenant_bus(&store, tenant).await);
    let reverse = Arc::new(PrimaryReverseRegistry::new());
    let secrets = Arc::new(or_give_back!(crate::secrets::TenantSecrets::new(
        &store, keyring
    )));
    let settings = Arc::new(or_give_back!(crate::settings::TenantSettings::new(&store)
        .and_then(|settings| SettingsRegistry::load_from_store(Arc::new(settings)))));
    let provider_profiles = Arc::new(or_give_back!(
        crate::provider_profiles::TenantProviderProfiles::new(&store).and_then(|profiles| {
            intent_services::ProviderProfileStore::load_from_store(Arc::new(profiles))
        })
    ));
    let user_specialists = Arc::new(or_give_back!(crate::specialists::TenantSpecialists::new(
        &store
    )
    .and_then(|specialists| {
        intent_services::UserSpecialistsStore::load_from_backend(Arc::new(specialists))
    })));
    let services = or_give_back!(tenant_services(
        store,
        bus.clone(),
        &dir,
        reverse.clone(),
        secrets.clone(),
        settings,
        provider_profiles,
        user_specialists,
        None,
        kind,
        tenant,
        epoch,
        Some(pool_for_repos),
        repos_transport,
        object_storage,
    ));
    // Only the owner mints terminals.
    or_give_back!(lease_tenant_pty_ids(&services).await);
    let settings_follower = follow_settings(&services, &fence);
    // A cloud tenant's owner reconciles its members when a revocation
    // names one of them.
    services.follow_cloud_membership_changes();
    let mut runner = or_give_back!(intent_services::self_fence::tenant_self_fence(
        services.clone()
    )
    .ok_or_else(|| Error::Internal(format!("tenant {tenant}: the store has no fence"))))
    .with_step_budget(timing.step_budget);
    let admission = Unfenced(fence.clone());
    let recovered = match recover_tenant(&services, &bus, &dir, &scratch, &fence).await {
        Ok(recovered) => recovered,
        Err(failed) => {
            // Nothing of the tenant's work started: stop what recovery set
            // up (the agent manager, delete timers it re-armed) and give the
            // lease back so another instance claims the tenant at once.
            fence.fire("the tenant's startup recovery failed");
            if let Some(agents) = failed.agents {
                agents.shutdown().await;
            }
            let _ = runner.stop().await;
            services.release_machine_runs();
            crate::remove_tenant_scratch(&dir);
            if let Err(error) = lease.release().await {
                tracing::warn!(tenant, %error, "could not release the tenant lease");
            }
            return Err(Error::Internal(format!(
                "tenant {tenant}: startup recovery: {}",
                failed.error
            )));
        }
    };
    if !fence.is_fenced() {
        crate::tenant_watch::restore_repository_binding(&services).await;
    }
    let runtime = TenantRuntime::start_with_sweeps(
        &services,
        &scratch,
        &admission,
        &admission,
        &mut runner,
        *sweeps,
    )
    .await;
    if let Some(reap) = spawn_idle_reap(&services, &recovered.agents, &admission) {
        runner.adopt_task(reap);
    }
    if !fence.is_fenced() {
        crate::mcp::start_tenant_mcp(&services, &mut runner);
    }
    crate::tenant_watch::start(&services, &bus, &admission, &mut runner);
    crate::agent_counts::start(
        &services,
        &recovered.agents,
        &admission,
        timing.agent_counts_heartbeat,
        &mut runner,
    );
    // Owned, so released once every fence step ran: the stops run
    // concurrently and may still settle machine runs through the hooks.
    runner.own(ReleaseMachineRuns(services.clone()));
    tracing::info!(tenant, instance, epoch, "serving the tenant");
    Ok(Claimed::Served(Box::new(ServedTenant {
        tenant: tenant.to_owned(),
        dir,
        services,
        secrets,
        bus,
        runtime,
        reverse,
        fence,
        lease,
        agents: recovered.agents,
        settings_follower,
        report: Some(runner.spawn()),
    })))
}

/// Why [`recover_tenant`] failed, and the agent manager it had attached
/// by then, for the caller to stop.
struct RecoveryFailed {
    error: Error,
    agents: Option<Arc<AgentManager>>,
}

/// What [`recover_tenant`] restored.
struct Recovered {
    /// The tenant's agent manager (the strong handle: `Services` holds a
    /// weak one).
    agents: Arc<AgentManager>,
}

/// The agent state a restart left in the tenant's store, restored before
/// its work starts, in `intentd`'s order (`cmd_serve_owned`): the boot
/// settings migrations and provider profile cleanups, the agent manager
/// (so `agent.*` turns run, on machines too), stale session flags, the
/// machine connector's tailcat binary, deletes a previous owner stopped
/// part-way, the agent send queues, stop redeliveries, and the completion
/// bookkeeping. Each step is skipped once `fence` fired; the steps
/// `intentd` treats as startup failures (the settings migrations, the
/// queues) fail the open, with the agent manager attached so far.
async fn recover_tenant(
    services: &Services,
    bus: &EventBus,
    dir: &Path,
    scratch: &Path,
    fence: &TenantFence,
) -> std::result::Result<Recovered, RecoveryFailed> {
    if services.refuse_owner_start("recover_tenant") {
        return Err(RecoveryFailed {
            error: Error::Internal("a replica recovers no tenant state".into()),
            agents: None,
        });
    }
    if let Some(registry) = services.settings_registry() {
        intent_services::run_boot_settings_migrations(&registry, services.store())
            .await
            .map_err(|error| RecoveryFailed {
                error,
                agents: None,
            })?;
    }
    // Remove secrets journaled by an interrupted profile create/delete.
    services.sweep_provider_profile_secrets().await;
    services.migrate_remote_choices().await;
    let agents = intent_app::agents::start_agent_manager(
        services,
        bus,
        intent_app::agents::AgentManagerSetup {
            data_dir: scratch,
            chief_cwd_root: chief_cwd_root(dir),
            process_cap: intent_app::agents::process_cap(&services.effective_settings()),
            policy_override: None,
        },
    );
    tracing::info!(process_cap = agents.registry().cap(), "agent manager ready");
    let live = || !fence.is_fenced();
    if live() {
        // Agent sessions are process-local: every active flag a previous
        // owner left is stale, and so is every in-flight status.
        match services.store().reset_all_active_flags().await {
            Ok(0) => {}
            Ok(reset) => tracing::warn!(reset, "reset stale is_active=1 flags on startup"),
            Err(e) => tracing::warn!(error = %e, "is_active reset failed"),
        }
        match services.heal_stale_agent_sessions().await {
            Ok(0) => {}
            Ok(healed) => {
                tracing::info!(healed, "healed stale in-flight agent sessions on startup");
            }
            Err(e) => tracing::warn!(error = %e, "stale agent session heal sweep failed"),
        }
        // Usage-stats activity counters (§5.36) start for this tenant now:
        // stamp its tracked-since date when absent. Best-effort.
        services.ensure_usage_activity_tracked_since().await;
    }
    // Machines with only a tailcat route are dialed through this binary.
    // Set before the pending-delete sweep, whose deletes send machines
    // their final stops.
    services.configure_remote_machines(Some(intent_core::tailcat::resolve_tailcat_bin()));
    // Any process of the tenant may own a machine link: each link holds its
    // own store lease, which fences the previous holder's link writes.
    services.use_leased_link_ownership();
    if live() {
        if let Err(error) = services.finish_pending_deletes(|| fence.is_fenced()).await {
            tracing::warn!(%error, "pending delete sweep failed");
        }
        match services.rearm_delete_graces().await {
            Ok(0) => {}
            Ok(count) => tracing::info!(count, "re-armed stored delete deadlines"),
            Err(error) => tracing::warn!(%error, "re-arming stored delete deadlines failed"),
        }
        let queued = match intent_app::agents::restore_startup_queues(services).await {
            Ok(queued) => queued,
            Err(error) => {
                return Err(RecoveryFailed {
                    error,
                    agents: Some(agents),
                })
            }
        };
        if queued > 0 {
            tracing::info!(queued, "rehydrated persisted agent queue messages");
        }
    }
    if live() {
        match agents.rehydrate_stop_redeliveries().await {
            Ok(0) => {}
            Ok(rehydrated) => tracing::info!(
                rehydrated,
                "rehydrated persisted stop-redelivery payloads on startup"
            ),
            Err(e) => tracing::warn!(error = %e, "stop-redelivery rehydration failed"),
        }
    }
    if live() {
        let _ = services.prepare_startup_completion_recovery().await;
    }
    Ok(Recovered { agents })
}

/// The tenant's idle agent reap loop (`agents.idleReapMinutes` of its
/// `config.toml`), as `intentd` reaps its own, for the fence to stop; `None`
/// when reaping is off or the fence fired. An orchestrator runs no agent
/// itself, so there is no memory budget to drain: this reaps agents idle on
/// machines.
fn spawn_idle_reap(
    services: &Services,
    agents: &Arc<AgentManager>,
    admission: &impl Admission,
) -> Option<tokio::task::JoinHandle<()>> {
    if !admission.allowed() || services.refuse_owner_start("spawn_idle_reap") {
        return None;
    }
    let minutes = services.effective_settings().agents.idle_reap_minutes;
    intent_app::agents::spawn_idle_reap_loop(agents.clone(), minutes, false)
}

/// The tenant's chief cwd, as [`tenant_services`] configures it.
fn chief_cwd_root(dir: &Path) -> PathBuf {
    intent_core::chief_cwd_root(dir)
}

/// Install head's git receive hooks under `data_dir`, once per process
/// (`intent_git::node_git::configure_receive_hooks`, as `intentd` does at
/// start). The hooks are process-wide and the same for every tenant, so
/// only the first open installs them: installing clears the hooks
/// directory first, and a push running then would see no `update` hook and
/// land unchecked. Later opens (any `data_dir`) keep the first install;
/// every push re-verifies it and reinstalls it in place when altered. A
/// failed install is retried by the next open.
fn install_receive_hooks(data_dir: &Path) -> Result<()> {
    static INSTALLED: std::sync::Mutex<bool> = std::sync::Mutex::new(false);
    let mut installed = INSTALLED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !*installed {
        intent_git::node_git::configure_receive_hooks(data_dir)?;
        *installed = true;
    }
    Ok(())
}

/// How often, in milliseconds, a tenant's settings follower polls when no
/// `settings:changed` wakes it first. Unset, blank, `0` or not a number:
/// [`NETWORKED_FALLBACK_POLL_INTERVAL`] when NATS is configured, or
/// [`DEFAULT_POLL_INTERVAL`] otherwise. Tests set a long poll, so a change
/// that arrives can only have come through the event.
pub const SETTINGS_POLL_ENV: &str = "INTENTD_SETTINGS_POLL_MS";

/// The settings follower's poll from [`SETTINGS_POLL_ENV`], falling back to
/// [`NETWORKED_FALLBACK_POLL_INTERVAL`] when the tenant bus is backed by NATS
/// (which already pushes `settings:changed` across processes) and
/// [`DEFAULT_POLL_INTERVAL`] otherwise.
fn settings_poll_interval(networked: bool) -> Duration {
    let default = if networked {
        NETWORKED_FALLBACK_POLL_INTERVAL
    } else {
        DEFAULT_POLL_INTERVAL
    };
    parse_settings_poll(std::env::var(SETTINGS_POLL_ENV).ok().as_deref(), default)
}

fn parse_settings_poll(raw: Option<&str>, default: Duration) -> Duration {
    match raw.map(str::trim).filter(|raw| !raw.is_empty()) {
        None => default,
        Some(raw) => match raw.parse::<u64>() {
            Ok(ms) if ms > 0 => Duration::from_millis(ms),
            _ => {
                tracing::warn!(
                    value = raw,
                    "{SETTINGS_POLL_ENV} is not a positive number of milliseconds; \
                     polling every {default:?}"
                );
                default
            }
        },
    }
}

/// Follow the tenant's settings for other processes' writes until its
/// fence fires ([`intent_services::settings_store_follower`]).
fn follow_settings(services: &Services, fence: &TenantFence) -> SettingsFollowerSlot {
    let networked = services
        .feature_event_bus()
        .is_some_and(intent_services::EventBus::is_networked);
    let slot = SettingsFollowerSlot(Arc::new(tokio::sync::Mutex::new(Some(
        StoreSettingsFollower::start(services.clone(), settings_poll_interval(networked)),
    ))));
    let fence = fence.clone();
    let stopper = slot.clone();
    tokio::spawn(async move {
        fence.fenced().await;
        stopper.stop().await;
    });
    slot
}

fn apply_object_storage_ports(
    services: Services,
    tenant: &str,
    scratch: &Path,
    backend: &Arc<crate::object_storage::ObjectStorageBackend>,
) -> Result<Services> {
    let obj_store = intent_store::postgres::TenantObjectStore::new(services.store())?;
    let att = backend.attachment_blobs(tenant, services.store().clone(), obj_store.clone())?;
    let assets = backend.asset_blobs(tenant, obj_store.clone())?;
    let apps = backend.app_bundles(tenant, obj_store.clone())?;
    let scripts = backend.script_output_archive(tenant, scratch, obj_store.clone())?;
    let maintenance = backend.tenant_maintenance(tenant, obj_store)?;
    Ok(services
        .with_upload_staging_budget(backend.staging_budget())
        .with_object_storage_maintenance(maintenance)
        .with_attachment_blobs(att)
        .with_asset_blobs(assets)
        .with_app_bundles(apps)
        .with_script_output_archive(scripts))
}

/// Choose the tenant's four storage ports for `kind` (A7 design §2.3).
///
/// - `TenantKind::Cloud` swaps all four ports (`AttachmentBlobs`, `AssetBlobs`,
///   `AppBundles`, `ScriptOutputArchive`) to S3-backed object implementations
///   when `object_storage` is configured, or fails closed with `cloud-managed`
///   (`UnconfiguredCloud*`) when absent.
/// - `TenantKind::SelfHosted` uses the same object-backed ports whenever
///   `object_storage` is supplied (S3 or `FsObjectStore`), fails closed with
///   `UnconfiguredOrchestrator*` when `INTENTD_ORCHESTRATOR_STORAGE_MODE=object`
///   is active without a backend (e.g. multi-replica without explicit shared
///   storage), and keeps local disk implementations in legacy mode.
fn apply_tenant_storage_ports(
    services: Services,
    kind: TenantKind,
    tenant: &str,
    dir: &Path,
    scratch: &Path,
    object_storage: Option<Arc<crate::object_storage::ObjectStorageBackend>>,
) -> Result<Services> {
    match kind {
        TenantKind::SelfHosted => match object_storage {
            Some(backend) => apply_object_storage_ports(services, tenant, scratch, &backend),
            None if crate::object_storage::orchestrator_storage_mode_if_installed()
                == Some(crate::object_storage::OrchestratorStorageMode::Object) =>
            {
                Ok(services
                    .with_attachment_blobs(Arc::new(
                        crate::object_storage::UnconfiguredOrchestratorAttachmentBlobs,
                    ))
                    .with_asset_blobs(Arc::new(
                        crate::object_storage::UnconfiguredOrchestratorAssetBlobs,
                    ))
                    .with_app_bundles(Arc::new(
                        crate::object_storage::UnconfiguredOrchestratorAppBundles,
                    ))
                    .with_script_output_archive(Arc::new(
                        crate::object_storage::UnconfiguredOrchestratorScriptOutputArchive::new(
                            scratch,
                        ),
                    )))
            }
            None => Ok(services
                .with_attachment_blobs(Arc::new(
                    intent_services::storage_ports::LocalAttachmentBlobs,
                ))
                .with_asset_blobs(Arc::new(
                    intent_services::storage_ports::LocalAssetBlobs::new(Some(dir.join("assets"))),
                ))
                .with_app_bundles(Arc::new(
                    intent_services::storage_ports::LocalAppBundles::new(dir.join("apps")),
                ))
                .with_script_output_archive(Arc::new(
                    intent_services::storage_ports::LocalScriptOutputArchive::new(
                        dir.to_path_buf(),
                    ),
                ))),
        },
        TenantKind::Cloud => match object_storage {
            Some(backend) => apply_object_storage_ports(services, tenant, scratch, &backend),
            None => Ok(services
                .with_attachment_blobs(Arc::new(
                    crate::object_storage::UnconfiguredCloudAttachmentBlobs,
                ))
                .with_asset_blobs(Arc::new(crate::object_storage::UnconfiguredCloudAssetBlobs))
                .with_app_bundles(Arc::new(crate::object_storage::UnconfiguredCloudAppBundles))
                .with_script_output_archive(Arc::new(
                    crate::object_storage::UnconfiguredCloudScriptOutputArchive::new(scratch),
                ))),
        },
    }
}

/// The tenant's `Services` over `bus`: every path under `dir`, in
/// orchestrator mode, dispatching to clients through `reverse`, with
/// `settings` as its settings registry (the tenant's Postgres row in
/// [`serve_tenant`]), `secrets` as the store every secret reader and
/// writer uses (the tenant's Postgres rows in [`serve_tenant`]),
/// `provider_profiles` in its Postgres rows, and `user_specialists` in its
/// Postgres rows (`specialist_definition`). The GitLab credential pair, which
/// `Services` keeps in a concrete `FileSecretStore` handle, goes to `secrets`
/// too (`with_backend`): never a file, and never the process-wide default.
#[expect(clippy::too_many_arguments)]
fn tenant_services(
    store: Store,
    bus: EventBus,
    dir: &Path,
    reverse: Arc<PrimaryReverseRegistry>,
    secrets: Arc<dyn intent_services::SecretStore>,
    settings: Arc<SettingsRegistry>,
    provider_profiles: Arc<intent_services::ProviderProfileStore>,
    user_specialists: Arc<intent_services::UserSpecialistsStore>,
    replica: Option<ReplicaState>,
    kind: TenantKind,
    tenant: &str,
    lease_epoch: i64,
    pg_pool: Option<PgPool>,
    repos_transport: Option<Arc<dyn crate::repos::ReposTransport>>,
    object_storage: Option<Arc<crate::object_storage::ObjectStorageBackend>>,
) -> Result<Services> {
    // Multi-tenant hosts never run in-process Whisper inference or share a
    // Whisper model directory across tenants.
    settings
        .pin_bool(
            intent_core::settings_file::WHISPER_ON_ORCHESTRATOR_SETTING,
            false,
            "multi-tenant orchestrator",
        )
        .expect("voice.whisper.allowOnOrchestrator is a known boolean setting");
    let hooks_max_per_agent = settings.snapshot().effective.hooks.max_per_agent;
    // The handle's identity only: nothing reads or writes this path.
    let gitlab_pair = intent_core::FileSecretStore::with_backend(
        dir.join("gitlab-pair (tenant secrets)"),
        secrets.clone(),
    );
    let mut services = Services::new_with_secret_file(store, gitlab_pair);
    // Before the feature crates see the `Services`: every clone they keep is
    // a replica's too.
    if let Some(replica) = replica {
        services = services.with_replica(replica);
    }
    // A cloud tenant admits Intent cloud sign-ins through the process's
    // authority; without one it refuses every upgrade.
    if let Some(authority) = crate::cloud_auth::cloud_authority().filter(|_| kind.is_cloud()) {
        services = services.with_cloud_authority(authority, tenant);
    }
    // Cloud tenants use `intentd-repos` when configured, or fail closed with
    // `cloud-managed` (no fallback to server-local disk). Self-hosted tenants
    // use the same `ReposServiceHost` over `ReposTransport` (`intentd-repos`
    // or in-process `RepoEngine`) in object mode, fail closed in unconfigured
    // multi-replica object mode, and keep `LocalRepositoryHost` only in legacy
    // mode (or standalone library callers without a transport).
    if kind.is_cloud() {
        let host: Arc<dyn intent_services::repository_host::RepositoryHost> = match repos_transport
        {
            Some(transport) => {
                let mut h = crate::repos::ReposServiceHost::from_transport(
                    transport,
                    tenant,
                    lease_epoch,
                    tokio::runtime::Handle::current(),
                )
                .with_is_cloud(true);
                if let Some(pool) = pg_pool {
                    h = h.with_pg_pool(pool);
                }
                Arc::new(h)
            }
            None => Arc::new(intent_services::repository_host::UnconfiguredCloudRepositoryHost),
        };
        services = services.with_repository_host(host);
    } else if let Some(transport) = repos_transport {
        let mut h = crate::repos::ReposServiceHost::from_transport(
            transport,
            tenant,
            lease_epoch,
            tokio::runtime::Handle::current(),
        )
        .with_is_cloud(false);
        if let Some(pool) = pg_pool {
            h = h.with_pg_pool(pool);
        }
        services = services.with_repository_host(Arc::new(h));
    } else if crate::object_storage::orchestrator_storage_mode_if_installed()
        == Some(crate::object_storage::OrchestratorStorageMode::Object)
    {
        services = services.with_repository_host(Arc::new(
            crate::repos::UnconfiguredOrchestratorRepositoryHost,
        ));
    }
    let scratch = crate::tenant_scratch_dir(dir);
    let mut services = services
        .with_event_bus(bus)
        .with_reverse_dispatch(reverse)
        .with_settings_registry(settings)
        .with_hooks_max_per_agent(hooks_max_per_agent)
        // Every tenant keeps its own user specialists in Postgres
        // (`specialist_definition`), never under the process default
        // (`~/.intent/specialists`) or the pod's ephemeral dir, and never
        // reading the pod's Claude user agents (`CLAUDE_CONFIG_DIR` or
        // `~/.claude/agents`).
        .with_user_specialists_store(user_specialists)
        .with_secret_store(secrets)
        .with_workspaces_root(dir.join("workspaces"))
        .with_scratch_root(scratch.clone())
        .with_models_cache_dir(&scratch)
        .with_provider_profiles_store(provider_profiles)
        .with_orchestrator_mode(true)
        .with_orchestrator_allow_head_execution(crate::orchestrator_allow_head_execution())
        .with_egress_allowlist(crate::egress_allowlist())
        .with_tenant_kind(kind);
    let object_backed_storage = uses_object_backed_storage(kind, object_storage.as_ref());
    if object_backed_storage {
        services = services.with_script_output_dir(&scratch);
    } else {
        services = services
            .with_apps_dir(dir)
            .with_script_output_dir(dir)
            .with_assets_root(dir.join("assets"))
            .with_chief_cwd_root(chief_cwd_root(dir));
    }
    let services = intent_app::compose(apply_tenant_storage_ports(
        services,
        kind,
        tenant,
        dir,
        &scratch,
        object_storage,
    )?);

    // No process starts on this host for a tenant: its hub refuses stdio
    // MCP servers (`crate::mcp`).
    services.mcp_hub().refuse_stdio();
    Ok(services)
}

/// The Postgres setting holding the first terminal id no owner of the tenant
/// has been promised.
const PTY_ID_FLOOR_SETTING: &str = "pty.idFloor";
/// Terminal ids one owner start reserves: far more than one run mints.
const PTY_ID_BLOCK: u64 = 1 << 24;
/// The first id the shared counter hands out. Before it, each instance
/// counted from 0 in its own tenant dir, and a failover takes that floor out
/// of reach; starting far above anything it reached keeps every id a client
/// may still hold from coming back.
const PTY_ID_BASE: u64 = 1 << 40;

/// The ids `[start, end)` a reservation whose counter now reads `reserved`
/// gives this owner.
fn tenant_pty_range(reserved: u64) -> Result<(u64, u64)> {
    let overflow = || Error::Internal("terminal ids exhausted".into());
    let end = PTY_ID_BASE.checked_add(reserved).ok_or_else(overflow)?;
    let start = end.checked_sub(PTY_ID_BLOCK).ok_or_else(overflow)?;
    Ok((start, end))
}

/// Reserve this owner's terminal ids in Postgres. The tenant dir is local to
/// one instance, so after a failover a file floor would start over and
/// reissue ids clients still hold; the shared counter never does.
async fn lease_tenant_pty_ids(services: &Services) -> Result<()> {
    let reserved = services
        .store()
        .reserve_setting_counter(PTY_ID_FLOOR_SETTING, PTY_ID_BLOCK)
        .await?;
    let (start, end) = tenant_pty_range(reserved)?;
    services
        .pty()
        .lease_ids(start, end)
        .map_err(|e| Error::Internal(format!("lease terminal ids: {e}")))
}

/// How a replica ([`serve_replica`]) follows its tenant: it re-reads the
/// tenant lease's holder and the tenant state every `poll`.
#[derive(Debug, Clone, Copy)]
pub struct ReplicaTiming {
    pub poll: Duration,
}

impl Default for ReplicaTiming {
    fn default() -> Self {
        Self {
            poll: crate::CLAIM_POLL,
        }
    }
}

/// One tenant this process serves as a replica ([`serve_replica`]): only
/// what serving its clients takes. It holds no lease, fence, tenant
/// runtime or agent manager, so none can be started through it.
pub struct ServedReplica {
    tenant: String,
    dir: PathBuf,
    services: Services,
    secrets: Arc<crate::secrets::TenantSecrets>,
    bus: EventBus,
    reverse: Arc<PrimaryReverseRegistry>,
    connections: ClientConnections,
    /// Adopt-only: a replica's `Services` run no settings hooks
    /// (`Services::apply_external_settings_change`).
    settings_follower: SettingsFollowerSlot,
    /// The lease watcher's latest reads.
    holder: tokio::sync::watch::Receiver<Option<String>>,
    state: tokio::sync::watch::Receiver<TenantState>,
    /// The lease watcher; aborted by [`ServedReplica::shutdown`] and on drop.
    watcher: tokio::task::AbortHandle,
    /// The client listeners [`ServedReplica::listen`] started, stopped
    /// first by [`ServedReplica::shutdown`].
    #[cfg(unix)]
    listeners: Arc<std::sync::Mutex<Vec<crate::listen::ListenersStop>>>,
    /// Repository transport injected when the replica opened, preserved if
    /// [`ServedReplica::try_claim`] promotes this replica to owner.
    repos_transport: Option<Arc<dyn crate::repos::ReposTransport>>,
    /// Object storage backend injected when the replica opened, preserved if
    /// [`ServedReplica::try_claim`] promotes this replica to owner.
    object_storage: Option<Arc<crate::object_storage::ObjectStorageBackend>>,
}

impl Drop for ServedReplica {
    fn drop(&mut self) {
        self.watcher.abort();
    }
}

/// [`serve_replica_with`] on the default [`ReplicaTiming`].
///
/// # Errors
/// As [`serve_replica_with`].
pub async fn serve_replica(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
) -> Result<ServedReplica> {
    serve_replica_with(
        pool,
        tenant,
        data_dir,
        instance,
        keyring,
        orchestrator,
        ReplicaTiming::default(),
    )
    .await
}

/// Serve tenant `tenant` as a replica (stage D; the orchestrator's
/// `INTENTD_SERVER_REPLICA`): another instance holds its lease, and
/// this process serves its clients beside it, dispatching every router call
/// inside the request-write scope. It opens a request store
/// handle (`Store::open_postgres_request`: no claim, and owner-only store
/// work refuses it), and builds the tenant's `Services` as
/// [`serve_tenant`] does, marked as a replica, with an adopt-only settings
/// follower and a lease watcher that re-reads the lease holder and the
/// tenant state every `timing.poll`. It starts none of the tenant's owner
/// work: no receive hooks, recovery, agent manager, resume, registries,
/// loops, sweeps, machine links, MCP servers or tenant watchers; each of
/// those starters also does nothing on a replica's `Services`.
///
/// # Errors
/// For an invalid tenant id; `Error::SchemaMismatch` when the schema does
/// not match this build; when the tenant's directory, secrets or settings
/// cannot be set up or its lease and state cannot be read; when the
/// runtime is not multi-thread.
pub async fn serve_replica_with(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    timing: ReplicaTiming,
) -> Result<ServedReplica> {
    serve_replica_with_kind(
        pool,
        tenant,
        data_dir,
        instance,
        keyring,
        orchestrator,
        timing,
        TenantKind::SelfHosted,
    )
    .await
}

/// [`serve_replica_with`] for a tenant of `kind` ([`TenantKind`]), as
/// [`serve_tenant_with_kind`] does for its owner.
///
/// # Errors
/// As [`serve_replica_with`].
#[expect(clippy::too_many_arguments)]
pub async fn serve_replica_with_kind(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    timing: ReplicaTiming,
    kind: TenantKind,
) -> Result<ServedReplica> {
    serve_replica_with_kind_and_repos_transport(
        pool,
        tenant,
        data_dir,
        instance,
        keyring,
        orchestrator,
        timing,
        kind,
        default_repos_transport(kind),
    )
    .await
}

/// [`serve_replica_with_kind`] with an explicit [`crate::repos::ReposTransport`].
///
/// # Errors
/// As [`serve_replica_with`].
#[expect(clippy::too_many_arguments)]
pub async fn serve_replica_with_kind_and_repos_transport(
    pool: PgPool,
    tenant: &str,
    data_dir: &Path,
    instance: &str,
    keyring: Arc<SecretKeyring>,
    orchestrator: OrchestratorOnly,
    timing: ReplicaTiming,
    kind: TenantKind,
    repos_transport: Option<Arc<dyn crate::repos::ReposTransport>>,
) -> Result<ServedReplica> {
    let pool_for_repos = pool.clone();
    let id = TenantId::new(tenant)?;
    if tokio::runtime::Handle::current().runtime_flavor()
        != tokio::runtime::RuntimeFlavor::MultiThread
    {
        return Err(Error::Internal(format!(
            "tenant {tenant}: serving needs the multi-thread Tokio runtime"
        )));
    }
    let store =
        Store::open_postgres_request(pool, id, PostgresOptions::default(), orchestrator).await?;
    let holder = store.tenant_lease_holder().await?;
    let state = store.tenant_state().await?;
    let dir = crate::tenant_dir(data_dir, tenant);
    std::fs::create_dir_all(&dir)
        .map_err(|e| Error::Internal(format!("tenant {tenant}: create {}: {e}", dir.display())))?;
    let scratch = crate::tenant_scratch_dir(&dir);
    std::fs::create_dir_all(&scratch).map_err(|e| {
        Error::Internal(format!(
            "tenant {tenant}: create scratch {}: {e}",
            scratch.display()
        ))
    })?;
    let bus = crate::tenant_bus(&store, tenant).await?;
    let reverse = Arc::new(PrimaryReverseRegistry::new());
    let secrets = Arc::new(crate::secrets::TenantSecrets::new(&store, keyring)?);
    let settings = Arc::new(SettingsRegistry::load_from_store(Arc::new(
        crate::settings::TenantSettings::new(&store)?,
    ))?);
    let provider_profiles = Arc::new(intent_services::ProviderProfileStore::load_from_store(
        Arc::new(crate::provider_profiles::TenantProviderProfiles::new(
            &store,
        )?),
    )?);
    let user_specialists = Arc::new(intent_services::UserSpecialistsStore::load_from_backend(
        Arc::new(crate::specialists::TenantSpecialists::new(&store)?),
    )?);
    let (holder_tx, holder_rx) = tokio::sync::watch::channel(holder.clone());
    let (state_tx, state_rx) = tokio::sync::watch::channel(state);
    let replica = ReplicaState::new(holder_rx.clone());
    let object_storage = crate::object_storage::object_storage_for_tenant(kind);
    let services = tenant_services(
        store.clone(),
        bus.clone(),
        &dir,
        reverse.clone(),
        secrets.clone(),
        settings,
        provider_profiles,
        user_specialists,
        Some(replica.clone()),
        kind,
        tenant,
        0,
        Some(pool_for_repos),
        repos_transport.clone(),
        object_storage.clone(),
    )?;
    let settings_follower = SettingsFollowerSlot(Arc::new(tokio::sync::Mutex::new(Some(
        StoreSettingsFollower::start(services.clone(), settings_poll_interval(bus.is_networked())),
    ))));
    let watcher = tokio::spawn(watch_lease(
        store,
        tenant.to_owned(),
        timing.poll,
        holder_tx,
        state_tx,
        replica,
    ))
    .abort_handle();
    tracing::info!(
        tenant,
        instance,
        lease_holder = holder.as_deref().unwrap_or("none"),
        "serving the tenant as a replica"
    );
    Ok(ServedReplica {
        tenant: tenant.to_owned(),
        dir,
        services,
        secrets,
        bus,
        reverse,
        connections: ClientConnections::default(),
        settings_follower,
        holder: holder_rx,
        state: state_rx,
        watcher,
        #[cfg(unix)]
        listeners: Arc::default(),
        repos_transport,
        object_storage,
    })
}

/// The replica's lease watcher: every `poll`, read the tenant lease's live
/// holder, then the tenant state, and publish each change, the state first;
/// a holder read whose state read failed is not published.
/// A clean stop of the owner closes the tenant before it releases the
/// lease, so a holder of `None` is never published ahead of the `Closed`
/// read with it ([`ServedReplica::lease_freed`] relies on that). A failed
/// read is logged and keeps the last value. Runs until the replica aborts
/// it ([`ServedReplica::shutdown`], or its drop).
///
/// Each poll also logs the replica's totals at TRACE (target
/// [`REPLICA_TOTALS_TARGET`]): what its scopes did, its refused owner
/// starts, and the runtime's live tasks. The two-process e2e reads them
/// from outside the process; nothing else does.
async fn watch_lease(
    store: Store,
    tenant: String,
    poll: Duration,
    holder: tokio::sync::watch::Sender<Option<String>>,
    state: tokio::sync::watch::Sender<TenantState>,
    replica: ReplicaState,
) {
    loop {
        tokio::time::sleep(poll).await;
        log_replica_totals(&tenant, &replica);
        let read_holder = store.tenant_lease_holder().await;
        let read_state = store.tenant_state().await;
        match &read_state {
            &Ok(now) => {
                state.send_if_modified(|was| {
                    if *was == now {
                        return false;
                    }
                    tracing::info!(tenant, state = %now, "replica: the tenant state changed");
                    *was = now;
                    true
                });
            }
            Err(error) => {
                tracing::warn!(tenant, %error, "replica: could not read the tenant state");
            }
        }
        match read_holder {
            // Never a holder without the state read with it: a free lease
            // with a stale `Open` would read as a crashed owner's.
            Ok(_) if read_state.is_err() => {}
            Ok(now) => {
                holder.send_if_modified(|was| {
                    if *was == now {
                        return false;
                    }
                    tracing::info!(
                        tenant,
                        lease_holder = now.as_deref().unwrap_or("none"),
                        "the tenant lease holder changed"
                    );
                    *was = now;
                    true
                });
            }
            Err(error) => {
                tracing::warn!(tenant, %error, "replica: could not read the tenant lease");
            }
        }
    }
}

/// The tracing target of a replica's per-poll totals ([`watch_lease`]).
pub const REPLICA_TOTALS_TARGET: &str = "intentd_server::replica_totals";

/// Log `replica`'s totals at TRACE: off unless [`REPLICA_TOTALS_TARGET`] is
/// enabled, so the reads below are skipped in production.
fn log_replica_totals(tenant: &str, replica: &ReplicaState) {
    if !tracing::enabled!(target: REPLICA_TOTALS_TARGET, tracing::Level::TRACE) {
        return;
    }
    let totals = replica.scope_totals();
    tracing::trace!(
        target: REPLICA_TOTALS_TARGET,
        tenant,
        dispatches = totals.dispatches(),
        writes_opened = totals.writes_opened(),
        owner_writes = totals.owner_writes(),
        owner_local = totals.owner_local(),
        refused_starts = replica.refused_starts(),
        alive_tasks = tokio::runtime::Handle::current().metrics().num_alive_tasks(),
        "replica totals"
    );
}

/// What [`ServedReplica::try_claim`] did.
pub enum Reclaim {
    /// This process claimed the tenant and serves it as its owner (boxed:
    /// it is large). The replica still serves: stop it
    /// ([`ServedReplica::shutdown`], its listeners first), then start the
    /// owner's listeners.
    Owner(Box<ServedTenant>),
    /// Another instance holds a live lease: nothing was claimed, written or
    /// started. Keep serving as a replica.
    Held(LeaseHeld),
    /// The open failed before this process claimed anything: keep serving
    /// as a replica and try again later.
    Retry(Error),
    /// The tenant is not open: its owner closed it on purpose (a clean
    /// stop) after the lease watcher's read, or is closing it (`Closing`:
    /// a stop that hung or crashed mid-close, its lease lapsed). Nothing was
    /// claimed, written or started, and the tenant stays as it is: a
    /// replica never moves the tenant's state. Stop the replica, as a closed
    /// tenant does; a fresh start (a supervisor's restart) reopens it.
    NotOpen(TenantState),
    /// The open failed after this process claimed the tenant. The claim's
    /// fence fired and the lease was given back (or, when the release
    /// failed, lapses after its TTL). The replica's request handle shares
    /// the fired claim, so it can no longer write: stop the replica.
    Failed(Error),
}

impl Reclaim {
    /// One line for logs and test failures.
    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::Owner(owner) => format!("claimed: serving {} as its owner", owner.tenant()),
            Self::Held(held) => format!("held by {} until {}", held.owner, held.expires_at),
            Self::Retry(error) => format!("not claimed: {error}"),
            Self::NotOpen(state) => format!("not claimed: the tenant is {state}"),
            Self::Failed(error) => format!("claimed, then failed: {error}"),
        }
    }
}

impl ServedReplica {
    /// The tenant id.
    #[must_use]
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Where the replica keeps the tenant's files.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The tenant's `Services`, marked as a replica.
    #[must_use]
    pub fn services(&self) -> &Services {
        &self.services
    }

    /// The secret store the `Services` were built with.
    #[must_use]
    pub fn secrets(&self) -> &Arc<crate::secrets::TenantSecrets> {
        &self.secrets
    }

    /// The replica's event bus: only its own clients see its events.
    #[must_use]
    pub fn bus(&self) -> &EventBus {
        &self.bus
    }

    /// The replica's reverse-dispatch registry.
    #[must_use]
    pub fn reverse(&self) -> &Arc<PrimaryReverseRegistry> {
        &self.reverse
    }

    /// The replica's client connection set.
    #[must_use]
    pub fn connections(&self) -> &ClientConnections {
        &self.connections
    }

    /// The tenant lease's holder as the lease watcher last read it; `None`
    /// while no live lease exists.
    #[must_use]
    pub fn lease_holder(&self) -> Option<String> {
        self.holder.borrow().clone()
    }

    /// The tenant state as the lease watcher last read it.
    #[must_use]
    pub fn tenant_state(&self) -> TenantState {
        *self.state.borrow()
    }

    /// Resolves once the tenant is closed (`TenantState::Closed`), or once
    /// the lease watcher stopped.
    pub fn closed(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut state = self.state.clone();
        async move {
            let _ = state.wait_for(|state| *state == TenantState::Closed).await;
        }
    }

    /// Resolves once the lease watcher reads no live lease on the tenant
    /// while it is not closed: its owner crashed or lost the lease and left
    /// the tenant open, so this replica may claim it ([`Self::try_claim`]).
    /// A closed tenant (a clean stop of its owner) is never reported free:
    /// [`Self::closed`] stops the replica instead. Also resolves once the
    /// lease watcher stopped (the replica stopped): the caller then finds
    /// no replica to claim for.
    pub fn lease_freed(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut holder = self.holder.clone();
        let state = self.state.clone();
        async move {
            loop {
                if holder.wait_for(Option::is_none).await.is_err() {
                    return;
                }
                // The watcher publishes the state before the holder.
                if *state.borrow() != TenantState::Closed {
                    return;
                }
                if holder.changed().await.is_err() {
                    return;
                }
            }
        }
    }

    /// Try to claim the tenant ([`try_serve_tenant`]) once its lease is
    /// free ([`Self::lease_freed`]) and, on a win, serve it as its owner,
    /// built as a normal start builds it: the owner's work starts only
    /// after the claim. The replica keeps serving meanwhile; its request
    /// handle shares this process's claim, so from the claim on its writes
    /// compare the owner, as the owner's do. See [`Reclaim`] for what the
    /// caller does next.
    pub async fn try_claim(
        &self,
        pool: PgPool,
        data_dir: &Path,
        instance: &str,
        timing: LeaseTiming,
        keyring: Arc<SecretKeyring>,
        orchestrator: OrchestratorOnly,
    ) -> Reclaim {
        tracing::info!(
            tenant = self.tenant,
            instance,
            "the tenant lease is free: claiming it"
        );
        match try_serve_tenant_with(
            pool,
            &self.tenant,
            data_dir,
            instance,
            timing,
            &TenantSweepTiming::default(),
            keyring,
            orchestrator,
            ClaimMode::Reclaim,
            self.services.tenant_kind(),
            self.repos_transport
                .clone()
                .or_else(|| default_repos_transport(self.services.tenant_kind())),
            self.object_storage.clone().or_else(|| {
                crate::object_storage::object_storage_for_tenant(self.services.tenant_kind())
            }),
        )
        .await
        {
            Ok(Claimed::Served(owner)) => {
                tracing::info!(
                    tenant = self.tenant,
                    instance,
                    "the replica claimed the tenant: serving it as its owner"
                );
                Reclaim::Owner(owner)
            }
            Ok(Claimed::Held(held)) => {
                tracing::info!(
                    tenant = self.tenant,
                    owner = %held.owner,
                    "another instance claimed the tenant first: still a replica"
                );
                Reclaim::Held(held)
            }
            Ok(Claimed::NotOpen(state)) => {
                tracing::warn!(
                    tenant = self.tenant,
                    %state,
                    "the tenant is not open: the replica claims nothing and stops serving it"
                );
                Reclaim::NotOpen(state)
            }
            // The claim slot is the process's: set only by a claim.
            Err(error) if self.services.store().tenant_fence().is_some() => {
                tracing::error!(
                    tenant = self.tenant,
                    %error,
                    "the claimed tenant did not open: the replica stops serving it"
                );
                Reclaim::Failed(error)
            }
            Err(error) => {
                tracing::warn!(
                    tenant = self.tenant,
                    %error,
                    "could not claim the tenant: still a replica"
                );
                Reclaim::Retry(error)
            }
        }
    }

    /// Whether the settings follower is still running.
    #[must_use]
    pub fn settings_follower_running(&self) -> bool {
        self.settings_follower.running()
    }

    /// Start the tenant's client listeners on this replica
    /// ([`crate::listen`]), as [`ServedTenant::listen`] does. They stop, and
    /// their connections close, once the tenant is closed.
    ///
    /// # Errors
    /// As [`crate::listen::start_client_listeners`].
    #[cfg(unix)]
    pub async fn listen(
        &self,
        config: &crate::listen::ListenConfig,
    ) -> std::result::Result<crate::listen::ClientListeners, String> {
        self.listen_with_public_hosts(config, Vec::new()).await
    }

    /// [`Self::listen`], with invite links naming `public_hosts`.
    ///
    /// # Errors
    /// As [`crate::listen::start_client_listeners`].
    #[cfg(unix)]
    pub async fn listen_with_public_hosts(
        &self,
        config: &crate::listen::ListenConfig,
        public_hosts: Vec<String>,
    ) -> std::result::Result<crate::listen::ClientListeners, String> {
        let listeners = crate::listen::start_client_listeners_with_public_hosts(
            config,
            &self.services,
            &self.bus,
            self.reverse.clone(),
            &self.connections,
            public_hosts,
        )
        .await?;
        let closed = self.closed();
        let stop = listeners.stopper();
        self.listeners
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(stop.clone());
        let connections = self.connections.clone();
        let tenant = self.tenant.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = closed => {
                    let closed = connections.close_all();
                    stop.stop().await;
                    tracing::info!(tenant, closed, "the tenant is closed: the replica's client listeners stopped");
                }
                () = stop.stopped() => {}
            }
        });
        Ok(listeners)
    }

    /// Default overall budget for [`Self::shutdown`]: leaves a small margin
    /// inside the orchestrator's 2 s `REPLICA_STOP_BUDGET` so per-step
    /// timeouts still finish every step and log completion before the outer
    /// safety timeout.
    pub const DEFAULT_SHUTDOWN_BUDGET: Duration = Duration::from_millis(1800);

    /// Stop the replica within [`Self::DEFAULT_SHUTDOWN_BUDGET`]: stop its
    /// client listeners and close their connections, stop its settings
    /// follower and lease watcher, end its PTYs and host commands, then drain
    /// its store writers. Each step gets its own budget; a stuck step is
    /// logged and aborted without skipping later steps. There is no lease to
    /// release.
    pub fn shutdown(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.shutdown_with_budget(Self::DEFAULT_SHUTDOWN_BUDGET)
    }

    /// [`Self::shutdown`] with an explicit overall `total_budget` split across
    /// every step so no single stuck step can skip later steps.
    pub fn shutdown_with_budget(
        &self,
        total_budget: Duration,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        #[cfg(unix)]
        let listeners: Vec<_> = self
            .listeners
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain(..)
            .collect();
        let tenant = self.tenant.clone();
        let services = self.services.clone();
        let connections = self.connections.clone();
        let follower = self.settings_follower.clone();
        let watcher = self.watcher.clone();
        async move {
            let budget = intent_services::ShutdownStepBudget::new(total_budget, 5);
            // No new client once the drain starts.
            #[cfg(unix)]
            if !listeners.is_empty() {
                for stop in &listeners {
                    stop.begin_stop();
                }
                let step_budget = budget.next_step(5);
                if tokio::time::timeout(step_budget, async {
                    for stop in &listeners {
                        stop.stopped().await;
                    }
                })
                .await
                .is_err()
                {
                    tracing::warn!(
                        tenant,
                        step = "listeners",
                        budget_ms = step_budget.as_millis(),
                        "replica shutdown step timed out; continuing"
                    );
                }
            }
            let closed = connections.close_all();
            let step_budget = budget.next_step(4);
            if follower.stop_with_budget(step_budget).await {
                tracing::warn!(
                    tenant,
                    step = "settings_follower",
                    budget_ms = step_budget.as_millis(),
                    "replica shutdown step timed out; aborted follower and continuing"
                );
            }
            watcher.abort();
            let step_budget = budget.next_step(3);
            if tokio::time::timeout(step_budget, services.shutdown_pty_sessions())
                .await
                .is_err()
            {
                tracing::warn!(
                    tenant,
                    step = "pty_sessions",
                    budget_ms = step_budget.as_millis(),
                    "replica shutdown step timed out; continuing"
                );
            }
            let step_budget = budget.next_step(2);
            if tokio::time::timeout(step_budget, services.host_exec_runtime().shutdown())
                .await
                .is_err()
            {
                tracing::warn!(
                    tenant,
                    step = "host_exec_runtime",
                    budget_ms = step_budget.as_millis(),
                    "replica shutdown step timed out; continuing"
                );
            }
            let writers_budget = budget.remaining();
            let writers = services
                .shutdown_store_writers_with_budget(writers_budget)
                .await;
            if !writers.timed_out_steps.is_empty() {
                tracing::warn!(
                    tenant,
                    timed_out_steps = ?writers.timed_out_steps,
                    aborted_tasks = writers.aborted_tasks,
                    budget_ms = writers_budget.as_millis(),
                    "replica store-writer shutdown aborted stuck steps"
                );
            }
            tracing::info!(tenant, closed, "stopped serving the tenant as a replica");
        }
    }
}

impl ServedTenant {
    /// The tenant id.
    #[must_use]
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Where the tenant keeps its files.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The tenant's `Services`.
    #[must_use]
    pub fn services(&self) -> &Services {
        &self.services
    }

    /// The secret store the tenant's `Services` were built with: its
    /// Postgres rows.
    #[must_use]
    pub fn secrets(&self) -> &Arc<crate::secrets::TenantSecrets> {
        &self.secrets
    }

    /// The tenant's agent manager.
    #[must_use]
    pub fn agents(&self) -> &Arc<AgentManager> {
        &self.agents
    }

    /// The tenant's event bus.
    #[must_use]
    pub fn bus(&self) -> &EventBus {
        &self.bus
    }

    /// The tenant's reverse-dispatch registry.
    #[must_use]
    pub fn reverse(&self) -> &Arc<PrimaryReverseRegistry> {
        &self.reverse
    }

    /// The tenant's client connection set (closed when its fence fires).
    #[must_use]
    pub fn connections(&self) -> &ClientConnections {
        self.runtime.connections()
    }

    /// Start the tenant's client listeners ([`crate::listen`]): every
    /// connection joins the tenant's client connections, which its fence
    /// closes.
    ///
    /// # Errors
    /// As [`crate::listen::start_client_listeners`].
    ///
    /// The listeners stop (and unbind) once the tenant's fence fires, so
    /// clients stop reaching a process that no longer serves the tenant.
    #[cfg(unix)]
    pub async fn listen(
        &self,
        config: &crate::listen::ListenConfig,
    ) -> std::result::Result<crate::listen::ClientListeners, String> {
        self.listen_with_public_hosts(config, Vec::new()).await
    }

    /// [`Self::listen`], with invite links naming `public_hosts`
    /// ([`crate::listen::PUBLIC_HOSTS_ENV`]).
    ///
    /// # Errors
    /// As [`crate::listen::start_client_listeners`].
    #[cfg(unix)]
    pub async fn listen_with_public_hosts(
        &self,
        config: &crate::listen::ListenConfig,
        public_hosts: Vec<String>,
    ) -> std::result::Result<crate::listen::ClientListeners, String> {
        let listeners = crate::listen::start_client_listeners_with_public_hosts(
            config,
            &self.services,
            &self.bus,
            self.reverse.clone(),
            self.runtime.connections(),
            public_hosts,
        )
        .await?;
        let fence = self.fence.clone();
        let stop = listeners.stopper();
        let tenant = self.tenant.clone();
        // Ends with the listeners, whichever comes first.
        tokio::spawn(async move {
            tokio::select! {
                () = fence.fenced() => {
                    stop.stop().await;
                    tracing::info!(tenant, "the tenant is fenced: its client listeners stopped");
                }
                () = stop.stopped() => {}
            }
        });
        Ok(listeners)
    }

    /// The tenant's running work.
    #[must_use]
    pub fn runtime(&self) -> &TenantRuntime {
        &self.runtime
    }

    /// The fence of the tenant's claim.
    #[must_use]
    pub fn fence(&self) -> &TenantFence {
        &self.fence
    }

    /// The tenant lease's keeper.
    #[must_use]
    pub fn lease(&self) -> &TenantLeaseKeeper {
        &self.lease
    }

    /// Drain the tenant's work as `intentd` drains its own on shutdown
    /// ([`intent_app::shutdown`]), while its writes still land: close its
    /// client connections and admission, let its job runner stop (its runs
    /// release their job leases), join its startup reconcile, stop its
    /// PTYs and host commands, record its running turns as interrupted,
    /// stop its agent deliveries and loops, then drain its store writers. Run it
    /// before firing the fence of a graceful stop; it does nothing once
    /// the fence fired (every write is refused by then). `streams` are the
    /// process's host command streams: pass them only when the process
    /// stops.
    pub fn drain(
        &self,
        streams: Option<&'static HostExecStreamRegistry>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let tenant = self.tenant.clone();
        let fence = self.fence.clone();
        let services = self.services.clone();
        let agents = self.agents.clone();
        let connections = self.runtime.connections().clone();
        let jobs = self.runtime.stop_job_runner(&self.services);
        let loops = self.runtime.stop_loops();
        let settings_follower = self.settings_follower.clone();
        async move {
            if fence.is_fenced() {
                settings_follower.stop().await;
                return;
            }
            let closed = connections.close_all();
            intent_app::shutdown::close_admission(&services, &agents, streams);
            // No settings adoption runs past the drain.
            settings_follower.stop().await;
            // The job runner ends on its own, its runs releasing their job
            // leases, before anything aborts it (`loops` below): the next
            // owner takes those jobs at once.
            jobs.await;
            services.shutdown_pty_sessions().await;
            intent_app::shutdown::stop_host_commands(&services, streams).await;
            intent_app::shutdown::checkpoint_agents(&services, &agents, |_| {}).await;
            loops.await;
            services.shutdown_store_writers().await;
            tracing::info!(tenant, closed, "drained the tenant's work");
        }
    }

    /// Close the tenant for a graceful stop (`TenantState::Closing`), after
    /// [`Self::drain`] and before firing the fence: a write in flight
    /// commits, and every later write of any process is refused
    /// (`Error::TenantClosed`) while its work stops. It does nothing once
    /// the fence fired (the lease may be another process's by then). A
    /// failure is logged: the fence still refuses this process's writes.
    pub fn close(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let tenant = self.tenant.clone();
        let fence = self.fence.clone();
        let store = self.services.store().clone();
        async move {
            if fence.is_fenced() {
                return;
            }
            match store.move_tenant_state(TenantState::Closing).await {
                Ok(moved) if moved.reached(TenantState::Closing) => tracing::info!(
                    tenant,
                    last_row_seq = moved.last_row_seq,
                    "the tenant is closing"
                ),
                Ok(moved) => tracing::warn!(
                    tenant,
                    state = %moved.state,
                    "the tenant was already closed; it stays closed"
                ),
                Err(error) => tracing::warn!(tenant, %error, "could not close the tenant"),
            }
        }
    }

    /// Mark the tenant closed (`TenantState::Closed`) once its work
    /// stopped ([`Self::stopped`]), before its lease is released. Only from
    /// `closing`: a tenant reopened meanwhile stays open.
    ///
    /// # Errors
    /// `Error::NotOwner` once another process claimed the tenant; as
    /// [`Store::move_tenant_state`].
    pub async fn mark_closed(&self) -> Result<TenantStateMove> {
        let moved = self
            .services
            .store()
            .move_tenant_state(TenantState::Closed)
            .await;
        crate::remove_tenant_scratch(&self.dir);
        moved
    }

    /// Wait until the tenant's fence fired and its work stopped. Once
    /// only: later calls (and calls after [`Self::watch_report`]) wait
    /// forever.
    pub async fn stopped(&mut self) -> SelfFenceReport {
        let Some(report) = self.report.take() else {
            return std::future::pending().await;
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        crate::watch_report(report, move |report| {
            let _ = tx.send(report);
        });
        let Ok(report) = rx.await else {
            return std::future::pending().await;
        };
        // The fence stops the follower; return only once it has ended.
        self.settings_follower.stop().await;
        crate::remove_tenant_scratch(&self.dir);
        report
    }

    /// Whether the tenant's settings follower is still running.
    #[must_use]
    pub fn settings_follower_running(&self) -> bool {
        self.settings_follower.running()
    }

    /// Hand the tenant's fence report to `on_stop` as soon as it is ready,
    /// on a task of its own ([`crate::watch_report`]).
    pub fn watch_report(&mut self, on_stop: impl FnOnce(SelfFenceReport) + Send + 'static) {
        if let Some(report) = self.report.take() {
            let dir = self.dir.clone();
            crate::watch_report(report, move |report| {
                crate::remove_tenant_scratch(&dir);
                on_stop(report);
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use intent_core::WorkspaceApi;
    use serde_json::json;

    use super::*;

    // A tenant upgraded from the per-instance file floor already issued ids
    // counting from 0, and after a failover that floor is on another
    // instance: the first shared block must start past all of them, and
    // later blocks must follow it without overlap.
    #[test]
    fn shared_terminal_ids_start_past_any_per_instance_id() {
        let first = tenant_pty_range(PTY_ID_BLOCK).unwrap();
        assert_eq!(first, (PTY_ID_BASE, PTY_ID_BASE + PTY_ID_BLOCK));
        let second = tenant_pty_range(2 * PTY_ID_BLOCK).unwrap();
        assert_eq!(second.0, first.1);
        assert!(tenant_pty_range(u64::MAX).is_err());
    }

    #[test]
    fn the_settings_poll_defaults_unless_set_to_a_positive_millisecond_count() {
        assert_eq!(
            parse_settings_poll(None, DEFAULT_POLL_INTERVAL),
            DEFAULT_POLL_INTERVAL
        );
        assert_eq!(
            parse_settings_poll(None, NETWORKED_FALLBACK_POLL_INTERVAL),
            NETWORKED_FALLBACK_POLL_INTERVAL
        );
        for raw in ["", " ", "0", "-5", "2s", "1.5"] {
            assert_eq!(
                parse_settings_poll(Some(raw), DEFAULT_POLL_INTERVAL),
                DEFAULT_POLL_INTERVAL,
                "{raw:?}"
            );
            assert_eq!(
                parse_settings_poll(Some(raw), NETWORKED_FALLBACK_POLL_INTERVAL),
                NETWORKED_FALLBACK_POLL_INTERVAL,
                "{raw:?}"
            );
        }
        assert_eq!(
            parse_settings_poll(Some(" 3600000 "), DEFAULT_POLL_INTERVAL),
            Duration::from_secs(3600)
        );
        assert_eq!(
            parse_settings_poll(Some(" 3600000 "), NETWORKED_FALLBACK_POLL_INTERVAL),
            Duration::from_secs(3600)
        );
    }

    const CREDENTIALS: &[&str] = &[
        "sourceControl.github.token",
        "sourceControl.gitlab.token",
        "linear.token",
        "voice.elevenlabs.apiKey",
        "voice.openai.apiKey",
        "voice.fal.apiKey",
    ];

    /// Sets env vars for one test and restores them on drop, even when an
    /// assertion panics (nextest runs each test in its own process).
    struct EnvVars(Vec<(&'static str, Option<std::ffi::OsString>)>);

    impl EnvVars {
        fn set(vars: &[(&'static str, &std::ffi::OsStr)]) -> Self {
            Self(
                vars.iter()
                    .map(|(key, value)| {
                        let old = std::env::var_os(key);
                        std::env::set_var(key, value);
                        (*key, old)
                    })
                    .collect(),
            )
        }
    }

    impl Drop for EnvVars {
        fn drop(&mut self) {
            for (key, old) in self.0.drain(..) {
                match old {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }

    async fn tenant(root: &Path, name: &str) -> (Services, PathBuf) {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("db.sqlite")).await.unwrap();
        let bus = EventBus::new(store.clone());
        let reverse = Arc::new(PrimaryReverseRegistry::new());
        let secrets = Arc::new(intent_core::FileSecretStore::with_path(
            dir.join("secrets.json"),
        ));
        let settings = Arc::new(SettingsRegistry::load(dir.join("config.toml")).unwrap());
        (
            tenant_services(
                store,
                bus,
                &dir,
                reverse,
                secrets,
                settings,
                Arc::new(intent_services::ProviderProfileStore::default()),
                Arc::new(intent_services::UserSpecialistsStore::in_memory()),
                None,
                TenantKind::SelfHosted,
                "tenant",
                0,
                None,
                None,
                None,
            )
            .expect("tenant_services"),
            dir,
        )
    }

    /// The ids of every specialist `services` lists from the user tier.
    async fn user_specialists(services: &Services) -> Vec<String> {
        let listed = services.specialist_list(None, None).await.unwrap();
        listed["specialists"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|def| def["source"] == "user")
            .map(|def| def["id"].as_str().unwrap().to_owned())
            .collect()
    }

    /// Two tenants of one process each keep their own user specialists: what
    /// tenant A creates, tenant B can neither list, read, edit nor delete, and
    /// neither writes the process's user tier (`~/.intent/specialists` or
    /// `INTENTD_USER_SPECIALISTS_DIR`). Before this, every tenant fell back to
    /// that one shared folder (A7 design §1 row 12).
    #[tokio::test]
    async fn each_tenant_keeps_its_own_user_specialists() {
        intent_core::with_caller(
            intent_core::Caller::Daemon,
            each_tenant_keeps_its_own_user_specialists_body(),
        )
        .await;
    }

    async fn each_tenant_keeps_its_own_user_specialists_body() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        // The process-wide user tier: `$HOME/.intent/specialists`, or the
        // folder `INTENTD_USER_SPECIALISTS_DIR` names (the test runner sets it).
        let shared = root.path().join("process-user-specialists");
        let _env = EnvVars::set(&[
            ("HOME", home.as_os_str()),
            ("INTENTD_USER_SPECIALISTS_DIR", shared.as_os_str()),
        ]);
        let (a, a_dir) = tenant(root.path(), "a").await;
        let (b, _) = tenant(root.path(), "b").await;

        let spec = json!({"name": "Probe", "description": "d", "prompt": "tenant a only"});
        a.specialist_create("probe".into(), spec.clone(), Some("user".into()), None)
            .await
            .unwrap();

        assert_eq!(user_specialists(&a).await, ["probe"]);
        assert!(
            !a_dir.join("specialists").exists(),
            "tenant a's user tier is backed by its store, not a folder under its directory"
        );
        for process_tier in [home.join(".intent/specialists"), shared] {
            assert!(
                !process_tier.join("probe.md").exists(),
                "no tenant writes the process's user tier {}",
                process_tier.display()
            );
        }
        assert!(user_specialists(&b).await.is_empty(), "b lists none of a's");
        assert!(b.specialist_get("probe".into(), None, None).await.is_err());
        let edit = b
            .specialist_edit("probe".into(), spec, "user".into(), None)
            .await;
        assert!(edit.is_err(), "b cannot edit a's: {edit:?}");
        let delete = b
            .specialist_delete("probe".into(), "user".into(), None)
            .await;
        assert!(delete.is_err(), "b cannot delete a's: {delete:?}");
        assert_eq!(user_specialists(&a).await, ["probe"], "a's is untouched");
    }

    /// The pod's own Claude user agents (`$CLAUDE_CONFIG_DIR/agents`, else
    /// `~/.claude/agents`) are one folder for every tenant, so no tenant
    /// lists or resolves them: only the process's own user tier reads them.
    #[tokio::test]
    async fn no_tenant_sees_the_pods_claude_user_agents() {
        intent_core::with_caller(
            intent_core::Caller::Daemon,
            no_tenant_sees_the_pods_claude_user_agents_body(),
        )
        .await;
    }

    async fn no_tenant_sees_the_pods_claude_user_agents_body() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let config = root.path().join("claude-config");
        for (dir, id) in [
            (home.join(".claude/agents"), "home-agent"),
            (config.join("agents"), "config-agent"),
        ] {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                dir.join(format!("{id}.md")),
                format!("---\nname: {id}\ndescription: the pod's own\n---\n\nPrompt."),
            )
            .unwrap();
        }
        let shared = root.path().join("process-user-specialists");
        let _env = EnvVars::set(&[
            ("HOME", home.as_os_str()),
            ("CLAUDE_CONFIG_DIR", config.as_os_str()),
            ("INTENTD_USER_SPECIALISTS_DIR", shared.as_os_str()),
        ]);
        let (tenant, _) = tenant(root.path(), "a").await;

        let listed = tenant.specialist_list(None, None).await.unwrap();
        let ids: Vec<&str> = listed["specialists"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|def| def["id"].as_str())
            .collect();
        for id in ["home-agent", "config-agent"] {
            assert!(!ids.contains(&id), "{id} in {ids:?}");
            assert!(
                tenant.specialist_get(id.into(), None, None).await.is_err(),
                "{id} resolves for a tenant"
            );
        }
    }

    /// A desktop that connects through the tenant's listeners is reachable
    /// from a clone of the tenant's `Services` made before they started —
    /// as the runtime's and remote calls' clones are — so agent browser
    /// actions find it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_listener_desktop_is_reachable_from_earlier_services_clones() {
        use futures_util::{SinkExt as _, StreamExt as _};

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("t");
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("db.sqlite")).await.unwrap();
        let bus = EventBus::new(store.clone());
        let reverse = Arc::new(PrimaryReverseRegistry::new());
        let secrets = Arc::new(intent_core::FileSecretStore::with_path(
            dir.join("secrets.json"),
        ));
        let settings = Arc::new(SettingsRegistry::load(dir.join("config.toml")).unwrap());
        let services = tenant_services(
            store,
            bus.clone(),
            &dir,
            reverse.clone(),
            secrets,
            settings,
            Arc::new(intent_services::ProviderProfileStore::default()),
            Arc::new(intent_services::UserSpecialistsStore::in_memory()),
            None,
            TenantKind::SelfHosted,
            "tenant",
            0,
            None,
            None,
            None,
        )
        .expect("tenant_services");
        let earlier = services.clone();
        let dispatch = earlier
            .feature_reverse_dispatch()
            .cloned()
            .expect("the tenant's Services carry its reverse registry");
        assert!(!dispatch.is_connected());

        let connections = intent_app::tenant::ClientConnections::default();
        let config = crate::listen::ListenConfig {
            socket_path: dir.join("o.sock"),
            bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
            ws_port: 0,
            tls_dir: dir.join("tls"),
            insecure: true,
        };
        let listeners =
            crate::listen::start_client_listeners(&config, &services, &bus, reverse, &connections)
                .await
                .unwrap();
        let (mut ws, _) =
            tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/ws", listeners.ws_port()))
                .await
                .unwrap();
        let hello = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "client.hello",
            "params": { "clientId": "desktop-a", "capabilities": { "browserExec": true } },
        });
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            hello.to_string().into(),
        ))
        .await
        .unwrap();
        let reply = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
            async {
                loop {
                    if let Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text))) =
                        ws.next().await
                    {
                        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                        if value["id"] == json!(1) {
                            return value;
                        }
                    }
                }
            },
        )
        .await
        .expect("client.hello reply");
        assert!(reply.get("error").is_none(), "{reply}");
        assert!(
            dispatch.is_connected(),
            "the earlier clone sees the listener's desktop"
        );
        listeners.stop().await;
    }

    /// Every credential a tenant saves — including the GitLab token, which
    /// goes through the paired GitLab source — lands in, and resolves from,
    /// that tenant's own secret store (here a file standing in for its
    /// rows); the process-wide default file is neither read nor written.
    #[tokio::test]
    async fn tenants_keep_credentials_in_their_own_secrets_file() {
        let root = tempfile::tempdir().unwrap();
        let host_file = root.path().join("host.secrets.json");
        let host = intent_core::FileSecretStore::with_path(&host_file);
        for account in CREDENTIALS {
            host.store(account, "host-value").unwrap();
        }
        let _env = EnvVars::set(&[("INTENTD_SECRETS_FILE", host_file.as_os_str())]);

        let (a, a_dir) = tenant(root.path(), "a").await;
        let (b, b_dir) = tenant(root.path(), "b").await;
        for account in CREDENTIALS {
            assert_eq!(
                a.secret_source().load(account).unwrap(),
                None,
                "a fresh tenant must not see the host's {account}"
            );
        }
        for (svc, tag) in [(&a, "a"), (&b, "b")] {
            let changes: Vec<_> = CREDENTIALS
                .iter()
                .map(|path| json!({ "path": path, "value": format!("{tag}-{path}") }))
                .collect();
            intent_core::with_caller(
                intent_core::Caller::Daemon,
                svc.settings_update(json!(changes)),
            )
            .await
            .unwrap();
        }

        for (svc, dir, tag) in [(&a, &a_dir, "a"), (&b, &b_dir, "b")] {
            let file = intent_core::FileSecretStore::with_path(dir.join("secrets.json"));
            for account in CREDENTIALS {
                let want = format!("{tag}-{account}");
                assert_eq!(file.load(account).unwrap().as_deref(), Some(want.as_str()));
                assert_eq!(
                    svc.secret_source().load(account).unwrap().as_deref(),
                    Some(want.as_str()),
                    "tenant {tag} resolves another store's {account}"
                );
            }
        }
        for account in CREDENTIALS {
            assert_eq!(host.load(account).unwrap().as_deref(), Some("host-value"));
        }
    }

    /// `host.exec` of `true` over `ws`: the reply.
    #[cfg(unix)]
    async fn host_exec<S>(
        ws: &mut tokio_tungstenite::WebSocketStream<S>,
        id: u64,
    ) -> serde_json::Value
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        use futures_util::{SinkExt as _, StreamExt as _};
        use tokio_tungstenite::tungstenite::Message;

        let request = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "host.exec",
            "params": { "command": "true" },
        });
        ws.send(Message::Text(request.to_string().into()))
            .await
            .unwrap();
        tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(30)),
            async {
                loop {
                    if let Some(Ok(Message::Text(text))) = ws.next().await {
                        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                        if value["id"] == json!(id) {
                            return value;
                        }
                    }
                }
            },
        )
        .await
        .expect("host.exec reply")
    }

    /// A client's `host.exec` runs under the tenant's host command runtime,
    /// the one its fence shuts down: once that runtime stops, the
    /// listeners refuse new commands.
    #[cfg(unix)]
    #[tokio::test]
    async fn client_host_commands_stop_with_the_tenant_runtime() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("t");
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("db.sqlite")).await.unwrap();
        let bus = EventBus::new(store.clone());
        let reverse = Arc::new(PrimaryReverseRegistry::new());
        let secrets = Arc::new(intent_core::FileSecretStore::with_path(
            dir.join("secrets.json"),
        ));
        let settings = Arc::new(SettingsRegistry::load(dir.join("config.toml")).unwrap());
        let services = tenant_services(
            store,
            bus.clone(),
            &dir,
            reverse.clone(),
            secrets,
            settings,
            Arc::new(intent_services::ProviderProfileStore::default()),
            Arc::new(intent_services::UserSpecialistsStore::in_memory()),
            None,
            TenantKind::SelfHosted,
            "tenant",
            0,
            None,
            None,
            None,
        )
        .expect("tenant_services");
        assert!(
            !services.host_isolation_policy().allow_head_execution,
            "default self-hosted orchestrator tenant must refuse head execution"
        );
        // Opt this single-host test tenant into head execution so we can exercise
        // in-flight `host.exec` teardown on runtime shutdown.
        let services = services.with_orchestrator_allow_head_execution(true);
        let connections = intent_app::tenant::ClientConnections::default();
        let config = crate::listen::ListenConfig {
            socket_path: dir.join("o.sock"),
            bind_addresses: vec![std::net::IpAddr::from([127, 0, 0, 1])],
            ws_port: 0,
            tls_dir: dir.join("tls"),
            insecure: true,
        };
        let listeners =
            crate::listen::start_client_listeners(&config, &services, &bus, reverse, &connections)
                .await
                .unwrap();
        let (mut ws, _) =
            tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/ws", listeners.ws_port()))
                .await
                .unwrap();
        let ran = host_exec(&mut ws, 1).await;
        assert!(ran.get("error").is_none(), "{ran}");
        services.host_exec_runtime().begin_shutdown();
        let refused = host_exec(&mut ws, 2).await;
        assert!(
            refused["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("shutting down")),
            "{refused}"
        );
        listeners.stop().await;
    }

    /// The tenant's `[hooks] maxPerAgent` (its own `config.toml`) caps each
    /// agent's active hooks: the hook past it is refused.
    #[tokio::test]
    async fn the_tenant_hooks_limit_refuses_the_extra_hook() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("t")).unwrap();
        std::fs::write(
            root.path().join("t").join("config.toml"),
            "[hooks]\nmaxPerAgent = 1\n",
        )
        .unwrap();
        let (services, _) = tenant(root.path(), "t").await;
        let workspace = intent_core::WorkspaceId::new();
        let now = intent_core::now_iso();
        services
            .store()
            .insert_workspace(&intent_core::Workspace {
                id: workspace.clone(),
                title: "Hooks".into(),
                created_at: now.clone(),
                updated_at: now.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let owner = intent_core::AgentId::from("agent-hooks");
        services
            .store()
            .insert_agent_session(&intent_core::AgentSession {
                id: owner.clone(),
                workspace_id: workspace.clone(),
                name: "Owner".into(),
                created_at: now.clone(),
                updated_at: now,
                ..Default::default()
            })
            .await
            .unwrap();
        let hook = |name: &str| json!({ "name": name, "code": "return { dispatch: false };", "delayMs": 10_000 });
        intent_core::with_caller(
            intent_core::Caller::Daemon,
            services.hook_schedule(workspace.clone(), owner.clone(), hook("first")),
        )
        .await
        .expect("the first hook is under the limit");
        let refused = intent_core::with_caller(
            intent_core::Caller::Daemon,
            services.hook_schedule(workspace, owner, hook("second")),
        )
        .await
        .unwrap_err();
        assert!(refused.to_string().contains("max 1"), "{refused}");
    }

    /// Every owner starter does nothing on a replica's `Services`: it
    /// counts the call, and nothing starts (no agent manager, no loops).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_owner_starter_does_nothing_on_a_replica() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("t");
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("db.sqlite")).await.unwrap();
        let bus = EventBus::new(store.clone());
        let secrets = Arc::new(intent_core::FileSecretStore::with_path(
            dir.join("secrets.json"),
        ));
        let settings = Arc::new(SettingsRegistry::load(dir.join("config.toml")).unwrap());
        let (_holder, watching) = tokio::sync::watch::channel(Some("orch-a".to_owned()));
        let services = tenant_services(
            store,
            bus.clone(),
            &dir,
            Arc::new(PrimaryReverseRegistry::new()),
            secrets,
            settings,
            Arc::new(intent_services::ProviderProfileStore::default()),
            Arc::new(intent_services::UserSpecialistsStore::in_memory()),
            Some(ReplicaState::new(watching)),
            TenantKind::SelfHosted,
            "tenant",
            0,
            None,
            None,
            None,
        )
        .expect("tenant_services");
        let state = services.replica().expect("a replica").clone();
        let fence = TenantFence::new();
        let admission = Unfenced(fence.clone());
        let mut runner = intent_core::tenant_fence::SelfFence::new(fence.clone());

        let scratch = crate::tenant_scratch_dir(&dir);
        let recovered = recover_tenant(&services, &bus, &dir, &scratch, &fence).await;
        assert!(recovered.is_err_and(|failed| failed.agents.is_none()));
        assert_eq!(services.seed_startup_agent_resume_jobs().await.unwrap(), 0);
        crate::tenant_watch::restore_repository_binding(&services).await;
        crate::tenant_watch::start(&services, &bus, &admission, &mut runner);
        crate::mcp::start_tenant_mcp(&services, &mut runner);
        let runtime =
            TenantRuntime::start(&services, &dir, &admission, &admission, &mut runner).await;
        assert_eq!(runtime.loops_running(), 0);
        assert_eq!(runtime.tasks_running(), 0);
        assert_eq!(
            intent_app::agents::restore_startup_queues(&services)
                .await
                .unwrap(),
            0
        );
        assert_eq!(state.refused_starts(), 7);
        assert!(services.agent_manager().is_none());
    }

    /// The default claim wait outlasts a crashed instance's lease twice over.
    #[test]
    fn the_default_claim_wait_is_two_lease_ttls() {
        assert_eq!(crate::DEFAULT_CLAIM_WAIT, LEASE_TTL * 2);
    }

    /// A tenant's resolvers never fall back to host-wide credentials (env
    /// vars, the host `gh` login).
    #[tokio::test]
    async fn tenant_secret_source_denies_host_credentials() {
        let root = tempfile::tempdir().unwrap();
        let (a, _) = tenant(root.path(), "a").await;
        assert!(a.orchestrator_mode());
        assert!(!a.secret_source().allows_host_credentials());
    }

    /// Multi-tenant orchestrators pin `voice.whisper.allowOnOrchestrator` off
    /// so tenants never run in-process Whisper or share a model directory.
    #[tokio::test]
    async fn tenant_services_refuse_local_whisper_by_pin() {
        use intent_core::WorkspaceApi as _;
        let root = tempfile::tempdir().unwrap();
        let (a, _) = tenant(root.path(), "a").await;
        assert!(!a.effective_settings().voice.whisper.allow_on_orchestrator);
        assert!(!a.local_whisper_capability());
        let err = intent_core::spawn_daemon(async move { a.voice_whisper_models_list().await })
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(err, Error::OrchestratorMode(_)),
            "expected orchestrator-mode refusal: {err:?}"
        );
    }
}
