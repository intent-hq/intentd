//! `intentd-server`: serve every tenant in [`TENANTS_ENV`] from the
//! Postgres database at [`POSTGRES_URL_ENV`], each under its own lease and
//! self-fence (see the library docs). With [`TENANTS_ENV`] unset, it serves
//! the one tenant [`DEFAULT_TENANT`]; a set value must name at least one.
//!
//! A tenant whose fence fires stops on its own; the others keep running.
//! A tenant another instance still holds (a crashed one's lease has not
//! lapsed yet) is claimed once its lease lapses or is released, re-read
//! every second, with all tenants waiting within one [`CLAIM_WAIT_ENV`]
//! (two lease TTLs by default).
//! With [`REPLICA_ENV`] on, such a tenant is served as a replica instead,
//! and the replica claims it once its lease lapses or is released while the
//! tenant is still open (its owner crashed or lost the lease): on a win this
//! process serves it as its owner and the replica stops; a closed tenant
//! (a clean stop of its owner) stops the replica instead.
//!
//! The process exits [`FENCE_OVERRAN_EXIT`] when a fence step overran (its
//! work may outlive the lease), 1 when a tenant cannot be opened at start
//! (its lease still held after the claim wait included) or every tenant
//! stopped, and 0 on Ctrl-C or SIGTERM after stopping every tenant (also
//! while waiting for a lease, which it then leaves alone).
//! On Ctrl-C or SIGTERM each tenant whose work stopped cleanly releases its
//! lease, so a restart or standby takes it over at once instead of waiting
//! out the TTL. By default the tenant is closed first, which stops its
//! replicas; with [`HANDOFF_ENV`] on it stays open instead (a hand-off), so
//! a replica claims it and serves it as its owner.
//!
//! With `INTENTD_SERVER_PLACEMENT=dynamic` the list is ignored: the process
//! claims tenants from the cluster-scoped `tenant_placement` table at
//! runtime, up to `INTENTD_SERVER_MAX_TENANTS`, rebalances on scale-out and
//! hands every tenant off on SIGTERM (`dynamic`, `intentd_server::placement`).
//!
//! Once [`DEFAULT_TENANT`] is served, its clients connect over the local
//! socket and the WSS listener with `intentd`'s auth (see
//! `intentd_server::listen` for the environment variables).
//!
//! ```text
//! intentd-server             # serve (any other argument also serves)
//! intentd-server migrate     # apply the tenant schema migrations, then exit
//! intentd-server --version   # or -V: the version and build commit
//! ```

use std::process::ExitCode;

use std::sync::Arc;

use intent_services::events::NatsLink;
use intent_store::postgres::{
    SecretKeyring, ServerProcessKeeper, PROCESS_HEARTBEAT_INTERVAL, PROCESS_HEARTBEAT_TTL,
};
use intent_transport::ROUTER_PROTOCOL_VERSION;
use intentd_server::placement::{
    max_tenants_from_env, placement_from_env, rebalance_interval_from_env, Placement,
    MAX_TENANTS_ENV, PLACEMENT_ENV, REBALANCE_ENV, TENANT_PROVISIONED_SUBJECT,
};
use intentd_server::process::{ceiling_from_env, WORKLOAD_MEMORY_ENV};
use intentd_server::secrets::{keyring_from_env, KEY_ENV};
use intentd_server::serve::{
    serve_replica, try_serve_tenant, LeaseTiming, Reclaim, ServedReplica, ServedTenant, Serving,
};
use intentd_server::{
    claim_wait_from_env, forward_max_inflight_from_env, forwarding_from_env, handoff_from_env,
    install_nats, instance_id, internal_addr_from_env, is_fatal, nats_from_env, replica_from_env,
    request_writes_from_env, tenants_from_env, wait_for_lease, StopMode, CLAIM_POLL,
    CLAIM_WAIT_ENV, DEFAULT_TENANT, FENCE_OVERRAN_EXIT, FORWARDING_ENV, FORWARD_MAX_INFLIGHT_ENV,
    HANDOFF_ENV, INSTANCE_ENV, INTERNAL_ADDR_ENV, NATS_CREDS_ENV, NATS_URL_ENV,
    PEER_SERVER_NAME_ENV, POSTGRES_URL_ENV, REPLICA_ENV, REQUEST_WRITES_ENV, TENANTS_ENV,
};

#[cfg(unix)]
mod dynamic;

/// Connections the shared pool keeps; each tenant writes through it.
const POOL_CONNECTIONS: u32 = 16;

/// Why [`stop_all`] fires every tenant's fence on a close.
const STOPPING: &str = "the orchestrator is stopping";

/// Why [`stop_all`] fires every tenant's fence on a hand-off.
const HANDING_OFF: &str = "the orchestrator is stopping and hands the tenant off";

/// How long a tenant open in flight when a stop signal arrives may still
/// take, so it is stopped and released with the others.
const OPEN_GRACE: std::time::Duration = std::time::Duration::from_secs(10);

/// How long one tenant's lease release may take on shutdown; past it the
/// lease lapses after its TTL instead.
const RELEASE_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// How long marking one stopped tenant closed may take on shutdown, before
/// its lease release; past it the tenant stays closing until its next start.
const MARK_CLOSED_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

/// How long closing the tenants may take together on shutdown, after their
/// drains; past it their fences fire anyway.
const CLOSE_BUDGET: std::time::Duration = std::time::Duration::from_secs(3);

/// How long the tenants' drains may take together on shutdown; past it
/// their fences fire anyway and refuse whatever the drains still write.
const DRAIN_BUDGET: std::time::Duration = std::time::Duration::from_secs(16);

/// How long removing this process's `server_process` row may take on shutdown;
/// past it the heartbeat lapses after its TTL instead.
const DEREGISTER_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

/// How long stopping the replicas may take together on shutdown, before
/// the owned tenants stop; past it their writers are left to the exit.
const REPLICA_STOP_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// The usual stop grace before SIGKILL (systemd, Kubernetes).
const STOP_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

// A stop that overruns every budget (process deregister, replica stop, drain,
// close, the self-fence's budgeted steps, mark closed, release) still releases
// the lease before the stop grace ends, so a standby claims at once instead of
// waiting a TTL.
const _: () = assert!(
    DEREGISTER_BUDGET.as_millis()
        + REPLICA_STOP_BUDGET.as_millis()
        + DRAIN_BUDGET.as_millis()
        + CLOSE_BUDGET.as_millis()
        + intent_core::tenant_fence::SELF_FENCE_STEP_BUDGET.as_millis()
            * intent_core::tenant_fence::SELF_FENCE_BUDGETED_STEPS as u128
        + MARK_CLOSED_BUDGET.as_millis()
        + RELEASE_BUDGET.as_millis()
        < STOP_GRACE.as_millis(),
    "the shutdown budgets must fit inside the stop grace"
);

// A drain waits for the job runner first (`ServedTenant::drain`), at most
// its worst case: a runner whose runs take that long (their cancellation
// waits on the store) leaves the rest of the drain less time, and the fence
// then refuses what the rest still writes, as any overrun drain does. The
// runs end at their next await, so the usual wait is a few milliseconds.
const _: () = assert!(
    intent_app::tenant::DEFAULT_JOB_RUNNER_STOP_BUDGET.as_millis() < DRAIN_BUDGET.as_millis(),
    "the job runner's stop must fit inside the drain"
);

/// What the command line asks for besides serving.
enum Command {
    Serve,
    Version,
    Migrate,
}

/// `intentd-server [--version | -V | migrate]`; anything else serves, as
/// before these existed.
fn command() -> Command {
    match std::env::args().nth(1).as_deref() {
        Some("--version" | "-V") => Command::Version,
        Some("migrate") => Command::Migrate,
        _ => Command::Serve,
    }
}

fn main() -> ExitCode {
    intent_transport::init_build_commit(option_env!("INTENTD_EMBEDDED_BUILD_COMMIT"));
    // The PTY workload shim: a contained terminal runs as
    // `/proc/self/exe cgroup-exec …`, which joins its cgroup and execs.
    if let Some(code) = intent_core::workload::dispatch_shim() {
        return code;
    }
    // The in-process repository engine's `pre-receive` hook shim: `RepoEngine`
    // symlinks `current_exe()` to `<hooks_dir>/pre-receive`, so `git receive-pack`
    // invokes us with argv[0] basename `"pre-receive"` and
    // `INTENT_REPO_PRE_RECEIVE_ENDPOINT` set.
    if intentd_server::repos::is_pre_receive_invocation() {
        let code = intent_repo_engine::pre_receive::run_pre_receive_cli();
        return ExitCode::from(u8::try_from(code).unwrap_or(1));
    }
    let command = command();
    if matches!(command, Command::Version) {
        println!(
            "intentd-server {} ({})",
            env!("CARGO_PKG_VERSION"),
            intent_transport::build_commit().unwrap_or("unknown commit")
        );
        return ExitCode::SUCCESS;
    }
    // Before reading any secret from the environment: same-user processes
    // (tenant workloads) must not read this one's environ or memory.
    if let Err(error) = intentd_server::secrets::harden_process() {
        eprintln!("intentd-server: {error}");
        return ExitCode::FAILURE;
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    // Read and clear the URL (it may carry a password) and the tenant
    // secret key while this process is still single-threaded, so no child
    // process inherits them: not even the process setup's own (`systemctl`).
    let url = std::env::var(POSTGRES_URL_ENV);
    std::env::remove_var(POSTGRES_URL_ENV);
    let keyring = keyring_from_env(|name| std::env::var(name).ok());
    std::env::remove_var(KEY_ENV);
    let object_storage_cfg =
        intentd_server::object_storage::ObjectStorageConfig::from_env(|name| {
            std::env::var(name).ok()
        });
    let object_storage_limits =
        intentd_server::object_storage::ObjectStorageLimits::from_env(|name| {
            std::env::var(name).ok()
        });
    let object_fs_dir =
        intentd_server::object_storage::fs_dir_from_env(|name| std::env::var(name).ok());
    let storage_mode = intentd_server::object_storage::OrchestratorStorageMode::from_env(|name| {
        std::env::var(name).ok()
    });
    std::env::remove_var(intentd_server::object_storage::S3_SECRET_KEY_ENV);
    if matches!(command, Command::Migrate) {
        let Ok(url) = url else {
            tracing::error!("{POSTGRES_URL_ENV} is unset");
            return ExitCode::FAILURE;
        };
        return migrate(&url);
    }
    let ceiling =
        std::env::var_os(WORKLOAD_MEMORY_ENV).map(|value| value.into_string().unwrap_or_default());
    let ceiling = match ceiling_from_env(ceiling.as_deref()) {
        Ok(ceiling) => ceiling,
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::FAILURE;
        }
    };
    match intent_core::config::resolve_data_dir() {
        Ok(data_dir) => intentd_server::process::setup(&data_dir, ceiling),
        Err(error) => {
            tracing::error!(%error, "data dir");
            return ExitCode::FAILURE;
        }
    }
    let Ok(url) = url else {
        tracing::error!("{POSTGRES_URL_ENV} is unset");
        return ExitCode::FAILURE;
    };
    // No key: no tenant opens.
    let keyring = match keyring {
        Ok(keyring) => Arc::new(keyring),
        Err(error) => {
            tracing::error!(%error, "tenant secrets");
            return ExitCode::FAILURE;
        }
    };
    let object_storage_cfg = match object_storage_cfg {
        Ok(cfg) => cfg,
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let object_storage_limits = match object_storage_limits {
        Ok(limits) => limits,
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let object_fs_dir = match object_fs_dir {
        Ok(dir) => dir,
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let storage_mode = match storage_mode {
        Ok(mode) => mode,
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let egress_allowlist = match intentd_server::init_egress_allowlist(
        std::env::var(intentd_server::EGRESS_ALLOWLIST_ENV)
            .ok()
            .as_deref(),
    ) {
        Ok(allowlist) => allowlist,
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::FAILURE;
        }
    };
    if !egress_allowlist.is_empty() {
        tracing::info!(
            entries = egress_allowlist.len(),
            env = intentd_server::EGRESS_ALLOWLIST_ENV,
            "self-hosted orchestrator egress allowlist configured (cloud metadata remains blocked; cloud tenants unaffected)"
        );
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            tracing::error!(%error, "could not start the async runtime");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(
        url,
        keyring,
        object_storage_cfg,
        object_storage_limits,
        object_fs_dir,
        storage_mode,
    )) {
        Ok(code) => code,
        Err(error) => {
            tracing::error!(%error, "orchestrator stopped");
            ExitCode::FAILURE
        }
    }
}

/// `intentd-server migrate`: the one-shot migrate job a rollout runs before
/// the servers start, since a serving process only checks the schema. The
/// URL needs a session connection (`pg_advisory_lock`): the direct port,
/// not the transaction pooler. Safe to run again; see
/// [`intent_store::postgres::migrate`].
fn migrate(url: &str) -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            tracing::error!(%error, "could not start the async runtime");
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(async {
        let pool = intent_store::postgres::connect(url, 2)
            .await
            .map_err(|e| format!("connect: {e}"))?;
        intent_store::postgres::migrate(&pool)
            .await
            .map_err(|e| format!("migrate: {e}"))
    });
    match result {
        Ok(report) => {
            tracing::info!(
                applied = ?report.applied,
                retried = report.transient_errors.len(),
                "the tenant schema is current"
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            tracing::error!(%error, "intentd-server migrate failed");
            ExitCode::FAILURE
        }
    }
}

/// Serve until stopped, then drain the `/internal/forward` links last: every
/// tenant stopped by then, so each call still arriving is refused before
/// dispatch, and each replica learns which of its unanswered calls never ran
/// (`intentd_server::forward::drain`) instead of losing them with the link.
/// Drops the maintenance shutdown channel so the background repository
/// maintenance loop exits cleanly on every return path of [`serve`].
struct ReposMaintenanceGuard {
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for ReposMaintenanceGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn run(
    url: String,
    keyring: Arc<SecretKeyring>,
    object_storage_cfg: Option<intentd_server::object_storage::ObjectStorageConfig>,
    object_storage_limits: intentd_server::object_storage::ObjectStorageLimits,
    object_fs_dir: Option<std::path::PathBuf>,
    storage_mode: intentd_server::object_storage::OrchestratorStorageMode,
) -> Result<ExitCode, String> {
    let peer_drain = std::sync::OnceLock::new();
    let result = serve(
        url,
        keyring,
        object_storage_cfg,
        object_storage_limits,
        object_fs_dir,
        storage_mode,
        &peer_drain,
    )
    .await;
    if let Some(drain) = peer_drain.get() {
        let links = drain.live_links();
        if !drain
            .drain(intentd_server::forward::PEER_LINK_DRAIN_GRACE)
            .await
        {
            tracing::warn!(
                links,
                left = drain.live_links(),
                "draining the /internal/forward peer links timed out"
            );
        }
    }
    result
}

async fn serve(
    url: String,
    keyring: Arc<SecretKeyring>,
    object_storage_cfg: Option<intentd_server::object_storage::ObjectStorageConfig>,
    object_storage_limits: intentd_server::object_storage::ObjectStorageLimits,
    object_fs_dir: Option<std::path::PathBuf>,
    storage_mode: intentd_server::object_storage::OrchestratorStorageMode,
    peer_drain: &std::sync::OnceLock<intentd_server::forward::PeerLinkDrain>,
) -> Result<ExitCode, String> {
    // Process-owned, like the containment it cleans up after: every tenant's
    // finished workloads leave leaves only this releases.
    let _leaf_sweeper = intentd_server::process::spawn_leaf_sweeper();
    // Unset serves the default tenant; set but not UTF-8 is an error, never
    // the default.
    let raw = match std::env::var(TENANTS_ENV) {
        Ok(raw) => Some(raw),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(format!("{TENANTS_ENV} is not valid UTF-8"));
        }
    };
    // Read once, before anything connects: a bad value claims nothing.
    let placement = placement_from_env(std::env::var(PLACEMENT_ENV).ok().as_deref())?;
    let dynamic = placement == Placement::Dynamic;
    let tenants = if dynamic {
        if raw.is_some() {
            tracing::warn!("{PLACEMENT_ENV}=dynamic: {TENANTS_ENV} is ignored");
        }
        Vec::new()
    } else {
        tenants_from_env(raw.as_deref())?
    };
    if raw.is_none() && !dynamic {
        tracing::info!(
            tenant = DEFAULT_TENANT,
            "{TENANTS_ENV} is unset: serving the default tenant"
        );
    }
    let data_dir = intent_core::config::resolve_data_dir().map_err(|e| format!("data dir: {e}"))?;
    let instance = instance_id(std::env::var(INSTANCE_ENV).ok().as_deref());
    let internal_addr = internal_addr_from_env(std::env::var(INTERNAL_ADDR_ENV).ok().as_deref())?;
    let claim_wait = claim_wait_from_env(std::env::var(CLAIM_WAIT_ENV).ok().as_deref())?;
    let max_tenants = max_tenants_from_env(std::env::var(MAX_TENANTS_ENV).ok().as_deref())?;
    let rebalance = rebalance_interval_from_env(std::env::var(REBALANCE_ENV).ok().as_deref())?;
    if dynamic && internal_addr.is_none() {
        return Err(format!(
            "{PLACEMENT_ENV}=dynamic needs {INTERNAL_ADDR_ENV}: placement ranks the servers in server_process"
        ));
    }
    let request_writes =
        request_writes_from_env(std::env::var(REQUEST_WRITES_ENV).ok().as_deref())?;
    if request_writes {
        intent_transport::request_role::enable_request_write_scope();
        tracing::info!(
            "{REQUEST_WRITES_ENV} is on: allow-listed client RPCs write through the request role"
        );
    }
    // Read once, before anything connects: a bad value claims nothing.
    let replica = replica_from_env(std::env::var(REPLICA_ENV).ok().as_deref(), request_writes)?;
    if replica && dynamic {
        return Err(format!(
            "{REPLICA_ENV} is not supported with {PLACEMENT_ENV}=dynamic: dynamic tenants are served by their holder only"
        ));
    }
    if replica {
        tracing::info!(
            "{REPLICA_ENV} is on: a tenant whose lease another instance holds is served as a replica"
        );
    }
    let forwarding = forwarding_from_env(std::env::var(FORWARDING_ENV).ok().as_deref())?;
    let forward_max_inflight =
        forward_max_inflight_from_env(std::env::var(FORWARD_MAX_INFLIGHT_ENV).ok().as_deref())?;
    let peer_server_name = std::env::var(PEER_SERVER_NAME_ENV)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    if forwarding {
        tracing::info!(
            max_inflight = forward_max_inflight,
            "{FORWARDING_ENV} is on: /internal/forward peer mux and replica unary forwarding are enabled"
        );
    }
    // Read once, before anything connects: a bad value claims nothing.
    let allow_head_execution = intentd_server::init_orchestrator_allow_head_execution(
        std::env::var(intentd_server::ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV)
            .ok()
            .as_deref(),
    )?;
    if allow_head_execution {
        tracing::warn!(
            "{}=1: single-host opt-in enabled; self-hosted tenants may run pod-local head execution and /tunnel to pod loopback (cloud tenants remain isolated)",
            intentd_server::ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV
        );
    }
    let nats = nats_from_env(
        std::env::var(NATS_URL_ENV).ok().as_deref(),
        std::env::var(NATS_CREDS_ENV).ok().as_deref(),
    )?;
    if nats.is_none() && replica {
        tracing::warn!(
            "{NATS_URL_ENV} is unset: a replica's clients see only this process's events"
        );
    }
    // Read once, before anything connects: a stop then knows what it does.
    let mode = handoff_from_env(std::env::var(HANDOFF_ENV).ok().as_deref())?;
    if mode == StopMode::Handoff {
        tracing::info!(
            "{HANDOFF_ENV} is on: a stop releases each tenant's lease with the tenant still open, so a replica claims it"
        );
    }
    // Listen before any tenant opens, and race every startup step against
    // the signal, so a hung step cannot swallow it. On a signal, the open
    // in flight gets up to OPEN_GRACE to finish; then every open tenant is
    // stopped and released. An open still running past the grace is
    // dropped, keeping whatever it claimed until the TTL.
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let pool = tokio::select! {
        pool = intent_store::postgres::connect(&url, POOL_CONNECTIONS) => {
            pool.map_err(|e| format!("connect: {e}"))?
        }
        () = &mut shutdown => {
            tracing::info!("stopped before connecting");
            return Ok(ExitCode::SUCCESS);
        }
    };
    // One NATS connection for every tenant bus, before any tenant opens.
    // NATS down at start is not fatal: the buses run degraded and the
    // client keeps retrying.
    // The link's connected state, for server_process.nats_healthy and /ready.
    let mut nats_state: Option<tokio::sync::watch::Receiver<bool>> = None;
    // A dynamic server's placement loop wakes on each provisioned tenant.
    let mut nudges: Option<tokio::sync::mpsc::Receiver<()>> = None;
    // The same connection carries the cloud revocation feed.
    let mut revocation_link: Option<intent_services::events::NatsLink> = None;
    if let Some(nats) = nats {
        let link = tokio::select! {
            link = NatsLink::connect(&nats, &instance) => {
                link.map_err(|e| format!("NATS: {e}"))?
            }
            () = &mut shutdown => {
                tracing::info!("stopped before connecting");
                return Ok(ExitCode::SUCCESS);
            }
        };
        tracing::info!(
            origin = link.origin(),
            "{NATS_URL_ENV} is set: tenant events go through NATS"
        );
        nats_state = Some(link.connection_state());
        if dynamic {
            match link.nudges(TENANT_PROVISIONED_SUBJECT).await {
                Ok(rx) => nudges = Some(rx),
                Err(error) => tracing::warn!(
                    %error,
                    "new tenants are found on the next placement tick only"
                ),
            }
        }
        revocation_link = Some(link.clone());
        install_nats(link)?;
    }
    // Cloud sign-ins, before any tenant opens: a cloud tenant takes the
    // authority when it opens. Kept until this function returns; dropping
    // it stops the revocation feed.
    let _cloud_feed = intentd_server::cloud_auth::start_from_env(
        |name| std::env::var(name).ok(),
        revocation_link,
    )
    .await?;
    #[cfg(unix)]
    intentd_server::repos::install_from_env(|name| std::env::var(name).ok())?;
    let multi_replica = dynamic || replica || forwarding || mode == StopMode::Handoff;
    intentd_server::object_storage::install_orchestrator_storage_mode(storage_mode)?;
    if let Some(obj_cfg) = object_storage_cfg {
        let backend =
            intentd_server::object_storage::ObjectStorageBackend::from_config(obj_cfg).await?;
        intentd_server::object_storage::install_object_storage(Arc::new(backend))?;
    } else if storage_mode == intentd_server::object_storage::OrchestratorStorageMode::Object {
        if let Some(root) = object_fs_dir.clone() {
            let backend = intentd_server::object_storage::ObjectStorageBackend::from_fs_dir(
                root,
                object_storage_limits,
            );
            intentd_server::object_storage::install_orchestrator_object_storage(Arc::new(backend))?;
        } else if !multi_replica {
            let backend = intentd_server::object_storage::ObjectStorageBackend::from_fs_dir(
                data_dir.join("objects"),
                object_storage_limits,
            );
            intentd_server::object_storage::install_orchestrator_object_storage(Arc::new(backend))?;
        } else {
            tracing::warn!(
                "multi-replica mode in object storage mode without INTENTD_OBJECTS_S3_BUCKET or \
                 INTENTD_OBJECTS_FS_DIR: refusing implicit pod-local <data_dir>/objects default; \
                 self-hosted object storage operations will fail closed"
            );
        }
    }

    // In-process repository engine for single-host self-hosted orchestrators
    // (dev, CI, single-server) when `INTENTD_REPOS_URL` is unset and storage
    // mode is `object`. Multi-replica / container / EKS modes (`PLACEMENT=dynamic`,
    // `REPLICA=1`, `FORWARDING=1`, `HANDOFF=1`) always use the repository service
    // (`INTENTD_REPOS_URL`) so distroless server images never require `git` on
    // PATH and never fall back to pod-local `<data_dir>/objects`. A bare
    // distroless container without `git` and without an explicit
    // `INTENTD_OBJECTS_FS_DIR` also skips in-process init so `/health` and
    // `/ready` boot cleanly while repository operations fail closed via
    // `UnconfiguredOrchestratorRepositoryHost`.
    let mut _repos_maintenance: Option<ReposMaintenanceGuard> = None;
    if storage_mode == intentd_server::object_storage::OrchestratorStorageMode::Object
        && intentd_server::repos::repos_client().is_none()
    {
        let explicit_fs = object_fs_dir.is_some();
        if multi_replica {
            tracing::info!(
                "multi-replica mode without INTENTD_REPOS_URL: in-process repository engine \
                 is disabled; configure INTENTD_REPOS_URL for shared repository storage"
            );
        } else if !explicit_fs && !intentd_server::repos::InProcessReposTransport::git_available() {
            tracing::warn!(
                "git not found on PATH and INTENTD_REPOS_URL is unset: in-process repository \
                 engine is disabled; repository operations on self-hosted tenants will fail \
                 closed until INTENTD_REPOS_URL is configured"
            );
        } else if let Some(backend) = intentd_server::object_storage::object_storage_for_tenant(
            intent_core::TenantKind::SelfHosted,
        ) {
            let store = backend.object_store();
            let cfg = intentd_server::repos::InProcessReposConfig::from_env(&data_dir, |name| {
                std::env::var(name).ok()
            })?;
            let transport = Arc::new(intentd_server::repos::InProcessReposTransport::new(
                pool.clone(),
                store,
                cfg,
            )?);
            let (stop_tx, _maint_handle) =
                transport.spawn_maintenance(&tenants, format!("intentd-server-{instance}"));
            _repos_maintenance = Some(ReposMaintenanceGuard {
                stop_tx: Some(stop_tx),
            });
            intentd_server::repos::install_in_process_repos(transport)?;
            tracing::info!("in-process repository engine configured for self-hosted orchestrator");
        }
    }

    if dynamic {
        #[cfg(unix)]
        {
            let setup = dynamic::Setup {
                pool,
                keyring,
                data_dir,
                instance,
                internal_addr: internal_addr.unwrap_or_default(),
                forwarding,
                forward_max_inflight,
                peer_server_name,
                nats_state,
                nudges,
                max_tenants,
                rebalance,
            };
            return dynamic::serve(setup, peer_drain, shutdown.as_mut()).await;
        }
        #[cfg(not(unix))]
        {
            let _ = (nudges, max_tenants, rebalance);
            return Err(format!("{PLACEMENT_ENV}=dynamic needs a Unix host"));
        }
    }

    // Periodic deleted-tenant server-object cleanup (A7 §6, R7) in static mode,
    // matching `dynamic.rs`. Stops cleanly when `serve()` exits via Drop guard.
    let _tenant_deletion_guard = intentd_server::object_storage::tenant_deletion_target().map(
        |(backend, include_cloud, include_static)| {
            let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
            let runner = Arc::new(
                intentd_server::object_storage::TenantObjectDeletionRunner::new(
                    pool.clone(),
                    backend,
                    intentd_server::object_storage::TenantObjectDeletionConfig::new(
                        instance.clone(),
                    )
                    .with_placement_kinds(include_cloud, include_static),
                ),
            );
            tokio::spawn(async move {
                runner
                    .serve(async move {
                        let _ = stop_rx.await;
                    })
                    .await;
            });
            ReposMaintenanceGuard {
                stop_tx: Some(stop_tx),
            }
        },
    );

    // Every tenant's report is watched from the moment it opens, startup
    // included: an overrun fence exits at once, whatever the other tenants
    // are doing.
    let (stopped_tx, mut stopped) = tokio::sync::mpsc::unbounded_channel::<String>();
    let mut served: Vec<ServedTenant> = Vec::new();
    // The tenants served as replicas, and a channel each one's close fires.
    let mut replicas: Vec<ServedReplica> = Vec::new();
    let (closed_tx, mut replica_closed) = tokio::sync::mpsc::unbounded_channel::<String>();
    // And a channel each one's free lease fires (`arm_reclaim`).
    let (freed_tx, mut replica_freed) = tokio::sync::mpsc::unbounded_channel::<String>();
    // Each replica's failed claims in a row (`Reclaim::Retry`), for the
    // backoff before its next try.
    let mut claim_failures: std::collections::HashMap<String, u32> =
        std::collections::HashMap::new();
    // A live lease on a tenant (an instance that just crashed, or one still
    // running) is waited out, all tenants together within one claim wait.
    let waiting_until = tokio::time::Instant::now()
        .checked_add(claim_wait)
        .ok_or_else(|| format!("{CLAIM_WAIT_ENV}: too long"))?;
    for tenant in &tenants {
        let opened = loop {
            // Boxed so the grace below takes ownership: a timed-out open
            // (and the lease keeper it may already run) is dropped right
            // there, not kept renewing while stop_all waits for the others.
            let mut opening = Box::pin(try_serve_tenant(
                pool.clone(),
                tenant,
                &data_dir,
                &instance,
                LeaseTiming::default(),
                keyring.clone(),
                orchestrator_token(),
            ));
            let opened = tokio::select! {
                opened = &mut opening => opened,
                () = &mut shutdown => {
                    tracing::info!(tenant, "stopping every tenant during startup");
                    let graced = tokio::time::timeout(OPEN_GRACE, opening).await;
                    match graced {
                        Ok(Ok(Serving::Served(opened))) => {
                            let mut opened = *opened;
                            watch(&mut opened, &stopped_tx);
                            served.push(opened);
                        }
                        Ok(Ok(Serving::Held(_))) => {}
                        Ok(Err(error)) => tracing::warn!(tenant, %error, "the tenant did not open"),
                        Err(_) => tracing::warn!(
                            tenant,
                            "the tenant did not open in time; its lease lapses after its TTL"
                        ),
                    }
                    return Ok(stop_everything(&mut served, &mut replicas, &mut stopped, mode).await);
                }
            };
            let held = match opened {
                Ok(Serving::Served(opened)) => break Ok(Opened::Owner(opened)),
                Ok(Serving::Held(held)) => held,
                Err(error) => break Err(format!("tenant {tenant}: {error}")),
            };
            // Never a replica of this instance's own lease (a restart within
            // its TTL, under a stable instance id): that lease has no live
            // owner behind it, so wait it out and claim, as before.
            if replica && held.owner != instance {
                // Serve it beside the holder instead of waiting: nothing is
                // claimed, so a signal from here on releases nothing of it.
                tracing::info!(tenant, owner = %held.owner, "the tenant lease is held: serving as a replica");
                let opening = serve_replica(
                    pool.clone(),
                    tenant,
                    &data_dir,
                    &instance,
                    keyring.clone(),
                    orchestrator_token(),
                );
                let opened = tokio::select! {
                    opened = opening => opened,
                    () = &mut shutdown => {
                        tracing::info!(tenant, "stopping every tenant during startup");
                        return Ok(stop_everything(&mut served, &mut replicas, &mut stopped, mode).await);
                    }
                };
                break opened
                    .map(|opened| Opened::Replica(Box::new(opened)))
                    .map_err(|error| format!("tenant {tenant}: {error}"));
            }
            // Only a refused claim waits: nothing of this tenant's was
            // claimed or written, so a signal from here on has nothing of it
            // to stop or release.
            tracing::info!(
                tenant,
                owner = %held.owner,
                expires_at = %held.expires_at,
                "waiting for the tenant lease to lapse before claiming it"
            );
            let waited = tokio::select! {
                waited = wait_for_tenant_lease(&pool, tenant, waiting_until) => waited,
                () = &mut shutdown => {
                    tracing::info!(tenant, "stopped while waiting for the tenant lease");
                    return Ok(stop_everything(&mut served, &mut replicas, &mut stopped, mode).await);
                }
            };
            if !waited {
                break Err(format!("tenant {tenant}: {}", held.into_error()));
            }
        };
        match opened {
            Ok(Opened::Owner(opened)) => {
                let mut opened = *opened;
                watch(&mut opened, &stopped_tx);
                served.push(opened);
            }
            Ok(Opened::Replica(opened)) => {
                let opened = *opened;
                let closed = opened.closed();
                let name = opened.tenant().to_owned();
                let tx = closed_tx.clone();
                tokio::spawn(async move {
                    closed.await;
                    let _ = tx.send(name);
                });
                arm_reclaim(&opened, std::time::Duration::ZERO, &freed_tx);
                replicas.push(opened);
            }
            Err(error) => {
                stop_everything(&mut served, &mut replicas, &mut stopped, mode).await;
                return Err(error);
            }
        }
    }

    // One shared client listener for every tenant served by this process
    // (owners and replicas alike), selecting tenant per connection.
    // Note: in static mode the HTTP/ready listener binds after all configured
    // tenants open (and any start-up storage migration completes), so a single
    // tenant failure fails fast before serving traffic. Dynamic placement mode
    // binds `/ready` before claiming tenants and isolates per-tenant failures.
    #[cfg(unix)]
    let (listeners, mut cluster_reverse) = {
        let default_tenant = raw.is_none().then(|| DEFAULT_TENANT.to_owned());
        match start_multi_tenant_listener(
            &pool,
            &keyring,
            &served,
            &replicas,
            &data_dir,
            default_tenant,
            &instance,
            forwarding,
            forward_max_inflight,
            peer_server_name.clone(),
            nats_state.clone(),
        )
        .await
        {
            Ok((listeners, cluster_reverse)) => {
                let _ = peer_drain.set(listeners.peer_link_drain());
                (Some(listeners), cluster_reverse)
            }
            Err(error) => {
                stop_everything(&mut served, &mut replicas, &mut stopped, mode).await;
                return Err(error);
            }
        }
    };

    // Advertise this process's internal address once listeners are bound, so
    // routers never dial a process before it is ready to accept connections.
    let mut process_keeper = if let Some(addr) = internal_addr {
        let build_commit = intent_transport::build_commit().unwrap_or("");
        let mut registering = Box::pin(ServerProcessKeeper::register_and_spawn_with_health(
            pool.clone(),
            &instance,
            &addr,
            ROUTER_PROTOCOL_VERSION,
            build_commit,
            PROCESS_HEARTBEAT_TTL,
            PROCESS_HEARTBEAT_INTERVAL,
            forwarding,
            nats_state.clone(),
        ));
        let registered = tokio::select! {
            res = &mut registering => Some(res),
            () = &mut shutdown => {
                #[cfg(unix)]
                if let Some(listeners) = &listeners {
                    listeners.mark_draining();
                }
                tracing::info!("stopping every tenant during process registration");
                if let Ok(Ok(keeper)) = tokio::time::timeout(DEREGISTER_BUDGET, registering).await {
                    let mut keeper = Some(keeper);
                    deregister_process(&mut keeper).await;
                }
                #[cfg(unix)]
                {
                    cluster_reverse.stop_all().await;
                    if let Some(listeners) = listeners {
                        listeners.stop().await;
                    }
                }
                return Ok(stop_everything(&mut served, &mut replicas, &mut stopped, mode).await);
            }
        };
        match registered {
            Some(Ok(keeper)) => {
                tracing::info!(
                    instance = %instance,
                    internal_addr = %addr,
                    router_protocol_version = ROUTER_PROTOCOL_VERSION,
                    "registered in server_process"
                );
                Some(keeper)
            }
            Some(Err(error)) => {
                #[cfg(unix)]
                {
                    cluster_reverse.stop_all().await;
                    if let Some(listeners) = listeners {
                        listeners.stop().await;
                    }
                }
                stop_everything(&mut served, &mut replicas, &mut stopped, mode).await;
                return Err(format!("register server_process: {error}"));
            }
            None => None,
        }
    } else {
        None
    };

    loop {
        if served.is_empty() && replicas.is_empty() {
            #[cfg(unix)]
            if let Some(listeners) = &listeners {
                listeners.mark_draining();
            }
            deregister_process(&mut process_keeper).await;
            #[cfg(unix)]
            {
                cluster_reverse.stop_all().await;
                if let Some(listeners) = listeners {
                    listeners.stop().await;
                }
            }
            tracing::error!("every tenant stopped");
            return Ok(ExitCode::FAILURE);
        }
        tokio::select! {
            Some(tenant) = stopped.recv() => {
                #[cfg(unix)]
                {
                    cluster_reverse.detach(&tenant).await;
                    if let Some(listeners) = &listeners {
                        listeners.unmount_tenant(&tenant).await;
                    }
                }
                served.retain(|served| served.tenant() != tenant);
            }
            Some(tenant) = replica_closed.recv() => {
                // Also sent once a replica's watcher stopped (it claimed the
                // tenant, or stopped): only a replica still listed stops.
                let at = replicas.iter().position(|replica| replica.tenant() == tenant);
                if let Some(at) = at {
                    tracing::warn!(tenant, "the tenant is closed: this replica stops serving it");
                    #[cfg(unix)]
                    {
                        cluster_reverse.detach(&tenant).await;
                        if let Some(listeners) = &listeners {
                            listeners.unmount_tenant(&tenant).await;
                        }
                    }
                    stop_replica(replicas.swap_remove(at)).await;
                }
            }
            Some(tenant) = replica_freed.recv() => {
                let Some(at) = replicas.iter().position(|replica| replica.tenant() == tenant) else {
                    continue;
                };
                let replica = replicas.swap_remove(at);
                // The claim, then the owner's build, races the stop signal
                // as a startup open does: on a signal it gets OPEN_GRACE.
                // Like a startup open, it holds this loop until it ends:
                // the other tenants' messages wait in their channels, and
                // an overrun fence still exits at once (`on_stopped`).
                let mut stopping = false;
                let reclaim = {
                    let claiming = replica.try_claim(
                        pool.clone(),
                        &data_dir,
                        &instance,
                        LeaseTiming::default(),
                        keyring.clone(),
                        orchestrator_token(),
                    );
                    tokio::pin!(claiming);
                    tokio::select! {
                        reclaim = &mut claiming => Some(reclaim),
                        () = &mut shutdown => {
                            stopping = true;
                            #[cfg(unix)]
                            if let Some(listeners) = &listeners {
                                listeners.mark_draining();
                            }
                            tracing::info!(tenant, "stopping every tenant during a claim");
                            tokio::time::timeout(OPEN_GRACE, claiming).await.ok()
                        }
                    }
                };
                match reclaim {
                    Some(Reclaim::Owner(owner)) => {
                        claim_failures.remove(&tenant);
                        // Unmount the replica before stopping it, then mount
                        // the newly promoted owner on the shared listener
                        // without disturbing any other tenant.
                        #[cfg(unix)]
                        {
                            cluster_reverse.detach(&tenant).await;
                            if let Some(listeners) = &listeners {
                                listeners.unmount_tenant(&tenant).await;
                            }
                        }
                        stop_replica(replica).await;
                        let mut owner = *owner;
                        #[cfg(unix)]
                        if !stopping {
                            cluster_reverse
                                .attach(
                                    owner.tenant(),
                                    owner.services().store().clone(),
                                    owner.reverse(),
                                )
                                .await;
                            if let Some(listeners) = &listeners {
                                if let Err(error) =
                                    mount_owner(&pool, &keyring, listeners, &owner).await
                                {
                                    cluster_reverse.detach(owner.tenant()).await;
                                    // Stopped as a crash is, not closed: a
                                    // close would stop every instance's
                                    // replica of the tenant, and none of them
                                    // claims a closed tenant. The lease goes
                                    // back for the next replica to claim.
                                    tracing::error!(
                                        tenant,
                                        %error,
                                        "the claimed tenant could not mount on the client listener: it stops without closing and gives its lease back"
                                    );
                                    owner.fence().fire("its client listeners did not start");
                                    let report = owner.stopped().await;
                                    if is_fatal(&report) {
                                        tracing::error!(tenant, overran = ?report.overran, "a self-fence step overran: exiting so no work outlives the lease");
                                        std::process::exit(FENCE_OVERRAN_EXIT);
                                    }
                                    match tokio::time::timeout(RELEASE_BUDGET, owner.lease().release()).await {
                                        Ok(Ok(_)) => {}
                                        Ok(Err(error)) => tracing::warn!(tenant, %error, "could not release the tenant lease"),
                                        Err(_) => tracing::warn!(tenant, "releasing the tenant lease timed out; it lapses after its TTL"),
                                    }
                                    continue;
                                }
                            }
                        }
                        watch(&mut owner, &stopped_tx);
                        served.push(owner);
                    }
                    Some(Reclaim::Failed(_) | Reclaim::NotOpen(_)) => {
                        claim_failures.remove(&tenant);
                        #[cfg(unix)]
                        {
                            cluster_reverse.detach(&tenant).await;
                            if let Some(listeners) = &listeners {
                                listeners.unmount_tenant(&tenant).await;
                            }
                        }
                        stop_replica(replica).await;
                    }
                    Some(Reclaim::Retry(_)) => {
                        let failures = claim_failures.entry(tenant.clone()).or_default();
                        *failures = failures.saturating_add(1);
                        arm_reclaim(&replica, claim_backoff(*failures), &freed_tx);
                        replicas.push(replica);
                    }
                    // Lost the race: look again once the watcher has read
                    // the winner.
                    Some(Reclaim::Held(_)) | None => {
                        claim_failures.remove(&tenant);
                        arm_reclaim(&replica, 2 * CLAIM_POLL, &freed_tx);
                        replicas.push(replica);
                    }
                }
                if stopping {
                    #[cfg(unix)]
                    if let Some(listeners) = &listeners {
                        listeners.mark_draining();
                    }
                    deregister_process(&mut process_keeper).await;
                    #[cfg(unix)]
                    {
                        cluster_reverse.stop_all().await;
                        if let Some(listeners) = listeners {
                            listeners.stop().await;
                        }
                    }
                    return Ok(stop_everything(&mut served, &mut replicas, &mut stopped, mode).await);
                }
            }
            () = &mut shutdown => {
                #[cfg(unix)]
                if let Some(listeners) = &listeners {
                    listeners.mark_draining();
                }
                deregister_process(&mut process_keeper).await;
                tracing::info!("stopping every tenant");
                #[cfg(unix)]
                {
                    cluster_reverse.stop_all().await;
                    if let Some(listeners) = listeners {
                        listeners.stop().await;
                    }
                }
                return Ok(stop_everything(&mut served, &mut replicas, &mut stopped, mode).await);
            }
        }
    }
}

/// Send `replica`'s tenant on `freed` once its lease is free
/// ([`ServedReplica::lease_freed`]), looking no sooner than `after`: the
/// main loop then tries to claim it ([`ServedReplica::try_claim`]) and
/// re-arms this when the replica stays one.
fn arm_reclaim(
    replica: &ServedReplica,
    after: std::time::Duration,
    freed: &tokio::sync::mpsc::UnboundedSender<String>,
) {
    let lease_freed = replica.lease_freed();
    let name = replica.tenant().to_owned();
    let tx = freed.clone();
    tokio::spawn(async move {
        tokio::time::sleep(after).await;
        lease_freed.await;
        let _ = tx.send(name);
    });
}

/// The wait before a replica tries to claim again after `failures` failed
/// claims in a row (`Reclaim::Retry`): [`CLAIM_POLL`], doubling, at most
/// [`MAX_CLAIM_BACKOFF`].
fn claim_backoff(failures: u32) -> std::time::Duration {
    CLAIM_POLL
        .saturating_mul(1 << failures.saturating_sub(1).min(5))
        .min(MAX_CLAIM_BACKOFF)
}

/// The longest wait between a replica's failed claims.
const MAX_CLAIM_BACKOFF: std::time::Duration = std::time::Duration::from_secs(30);

/// Stop `replica` within [`REPLICA_STOP_BUDGET`]: bounded, because the main
/// loop must keep handling stop signals and the owned tenants' fence
/// reports.
async fn stop_replica(replica: ServedReplica) {
    let tenant = replica.tenant().to_owned();
    if tokio::time::timeout(REPLICA_STOP_BUDGET, replica.shutdown())
        .await
        .is_err()
    {
        tracing::error!(
            tenant,
            budget_ms = REPLICA_STOP_BUDGET.as_millis(),
            "stopping the replica timed out"
        );
    }
}

/// [`wait_for_lease`] on `tenant`'s lease row
/// (`Store::postgres_lease_expires_in`), until `until`.
async fn wait_for_tenant_lease(
    pool: &intent_store::postgres::PgPool,
    tenant: &str,
    until: tokio::time::Instant,
) -> bool {
    let Ok(id) = intent_store::postgres::TenantId::new(tenant) else {
        return false;
    };
    let read = || intent_store::Store::postgres_lease_expires_in(pool.clone(), id.clone());
    wait_for_lease(read, until).await
}

/// Watch `tenant`'s fence report ([`on_stopped`]).
fn watch(tenant: &mut ServedTenant, stopped: &tokio::sync::mpsc::UnboundedSender<String>) {
    let name = tenant.tenant().to_owned();
    let tx = stopped.clone();
    tenant.watch_report(move |report| on_stopped(&name, &report, &tx));
}

#[cfg(unix)]
struct ClusterReverseHandles {
    pool: intent_store::postgres::PgPool,
    instance: String,
    peer_pool: Option<Arc<intentd_server::forward::PeerLinkPool>>,
    active: std::collections::HashMap<String, Arc<intentd_server::forward::ClusterReverseRegistry>>,
}

#[cfg(unix)]
impl ClusterReverseHandles {
    async fn attach(
        &mut self,
        tenant: &str,
        store: intent_store::Store,
        reverse: &intent_transport::PrimaryReverseRegistry,
    ) {
        if let Some(prev) = self.active.remove(tenant) {
            prev.stop().await;
        }
        let Some(peer_pool) = self.peer_pool.as_ref() else {
            return;
        };
        let handle = intentd_server::forward::ClusterReverseRegistry::start(
            tenant.to_owned(),
            self.instance.clone(),
            store,
            self.pool.clone(),
            peer_pool.clone(),
        );
        reverse.set_cluster_bridge(Some(handle.clone()));
        self.active.insert(tenant.to_owned(), handle);
    }

    async fn detach(&mut self, tenant: &str) {
        if let Some(handle) = self.active.remove(tenant) {
            handle.stop().await;
        }
    }

    async fn stop_all(&mut self) {
        for (_, handle) in self.active.drain() {
            handle.stop().await;
        }
    }
}

/// Start the shared multi-tenant client listener and mount every opened
/// tenant (owners and replicas).
#[cfg(unix)]
#[expect(clippy::too_many_arguments)]
async fn start_multi_tenant_listener(
    pool: &intent_store::postgres::PgPool,
    keyring: &SecretKeyring,
    served: &[ServedTenant],
    replicas: &[ServedReplica],
    data_dir: &std::path::Path,
    default_tenant: Option<String>,
    instance: &str,
    forwarding: bool,
    forward_max_inflight: usize,
    peer_server_name: Option<String>,
    nats_state: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<
    (
        intentd_server::listen::MultiTenantListener,
        ClusterReverseHandles,
    ),
    String,
> {
    let var = |name: &str| std::env::var(name).ok();
    let config =
        intentd_server::listen::MultiTenantListenConfig::from_env(var, data_dir, default_tenant)?;
    let peer_pool = if forwarding {
        let internal = config.internal.as_ref().ok_or_else(|| {
            format!(
                "{FORWARDING_ENV}=1 requires internal mTLS ({}, {}, {}, {})",
                intentd_server::listen::INTERNAL_PORT_ENV,
                intentd_server::listen::INTERNAL_CERT_ENV,
                intentd_server::listen::INTERNAL_KEY_ENV,
                intentd_server::listen::INTERNAL_CA_ENV,
            )
        })?;
        let ca = internal
            .peer_ca_pem
            .as_deref()
            .unwrap_or(&internal.client_ca_pem);
        let pool_cfg = intentd_server::forward::PeerPoolConfig::from_pem(
            instance.to_owned(),
            &internal.server_cert_pem,
            &internal.server_key_pem,
            ca,
            peer_server_name,
        )?;
        Some(Arc::new(intentd_server::forward::PeerLinkPool::new(
            pool_cfg,
        )))
    } else {
        None
    };
    let listener = intentd_server::listen::MultiTenantListener::start(config).await?;
    if let Some(link) = nats_state {
        let probe_pool = pool.clone();
        let probe_instance = instance.to_owned();
        listener.set_nats_readiness(intentd_server::nats_ready::NatsReadiness::new(
            link,
            intentd_server::nats_ready::NATS_UNREADY_GRACE,
            Arc::new(move || {
                let pool = probe_pool.clone();
                let instance = probe_instance.clone();
                Box::pin(async move {
                    // A failed read keeps the process ready: never blackhole.
                    intent_store::postgres::other_nats_healthy_process_exists(
                        &pool,
                        &instance,
                        ROUTER_PROTOCOL_VERSION,
                    )
                    .await
                    .unwrap_or(false)
                })
            }),
        ));
    }
    let validator_pool = pool.clone();
    listener.set_peer_instance_validator(Arc::new(move |peer_instance| {
        let pool = validator_pool.clone();
        Box::pin(async move {
            intent_store::postgres::live_server_process(&pool, &peer_instance)
                .await
                .ok()
                .flatten()
                .is_some()
        })
    }));
    let mut cluster_reverse = ClusterReverseHandles {
        pool: pool.clone(),
        instance: instance.to_owned(),
        peer_pool: peer_pool.clone(),
        active: std::collections::HashMap::new(),
    };
    for owner in served {
        cluster_reverse
            .attach(
                owner.tenant(),
                owner.services().store().clone(),
                owner.reverse(),
            )
            .await;
        if let Err(error) = mount_owner(pool, keyring, &listener, owner).await {
            cluster_reverse.stop_all().await;
            listener.stop().await;
            return Err(error);
        }
    }
    for replica in replicas {
        cluster_reverse
            .attach(
                replica.tenant(),
                replica.services().store().clone(),
                replica.reverse(),
            )
            .await;
        let forwarder = peer_pool.as_ref().map(|peer_pool| {
            let lookup_pool = pool.clone();
            let lookup: intentd_server::forward::HolderLookupFn = Arc::new(move |tenant_id| {
                let pool = lookup_pool.clone();
                Box::pin(async move {
                    let tid = intent_store::postgres::TenantId::new(&tenant_id)
                        .map_err(|e| e.to_string())?;
                    let info = intent_store::postgres::live_tenant_holder_process(&pool, tid)
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok(info.map(|p| intentd_server::forward::PeerTarget {
                        instance_id: p.instance_id,
                        internal_addr: p.internal_addr,
                    }))
                })
            });
            let resolver = Arc::new(intentd_server::forward::PostgresResourceResolver::new(
                pool.clone(),
                instance.to_owned(),
            ));
            Arc::new(
                intentd_server::forward::ServerForwarder::with_limits(
                    replica.tenant().to_owned(),
                    instance.to_owned(),
                    peer_pool.clone(),
                    lookup,
                    forward_max_inflight,
                    intentd_server::forward::DEFAULT_FORWARD_TIMEOUT,
                    intentd_server::forward::DEFAULT_HOLDER_GAP_GRACE,
                    intentd_server::forward::DEFAULT_HOLDER_GAP_POLL,
                )
                .with_resource_resolver(resolver),
            ) as Arc<dyn intent_transport::ReplicaForwarder>
        });
        if let Err(error) = mount_replica(pool, keyring, &listener, replica, forwarder).await {
            cluster_reverse.stop_all().await;
            listener.stop().await;
            return Err(error);
        }
    }
    Ok((listener, cluster_reverse))
}

#[cfg(unix)]
async fn resolve_router_fingerprint(
    pool: &intent_store::postgres::PgPool,
    keyring: &SecretKeyring,
    listener: &intentd_server::listen::MultiTenantListener,
    tenant: &str,
) -> Result<Option<String>, String> {
    let Some(domain) = listener.public_domain() else {
        return Ok(None);
    };
    let tid = intent_store::postgres::TenantId::new(tenant)
        .map_err(|e| format!("tenant {tenant}: invalid tenant id: {e}"))?;
    let host = format!("{tenant}.{domain}");
    let stored = intent_store::postgres::ensure_tenant_tls_cert(pool, &tid, keyring, move || {
        let cert = intent_transport::generate_certificate(vec![host])?;
        Ok((cert.cert, cert.key, cert.fingerprint256))
    })
    .await
    .map_err(|e| format!("tenant {tenant}: router TLS cert: {e}"))?;
    Ok(Some(stored.fingerprint256))
}

#[cfg(unix)]
async fn mount_owner(
    pool: &intent_store::postgres::PgPool,
    keyring: &SecretKeyring,
    listener: &intentd_server::listen::MultiTenantListener,
    owner: &ServedTenant,
) -> Result<(), String> {
    let router_fingerprint =
        resolve_router_fingerprint(pool, keyring, listener, owner.tenant()).await?;
    listener
        .mount_tenant_with_fence(
            intentd_server::listen::TenantMount {
                tenant: owner.tenant(),
                services: owner.services(),
                bus: owner.bus(),
                reverse: owner.reverse().clone(),
                connections: owner.connections(),
                router_fingerprint,
            },
            Some(owner.fence().clone()),
        )
        .await
        .map_err(|e| format!("tenant {}: client listener: {e}", owner.tenant()))
}

#[cfg(unix)]
async fn mount_replica(
    pool: &intent_store::postgres::PgPool,
    keyring: &SecretKeyring,
    listener: &intentd_server::listen::MultiTenantListener,
    replica: &ServedReplica,
    forwarder: Option<Arc<dyn intent_transport::ReplicaForwarder>>,
) -> Result<(), String> {
    let router_fingerprint =
        resolve_router_fingerprint(pool, keyring, listener, replica.tenant()).await?;
    listener
        .mount_tenant_with(
            intentd_server::listen::TenantMount {
                tenant: replica.tenant(),
                services: replica.services(),
                bus: replica.bus(),
                reverse: replica.reverse().clone(),
                connections: replica.connections(),
                router_fingerprint,
            },
            None,
            forwarder,
        )
        .await
        .map_err(|e| format!("tenant {}: client listener: {e}", replica.tenant()))
}

/// What a tenant's start found: this process owns it, or serves it as a
/// replica beside the lease holder.
enum Opened {
    // Boxed: both are large.
    Owner(Box<ServedTenant>),
    Replica(Box<ServedReplica>),
}

/// Stop the `server_process` heartbeat loop and delete this process's row
/// within [`DEREGISTER_BUDGET`].
async fn deregister_process(keeper: &mut Option<ServerProcessKeeper>) {
    let Some(keeper) = keeper.take() else {
        return;
    };
    match tokio::time::timeout(DEREGISTER_BUDGET, keeper.deregister()).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(%error, "could not deregister server_process row"),
        Err(_) => tracing::warn!(
            budget_ms = DEREGISTER_BUDGET.as_millis(),
            "deregistering server_process row timed out; it lapses after its TTL"
        ),
    }
}

/// Stop every replica (each holds no lease, so this only closes its
/// clients and drains its writers), then every owned tenant
/// ([`stop_all`]). The exit code.
async fn stop_everything(
    served: &mut Vec<ServedTenant>,
    replicas: &mut Vec<ServedReplica>,
    stopped: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
    mode: StopMode,
) -> ExitCode {
    let stopping: Vec<_> = replicas
        .drain(..)
        .map(|replica| replica.shutdown())
        .collect();
    let drained = tokio::time::timeout(REPLICA_STOP_BUDGET, futures_join_all(stopping)).await;
    if drained.is_err() {
        tracing::error!(
            budget_ms = REPLICA_STOP_BUDGET.as_millis(),
            "stopping the replicas timed out"
        );
    }
    stop_all(served, stopped, mode).await
}

/// Run every future in `futures` to completion, concurrently.
async fn futures_join_all<F>(futures: Vec<F>)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let mut tasks = tokio::task::JoinSet::new();
    for future in futures {
        tasks.spawn(future);
    }
    while tasks.join_next().await.is_some() {}
}

/// A tenant's work stopped: exit at once when its fence overran (its work
/// may outlive the lease), else tell the supervisor.
fn on_stopped(
    tenant: &str,
    report: &intent_core::tenant_fence::SelfFenceReport,
    stopped: &tokio::sync::mpsc::UnboundedSender<String>,
) {
    tracing::warn!(tenant, reason = %report.reason, "tenant stopped");
    if is_fatal(report) {
        tracing::error!(
            tenant,
            overran = ?report.overran,
            "a self-fence step overran: exiting so no work outlives the lease"
        );
        std::process::exit(FENCE_OVERRAN_EXIT);
    }
    let _ = stopped.send(tenant.to_owned());
}

/// Ctrl-C, or SIGTERM on Unix (systemd, `docker stop`, Kubernetes): either
/// stops every tenant before the process exits. On Unix both handlers are
/// installed when this is called, not when the future is first polled.
#[cfg(unix)]
fn shutdown_signal() -> impl std::future::Future<Output = ()> {
    use tokio::signal::unix::{signal, SignalKind};
    let interrupt = signal(SignalKind::interrupt());
    let term = signal(SignalKind::terminate());
    async move {
        match (interrupt, term) {
            (Ok(mut interrupt), Ok(mut term)) => {
                tokio::select! {
                    _ = interrupt.recv() => {}
                    _ = term.recv() => {}
                }
            }
            (Ok(mut interrupt), Err(error)) => {
                tracing::warn!(%error, "SIGTERM cannot be handled; only Ctrl-C stops the tenants");
                interrupt.recv().await;
            }
            (Err(error), Ok(mut term)) => {
                tracing::warn!(%error, "Ctrl-C cannot be handled; only SIGTERM stops the tenants");
                term.recv().await;
            }
            (Err(error), Err(_)) => {
                tracing::warn!(%error, "no stop signal can be handled");
                std::future::pending::<()>().await;
            }
        }
    }
}

/// Ctrl-C: stops every tenant before the process exits.
#[cfg(not(unix))]
fn shutdown_signal() -> impl std::future::Future<Output = ()> {
    async {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Drain every tenant ([`ServedTenant::drain`], within [`DRAIN_BUDGET`]),
/// on a close ([`StopMode::Close`]) close it ([`ServedTenant::close`],
/// within [`CLOSE_BUDGET`]), fire every tenant's fence and wait until every
/// one stopped; an overrun exits from its watcher as soon as it is
/// reported, before any release. A tenant whose fence this call fired
/// releases its lease once its work stopped ([`release`]), concurrently
/// with the others: on a close it is marked closed first, on a hand-off
/// ([`StopMode::Handoff`]) it stays open, so a replica claims it at once.
/// One already fenced (lease lost, a write met another owner) keeps its
/// lease until the TTL. The exit code.
async fn stop_all(
    served: &mut Vec<ServedTenant>,
    stopped: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
    mode: StopMode,
) -> ExitCode {
    drain_all(served).await;
    let reason = match mode {
        StopMode::Close => {
            close_all(served).await;
            STOPPING
        }
        StopMode::Handoff => HANDING_OFF,
    };
    let ours: Vec<String> = served
        .iter()
        .filter(|tenant| tenant.fence().fire(reason))
        .map(|tenant| tenant.tenant().to_owned())
        .collect();
    let mut releases = tokio::task::JoinSet::new();
    while !served.is_empty() {
        let Some(tenant) = stopped.recv().await else {
            break;
        };
        let Some(at) = served.iter().position(|served| served.tenant() == tenant) else {
            continue;
        };
        let done = served.swap_remove(at);
        if ours.contains(&tenant) {
            releases.spawn(async move { release(&done, mode).await });
        }
    }
    while releases.join_next().await.is_some() {}
    ExitCode::SUCCESS
}

/// Drain every tenant concurrently, with the process's host command
/// streams: the process stops.
async fn drain_all(served: &[ServedTenant]) {
    let streams = intent_services::host_exec_stream::registry();
    let mut drains = tokio::task::JoinSet::new();
    for tenant in served {
        drains.spawn(tenant.drain(Some(streams)));
    }
    let drained = tokio::time::timeout(DRAIN_BUDGET, async {
        while drains.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        tracing::error!(
            budget_ms = DRAIN_BUDGET.as_millis(),
            "draining the tenants timed out; their fences refuse the rest"
        );
        drains.detach_all();
    }
}

/// Close every tenant concurrently, once drained.
async fn close_all(served: &[ServedTenant]) {
    let mut tasks = tokio::task::JoinSet::new();
    for tenant in served {
        tasks.spawn(tenant.close());
    }
    let finished = tokio::time::timeout(CLOSE_BUDGET, async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    if finished.is_err() {
        tracing::error!(
            budget_ms = CLOSE_BUDGET.as_millis(),
            "closing the tenants timed out; their fences refuse this process's writes"
        );
        tasks.detach_all();
    }
}

/// On a close, mark a cleanly stopped tenant closed (within
/// [`MARK_CLOSED_BUDGET`]); then release its lease (within
/// [`RELEASE_BUDGET`]). A failure leaves the tenant closing (the next start
/// opens it) or the lease to lapse after its TTL. A hand-off leaves the
/// tenant open: a replica's lease watcher reads the released lease as free
/// on its next poll and claims it, and with no replica the next start
/// claims it at once. This process does not wait for that claim.
async fn release(tenant: &ServedTenant, mode: StopMode) {
    let name = tenant.tenant();
    if mode == StopMode::Handoff {
        match tokio::time::timeout(RELEASE_BUDGET, tenant.lease().release()).await {
            Ok(Ok(true)) => tracing::info!(
                tenant = name,
                "handed the tenant off: its lease is released and the tenant stays open"
            ),
            Ok(Ok(false)) => tracing::warn!(
                tenant = name,
                "the tenant lease was no longer ours; nothing handed off"
            ),
            Ok(Err(error)) => tracing::warn!(
                tenant = name,
                %error,
                "could not release the tenant lease; it lapses after its TTL, then a replica claims it"
            ),
            Err(_) => tracing::warn!(
                tenant = name,
                budget_ms = RELEASE_BUDGET.as_millis(),
                "releasing the tenant lease timed out; it lapses after its TTL, then a replica claims it"
            ),
        }
        return;
    }
    match tokio::time::timeout(MARK_CLOSED_BUDGET, tenant.mark_closed()).await {
        Ok(Ok(moved)) if moved.reached(intent_store::TenantState::Closed) => {
            tracing::info!(
                tenant = name,
                last_row_seq = moved.last_row_seq,
                "the tenant is closed"
            );
        }
        Ok(Ok(moved)) => tracing::warn!(
            tenant = name,
            state = %moved.state,
            "the tenant was not closing; it stays as it is"
        ),
        Ok(Err(error)) => {
            tracing::warn!(tenant = name, %error, "could not mark the tenant closed");
        }
        Err(_) => tracing::warn!(
            tenant = name,
            budget_ms = MARK_CLOSED_BUDGET.as_millis(),
            "marking the tenant closed timed out; it stays closing until its next start"
        ),
    }
    match tokio::time::timeout(RELEASE_BUDGET, tenant.lease().release()).await {
        Ok(Ok(true)) => tracing::info!(tenant = name, "released the tenant lease"),
        Ok(Ok(false)) => {
            tracing::warn!(
                tenant = name,
                "the tenant lease was no longer ours; nothing released"
            );
        }
        Ok(Err(error)) => {
            tracing::warn!(tenant = name, %error, "could not release the tenant lease");
        }
        Err(_) => tracing::warn!(
            tenant = name,
            budget_ms = RELEASE_BUDGET.as_millis(),
            "releasing the tenant lease timed out; it lapses after its TTL"
        ),
    }
}

/// The orchestrator-mode proof the Postgres opener takes: this binary runs
/// only in orchestrator mode.
fn orchestrator_token() -> intent_store::OrchestratorOnly {
    intent_store::OrchestratorOnly::mint_for_intentd_serve()
}
