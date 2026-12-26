//! The multi-tenant orchestrator: one process serving several Postgres
//! tenants, each under its own fenced lease, `Services`, work and
//! self-fence, so stopping one tenant leaves the others running.
//!
//! Never shipped: the crate is not packaged or released, and its Postgres
//! code (the binary, [`serve`]) builds only with `--features postgres`,
//! which only the `store-postgres` CI job turns on. The desktop daemon
//! (`intentd`) keeps refusing Postgres.
//!
//! Per tenant, [`serve::serve_tenant`] runs, in order:
//! 0. head's git receive hooks, once per process, so machines' pushes into
//!    this head are accepted (`intentd` installs them at its start);
//! 1. `Store::open_postgres_owned`: the schema gate, then the tenant's lease
//!    claim, then provisioning, before anything else writes;
//! 2. `TenantLeaseKeeper::spawn_with_margin`: keeps the tenant lease (a
//!    store lease of scope `tenant`) and fires the claim's fence once it
//!    cannot renew it;
//! 3. the tenant's `Services`, with every on-disk path under
//!    [`tenant_dir`], in orchestrator mode, its secrets (the GitLab
//!    credential pair included) in its Postgres rows, encrypted with the
//!    process keyring (`secrets`), and its settings in its Postgres row,
//!    followed for other processes' writes (`settings`): no `config.toml`
//!    or `secrets.json` under the tenant directory;
//! 4. `tenant_self_fence` and `TenantRuntime::start` (`intent_app::tenant`):
//!    the tenant's restores, sweeps and loops (event retention and the
//!    idempotency reaper included), its client connections, machine links,
//!    PTYs, agents and MCP servers, all stopped by the fence;
//! 5. the fence, spawned. A fence step that overruns its budget leaves work
//!    running past the lease, so [`is_fatal`] makes the process exit.
//!
//! Clients connect to the default tenant ([`DEFAULT_TENANT`]) only, over
//! `intentd`'s own local socket and WSS listener with `intentd`'s auth
//! ([`listen`]); every connection joins that tenant's client connections,
//! which its self-fence closes. Choosing the tenant of a connection comes
//! with tenant-sticky routing.

use std::path::{Path, PathBuf};
use std::time::Duration;

use intent_core::tenant_fence::SelfFenceReport;

mod agent_counts;
pub mod cloud_auth;
pub mod forward;
#[cfg(unix)]
pub mod listen;
#[cfg(feature = "postgres")]
mod mcp;
pub mod metrics;
pub mod nats_ready;
pub mod object_storage;
pub mod placement;
pub mod process;
#[cfg(feature = "postgres")]
pub mod provider_profiles;
pub mod repos;
#[cfg(feature = "postgres")]
pub mod secrets;
#[cfg(feature = "postgres")]
pub mod serve;
#[cfg(feature = "postgres")]
pub mod settings;
#[cfg(feature = "postgres")]
pub mod specialists;
#[cfg(feature = "postgres")]
pub mod startup_migration;
#[cfg(feature = "postgres")]
mod tenant_watch;

pub use forward::{
    forward_max_inflight_from_env, forwarding_from_env, FORWARDING_ENV, FORWARD_MAX_INFLIGHT_ENV,
    PEER_SERVER_NAME_ENV,
};

/// The Postgres URL the orchestrator connects to (may carry a password).
pub const POSTGRES_URL_ENV: &str = "INTENTD_POSTGRES_URL";

/// The tenants this process serves: a comma-separated list of tenant ids.
/// Unset, the process serves [`DEFAULT_TENANT`] alone.
pub const TENANTS_ENV: &str = "INTENTD_POSTGRES_TENANTS";

/// The one tenant served when [`TENANTS_ENV`] is unset. Until tenant-sticky
/// routing (and client auth) lands, a deployment serves a single tenant.
pub const DEFAULT_TENANT: &str = "default";

/// The instance id this process claims its leases as; a fresh one per
/// start when unset.
pub const INSTANCE_ENV: &str = "INTENTD_SERVER_INSTANCE";

/// The internal `host:port` (or `[ipv6]:port`) address this process advertises
/// in the `server_process` registry so `intentd-router` can dial it. Unset or
/// blank: this process does not register in `server_process`.
pub const INTERNAL_ADDR_ENV: &str = "INTENTD_SERVER_INTERNAL_ADDR";

/// Parse and validate [`INTERNAL_ADDR_ENV`]: `None` when unset or blank, else
/// a dialable `host:port` (or `[ipv6]:port`) with a non-zero port.
///
/// # Errors
/// When the value is not a valid `host:port` address.
pub fn internal_addr_from_env(raw: Option<&str>) -> Result<Option<String>, String> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if trimmed.len() > 512
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
        || trimmed.contains("://")
        || trimmed.contains('/')
    {
        return Err(format!(
            "{INTERNAL_ADDR_ENV}: {trimmed:?} must be host:port with no scheme, path, or whitespace"
        ));
    }
    let (host, port_str) = if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((ip, port_part)) = rest.split_once("]:") else {
            return Err(format!(
                "{INTERNAL_ADDR_ENV}: {trimmed:?} must be [ipv6]:port"
            ));
        };
        let Ok(v6) = ip.parse::<std::net::Ipv6Addr>() else {
            return Err(format!(
                "{INTERNAL_ADDR_ENV}: {trimmed:?} has an invalid IPv6 address"
            ));
        };
        if v6.is_unspecified() {
            return Err(format!(
                "{INTERNAL_ADDR_ENV}: {trimmed:?} must be a dialable address, not unspecified"
            ));
        }
        (ip, port_part)
    } else {
        let Some((host, port_part)) = trimmed.rsplit_once(':') else {
            return Err(format!(
                "{INTERNAL_ADDR_ENV}: {trimmed:?} must be host:port"
            ));
        };
        if host.is_empty() || host.contains(':') {
            return Err(format!(
                "{INTERNAL_ADDR_ENV}: {trimmed:?} must be host:port (wrap IPv6 in brackets)"
            ));
        }
        let valid_ip = match host.parse::<std::net::Ipv4Addr>() {
            Ok(v4) if v4.is_unspecified() => {
                return Err(format!(
                    "{INTERNAL_ADDR_ENV}: {trimmed:?} must be a dialable address, not unspecified"
                ));
            }
            Ok(_) => true,
            Err(_) => false,
        };
        let valid_hostname = !host.starts_with('.')
            && !host.ends_with('.')
            && host.split('.').all(|label| {
                !label.is_empty()
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            });
        if !valid_ip && !valid_hostname {
            return Err(format!(
                "{INTERNAL_ADDR_ENV}: {trimmed:?} has an invalid host"
            ));
        }
        (host, port_part)
    };
    let port: u16 = port_str
        .parse()
        .map_err(|_| format!("{INTERNAL_ADDR_ENV}: {trimmed:?} has an invalid port"))?;
    if port == 0 {
        return Err(format!(
            "{INTERNAL_ADDR_ENV}: {trimmed:?} must use a non-zero port"
        ));
    }
    let _ = host;
    Ok(Some(trimmed.to_owned()))
}

/// How long, in seconds, a start may wait for another instance's lease on a
/// tenant to lapse before it gives up (exit 1); [`DEFAULT_CLAIM_WAIT`] when
/// unset, `0` to give up at once.
pub const CLAIM_WAIT_ENV: &str = "INTENTD_SERVER_CLAIM_WAIT_SECS";

/// Set to `1` (or `true`) to dispatch the allow-listed client RPCs inside a
/// request-write scope, so their store writes take the request role
/// (`intent_transport::request_role`). Off when unset, empty, `0` or
/// `false`: the kill switch of stage C.
pub const REQUEST_WRITES_ENV: &str = "INTENTD_SERVER_REQUEST_WRITES";

/// Whether [`REQUEST_WRITES_ENV`]'s value turns request writes on.
///
/// # Errors
/// When a set value is not `1`/`true`/`0`/`false`.
pub fn request_writes_from_env(raw: Option<&str>) -> Result<bool, String> {
    match raw.map(str::trim).filter(|raw| !raw.is_empty()) {
        None | Some("0" | "false") => Ok(false),
        Some("1" | "true") => Ok(true),
        Some(other) => Err(format!(
            "{REQUEST_WRITES_ENV}: {other:?} is not 1/true/0/false"
        )),
    }
}

pub use intent_core::{
    parse_orchestrator_allow_head_execution as orchestrator_allow_head_execution_from_env,
    ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV,
};

static ORCHESTRATOR_ALLOW_HEAD_EXECUTION: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

/// Parse and install the process-wide [`ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV`]
/// flag once at server startup.
///
/// Defaults to `false` (self-hosted orchestrators refuse pod-local head
/// execution and `/tunnel` to pod loopback unless operators explicitly opt in
/// with `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1` for single-host
/// deployments). `TenantKind::Cloud` tenants always refuse head execution and
/// `/tunnel` regardless of this flag.
///
/// # Errors
/// When the environment variable is set to an invalid value.
pub fn init_orchestrator_allow_head_execution(raw: Option<&str>) -> Result<bool, String> {
    let allow = orchestrator_allow_head_execution_from_env(raw)?;
    let _ = ORCHESTRATOR_ALLOW_HEAD_EXECUTION.set(allow);
    Ok(allow)
}

/// Whether this `intentd-server` process was started with
/// `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1` for single-host self-hosted
/// deployments (`false` by default).
#[must_use]
pub fn orchestrator_allow_head_execution() -> bool {
    ORCHESTRATOR_ALLOW_HEAD_EXECUTION
        .get()
        .copied()
        .unwrap_or(false)
}

pub use intent_core::{EgressAllowlist, EgressPolicy, EGRESS_ALLOWLIST_ENV};

static EGRESS_ALLOWLIST: std::sync::OnceLock<EgressAllowlist> = std::sync::OnceLock::new();

/// Parse and install the process-wide [`EGRESS_ALLOWLIST_ENV`] allow-list once
/// at server startup.
///
/// Unset or blank: empty allow-list (all private, loopback, link-local, and
/// cloud metadata addresses are blocked by default for self-hosted
/// orchestrators). `TenantKind::Cloud` always uses an empty allow-list.
///
/// # Errors
/// When the environment variable contains any invalid hostname or CIDR entry.
pub fn init_egress_allowlist(raw: Option<&str>) -> Result<EgressAllowlist, String> {
    let allowlist = EgressAllowlist::parse(raw)?;
    let _ = EGRESS_ALLOWLIST.set(allowlist.clone());
    Ok(allowlist)
}

/// Process-wide [`EgressAllowlist`] installed at startup (empty by default).
#[must_use]
pub fn egress_allowlist() -> EgressAllowlist {
    EGRESS_ALLOWLIST.get().cloned().unwrap_or_default()
}

/// The NATS servers every tenant bus of this process joins, so clients on
/// any process see all of a tenant's events (a comma-separated list of
/// `nats://` or `tls://` URLs; `tls://` for any server off loopback). Unset
/// or blank: each process sees only its own events. Read once at start
/// ([`nats_from_env`]).
pub const NATS_URL_ENV: &str = "INTENTD_NATS_URL";

/// Optional path to the `.creds` file (JWT and `NKey`) for [`NATS_URL_ENV`].
pub const NATS_CREDS_ENV: &str = "INTENTD_NATS_CREDS";

/// The NATS config from [`NATS_URL_ENV`] and [`NATS_CREDS_ENV`]'s values:
/// `None` when the URL is unset or blank.
///
/// # Errors
/// When a server is invalid or off loopback without `tls://`, or when
/// credentials are set without a URL.
#[cfg(feature = "postgres")]
pub fn nats_from_env(
    url: Option<&str>,
    creds: Option<&str>,
) -> Result<Option<intent_services::events::NatsConfig>, String> {
    let config = intent_services::events::NatsConfig::parse(url.unwrap_or_default(), creds)
        .map_err(|e| format!("{NATS_URL_ENV}: {e}"))?;
    if config.is_none() && creds.is_some_and(|creds| !creds.trim().is_empty()) {
        return Err(format!(
            "{NATS_CREDS_ENV} is set, but {NATS_URL_ENV} is not"
        ));
    }
    Ok(config)
}

/// The process's NATS connection, set once at start ([`install_nats`]).
#[cfg(feature = "postgres")]
static NATS: std::sync::OnceLock<intent_services::events::NatsLink> = std::sync::OnceLock::new();

/// Join every tenant bus this process opens from now on to `link`.
///
/// # Errors
/// When a link is already installed.
#[cfg(feature = "postgres")]
pub fn install_nats(link: intent_services::events::NatsLink) -> Result<(), String> {
    NATS.set(link)
        .map_err(|_| "a NATS connection is already installed".to_owned())
}

/// `tenant`'s event bus: on the process's NATS connection when one is
/// installed, else in-process only.
#[cfg(feature = "postgres")]
pub(crate) async fn tenant_bus(
    store: &intent_store::Store,
    tenant: &str,
) -> intent_core::Result<intent_services::EventBus> {
    match NATS.get() {
        Some(link) => intent_services::EventBus::with_nats(store.clone(), link, tenant).await,
        None => Ok(intent_services::EventBus::new(store.clone())),
    }
}

/// Set to `1` (or `true`) to serve a tenant whose lease another instance
/// holds as a **replica** (`serve::serve_replica`) instead of waiting for
/// that lease: the process claims nothing, starts none of the tenant's
/// owner work and dispatches every router call inside the request-write
/// scope (which methods it serves at all is the router's replica gate).
/// Off when unset, empty, `0` or `false`; read once at start. Needs
/// [`REQUEST_WRITES_ENV`] on ([`replica_from_env`]). A free lease is still
/// claimed (the first instance to start owns the tenant), and a lease held
/// under this instance's own id (a restart within its TTL) is waited out
/// and claimed, never served as a replica. A replica claims the tenant once
/// its lease lapses or is released while the tenant is still open, and then
/// serves it as its owner (`serve::ServedReplica::try_claim`). A replica
/// never moves the tenant's state: a closed or closing tenant (a clean
/// stop, or one that hung mid-close) stops its replicas instead, and a
/// fresh start reopens it. Test deployments only.
pub const REPLICA_ENV: &str = "INTENTD_SERVER_REPLICA";

/// What a stop (Ctrl-C or SIGTERM) does with each tenant it stopped
/// cleanly: `1`/`true` hands it off (the lease is released with the tenant
/// still open, so a replica claims it at once), `0`/`false` or unset closes
/// it (`Closing`, then `Closed`, which stops its replicas). Read once at
/// start ([`handoff_from_env`]).
///
/// Setting `HANDOFF_ENV=1` marks the server as multi-replica: in default
/// `object` storage mode it refuses the implicit pod-local
/// `<data_dir>/objects` fallback and in-process repo engine, requiring an
/// explicit shared object store (`INTENTD_OBJECTS_S3_BUCKET` or
/// `INTENTD_OBJECTS_FS_DIR`) and `INTENTD_REPOS_URL` (or
/// `INTENTD_ORCHESTRATOR_STORAGE_MODE=legacy`). Single-server deployments do
/// not need `HANDOFF_ENV=1` because default `StopMode::Close` already releases
/// leases cleanly on `SIGTERM`.
pub const HANDOFF_ENV: &str = "INTENTD_SERVER_HANDOFF";

/// What a stop does with each tenant it stopped cleanly ([`HANDOFF_ENV`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopMode {
    /// Close the tenant: its replicas stop, and the next start reopens it.
    Close,
    /// Release the lease with the tenant still open: a replica claims it.
    Handoff,
}

/// The stop mode from [`HANDOFF_ENV`]'s value: unset or blank closes.
///
/// # Errors
/// When a set value is not `1`/`true`/`0`/`false`.
pub fn handoff_from_env(raw: Option<&str>) -> Result<StopMode, String> {
    match raw.map(str::trim).filter(|raw| !raw.is_empty()) {
        None | Some("0" | "false") => Ok(StopMode::Close),
        Some("1" | "true") => Ok(StopMode::Handoff),
        Some(other) => Err(format!("{HANDOFF_ENV}: {other:?} is not 1/true/0/false")),
    }
}

/// Whether [`REPLICA_ENV`]'s value turns replica mode on, given whether
/// request writes are on ([`request_writes_from_env`]).
///
/// # Errors
/// When a set value is not `1`/`true`/`0`/`false`, or when it is on and
/// request writes are off: a replica must never dispatch outside the
/// request-write scope.
pub fn replica_from_env(raw: Option<&str>, request_writes: bool) -> Result<bool, String> {
    let on = match raw.map(str::trim).filter(|raw| !raw.is_empty()) {
        None | Some("0" | "false") => false,
        Some("1" | "true") => true,
        Some(other) => {
            return Err(format!("{REPLICA_ENV}: {other:?} is not 1/true/0/false"));
        }
    };
    if on && !request_writes {
        return Err(format!(
            "{REPLICA_ENV} is on, but {REQUEST_WRITES_ENV} is off: a replica dispatches every \
             call as a request write, so turn {REQUEST_WRITES_ENV} on too"
        ));
    }
    Ok(on)
}

/// The default [`CLAIM_WAIT_ENV`]: two lease TTLs (30 s each), so a
/// restart right after a crash outlasts the dead instance's lease.
pub const DEFAULT_CLAIM_WAIT: Duration = Duration::from_secs(60);

/// The longest accepted [`CLAIM_WAIT_ENV`]: a day.
pub const MAX_CLAIM_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

/// How often a waiting start re-reads the lease, so a lease released early
/// (a clean stop of its holder) is claimed at once, not at its old expiry.
pub const CLAIM_POLL: Duration = Duration::from_secs(1);

/// The claim wait from [`CLAIM_WAIT_ENV`]'s value: `None` (unset or blank)
/// is [`DEFAULT_CLAIM_WAIT`].
///
/// # Errors
/// When a set value is not a whole number of seconds up to
/// [`MAX_CLAIM_WAIT`].
pub fn claim_wait_from_env(raw: Option<&str>) -> Result<Duration, String> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(DEFAULT_CLAIM_WAIT);
    };
    let wait = raw
        .parse()
        .map(Duration::from_secs)
        .map_err(|_| format!("{CLAIM_WAIT_ENV}: {raw:?} is not a number of seconds"))?;
    if wait > MAX_CLAIM_WAIT {
        return Err(format!(
            "{CLAIM_WAIT_ENV}: {raw} s is more than {} s",
            MAX_CLAIM_WAIT.as_secs()
        ));
    }
    Ok(wait)
}

/// The next step of a start that a live lease refused, from what the lease
/// has left (`expires_in`, by the database clock) and what is `left` of the
/// claim wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimStep {
    /// The lease lapsed (or was released): claim again now.
    Claim,
    /// Re-read the lease after this long: at most [`CLAIM_POLL`], never past
    /// the lease's expiry or the end of the wait.
    Wait(Duration),
    /// Give up: the wait is spent, or the expiry is unknown.
    GiveUp,
}

/// See [`ClaimStep`].
#[must_use]
pub fn next_claim_step(expires_in: Option<Duration>, left: Duration) -> ClaimStep {
    match expires_in {
        None => ClaimStep::GiveUp,
        Some(expires_in) if expires_in.is_zero() => ClaimStep::Claim,
        Some(_) if left.is_zero() => ClaimStep::GiveUp,
        Some(expires_in) => ClaimStep::Wait(expires_in.min(CLAIM_POLL).min(left)),
    }
}

/// Wait until a refused tenant's lease lapses or is released, re-reading
/// it with `read` (what the lease has left, by the database clock) at most
/// every [`CLAIM_POLL`] ([`next_claim_step`]): `true` to claim again,
/// `false` to give up. Every read and sleep is bounded by `until`, so a slow
/// database cannot stretch the wait past it; a read that fails or does not
/// finish by `until` gives up.
pub async fn wait_for_lease<F, Fut, E>(mut read: F, until: tokio::time::Instant) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Option<Duration>, E>>,
    E: std::fmt::Display,
{
    loop {
        let expires_in = match tokio::time::timeout_at(until, read()).await {
            Ok(Ok(expires_in)) => expires_in,
            Ok(Err(error)) => {
                tracing::warn!(%error, "could not read the tenant lease");
                return false;
            }
            Err(_) => return false,
        };
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        match next_claim_step(expires_in, left) {
            ClaimStep::Claim => return true,
            ClaimStep::GiveUp => return false,
            ClaimStep::Wait(wait) => tokio::time::sleep(wait).await,
        }
    }
}

/// The exit code when a tenant's self-fence overran: its work may still run
/// after its lease is gone, and only stopping the process stops it.
pub const FENCE_OVERRAN_EXIT: i32 = 70;

/// The tenants to serve, from [`TENANTS_ENV`]'s value: `None` (unset)
/// serves [`DEFAULT_TENANT`] alone; a set value is [`parse_tenants`], so an
/// empty value, an empty entry or a repeated id is still an error, never the
/// default.
///
/// # Errors
/// As [`parse_tenants`], for a set value.
pub fn tenants_from_env(raw: Option<&str>) -> Result<Vec<String>, String> {
    match raw {
        None => Ok(vec![DEFAULT_TENANT.to_owned()]),
        Some(raw) => parse_tenants(raw),
    }
}

/// The tenants named by `raw` ([`TENANTS_ENV`]): comma-separated, each
/// trimmed, none empty or repeated. The ids themselves are checked when
/// each tenant is opened.
///
/// # Errors
/// When the list is empty, names an empty id, or repeats one.
pub fn parse_tenants(raw: &str) -> Result<Vec<String>, String> {
    let mut tenants: Vec<String> = Vec::new();
    for tenant in raw.split(',').map(str::trim) {
        if tenant.is_empty() {
            return Err(format!("{TENANTS_ENV}: empty tenant id in {raw:?}"));
        }
        if tenants.iter().any(|seen| seen == tenant) {
            return Err(format!("{TENANTS_ENV}: tenant {tenant:?} is listed twice"));
        }
        tenants.push(tenant.to_owned());
    }
    Ok(tenants)
}

/// The longest readable directory name [`tenant_dir`] uses; a longer one
/// is hashed. Well under the 255-byte name limit of common filesystems.
pub const TENANT_DIR_NAME_MAX: usize = 128;

/// Where tenant `tenant` keeps its files: `<data_dir>/tenants/<name>`. The
/// name is the id with every byte other than an ASCII letter, digit, `-` or
/// `_` written as `%XX`, so no id (`.`, `..`, `a:b`) names another directory
/// or a path some platform refuses. When that is longer than
/// [`TENANT_DIR_NAME_MAX`] bytes (an accepted id of many `.` or `:` can
/// reach 384), the name is `~` and the id's SHA-256 instead. The escaping
/// never writes `~`, so the two forms never collide, and no two ids share a
/// directory.
#[must_use]
pub fn tenant_dir(data_dir: &Path, tenant: &str) -> PathBuf {
    use std::fmt::Write as _;
    let mut name = String::with_capacity(tenant.len());
    for byte in tenant.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') {
            name.push(char::from(byte));
        } else {
            let _ = write!(name, "%{byte:02X}");
        }
    }
    if name.len() > TENANT_DIR_NAME_MAX {
        use sha2::Digest as _;
        name = String::from("~");
        for byte in sha2::Sha256::digest(tenant.as_bytes()) {
            let _ = write!(name, "{byte:02x}");
        }
    }
    data_dir.join("tenants").join(name)
}

/// Subdirectory under a tenant's directory holding ephemeral data (upload,
/// import and export staging, live script logs, pulls, agent-* roots, models
/// cache). Wiped and recreated when the tenant opens, and removed on close
/// (A7 design §2.4).
pub const TENANT_SCRATCH_DIR: &str = "scratch";

/// Where tenant `tenant_dir` keeps its ephemeral scratch data:
/// `<tenant_dir>/scratch`.
#[must_use]
pub fn tenant_scratch_dir(tenant_dir: &Path) -> PathBuf {
    tenant_dir.join(TENANT_SCRATCH_DIR)
}

/// Delete any leftover `<tenant_dir>/scratch` directory and recreate it empty.
///
/// # Errors
/// When the existing scratch directory cannot be removed or recreated.
pub fn reset_tenant_scratch(tenant_dir: &Path) -> std::io::Result<PathBuf> {
    let scratch = tenant_scratch_dir(tenant_dir);
    match std::fs::remove_dir_all(&scratch) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    std::fs::create_dir_all(&scratch)?;
    Ok(scratch)
}

/// Best-effort removal of `<tenant_dir>/scratch` when a tenant stops or closes.
pub fn remove_tenant_scratch(tenant_dir: &Path) {
    let scratch = tenant_scratch_dir(tenant_dir);
    match std::fs::remove_dir_all(&scratch) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            tracing::warn!(
                path = %scratch.display(),
                %err,
                "could not remove tenant scratch directory"
            );
        }
    }
}

/// This process's instance id: `configured` ([`INSTANCE_ENV`]) when set and
/// not blank, else `server-<uuid>`.
#[must_use]
pub fn instance_id(configured: Option<&str>) -> String {
    match configured.map(str::trim) {
        Some(instance) if !instance.is_empty() => instance.to_owned(),
        _ => format!("server-{}", uuid::Uuid::new_v4()),
    }
}

/// Wait for `report` (a tenant's self-fence) on a task of its own and hand
/// the result to `on_stop` as soon as it is ready, whatever the other
/// tenants are doing: a fatal report ([`is_fatal`]) must not wait behind
/// another tenant's slow stop. A self-fence task that panicked or was
/// cancelled counts as overrun: its steps may not have run.
pub fn watch_report(
    report: tokio::task::JoinHandle<SelfFenceReport>,
    on_stop: impl FnOnce(SelfFenceReport) + Send + 'static,
) {
    tokio::spawn(async move {
        let report = report.await.unwrap_or_else(|e| SelfFenceReport {
            reason: format!("the self-fence task ended: {e}"),
            fenced_at: std::time::Instant::now(),
            steps: Vec::new(),
            overran: vec![intent_core::tenant_fence::FenceStep::Tasks],
        });
        on_stop(report);
    });
}

/// Whether a tenant's fence report must stop the process: a step overran
/// its budget, so work it was meant to stop may still run.
#[must_use]
pub fn is_fatal(report: &SelfFenceReport) -> bool {
    !report.overran.is_empty()
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use intent_core::tenant_fence::FenceStep;

    use super::*;

    #[test]
    fn request_writes_are_off_unless_switched_on() {
        for off in [None, Some(""), Some(" "), Some("0"), Some("false")] {
            assert_eq!(request_writes_from_env(off), Ok(false), "{off:?}");
        }
        for on in [Some("1"), Some("true"), Some(" 1 ")] {
            assert_eq!(request_writes_from_env(on), Ok(true), "{on:?}");
        }
        let error = request_writes_from_env(Some("yes")).unwrap_err();
        assert!(error.contains(REQUEST_WRITES_ENV), "{error}");
    }

    #[test]
    fn tenant_scratch_resets_stale_files_and_removes_on_close() {
        let dir = tempfile::tempdir().unwrap();
        let tenant = tenant_dir(dir.path(), "acme");
        let scratch = tenant_scratch_dir(&tenant);
        std::fs::create_dir_all(scratch.join("nested")).unwrap();
        std::fs::write(scratch.join("nested/stale.txt"), "stale").unwrap();
        std::fs::write(tenant.join("sibling.txt"), "keep").unwrap();

        let reset = reset_tenant_scratch(&tenant).unwrap();
        assert_eq!(reset, scratch);
        assert!(scratch.is_dir());
        assert!(!scratch.join("nested/stale.txt").exists());
        assert_eq!(
            std::fs::read_to_string(tenant.join("sibling.txt")).unwrap(),
            "keep"
        );

        std::fs::write(scratch.join("live.txt"), "live").unwrap();
        remove_tenant_scratch(&tenant);
        assert!(!scratch.exists());
        // Idempotent when already gone.
        remove_tenant_scratch(&tenant);
        assert_eq!(
            std::fs::read_to_string(tenant.join("sibling.txt")).unwrap(),
            "keep"
        );
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn the_nats_switch_is_off_by_default_and_checks_its_values() {
        assert_eq!(nats_from_env(None, None), Ok(None));
        assert_eq!(nats_from_env(Some(" "), None), Ok(None));
        assert!(nats_from_env(Some("nats://127.0.0.1:4222"), None)
            .unwrap()
            .is_some());
        assert!(
            nats_from_env(Some("tls://nats.svc:4222"), Some("/run/o.creds"))
                .unwrap()
                .is_some()
        );
        let off_loopback = nats_from_env(Some("nats://nats.svc:4222"), None).unwrap_err();
        assert!(
            off_loopback.contains(NATS_URL_ENV) && off_loopback.contains("tls://"),
            "{off_loopback}"
        );
        let creds_only = nats_from_env(None, Some("/run/o.creds")).unwrap_err();
        assert!(creds_only.contains(NATS_CREDS_ENV), "{creds_only}");
    }

    #[test]
    fn the_replica_switch_is_off_by_default_and_needs_request_writes() {
        for raw in [None, Some(""), Some(" "), Some("0"), Some("false")] {
            assert_eq!(replica_from_env(raw, false), Ok(false), "{raw:?}");
            assert_eq!(replica_from_env(raw, true), Ok(false), "{raw:?}");
        }
        for raw in ["1", "true", " 1 "] {
            assert_eq!(replica_from_env(Some(raw), true), Ok(true), "{raw:?}");
            let refused = replica_from_env(Some(raw), false).unwrap_err();
            assert!(
                refused.contains(REPLICA_ENV) && refused.contains(REQUEST_WRITES_ENV),
                "{refused}"
            );
        }
        let bad = replica_from_env(Some("yes"), true).unwrap_err();
        assert!(bad.contains("is not 1/true/0/false"), "{bad}");
    }

    #[test]
    fn the_handoff_switch_is_off_by_default_and_strict() {
        for off in [None, Some(""), Some(" "), Some("0"), Some("false")] {
            assert_eq!(handoff_from_env(off).unwrap(), StopMode::Close, "{off:?}");
        }
        for on in ["1", "true", " 1 "] {
            assert_eq!(
                handoff_from_env(Some(on)).unwrap(),
                StopMode::Handoff,
                "{on}"
            );
        }
        let bad = handoff_from_env(Some("yes")).unwrap_err();
        assert!(
            bad.contains(HANDOFF_ENV) && bad.contains("is not 1/true/0/false"),
            "{bad}"
        );
    }

    #[test]
    fn an_unset_tenant_list_serves_the_default_tenant_only() {
        assert_eq!(tenants_from_env(None).unwrap(), [DEFAULT_TENANT]);
        assert_eq!(DEFAULT_TENANT, "default");
    }

    #[test]
    fn a_set_tenant_list_is_parsed_as_before() {
        assert_eq!(tenants_from_env(Some("a,b")).unwrap(), ["a", "b"]);
        assert!(
            tenants_from_env(Some("")).is_err(),
            "an explicitly empty list is an error, not the default"
        );
        assert!(tenants_from_env(Some("a,,b")).is_err());
        assert!(tenants_from_env(Some("a,a")).is_err());
    }

    #[test]
    fn tenants_are_a_trimmed_comma_list_without_blanks_or_repeats() {
        assert_eq!(parse_tenants(" a , b:c ").unwrap(), ["a", "b:c"]);
        assert_eq!(parse_tenants("one").unwrap(), ["one"]);
        assert!(parse_tenants("").is_err());
        assert!(parse_tenants("a,,b").is_err());
        assert!(parse_tenants("a, a").is_err());
    }

    #[test]
    fn each_tenant_dir_stays_under_tenants_and_is_its_own() {
        let root = Path::new("/data");
        assert_eq!(tenant_dir(root, "acme-1_x"), root.join("tenants/acme-1_x"));
        assert_eq!(tenant_dir(root, ".."), root.join("tenants/%2E%2E"));
        assert_eq!(tenant_dir(root, "."), root.join("tenants/%2E"));
        assert_eq!(
            tenant_dir(root, "org:prod.eu"),
            root.join("tenants/org%3Aprod%2Eeu")
        );
        assert_ne!(tenant_dir(root, "a.b"), tenant_dir(root, "a%2Eb"));
        for tenant in ["..", ".", "a:b", "x.y"] {
            let dir = tenant_dir(root, tenant);
            assert_eq!(dir.parent(), Some(root.join("tenants").as_path()));
        }
    }

    #[test]
    fn a_long_tenant_id_gets_a_bounded_name_of_its_own() {
        let root = Path::new("/data");
        // The longest ids the store accepts, all escaped bytes.
        let colons = ":".repeat(128);
        let dots = ".".repeat(128);
        let mut names = Vec::new();
        for tenant in [
            colons.as_str(),
            dots.as_str(),
            &"a".repeat(128),
            &format!("{}a", ".".repeat(127)),
        ] {
            let dir = tenant_dir(root, tenant);
            assert_eq!(dir.parent(), Some(root.join("tenants").as_path()));
            let name = dir.file_name().unwrap().to_str().unwrap().to_owned();
            assert!(name.len() <= TENANT_DIR_NAME_MAX, "{name}");
            assert_eq!(dir, tenant_dir(root, tenant), "stable");
            names.push(name);
        }
        assert!(names[0].starts_with('~') && names[1].starts_with('~'));
        assert_eq!(
            names[2],
            "a".repeat(128),
            "a short enough id stays readable"
        );
        names.sort();
        names.dedup();
        assert_eq!(names.len(), 4, "no two ids share a directory");
    }

    #[test]
    fn a_blank_instance_gets_a_fresh_id() {
        assert_eq!(instance_id(Some(" host-a ")), "host-a");
        let fresh = instance_id(Some("  "));
        assert!(fresh.starts_with("server-"));
        assert_ne!(fresh, instance_id(None));
    }

    fn report(overran: Vec<FenceStep>) -> SelfFenceReport {
        SelfFenceReport {
            reason: "lease lost".into(),
            fenced_at: Instant::now(),
            steps: Vec::new(),
            overran,
        }
    }

    #[tokio::test]
    async fn a_fatal_report_is_seen_while_another_tenant_is_still_stopping() {
        let (seen_tx, mut seen) = tokio::sync::mpsc::unbounded_channel();
        // A: still settling its writes (up to a minute in production).
        let slow = tokio::spawn(std::future::pending::<SelfFenceReport>());
        // B: done, and fatal.
        let fatal = tokio::spawn(async { report(vec![FenceStep::Tasks]) });
        for (tenant, handle) in [("a", slow), ("b", fatal)] {
            let seen = seen_tx.clone();
            watch_report(handle, move |report| {
                let _ = seen.send((tenant, is_fatal(&report)));
            });
        }
        let first = tokio::time::timeout(
            intentd_test_support::test_timeout(std::time::Duration::from_secs(5)),
            seen.recv(),
        )
        .await
        .expect("B's report does not wait behind A's")
        .unwrap();
        assert_eq!(first, ("b", true));
    }

    #[tokio::test]
    async fn a_self_fence_that_panicked_is_fatal() {
        let (seen_tx, mut seen) = tokio::sync::mpsc::unbounded_channel();
        let panicked = tokio::spawn(async { panic!("self-fence failed") });
        watch_report(panicked, move |report| {
            let _ = seen_tx.send(is_fatal(&report));
        });
        assert_eq!(seen.recv().await, Some(true));
    }

    #[test]
    fn the_claim_wait_defaults_to_two_lease_ttls_and_takes_whole_seconds() {
        assert_eq!(claim_wait_from_env(None).unwrap(), DEFAULT_CLAIM_WAIT);
        assert_eq!(claim_wait_from_env(Some(" ")).unwrap(), DEFAULT_CLAIM_WAIT);
        assert_eq!(
            claim_wait_from_env(Some(" 5 ")).unwrap(),
            Duration::from_secs(5)
        );
        assert_eq!(claim_wait_from_env(Some("0")).unwrap(), Duration::ZERO);
        assert_eq!(
            claim_wait_from_env(Some(&MAX_CLAIM_WAIT.as_secs().to_string())).unwrap(),
            MAX_CLAIM_WAIT
        );
        for bad in ["-1", "1.5", "soon", "86401", "18446744073709551615"] {
            assert!(claim_wait_from_env(Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_refused_start_polls_the_lease_until_it_lapses_within_its_bound() {
        let secs = Duration::from_secs;
        // A live lease: re-read it at the poll interval, or sooner when it
        // lapses or the wait ends first.
        assert_eq!(
            next_claim_step(Some(secs(20)), secs(60)),
            ClaimStep::Wait(CLAIM_POLL)
        );
        let soon = Duration::from_millis(300);
        assert_eq!(next_claim_step(Some(soon), secs(60)), ClaimStep::Wait(soon));
        assert_eq!(next_claim_step(Some(secs(20)), soon), ClaimStep::Wait(soon));
        // Lapsed or released: claim now, even at the end of the wait.
        assert_eq!(
            next_claim_step(Some(Duration::ZERO), secs(60)),
            ClaimStep::Claim
        );
        assert_eq!(
            next_claim_step(Some(Duration::ZERO), Duration::ZERO),
            ClaimStep::Claim
        );
        // Gives up once the wait is spent, or when the expiry is unknown.
        assert_eq!(
            next_claim_step(Some(secs(30)), Duration::ZERO),
            ClaimStep::GiveUp
        );
        assert_eq!(next_claim_step(None, secs(60)), ClaimStep::GiveUp);
    }

    /// A slow lease read cannot stretch the wait: the read is charged
    /// against the deadline, and one still running at the deadline gives up.
    #[tokio::test(start_paused = true)]
    async fn a_slow_lease_read_cannot_extend_the_claim_wait() {
        let secs = Duration::from_secs;
        let until = tokio::time::Instant::now() + secs(3);
        let live = || async {
            tokio::time::sleep(secs(2)).await;
            Ok::<_, String>(Some(secs(30)))
        };
        assert!(!wait_for_lease(live, until).await);
        assert!(
            tokio::time::Instant::now() <= until,
            "gave up past the deadline"
        );

        // A lease that lapses while waiting is claimed.
        let start = tokio::time::Instant::now();
        let lapses_at = start + secs(2);
        let read = || async move {
            Ok::<_, String>(Some(
                lapses_at.saturating_duration_since(tokio::time::Instant::now()),
            ))
        };
        assert!(wait_for_lease(read, start + secs(60)).await);
        assert!(tokio::time::Instant::now() >= lapses_at);

        // A failed read gives up.
        let failed = || async { Err::<Option<Duration>, _>("down".to_owned()) };
        assert!(!wait_for_lease(failed, start + secs(60)).await);
    }

    #[test]
    fn only_an_overrun_fence_is_fatal() {
        assert!(!is_fatal(&report(Vec::new())));
        assert!(is_fatal(&report(vec![FenceStep::Tasks])));
    }

    #[test]
    fn internal_addr_validates_host_and_port() {
        assert_eq!(internal_addr_from_env(None).unwrap(), None);
        assert_eq!(internal_addr_from_env(Some("  ")).unwrap(), None);
        for ok in [
            "127.0.0.1:5191",
            " 10.0.1.5:5191 ",
            "[::1]:5191",
            "[fd00::1]:8443",
            "server-0.internal:5191",
            "localhost:5191",
        ] {
            assert_eq!(
                internal_addr_from_env(Some(ok)).unwrap().as_deref(),
                Some(ok.trim()),
                "{ok}"
            );
        }
        for bad in [
            "127.0.0.1",
            "0.0.0.0:5191",
            "[::]:5191",
            "127.0.0.1:0",
            "127.0.0.1:99999",
            "127.0.0.1:abc",
            ":5191",
            "::1:5191",
            "[not-an-ip]:5191",
            "http://127.0.0.1:5191",
            "127.0.0.1:5191/ws",
            "127.0.0.1 :5191",
            ".bad.host:5191",
            "bad..host:5191",
            "-bad:5191",
        ] {
            assert!(
                internal_addr_from_env(Some(bad)).is_err(),
                "expected error for {bad:?}"
            );
        }
    }
}
