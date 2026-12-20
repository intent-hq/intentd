//! Cluster-scoped `server_process` registry (Postgres only).
//!
//! Each `intentd-server` process records its advertised internal address,
//! router protocol version, build commit, and heartbeat expiry (on the
//! database clock) in `server_process`. The router resolves a tenant to its
//! live holder's address in two separate single-shard queries (never a
//! cross-shard JOIN, for `PlanetScale` Neki):
//! 1. Tenant shard: [`Store::postgres_lease_holder`] -> `Option<instance_id>`.
//! 2. Default shard group: [`live_server_process`] -> `Option<ServerProcessInfo>`.
//!
//! A stopped (deregistered), expired (`expires_at <= clock_timestamp()`), or
//! superseded process is never returned.
//!
//! Each row also carries the process's NATS link state (`nats_healthy`),
//! written on every heartbeat and at once on each transition
//! ([`ServerProcessKeeper::register_and_spawn_with_health`]).
//! `intentd-router`'s spread mode lists every live row
//! ([`live_server_processes`]) to pick a process and to drain one that lost
//! NATS.

use std::time::Duration;

use intent_core::{Error, Result};
use time::OffsetDateTime;

use super::{db, PgPool, TenantId};
use crate::lease_repo::ttl_millis;
use crate::Store;

/// Default TTL for a `server_process` heartbeat row (30 s, matching `LEASE_TTL`).
pub const PROCESS_HEARTBEAT_TTL: Duration = Duration::from_secs(30);

/// Default renewal interval for a `server_process` heartbeat row (10 s).
pub const PROCESS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

/// Internal router-to-server protocol version recorded in `server_process`.
pub const ROUTER_PROTOCOL_VERSION: u32 = 1;

const MAX_INSTANCE_LEN: usize = 256;
const MAX_INTERNAL_ADDR_LEN: usize = 512;
const MAX_BUILD_COMMIT_LEN: usize = 128;

/// Registers or replaces `instance_id`'s row in `server_process`, advancing
/// `started_at` strictly monotonically on conflict so a superseded process
/// with the same `instance_id` can never renew or delete its successor.
const REGISTER_SQL: &str = "INSERT INTO server_process ( \
        instance_id, internal_addr, router_protocol_version, build_commit, started_at, expires_at, \
        nats_healthy, forwarding \
    ) VALUES ( \
        $1, $2, $3, $4, clock_timestamp(), \
        clock_timestamp() + $5::bigint * interval '1 millisecond', $6, $7 \
    ) \
    ON CONFLICT (instance_id) DO UPDATE SET \
        internal_addr = EXCLUDED.internal_addr, \
        router_protocol_version = EXCLUDED.router_protocol_version, \
        build_commit = EXCLUDED.build_commit, \
        nats_healthy = EXCLUDED.nats_healthy, \
        forwarding = EXCLUDED.forwarding, \
        started_at = GREATEST( \
            clock_timestamp(), \
            server_process.started_at + interval '1 microsecond' \
        ), \
        expires_at = EXCLUDED.expires_at \
    RETURNING started_at::text, (extract(epoch FROM expires_at) * 1000)::bigint";

/// Extends `expires_at` on the database clock while the row still matches this
/// exact registration (`instance_id`, `internal_addr`, `started_at`).
const RENEW_SQL: &str = "UPDATE server_process \
    SET expires_at = clock_timestamp() + $4::bigint * interval '1 millisecond' \
    WHERE instance_id = $1 AND internal_addr = $2 AND started_at = $3::timestamptz \
    RETURNING (extract(epoch FROM expires_at) * 1000)::bigint";

/// As [`RENEW_SQL`], also recording the current NATS link state.
const RENEW_WITH_HEALTH_SQL: &str = "UPDATE server_process \
    SET expires_at = clock_timestamp() + $4::bigint * interval '1 millisecond', \
        nats_healthy = $5 \
    WHERE instance_id = $1 AND internal_addr = $2 AND started_at = $3::timestamptz \
    RETURNING (extract(epoch FROM expires_at) * 1000)::bigint";

/// Records a NATS link transition at once, while the row still matches this
/// exact registration and has not expired.
const SET_NATS_HEALTHY_SQL: &str = "UPDATE server_process \
    SET nats_healthy = $4 \
    WHERE instance_id = $1 AND internal_addr = $2 AND started_at = $3::timestamptz \
      AND expires_at > clock_timestamp()";

/// Lists every live row speaking router protocol `$1`, with its NATS and
/// forwarding state.
const LIVE_PROCESSES_SQL: &str = "SELECT instance_id, internal_addr, router_protocol_version, \
        build_commit, nats_healthy, forwarding \
    FROM server_process \
    WHERE expires_at > clock_timestamp() AND router_protocol_version = $1 \
    ORDER BY instance_id";

/// Whether a live process other than `$1` speaking router protocol `$2`
/// reports a healthy NATS link.
const OTHER_NATS_HEALTHY_SQL: &str = "SELECT EXISTS ( \
        SELECT 1 FROM server_process \
        WHERE instance_id <> $1 AND router_protocol_version = $2 AND nats_healthy \
          AND expires_at > clock_timestamp() \
    )";

/// Removes the row on clean shutdown while it still matches this exact
/// registration (`instance_id`, `internal_addr`, `started_at`).
const DEREGISTER_SQL: &str = "DELETE FROM server_process \
    WHERE instance_id = $1 AND internal_addr = $2 AND started_at = $3::timestamptz";

/// Records a dynamic server's placement state while the row still matches
/// this exact registration and has not expired.
const SET_PLACEMENT_SQL: &str = "UPDATE server_process \
    SET max_tenants = $4, served_tenants = $5, draining = $6 \
    WHERE instance_id = $1 AND internal_addr = $2 AND started_at = $3::timestamptz \
      AND expires_at > clock_timestamp()";

/// Lists every live dynamic server (`max_tenants` set) speaking router
/// protocol `$1`, with its placement state.
const LIVE_PLACEMENT_SQL: &str = "SELECT instance_id, max_tenants, served_tenants, draining \
    FROM server_process \
    WHERE expires_at > clock_timestamp() AND router_protocol_version = $1 \
      AND max_tenants IS NOT NULL \
    ORDER BY instance_id";

/// Reads a live `server_process` row by `instance_id` (`expires_at > clock_timestamp()`).
const LIVE_PROCESS_SQL: &str =
    "SELECT instance_id, internal_addr, router_protocol_version, build_commit \
    FROM server_process \
    WHERE instance_id = $1 AND expires_at > clock_timestamp()";

/// Lists all live `server_process` rows whose `router_protocol_version` differs
/// from `$1` (`expires_at > clock_timestamp()`).
const INCOMPATIBLE_PROCESSES_SQL: &str =
    "SELECT instance_id, internal_addr, router_protocol_version, build_commit \
    FROM server_process \
    WHERE expires_at > clock_timestamp() AND router_protocol_version <> $1 \
    ORDER BY instance_id";

/// A live `intentd-server` process entry returned to routers and callers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerProcessInfo {
    pub instance_id: String,
    pub internal_addr: String,
    pub router_protocol_version: u32,
    pub build_commit: String,
}

/// A live, protocol-compatible process as `intentd-router`'s spread mode sees
/// it ([`live_server_processes`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerProcessCandidate {
    pub info: ServerProcessInfo,
    /// The process's last reported NATS link state (`true` when it runs
    /// without NATS).
    pub nats_healthy: bool,
    /// Whether the process forwards owner-only calls to the holder
    /// (`INTENTD_SERVER_FORWARDING=1`); `false` for a row registered without
    /// it.
    pub forwarding: bool,
}

/// What a process advertises in its `server_process` row beyond its address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerProcessAdvert {
    /// Initial NATS link state (`true` when the process runs without NATS).
    pub nats_healthy: bool,
    /// Whether the process forwards owner-only calls to the holder.
    pub forwarding: bool,
}

impl Default for ServerProcessAdvert {
    /// What [`register_server_process`] records: NATS healthy, no forwarding.
    fn default() -> Self {
        Self {
            nats_healthy: true,
            forwarding: false,
        }
    }
}

/// A dynamic server's placement state in its `server_process` row
/// (`INTENTD_SERVER_PLACEMENT=dynamic`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacementLoad {
    /// The most tenants it holds at once.
    pub max_tenants: u32,
    /// The tenants it serves, or is still handing off.
    pub served_tenants: u32,
    /// Whether it is stopping: it claims nothing and is never ranked.
    pub draining: bool,
}

/// A live dynamic server as the placement loop sees it
/// ([`live_placement_processes`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementProcess {
    pub instance_id: String,
    pub load: PlacementLoad,
}

/// Handle representing one active registration in `server_process`.
///
/// Carries the exact `started_at` token assigned by Postgres so renewals and
/// clean-stop deregistrations never clobber a newer process that reused the
/// same `instance_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerProcessRegistration {
    pub instance_id: String,
    pub internal_addr: String,
    pub router_protocol_version: u32,
    pub build_commit: String,
    pub expires_at: OffsetDateTime,
    started_at_token: String,
}

fn pool_err(pool: &PgPool, err: sqlx::Error) -> Error {
    match err {
        sqlx::Error::PoolTimedOut => Error::StoreBusy(format!(
            "no postgres connection came free within {} ms",
            pool.options().get_acquire_timeout().as_millis()
        )),
        other => db(other),
    }
}

fn timestamp(ms: i64) -> Result<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .map_err(|e| Error::Internal(format!("postgres: server_process expiry out of range: {e}")))
}

fn check_instance_id(instance_id: &str) -> Result<()> {
    if instance_id.is_empty() || instance_id.len() > MAX_INSTANCE_LEN || instance_id.contains('\0')
    {
        return Err(Error::InvalidParams(format!(
            "server_process instance_id must be 1-{MAX_INSTANCE_LEN} bytes without NUL"
        )));
    }
    Ok(())
}

fn check_internal_addr(internal_addr: &str) -> Result<()> {
    if internal_addr.is_empty()
        || internal_addr.len() > MAX_INTERNAL_ADDR_LEN
        || internal_addr
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(Error::InvalidParams(format!(
            "server_process internal_addr must be 1-{MAX_INTERNAL_ADDR_LEN} non-whitespace bytes"
        )));
    }
    Ok(())
}

fn check_build_commit(build_commit: &str) -> Result<()> {
    if build_commit.len() > MAX_BUILD_COMMIT_LEN || build_commit.contains('\0') {
        return Err(Error::InvalidParams(format!(
            "server_process build_commit must be at most {MAX_BUILD_COMMIT_LEN} bytes without NUL"
        )));
    }
    Ok(())
}

fn check_protocol_version(version: u32) -> Result<i32> {
    if version == 0 {
        return Err(Error::InvalidParams(
            "server_process router_protocol_version must be >= 1".to_owned(),
        ));
    }
    i32::try_from(version).map_err(|_| {
        Error::InvalidParams(format!(
            "server_process router_protocol_version {version} exceeds Postgres integer range"
        ))
    })
}

/// Register (or supersede) this process in `server_process` with a heartbeat
/// expiry of `ttl` on the database clock.
///
/// # Errors
/// `Error::InvalidParams` when any argument is invalid; `Error::StoreBusy`
/// when no pool connection comes free; `Error::Internal` on database error.
pub async fn register_server_process(
    pool: &PgPool,
    instance_id: &str,
    internal_addr: &str,
    router_protocol_version: u32,
    build_commit: &str,
    ttl: Duration,
) -> Result<ServerProcessRegistration> {
    register_server_process_advertising(
        pool,
        instance_id,
        internal_addr,
        router_protocol_version,
        build_commit,
        ttl,
        ServerProcessAdvert::default(),
    )
    .await
}

/// As [`register_server_process`], recording `advert` (initial NATS link
/// state and forwarding).
///
/// # Errors
/// As [`register_server_process`].
pub async fn register_server_process_advertising(
    pool: &PgPool,
    instance_id: &str,
    internal_addr: &str,
    router_protocol_version: u32,
    build_commit: &str,
    ttl: Duration,
    advert: ServerProcessAdvert,
) -> Result<ServerProcessRegistration> {
    check_instance_id(instance_id)?;
    check_internal_addr(internal_addr)?;
    check_build_commit(build_commit)?;
    let protocol_version = check_protocol_version(router_protocol_version)?;
    let ttl_ms = ttl_millis(ttl)?;

    let (started_at_token, expires_ms): (String, i64) = sqlx::query_as(REGISTER_SQL)
        .bind(instance_id)
        .bind(internal_addr)
        .bind(protocol_version)
        .bind(build_commit)
        .bind(ttl_ms)
        .bind(advert.nats_healthy)
        .bind(advert.forwarding)
        .fetch_one(pool)
        .await
        .map_err(|e| pool_err(pool, e))?;

    Ok(ServerProcessRegistration {
        instance_id: instance_id.to_owned(),
        internal_addr: internal_addr.to_owned(),
        router_protocol_version,
        build_commit: build_commit.to_owned(),
        expires_at: timestamp(expires_ms)?,
        started_at_token,
    })
}

/// Renew a registration's heartbeat by `ttl` on the database clock.
///
/// Returns `Ok(Some(new_expires_at))` if this registration is still the active
/// row, or `Ok(None)` if it was deregistered or superseded by a newer process
/// with the same `instance_id`.
///
/// # Errors
/// `Error::InvalidParams` on invalid `ttl`; `Error::StoreBusy` when no pool
/// connection comes free; `Error::Internal` on database error.
pub async fn renew_server_process(
    pool: &PgPool,
    registration: &ServerProcessRegistration,
    ttl: Duration,
) -> Result<Option<OffsetDateTime>> {
    let ttl_ms = ttl_millis(ttl)?;
    let renewed: Option<i64> = sqlx::query_scalar(RENEW_SQL)
        .bind(&registration.instance_id)
        .bind(&registration.internal_addr)
        .bind(&registration.started_at_token)
        .bind(ttl_ms)
        .fetch_optional(pool)
        .await
        .map_err(|e| pool_err(pool, e))?;
    renewed.map(timestamp).transpose()
}

/// As [`renew_server_process`], also recording the current NATS link state.
///
/// # Errors
/// As [`renew_server_process`].
pub async fn renew_server_process_with_health(
    pool: &PgPool,
    registration: &ServerProcessRegistration,
    ttl: Duration,
    nats_healthy: bool,
) -> Result<Option<OffsetDateTime>> {
    let ttl_ms = ttl_millis(ttl)?;
    let renewed: Option<i64> = sqlx::query_scalar(RENEW_WITH_HEALTH_SQL)
        .bind(&registration.instance_id)
        .bind(&registration.internal_addr)
        .bind(&registration.started_at_token)
        .bind(ttl_ms)
        .bind(nats_healthy)
        .fetch_optional(pool)
        .await
        .map_err(|e| pool_err(pool, e))?;
    renewed.map(timestamp).transpose()
}

/// Record a NATS link transition for this registration at once.
///
/// Returns `Ok(false)` when the row was deregistered, superseded, or has
/// expired (its next heartbeat, if any, records the state).
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn set_server_process_nats_healthy(
    pool: &PgPool,
    registration: &ServerProcessRegistration,
    nats_healthy: bool,
) -> Result<bool> {
    let affected = sqlx::query(SET_NATS_HEALTHY_SQL)
        .bind(&registration.instance_id)
        .bind(&registration.internal_addr)
        .bind(&registration.started_at_token)
        .bind(nats_healthy)
        .execute(pool)
        .await
        .map_err(|e| pool_err(pool, e))?
        .rows_affected();
    Ok(affected > 0)
}

/// Every live (`expires_at > clock_timestamp()`) process speaking
/// `router_protocol_version`, ordered by `instance_id`, with its NATS state.
///
/// A stopped, expired, or crashed process (whose heartbeat stopped) is never
/// returned, whatever its last `nats_healthy`.
///
/// # Errors
/// `Error::InvalidParams` when `router_protocol_version` is invalid;
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn live_server_processes(
    pool: &PgPool,
    router_protocol_version: u32,
) -> Result<Vec<ServerProcessCandidate>> {
    let version = check_protocol_version(router_protocol_version)?;
    let rows: Vec<(String, String, i32, String, bool, bool)> = sqlx::query_as(LIVE_PROCESSES_SQL)
        .bind(version)
        .fetch_all(pool)
        .await
        .map_err(|e| pool_err(pool, e))?;
    rows.into_iter()
        .map(
            |(instance_id, internal_addr, version, build_commit, nats_healthy, forwarding)| {
                let router_protocol_version = u32::try_from(version).map_err(|_| {
                    Error::Internal(format!(
                        "postgres: negative router_protocol_version {version} for {instance_id}"
                    ))
                })?;
                Ok(ServerProcessCandidate {
                    info: ServerProcessInfo {
                        instance_id,
                        internal_addr,
                        router_protocol_version,
                        build_commit,
                    },
                    nats_healthy,
                    forwarding,
                })
            },
        )
        .collect()
}

/// Whether a live process other than `instance_id`, speaking
/// `router_protocol_version`, reports a healthy NATS link. A process that
/// lost NATS fails `GET /ready` only while this holds, so a cluster-wide NATS
/// outage never takes every process out of rotation.
///
/// # Errors
/// As [`live_server_processes`].
pub async fn other_nats_healthy_process_exists(
    pool: &PgPool,
    instance_id: &str,
    router_protocol_version: u32,
) -> Result<bool> {
    let version = check_protocol_version(router_protocol_version)?;
    sqlx::query_scalar(OTHER_NATS_HEALTHY_SQL)
        .bind(instance_id)
        .bind(version)
        .fetch_one(pool)
        .await
        .map_err(|e| pool_err(pool, e))
}

/// Record this registration's placement state, making it a dynamic server
/// (a placement candidate) from now on.
///
/// Returns `Ok(false)` when the row was deregistered, superseded, or has
/// expired.
///
/// # Errors
/// `Error::InvalidParams` when a count exceeds the Postgres integer range or
/// `max_tenants` is 0; `Error::StoreBusy` when no pool connection comes free;
/// `Error::Internal` on database error.
pub async fn set_server_process_placement(
    pool: &PgPool,
    registration: &ServerProcessRegistration,
    load: PlacementLoad,
) -> Result<bool> {
    let int = |n: u32, what: &str| {
        i32::try_from(n).map_err(|_| {
            Error::InvalidParams(format!(
                "server_process {what} {n} exceeds Postgres integer range"
            ))
        })
    };
    if load.max_tenants == 0 {
        return Err(Error::InvalidParams(
            "server_process max_tenants must be >= 1".to_owned(),
        ));
    }
    let affected = sqlx::query(SET_PLACEMENT_SQL)
        .bind(&registration.instance_id)
        .bind(&registration.internal_addr)
        .bind(&registration.started_at_token)
        .bind(int(load.max_tenants, "max_tenants")?)
        .bind(int(load.served_tenants, "served_tenants")?)
        .bind(load.draining)
        .execute(pool)
        .await
        .map_err(|e| pool_err(pool, e))?
        .rows_affected();
    Ok(affected > 0)
}

/// Every live dynamic server (one that recorded its placement state)
/// speaking `router_protocol_version`, ordered by `instance_id`. A static
/// server is never listed.
///
/// # Errors
/// As [`live_server_processes`].
pub async fn live_placement_processes(
    pool: &PgPool,
    router_protocol_version: u32,
) -> Result<Vec<PlacementProcess>> {
    let version = check_protocol_version(router_protocol_version)?;
    let rows: Vec<(String, i32, i32, bool)> = sqlx::query_as(LIVE_PLACEMENT_SQL)
        .bind(version)
        .fetch_all(pool)
        .await
        .map_err(|e| pool_err(pool, e))?;
    rows.into_iter()
        .map(|(instance_id, max, served, draining)| {
            let count = |n: i32| {
                u32::try_from(n).map_err(|_| {
                    Error::Internal(format!(
                        "postgres: negative placement count {n} for {instance_id}"
                    ))
                })
            };
            Ok(PlacementProcess {
                load: PlacementLoad {
                    max_tenants: count(max)?,
                    served_tenants: count(served)?,
                    draining,
                },
                instance_id: instance_id.clone(),
            })
        })
        .collect()
}

/// Delete this registration on clean shutdown.
///
/// Returns `Ok(true)` if the row was deleted, or `Ok(false)` if it was already
/// gone or superseded by a newer process with the same `instance_id`.
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn deregister_server_process(
    pool: &PgPool,
    registration: &ServerProcessRegistration,
) -> Result<bool> {
    let affected = sqlx::query(DEREGISTER_SQL)
        .bind(&registration.instance_id)
        .bind(&registration.internal_addr)
        .bind(&registration.started_at_token)
        .execute(pool)
        .await
        .map_err(|e| pool_err(pool, e))?
        .rows_affected();
    Ok(affected > 0)
}

/// Look up a single live process row by `instance_id` (`expires_at > clock_timestamp()`).
///
/// Returns `Ok(None)` when the process never registered, was stopped, or its
/// heartbeat expired on the database clock.
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn live_server_process(
    pool: &PgPool,
    instance_id: &str,
) -> Result<Option<ServerProcessInfo>> {
    if instance_id.is_empty() {
        return Ok(None);
    }
    let row: Option<(String, String, i32, String)> = sqlx::query_as(LIVE_PROCESS_SQL)
        .bind(instance_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| pool_err(pool, e))?;
    row.map(|(instance_id, internal_addr, version, build_commit)| {
        let router_protocol_version = u32::try_from(version).map_err(|_| {
            Error::Internal(format!(
                "postgres: negative router_protocol_version {version} for {instance_id}"
            ))
        })?;
        Ok(ServerProcessInfo {
            instance_id,
            internal_addr,
            router_protocol_version,
            build_commit,
        })
    })
    .transpose()
}

/// Two-step lookup from `tenant` to its live lease holder's process entry:
/// 1. Tenant shard: read the live tenant lease holder (`Store::postgres_lease_holder`).
/// 2. Default shard group: read that holder's live `server_process` row
///    (`live_server_process`).
///
/// Never joins across shards. Returns `Ok(None)` when the tenant has no live
/// lease holder, or when that holder has stopped, expired, or not registered.
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn live_tenant_holder_process(
    pool: &PgPool,
    tenant: TenantId,
) -> Result<Option<ServerProcessInfo>> {
    let Some(holder) = Store::postgres_lease_holder(pool.clone(), tenant).await? else {
        return Ok(None);
    };
    live_server_process(pool, &holder).await
}

/// Two-step lookup from `(tenant, scope, lease_key)` to its live lease holder's
/// process entry:
/// 1. Tenant shard: read the live lease holder (`Store::postgres_lease_holder_for`).
/// 2. Default shard group: read that holder's live `server_process` row
///    (`live_server_process`).
///
/// Never joins across shards. Returns `Ok(None)` when no live lease exists for
/// `(scope, lease_key)` or when that holder's `server_process` row has expired
/// or was not registered.
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn live_lease_holder_process(
    pool: &PgPool,
    tenant: TenantId,
    scope: &str,
    lease_key: &str,
) -> Result<Option<ServerProcessInfo>> {
    let Some(holder) =
        Store::postgres_lease_holder_for(pool.clone(), tenant, scope, lease_key).await?
    else {
        return Ok(None);
    };
    live_server_process(pool, &holder).await
}

/// Return any live `server_process` rows whose `router_protocol_version` does
/// not match `expected_version`.
///
/// Used by `intentd-router` at startup to fail loudly when the cluster's live
/// servers speak an incompatible internal router protocol version.
///
/// # Errors
/// `Error::InvalidParams` when `expected_version` is invalid; `Error::StoreBusy`
/// when no pool connection comes free; `Error::Internal` on database error.
pub async fn incompatible_server_processes(
    pool: &PgPool,
    expected_version: u32,
) -> Result<Vec<ServerProcessInfo>> {
    let expected = check_protocol_version(expected_version)?;
    let rows: Vec<(String, String, i32, String)> = sqlx::query_as(INCOMPATIBLE_PROCESSES_SQL)
        .bind(expected)
        .fetch_all(pool)
        .await
        .map_err(|e| pool_err(pool, e))?;
    rows.into_iter()
        .map(|(instance_id, internal_addr, version, build_commit)| {
            let router_protocol_version = u32::try_from(version).map_err(|_| {
                Error::Internal(format!(
                    "postgres: negative router_protocol_version {version} for {instance_id}"
                ))
            })?;
            Ok(ServerProcessInfo {
                instance_id,
                internal_addr,
                router_protocol_version,
                build_commit,
            })
        })
        .collect()
}

/// Lightweight connectivity probe (`SELECT 1`) against the Postgres pool.
///
/// # Errors
/// `Error::StoreBusy` when no pool connection comes free; `Error::Internal` on
/// database error.
pub async fn ping_pool(pool: &PgPool) -> Result<()> {
    let _: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(pool)
        .await
        .map_err(|e| pool_err(pool, e))?;
    Ok(())
}

/// Keeps one `server_process` registration alive on a background heartbeat
/// task until [`Self::deregister`] (clean stop) or drop (aborts renewals).
pub struct ServerProcessKeeper {
    pool: PgPool,
    registration: ServerProcessRegistration,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl ServerProcessKeeper {
    /// Register the process and spawn its background heartbeat renewal loop.
    ///
    /// # Errors
    /// As [`register_server_process`], or `Error::InvalidParams` when
    /// `interval` is zero.
    pub async fn register_and_spawn(
        pool: PgPool,
        instance_id: &str,
        internal_addr: &str,
        router_protocol_version: u32,
        build_commit: &str,
        ttl: Duration,
        interval: Duration,
    ) -> Result<Self> {
        Self::register_and_spawn_with_health(
            pool,
            instance_id,
            internal_addr,
            router_protocol_version,
            build_commit,
            ttl,
            interval,
            false,
            None,
        )
        .await
    }

    /// As [`Self::register_and_spawn`], also advertising `forwarding` and
    /// publishing `nats_healthy` from `nats` (the process's NATS link state;
    /// `None` when it runs without NATS, recorded as healthy). Every
    /// heartbeat records the current state, and each change is recorded at
    /// once.
    ///
    /// # Errors
    /// As [`Self::register_and_spawn`].
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors register_and_spawn plus forwarding and the health signal"
    )]
    pub async fn register_and_spawn_with_health(
        pool: PgPool,
        instance_id: &str,
        internal_addr: &str,
        router_protocol_version: u32,
        build_commit: &str,
        ttl: Duration,
        interval: Duration,
        forwarding: bool,
        nats: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<Self> {
        if interval.is_zero() || interval >= ttl {
            return Err(Error::InvalidParams(
                "server_process heartbeat interval must be > 0 and < ttl".to_owned(),
            ));
        }
        let mut nats = nats;
        // The state every write records: the link's current value, or its
        // last one once the link is gone (true without NATS).
        let mut healthy = nats.as_ref().is_none_or(|rx| *rx.borrow());
        let registration = register_server_process_advertising(
            &pool,
            instance_id,
            internal_addr,
            router_protocol_version,
            build_commit,
            ttl,
            ServerProcessAdvert {
                nats_healthy: healthy,
                forwarding,
            },
        )
        .await?;
        let renew_pool = pool.clone();
        let renew_reg = registration.clone();
        // request-scope: allow — process-lifetime server_process heartbeat spawned at server startup outside any request scope; writes only the cluster-scoped server_process row
        let task = tokio::spawn(async move {
            let mut tick =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                let transition = async {
                    match nats.as_mut() {
                        Some(rx) => rx.changed().await.is_ok(),
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    _ = tick.tick() => {}
                    alive = transition => {
                        if !alive {
                            // The link is gone (process stopping): keep
                            // recording its last state, never a made-up one.
                            nats = None;
                            continue;
                        }
                        if let Some(rx) = nats.as_mut() {
                            healthy = *rx.borrow_and_update();
                        }
                        if let Err(error) =
                            set_server_process_nats_healthy(&renew_pool, &renew_reg, healthy).await
                        {
                            tracing::warn!(
                                instance = %renew_reg.instance_id,
                                healthy,
                                %error,
                                "recording the NATS link state failed; the next heartbeat records it"
                            );
                        }
                        continue;
                    }
                }
                match renew_server_process_with_health(&renew_pool, &renew_reg, ttl, healthy).await
                {
                    Ok(Some(_)) => {}
                    Ok(None) => {
                        tracing::warn!(
                            instance = %renew_reg.instance_id,
                            internal_addr = %renew_reg.internal_addr,
                            "server_process row was superseded or removed; stopping heartbeat"
                        );
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(
                            instance = %renew_reg.instance_id,
                            %error,
                            "server_process heartbeat renewal failed; will retry"
                        );
                    }
                }
            }
        });
        Ok(Self {
            pool,
            registration,
            task: Some(task),
        })
    }

    /// The initial registration metadata.
    #[must_use]
    pub fn registration(&self) -> &ServerProcessRegistration {
        &self.registration
    }

    /// Stop the heartbeat loop and delete the `server_process` row.
    ///
    /// # Errors
    /// As [`deregister_server_process`].
    pub async fn deregister(mut self) -> Result<bool> {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        deregister_server_process(&self.pool, &self.registration).await
    }
}

impl Drop for ServerProcessKeeper {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
