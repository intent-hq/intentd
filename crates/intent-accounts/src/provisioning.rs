//! Tenant provisioning (A0 §2 "Tenant creation").
//!
//! A new tenant starts in `provisioning`: it has no tenant-database rows
//! and gets no tokens. The provisioner ([`run_provisioner`]) picks it up,
//! seeds it through a [`TenantProvisioner`] (in production
//! [`StoreProvisioner`], which runs `intent_store::postgres::provision_tenant`:
//! the tenant's placement row, then its writer row), then marks it `active`
//! and queues one [`TENANT_PROVISIONED_SUBJECT`] nudge on the outbox, which
//! wakes the servers' placement loops.
//!
//! Each tenant is seeded inside an account-database transaction that holds
//! its row (`FOR UPDATE SKIP LOCKED`, still `provisioning`) until it is
//! marked. So a tenant suspended before its seed starts is never seeded, a
//! suspension that arrives during the seed waits for it (bounded by
//! [`ProvisionOptions::seed_timeout`]), and two provisioners never seed the
//! same tenant at once: the second skips it.
//!
//! The same loop carries a suspension or a resume to the tenant database
//! ([`AccountService::sync_placements`]). Suspending or resuming a tenant
//! sets its `placement_pending` mark in the same transaction; the loop
//! moves the tenant's `tenant_placement` row to `suspended` (so its holder
//! closes and unmounts it, and no server claims it) or back to `active`
//! (and queues a [`TENANT_PROVISIONED_SUBJECT`] nudge, so a server claims
//! it at once), then clears the mark. A tenant resumed before it was ever
//! seeded is back in `provisioning`: its row goes to `active` and the seed
//! adds its writer row, in either order. The two
//! databases cannot share a transaction, so a sync that fails stays marked
//! and is retried; one that succeeded before a crash runs again harmlessly.
//! The account row is held through the write, so a status change that
//! arrives meanwhile waits and marks the tenant again.
//!
//! Provisioning is idempotent end to end. A seed that fails or times out
//! leaves the tenant `provisioning`; the loop retries it with its own
//! backoff, leaves it out of the passes in between and puts it after
//! tenants that never failed, so tenants that keep failing never crowd out
//! newer ones. A seed that succeeded before a crash
//! runs again harmlessly.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{self, StreamExt as _};
use sqlx::Row as _;
use tokio::time::Instant;

use crate::error::Result;
use crate::provider::BoxFuture;
use crate::AccountService;

/// The NATS subject a provisioned tenant is announced on (`{"tenant": id}`);
/// the servers' placement loops wake on it (`intentd-server`'s
/// `TENANT_PROVISIONED_SUBJECT`).
pub const TENANT_PROVISIONED_SUBJECT: &str = "intent.tenant.provisioned";

/// Tenants one pass seeds at most.
const BATCH: i64 = 50;
/// The first wait after a failed pass; it doubles per failure up to
/// [`MAX_BACKOFF`].
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
/// The longest wait before a failed tenant (or a failed pass) is retried.
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// How the provisioner runs.
#[derive(Debug, Clone, Copy)]
pub struct ProvisionOptions {
    /// The longest one tenant's seed may take; a slower one counts as
    /// failed. It also bounds how long a suspension of that tenant waits.
    pub seed_timeout: Duration,
    /// How often the loop looks without being woken (a tenant created
    /// through another replica).
    pub idle_poll: Duration,
    /// The first wait before a failed tenant is tried again; it doubles per
    /// failure up to a minute. Passes in between leave the tenant out.
    pub first_retry: Duration,
    /// Tenants seeded at once. Each holds an account-database connection and
    /// a tenant-database connection while it seeds.
    pub concurrency: usize,
}

impl Default for ProvisionOptions {
    fn default() -> Self {
        Self {
            seed_timeout: Duration::from_secs(15),
            idle_poll: Duration::from_secs(60),
            first_retry: Duration::from_secs(1),
            concurrency: 4,
        }
    }
}

/// The placement status a tenant's row should show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementTarget {
    /// Served.
    Active,
    /// Not served: its holder closes and unmounts it.
    Suspended,
}

/// Seeds a tenant in the tenant database and keeps its placement in step.
/// Both must be idempotent.
pub trait TenantProvisioner: Send + Sync {
    /// Seeds `tenant_id`; an error leaves it for the next pass.
    fn provision<'a>(
        &'a self,
        tenant_id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<(), String>>;

    /// Moves `tenant_id`'s placement row to `target`. For `Suspended` it
    /// leaves a suspended row even when the tenant has none yet, so a seed
    /// that lands later keeps it suspended. A deleted row stays deleted. An
    /// error leaves the tenant marked for the next pass.
    fn sync_placement<'a>(
        &'a self,
        tenant_id: &'a str,
        target: PlacementTarget,
    ) -> BoxFuture<'a, std::result::Result<(), String>>;
}

/// Provisions through `intent_store::postgres::provision_tenant` on the
/// tenant database. Its role needs only `PROVISIONER_GRANTS`.
#[derive(Debug, Clone)]
pub struct StoreProvisioner {
    pool: sqlx::PgPool,
}

impl StoreProvisioner {
    /// A provisioner over the tenant database `pool`.
    #[must_use]
    pub fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }
}

impl TenantProvisioner for StoreProvisioner {
    fn provision<'a>(
        &'a self,
        tenant_id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<(), String>> {
        Box::pin(async move {
            let tenant =
                intent_store::postgres::TenantId::new(tenant_id).map_err(|e| e.to_string())?;
            intent_store::postgres::provision_tenant(&self.pool, &tenant)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn sync_placement<'a>(
        &'a self,
        tenant_id: &'a str,
        target: PlacementTarget,
    ) -> BoxFuture<'a, std::result::Result<(), String>> {
        Box::pin(async move {
            let tenant =
                intent_store::postgres::TenantId::new(tenant_id).map_err(|e| e.to_string())?;
            match target {
                PlacementTarget::Suspended => {
                    intent_store::postgres::suspend_tenant_placement(&self.pool, &tenant).await
                }
                PlacementTarget::Active => intent_store::postgres::set_tenant_placement_status(
                    &self.pool,
                    &tenant,
                    intent_store::postgres::PlacementStatus::Active,
                )
                .await
                .map(|_| ()),
            }
            .map_err(|e| e.to_string())
        })
    }
}

/// What one [`AccountService::provision_pending`] pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProvisionPass {
    /// Tenants this pass moved to `active`.
    pub provisioned: Vec<String>,
    /// Tenants whose seed failed or timed out (still `provisioning`).
    pub failed: Vec<String>,
}

/// What one [`AccountService::sync_placements`] pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncPass {
    /// Tenants whose placement now matches their status.
    pub synced: Vec<String>,
    /// Tenants whose placement write failed or timed out (still marked).
    pub failed: Vec<String>,
    /// Marked tenants another transaction held, so this pass left them
    /// (still marked; the loop tries them again shortly).
    pub busy: Vec<String>,
}

enum Outcome {
    /// Seeded and activated, or the placement synced.
    Done,
    Failed,
    /// No longer `provisioning`, or another provisioner holds it.
    Skipped,
}

impl AccountService {
    /// Seeds up to 50 `provisioning` tenants not in `skip`, and activates
    /// each that seeded. Tenants that never failed come first, oldest
    /// first; those in `retrying` (failed before) after them, so a full
    /// batch of tenants that keep failing cannot keep a new one out.
    ///
    /// # Errors
    /// Account-database errors. A failed seed is reported, not returned.
    pub async fn provision_pending(
        &self,
        provisioner: &dyn TenantProvisioner,
        options: &ProvisionOptions,
        skip: &[String],
        retrying: &[String],
    ) -> Result<ProvisionPass> {
        let pending: Vec<String> = sqlx::query(
            "SELECT id FROM tenant WHERE status = 'provisioning' AND id <> ALL($2) \
             ORDER BY id = ANY($3), created_at, id LIMIT $1",
        )
        .bind(BATCH)
        .bind(skip)
        .bind(retrying)
        .fetch_all(self.pool())
        .await?
        .iter()
        .map(|r| r.get("id"))
        .collect();
        let outcomes: Vec<(String, Result<Outcome>)> = stream::iter(pending)
            .map(|tenant| async move {
                let outcome = self.provision_one(provisioner, options, &tenant).await;
                (tenant, outcome)
            })
            .buffer_unordered(options.concurrency.max(1))
            .collect()
            .await;
        let mut pass = ProvisionPass::default();
        let mut error = None;
        for (tenant, outcome) in outcomes {
            match outcome {
                Ok(Outcome::Done) => pass.provisioned.push(tenant),
                Ok(Outcome::Failed) => pass.failed.push(tenant),
                Ok(Outcome::Skipped) => {}
                Err(e) => error = Some(e),
            }
        }
        // Report what did happen before a database error stops the pass.
        match error {
            Some(e) if pass.provisioned.is_empty() && pass.failed.is_empty() => Err(e),
            Some(e) => {
                tracing::error!(error = %e, "tenant provisioning step failed");
                Ok(pass)
            }
            None => Ok(pass),
        }
    }

    /// Of `tenants`, those still `provisioning`.
    ///
    /// # Errors
    /// Database errors.
    pub async fn still_provisioning(&self, tenants: &[String]) -> Result<Vec<String>> {
        Ok(
            sqlx::query("SELECT id FROM tenant WHERE status = 'provisioning' AND id = ANY($1)")
                .bind(tenants)
                .fetch_all(self.pool())
                .await?
                .iter()
                .map(|r| r.get("id"))
                .collect(),
        )
    }

    /// Moves the placement row of up to 50 marked tenants not in `skip`
    /// (see the module docs) to match their status, and clears each mark
    /// that synced. Tenants that never failed come first; those in
    /// `retrying` (failed before) after them, so a full batch of tenants
    /// that keep failing cannot keep a later suspension from syncing.
    ///
    /// # Errors
    /// Account-database errors. A failed placement write is reported, not
    /// returned.
    pub async fn sync_placements(
        &self,
        provisioner: &dyn TenantProvisioner,
        options: &ProvisionOptions,
        skip: &[String],
        retrying: &[String],
    ) -> Result<SyncPass> {
        let marked: Vec<String> = sqlx::query(
            "SELECT id FROM tenant WHERE placement_pending AND id <> ALL($2) \
             ORDER BY id = ANY($3), id LIMIT $1",
        )
        .bind(BATCH)
        .bind(skip)
        .bind(retrying)
        .fetch_all(self.pool())
        .await?
        .iter()
        .map(|r| r.get("id"))
        .collect();
        let outcomes: Vec<(String, Result<Outcome>)> = stream::iter(marked)
            .map(|tenant| async move {
                let outcome = self.sync_one(provisioner, options, &tenant).await;
                (tenant, outcome)
            })
            .buffer_unordered(options.concurrency.max(1))
            .collect()
            .await;
        let mut pass = SyncPass::default();
        let mut error = None;
        for (tenant, outcome) in outcomes {
            match outcome {
                Ok(Outcome::Done) => pass.synced.push(tenant),
                Ok(Outcome::Failed) => pass.failed.push(tenant),
                Ok(Outcome::Skipped) => pass.busy.push(tenant),
                Err(e) => error = Some(e),
            }
        }
        match error {
            Some(e) if pass.synced.is_empty() && pass.failed.is_empty() => Err(e),
            Some(e) => {
                tracing::error!(error = %e, "tenant placement sync step failed");
                Ok(pass)
            }
            None => Ok(pass),
        }
    }

    /// Of `tenants`, those still marked for a placement sync.
    ///
    /// # Errors
    /// Database errors.
    pub async fn still_marked(&self, tenants: &[String]) -> Result<Vec<String>> {
        Ok(
            sqlx::query("SELECT id FROM tenant WHERE placement_pending AND id = ANY($1)")
                .bind(tenants)
                .fetch_all(self.pool())
                .await?
                .iter()
                .map(|r| r.get("id"))
                .collect(),
        )
    }

    async fn sync_one(
        &self,
        provisioner: &dyn TenantProvisioner,
        options: &ProvisionOptions,
        tenant: &str,
    ) -> Result<Outcome> {
        let mut tx = self.pool().begin().await?;
        // Hold the row through the write: a status change waits for it and
        // marks the tenant again, and a second replica skips it. NO KEY
        // UPDATE, so an insert that references the tenant (a member, an
        // invite) does not make the pass skip it.
        let status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM tenant WHERE id = $1 AND placement_pending \
             FOR NO KEY UPDATE SKIP LOCKED",
        )
        .bind(tenant)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(status) = status else {
            return Ok(Outcome::Skipped);
        };
        let target = match status.as_str() {
            // Provisioning: resumed before its first seed. An active row
            // ahead of the writer row is the state every seed passes
            // through, and the seed adds the writer row.
            "active" | "provisioning" => Some(PlacementTarget::Active),
            "suspended" => Some(PlacementTarget::Suspended),
            // Deleted: no account path writes it yet.
            _ => None,
        };
        if let Some(target) = target {
            // timing-guard: bounds the write so a hung tenant database cannot hold the row.
            let written = tokio::time::timeout(
                options.seed_timeout,
                provisioner.sync_placement(tenant, target),
            )
            .await;
            let error = match written {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(error),
                Err(_) => Some(format!("timed out after {:?}", options.seed_timeout)),
            };
            if let Some(error) = error {
                tracing::warn!(tenant, %error, "tenant placement sync failed; retrying later");
                return Ok(Outcome::Failed);
            }
            tracing::info!(tenant, ?target, "tenant placement synced");
        }
        sqlx::query("UPDATE tenant SET placement_pending = false WHERE id = $1")
            .bind(tenant)
            .execute(&mut *tx)
            .await?;
        // A resumed tenant is claimable again: nudge the servers so one
        // claims it now rather than on its next tick. (One still
        // provisioning is nudged when its seed marks it active.)
        let nudge = status == "active";
        if nudge {
            queue_provisioned_nudge(&mut tx, tenant, self.now()).await?;
        }
        tx.commit().await?;
        if nudge {
            self.outbox_written_now();
        }
        Ok(Outcome::Done)
    }

    async fn provision_one(
        &self,
        provisioner: &dyn TenantProvisioner,
        options: &ProvisionOptions,
        tenant: &str,
    ) -> Result<Outcome> {
        let mut tx = self.pool().begin().await?;
        // Hold the row through the seed: a suspension waits for it, and a
        // second provisioner skips it.
        let held = sqlx::query(
            "SELECT id FROM tenant WHERE id = $1 AND status = 'provisioning' \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(tenant)
        .fetch_optional(&mut *tx)
        .await?
        .is_some();
        if !held {
            return Ok(Outcome::Skipped);
        }
        // timing-guard: bounds a seed so a hung tenant database cannot hold the row.
        let seeded =
            tokio::time::timeout(options.seed_timeout, provisioner.provision(tenant)).await;
        let error = match seeded {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(error),
            Err(_) => Some(format!("timed out after {:?}", options.seed_timeout)),
        };
        if let Some(error) = error {
            tracing::warn!(tenant, %error, "tenant provisioning failed; retrying later");
            return Ok(Outcome::Failed);
        }
        if !activate(&mut tx, tenant, self.now()).await? {
            return Ok(Outcome::Skipped);
        }
        tx.commit().await?;
        self.outbox_written_now();
        tracing::info!(tenant, "tenant provisioned");
        Ok(Outcome::Done)
    }

    /// Moves a seeded tenant from `provisioning` to `active` and queues its
    /// [`TENANT_PROVISIONED_SUBJECT`] nudge (left to the placement sync when
    /// the tenant is marked for one), in one transaction; `false`
    /// when it was not `provisioning` (another provisioner finished it, or
    /// it was suspended meanwhile).
    ///
    /// # Errors
    /// Database errors.
    pub async fn mark_tenant_provisioned(&self, tenant_id: &str) -> Result<bool> {
        let mut tx = self.pool().begin().await?;
        let moved = activate(&mut tx, tenant_id, self.now()).await?;
        tx.commit().await?;
        if moved {
            self.outbox_written_now();
        }
        Ok(moved)
    }
}

async fn activate(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    // `placement_pending`: resumed before its first seed, and its placement
    // not synced yet (the seed kept a suspended row suspended). The sync
    // that follows moves the row to active and sends the nudge then, so
    // servers are never woken for a row they cannot claim.
    let marked: Option<bool> = sqlx::query_scalar(
        "UPDATE tenant SET status = 'active', provisioned_at = $2 \
         WHERE id = $1 AND status = 'provisioning' RETURNING placement_pending",
    )
    .bind(tenant_id)
    .bind(now)
    .fetch_optional(&mut **tx)
    .await?;
    if marked == Some(false) {
        queue_provisioned_nudge(tx, tenant_id, now).await?;
    }
    Ok(marked.is_some())
}

/// Queues one [`TENANT_PROVISIONED_SUBJECT`] nudge for `tenant_id` on the
/// outbox, in `tx`.
async fn queue_provisioned_nudge(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query("INSERT INTO outbox (subject, payload, created_at) VALUES ($1, $2, $3)")
        .bind(TENANT_PROVISIONED_SUBJECT)
        .bind(serde_json::json!({ "tenant": tenant_id }))
        .bind(now)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// When a failed tenant is next tried, and the wait after that.
struct Retry {
    at: Instant,
    backoff: Duration,
}

/// Provisions new tenants and syncs suspended and resumed tenants'
/// placements until the task is dropped: a pass whenever a tenant is
/// created, suspended or resumed on this replica, when a failed tenant is due again, and at least every
/// [`ProvisionOptions::idle_poll`]. Each tenant whose seed or placement sync
/// fails backs off on its own, from [`ProvisionOptions::first_retry`]
/// doubling up to a minute; a marked tenant another transaction held is
/// tried again after `first_retry`.
pub async fn run_provisioner(
    service: Arc<AccountService>,
    provisioner: Arc<dyn TenantProvisioner>,
    options: ProvisionOptions,
) {
    let mut retries: HashMap<String, Retry> = HashMap::new();
    let mut sync_retries: HashMap<String, Retry> = HashMap::new();
    let mut pass_backoff = FIRST_BACKOFF;
    let mut sync_pass_backoff = FIRST_BACKOFF;
    let svc: &AccountService = &service;
    loop {
        let now = Instant::now();
        let (sync_due, sync_waiting) = split_due(&sync_retries, now);
        let sync_wait = match service
            .sync_placements(provisioner.as_ref(), &options, &sync_waiting, &sync_due)
            .await
        {
            Ok(pass) => {
                sync_pass_backoff = FIRST_BACKOFF;
                for tenant in &pass.synced {
                    sync_retries.remove(tenant);
                }
                let now = Instant::now();
                schedule_retries(&mut sync_retries, pass.failed, now, options.first_retry);
                prune_retries(&mut sync_retries, |ids| async move {
                    svc.still_marked(&ids).await
                })
                .await;
                let wait = earliest(&sync_retries, now, options.idle_poll);
                if pass.busy.is_empty() {
                    wait
                } else {
                    wait.min(options.first_retry)
                }
            }
            Err(error) => {
                tracing::error!(%error, "tenant placement sync pass failed");
                next_backoff(&mut sync_pass_backoff)
            }
        };
        let (due, waiting) = split_due(&retries, Instant::now());
        let wait = match service
            .provision_pending(provisioner.as_ref(), &options, &waiting, &due)
            .await
        {
            Ok(pass) => {
                pass_backoff = FIRST_BACKOFF;
                for tenant in &pass.provisioned {
                    retries.remove(tenant);
                }
                let now = Instant::now();
                schedule_retries(&mut retries, pass.failed, now, options.first_retry);
                // Tenants no longer `provisioning` (suspended, or finished by
                // another replica) leave the map, so it stays bounded.
                prune_retries(&mut retries, |ids| async move {
                    svc.still_provisioning(&ids).await
                })
                .await;
                earliest(&retries, now, options.idle_poll)
            }
            Err(error) => {
                tracing::error!(%error, "tenant provisioning pass failed");
                next_backoff(&mut pass_backoff)
            }
        };
        let wait = sync_wait.min(wait);
        tokio::select! {
            () = service.tenant_created() => {}
            // timing-guard: the provisioner's idle poll and retry backoff.
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// The wait `backoff` holds, doubling it for next time up to a minute.
fn next_backoff(backoff: &mut Duration) -> Duration {
    let wait = *backoff;
    *backoff = (*backoff * 2).min(MAX_BACKOFF);
    wait
}

/// Puts each of `failed` off by its backoff from `now`, doubling the
/// backoff for next time up to a minute.
fn schedule_retries(
    retries: &mut HashMap<String, Retry>,
    failed: Vec<String>,
    now: Instant,
    first: Duration,
) {
    for tenant in failed {
        let retry = retries.entry(tenant).or_insert(Retry {
            at: now,
            backoff: first,
        });
        retry.at = now + retry.backoff;
        retry.backoff = (retry.backoff * 2).min(MAX_BACKOFF);
    }
}

/// The retry entries due at `now`, and those still waiting.
fn split_due(retries: &HashMap<String, Retry>, now: Instant) -> (Vec<String>, Vec<String>) {
    let (due, waiting): (Vec<_>, Vec<_>) = retries.iter().partition(|(_, r)| r.at <= now);
    let ids = |v: Vec<(&String, &Retry)>| v.into_iter().map(|(id, _)| id.clone()).collect();
    (ids(due), ids(waiting))
}

/// The wait until the first retry is due, at most `idle`.
fn earliest(retries: &HashMap<String, Retry>, now: Instant, idle: Duration) -> Duration {
    retries
        .values()
        .map(|r| r.at.saturating_duration_since(now))
        .fold(idle, Duration::min)
}

/// Keeps only the retry entries `still` (a database read) still reports.
async fn prune_retries<F, Fut>(retries: &mut HashMap<String, Retry>, still: F)
where
    F: FnOnce(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<String>>>,
{
    if retries.is_empty() {
        return;
    }
    let ids: Vec<String> = retries.keys().cloned().collect();
    match still(ids).await {
        Ok(kept) => retries.retain(|id, _| kept.contains(id)),
        Err(error) => tracing::warn!(%error, "could not prune provisioner retries"),
    }
}
