//! Tenant provisioning (A0 §2 "Tenant creation"): a new tenant starts in
//! `provisioning`; the provisioner seeds it in the tenant database, then
//! marks it `active` and queues one `intent.tenant.provisioned` nudge in the
//! same transaction. A failed or repeated provision is retried safely.
//! Needs `--features postgres` and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::{profile, sign_in, Harness};
use intent_accounts::provisioning::{
    run_provisioner, PlacementTarget, ProvisionOptions, StoreProvisioner, TenantProvisioner,
    TENANT_PROVISIONED_SUBJECT,
};
use intent_accounts::{AccountService, BoxFuture, Provider, TenantStatus};
use intentd_test_support::PausePoint;

/// Records calls; fails the first `fail_first` of them and every call for
/// a tenant in `fail`; never finishes when `hang`; stops at `pause` first.
#[derive(Default)]
struct Fake {
    calls: AtomicUsize,
    fail_first: usize,
    fail: HashSet<String>,
    hang: bool,
    pause: Option<Arc<PausePoint>>,
    /// Placement syncs, in order; fails each of the first
    /// `fail_syncs`.
    synced: std::sync::Mutex<Vec<(String, PlacementTarget)>>,
    fail_syncs: AtomicUsize,
    /// Where each placement sync stops first.
    sync_pause: Option<Arc<PausePoint>>,
    /// Tenants whose placement sync always fails.
    fail_sync: HashSet<String>,
}

impl TenantProvisioner for Fake {
    fn provision<'a>(&'a self, tenant_id: &'a str) -> BoxFuture<'a, Result<(), String>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        let fail = n < self.fail_first || self.fail.contains(tenant_id);
        Box::pin(async move {
            if let Some(pause) = &self.pause {
                pause.pause().await;
            }
            if self.hang {
                std::future::pending::<()>().await;
            }
            if fail {
                Err("tenant database unavailable".to_owned())
            } else {
                Ok(())
            }
        })
    }

    fn sync_placement<'a>(
        &'a self,
        tenant_id: &'a str,
        target: PlacementTarget,
    ) -> BoxFuture<'a, Result<(), String>> {
        let fail = self
            .fail_syncs
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
            || self.fail_sync.contains(tenant_id);
        if !fail {
            self.synced
                .lock()
                .unwrap()
                .push((tenant_id.to_owned(), target));
        }
        Box::pin(async move {
            if let Some(pause) = &self.sync_pause {
                pause.pause().await;
            }
            if fail {
                Err("tenant database unavailable".to_owned())
            } else {
                Ok(())
            }
        })
    }
}

impl Fake {
    fn synced(&self) -> Vec<(String, PlacementTarget)> {
        self.synced.lock().unwrap().clone()
    }
}

/// Options for a test: no idle poll within its run, so only a wake or a
/// retry starts a pass.
fn options() -> ProvisionOptions {
    ProvisionOptions {
        idle_poll: Duration::from_secs(3600),
        ..ProvisionOptions::default()
    }
}

async fn new_tenant(h: &Harness) -> (String, String) {
    h.github.add("owner", profile("owner", "owner@example.com"));
    let owner = sign_in(h, Provider::Github, "owner").await;
    let org = h
        .service
        .create_org(&owner.access_token, "Acme")
        .await
        .unwrap();
    let tenant = h
        .service
        .create_tenant(&owner.access_token, &org.id, "Main")
        .await
        .unwrap();
    assert_eq!(tenant.status, TenantStatus::Provisioning);
    (owner.access_token, tenant.id)
}

async fn status(h: &Harness, tenant: &str) -> String {
    sqlx::query_scalar("SELECT status FROM tenant WHERE id = $1")
        .bind(tenant)
        .fetch_one(&h.pool)
        .await
        .unwrap()
}

async fn placement_pending(h: &Harness, tenant: &str) -> bool {
    sqlx::query_scalar("SELECT placement_pending FROM tenant WHERE id = $1")
        .bind(tenant)
        .fetch_one(&h.pool)
        .await
        .unwrap()
}

async fn nudges(h: &Harness, tenant: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM outbox WHERE subject = $1 AND payload->>'tenant' = $2")
        .bind(TENANT_PROVISIONED_SUBJECT)
        .bind(tenant)
        .fetch_one(&h.pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_new_tenant_is_provisioned_once_and_announced() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (_, tenant) = new_tenant(&h).await;
    let fake = Fake::default();
    let pass = h
        .service
        .provision_pending(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(
        (pass.provisioned, pass.failed),
        (vec![tenant.clone()], vec![])
    );
    assert_eq!(status(&h, &tenant).await, "active");
    assert_eq!(nudges(&h, &tenant).await, 1);
    // Nothing left to do.
    let again = h
        .service
        .provision_pending(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(
        again,
        intent_accounts::provisioning::ProvisionPass::default()
    );
    assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
    assert_eq!(nudges(&h, &tenant).await, 1);
}

#[tokio::test]
async fn a_failed_provision_stays_provisioning_and_is_retried() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    let fake = Fake {
        fail_first: 1,
        ..Fake::default()
    };
    let pass = h
        .service
        .provision_pending(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(
        (pass.provisioned, pass.failed),
        (vec![], vec![tenant.clone()])
    );
    assert_eq!(status(&h, &tenant).await, "provisioning");
    assert_eq!(nudges(&h, &tenant).await, 0);
    // No tokens for a tenant that is not provisioned.
    assert!(h.service.mint_tenant_token(&owner, &tenant).await.is_err());
    // While it backs off, a pass leaves it alone.
    let skip = [tenant.clone()];
    let pass = h
        .service
        .provision_pending(&fake, &options(), &skip, &[])
        .await
        .unwrap();
    assert_eq!(
        pass,
        intent_accounts::provisioning::ProvisionPass::default()
    );
    assert_eq!(fake.calls.load(Ordering::SeqCst), 1);

    let pass = h
        .service
        .provision_pending(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(
        (pass.provisioned, pass.failed),
        (vec![tenant.clone()], vec![])
    );
    assert_eq!(status(&h, &tenant).await, "active");
    assert_eq!(nudges(&h, &tenant).await, 1);
    assert!(h.service.mint_tenant_token(&owner, &tenant).await.is_ok());
}

#[tokio::test]
async fn a_second_provisioner_skips_a_tenant_being_seeded() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (_, tenant) = new_tenant(&h).await;
    let pause = PausePoint::new("first provisioner seeding");
    let first = Arc::new(Fake {
        pause: Some(Arc::clone(&pause)),
        ..Fake::default()
    });
    let mut first_pass = tokio::spawn({
        let (service, first) = (Arc::clone(&h.service), Arc::clone(&first));
        async move {
            service
                .provision_pending(first.as_ref(), &options(), &[], &[])
                .await
        }
    });
    // The first provisioner holds the tenant mid-seed.
    assert!(pause.reached(&mut first_pass).await.is_none());
    let second = Fake::default();
    let pass = h
        .service
        .provision_pending(&second, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(
        pass,
        intent_accounts::provisioning::ProvisionPass::default()
    );
    assert_eq!(
        second.calls.load(Ordering::SeqCst),
        0,
        "seeded twice at once"
    );
    pause.release();
    let pass = first_pass.await.unwrap().unwrap();
    assert_eq!(pass.provisioned, vec![tenant.clone()]);
    assert_eq!(status(&h, &tenant).await, "active");
    assert_eq!(nudges(&h, &tenant).await, 1);
}

/// Suspends another tenant while seeding the first.
struct SuspendsOther {
    service: Arc<AccountService>,
    owner: String,
    other: String,
    seeded: std::sync::Mutex<Vec<String>>,
}

impl TenantProvisioner for SuspendsOther {
    fn provision<'a>(&'a self, tenant_id: &'a str) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let first = {
                let mut seeded = self.seeded.lock().unwrap();
                seeded.push(tenant_id.to_owned());
                seeded.len() == 1
            };
            if first {
                self.service
                    .suspend_tenant(&self.owner, &self.other)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            Ok(())
        })
    }

    fn sync_placement<'a>(
        &'a self,
        _tenant_id: &'a str,
        _target: PlacementTarget,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn a_tenant_suspended_after_the_pass_listed_it_is_not_seeded() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, first) = new_tenant(&h).await;
    let org: String = sqlx::query_scalar("SELECT org_id FROM tenant WHERE id = $1")
        .bind(&first)
        .fetch_one(&h.pool)
        .await
        .unwrap();
    // Later, so the pass seeds the first one first.
    h.clock.advance(chrono::TimeDelta::seconds(1));
    let other = h
        .service
        .create_tenant(&owner, &org, "Other")
        .await
        .unwrap()
        .id;
    let fake = SuspendsOther {
        service: Arc::clone(&h.service),
        owner,
        other: other.clone(),
        seeded: std::sync::Mutex::default(),
    };
    // One at a time, so the pass lists both, then seeds the first (which
    // suspends the other) before it reaches the other.
    let one_at_a_time = ProvisionOptions {
        concurrency: 1,
        ..options()
    };
    let pass = h
        .service
        .provision_pending(&fake, &one_at_a_time, &[], &[])
        .await
        .unwrap();
    assert_eq!(pass.provisioned, vec![first.clone()]);
    assert_eq!(*fake.seeded.lock().unwrap(), vec![first.clone()]);
    assert_eq!(status(&h, &other).await, "suspended");
    assert_eq!(nudges(&h, &other).await, 0);
}

#[tokio::test]
async fn a_hung_seed_times_out_and_frees_the_tenant() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    let fake = Fake {
        hang: true,
        ..Fake::default()
    };
    let quick = ProvisionOptions {
        seed_timeout: Duration::from_millis(100),
        ..options()
    };
    let pass = h
        .service
        .provision_pending(&fake, &quick, &[], &[])
        .await
        .unwrap();
    assert_eq!(
        (pass.provisioned, pass.failed),
        (vec![], vec![tenant.clone()])
    );
    assert_eq!(status(&h, &tenant).await, "provisioning");
    // The row is no longer held: a suspension goes through.
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    assert_eq!(status(&h, &tenant).await, "suspended");
}

#[tokio::test]
async fn tenants_that_keep_failing_do_not_starve_newer_ones() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, first) = new_tenant(&h).await;
    let org: String = sqlx::query_scalar("SELECT org_id FROM tenant WHERE id = $1")
        .bind(&first)
        .fetch_one(&h.pool)
        .await
        .unwrap();
    // A full batch of tenants that never seed, all older than the last one.
    let mut fail = HashSet::from([first]);
    for n in 1..50 {
        let tenant = h
            .service
            .create_tenant(&owner, &org, &format!("Broken {n}"))
            .await
            .unwrap();
        fail.insert(tenant.id);
    }
    // Created later, so the oldest-first batch never reaches it on its own.
    h.clock.advance(chrono::TimeDelta::seconds(1));
    let newest = h
        .service
        .create_tenant(&owner, &org, "Newest")
        .await
        .unwrap()
        .id;
    let fake = Arc::new(Fake {
        fail: fail.clone(),
        ..Fake::default()
    });
    // Take the wake the creations left, so the runner's passes come only
    // from its retry timers, all due together.
    h.service.tenant_created().await;
    let runner = tokio::spawn(run_provisioner(
        Arc::clone(&h.service),
        Arc::clone(&fake) as Arc<dyn TenantProvisioner>,
        options(),
    ));
    wait_active(&h, &newest).await;
    runner.abort();
    for tenant in &fail {
        assert_eq!(status(&h, tenant).await, "provisioning");
    }
}

#[tokio::test]
async fn a_wake_does_not_retry_a_tenant_that_is_backing_off() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, failing) = new_tenant(&h).await;
    let org: String = sqlx::query_scalar("SELECT org_id FROM tenant WHERE id = $1")
        .bind(&failing)
        .fetch_one(&h.pool)
        .await
        .unwrap();
    let fake = Arc::new(Fake {
        fail: HashSet::from([failing.clone()]),
        ..Fake::default()
    });
    let runner = tokio::spawn(run_provisioner(
        Arc::clone(&h.service),
        Arc::clone(&fake) as Arc<dyn TenantProvisioner>,
        ProvisionOptions {
            first_retry: Duration::from_secs(3600),
            ..options()
        },
    ));
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while fake.calls.load(Ordering::SeqCst) == 0 {
                // timing-guard: polls until the first pass tried the failing tenant.
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the provisioner never tried the failing tenant");
    // A new tenant wakes the loop; its pass leaves the failing one alone.
    let newer = h
        .service
        .create_tenant(&owner, &org, "Newer")
        .await
        .unwrap()
        .id;
    wait_active(&h, &newer).await;
    runner.abort();
    assert_eq!(
        fake.calls.load(Ordering::SeqCst),
        2,
        "retried during its backoff"
    );
}

#[tokio::test]
async fn the_store_provisioner_makes_the_tenant_reachable() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let Some(tenant_db) = common::tenant_db().await else {
        return;
    };
    let (_, tenant) = new_tenant(&h).await;
    let store = StoreProvisioner::new(tenant_db.clone());
    // Twice: a provisioner that crashed after seeding runs it again.
    store.provision(&tenant).await.unwrap();
    let pass = h
        .service
        .provision_pending(&store, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(
        (pass.provisioned, pass.failed),
        (vec![tenant.clone()], vec![])
    );
    let id = intent_store::postgres::TenantId::new(&tenant).unwrap();
    assert!(intent_store::postgres::tenant_exists(&tenant_db, &id)
        .await
        .unwrap());
    let placement = intent_store::postgres::tenant_placement(&tenant_db, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(placement.kind, intent_store::postgres::PlacementKind::Cloud);
    // An id the store refuses fails the provision instead of panicking.
    assert!(store.provision("not a tenant id").await.is_err());
}

#[tokio::test]
async fn creating_a_tenant_wakes_the_provisioner() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("owner", profile("owner", "owner@example.com"));
    let owner = sign_in(&h, Provider::Github, "owner").await;
    let org = h
        .service
        .create_org(&owner.access_token, "Acme")
        .await
        .unwrap();
    let create = |name: &'static str| {
        let (service, token, org) = (
            Arc::clone(&h.service),
            owner.access_token.clone(),
            org.id.clone(),
        );
        async move { service.create_tenant(&token, &org, name).await.unwrap().id }
    };
    let first = create("First").await;
    let fake = Arc::new(Fake::default());
    let runner = tokio::spawn(run_provisioner(
        Arc::clone(&h.service),
        Arc::clone(&fake) as Arc<dyn TenantProvisioner>,
        options(),
    ));
    // Its first pass activates the first tenant; it then idles for an hour
    // unless something wakes it.
    wait_active(&h, &first).await;
    let second = create("Second").await;
    wait_active(&h, &second).await;
    runner.abort();
}

async fn wait_active(h: &Harness, tenant: &str) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while status(h, tenant).await != "active" {
                // timing-guard: polls the tenant row until the provisioner activates it.
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("the provisioner never activated {tenant}"));
}

/// Suspending a tenant marks its placement for the provisioner, which
/// suspends the tenant-database row once and clears the mark; a failed
/// sync stays marked for the next pass.
#[tokio::test]
async fn a_suspension_is_synced_to_the_placement_once() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    let fake = Fake {
        fail_syncs: AtomicUsize::new(1),
        ..Fake::default()
    };
    h.service
        .provision_pending(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert!(!placement_pending(&h, &tenant).await);
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    assert!(placement_pending(&h, &tenant).await);

    let failed = h
        .service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(
        (failed.synced, failed.failed),
        (vec![], vec![tenant.clone()])
    );
    assert!(placement_pending(&h, &tenant).await);

    let pass = h
        .service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!((pass.synced, pass.failed), (vec![tenant.clone()], vec![]));
    assert!(!placement_pending(&h, &tenant).await);
    assert_eq!(
        fake.synced(),
        [(tenant.clone(), PlacementTarget::Suspended)]
    );

    let idle = h
        .service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert!(idle.synced.is_empty() && idle.failed.is_empty());
    assert_eq!(fake.synced().len(), 1);
}

/// A tenant suspended before it was seeded is synced too: a seed that
/// failed part-way may have left an active placement row.
#[tokio::test]
async fn a_tenant_suspended_while_provisioning_is_synced() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    let fake = Fake::default();
    let pass = h
        .service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(pass.synced, std::slice::from_ref(&tenant));
    assert_eq!(fake.synced(), [(tenant, PlacementTarget::Suspended)]);
}

/// The running provisioner syncs a suspension without waiting for its idle
/// poll: the suspension wakes it.
#[tokio::test]
async fn suspending_a_tenant_wakes_the_provisioner() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    let fake = Arc::new(Fake::default());
    let runner = tokio::spawn(run_provisioner(
        Arc::clone(&h.service),
        Arc::clone(&fake) as Arc<dyn TenantProvisioner>,
        options(),
    ));
    wait_active(&h, &tenant).await;
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while placement_pending(&h, &tenant).await {
                // timing-guard: polls the mark until the provisioner clears it.
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the provisioner never synced the suspension");
    runner.abort();
    assert_eq!(fake.synced(), [(tenant, PlacementTarget::Suspended)]);
}

/// Through the real tenant database, a suspension moves the placement row
/// to `suspended`, which is what makes its holder unmount it (the store's
/// own tests run the same write as a `PROVISIONER_GRANTS` role).
#[tokio::test]
async fn the_store_provisioner_suspends_the_placement() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let Some(tenant_db) = common::tenant_db().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    let store = StoreProvisioner::new(tenant_db.clone());
    h.service
        .provision_pending(&store, &options(), &[], &[])
        .await
        .unwrap();
    let id = intent_store::postgres::TenantId::new(&tenant).unwrap();
    let status = || async {
        intent_store::postgres::tenant_placement(&tenant_db, &id)
            .await
            .unwrap()
            .unwrap()
            .status
    };
    assert_eq!(
        status().await,
        intent_store::postgres::PlacementStatus::Active
    );
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    let pass = h
        .service
        .sync_placements(&store, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!((pass.synced, pass.failed), (vec![tenant.clone()], vec![]));
    assert_eq!(
        status().await,
        intent_store::postgres::PlacementStatus::Suspended
    );
    // A tenant suspended before it was seeded gets a suspended row, so a
    // seed that lands later (one that timed out here but still committed in
    // the tenant database) keeps it suspended.
    let (owner2, unseeded) = new_tenant(&h).await;
    h.service.suspend_tenant(&owner2, &unseeded).await.unwrap();
    let pass = h
        .service
        .sync_placements(&store, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(pass.synced, std::slice::from_ref(&unseeded));
    store.provision(&unseeded).await.unwrap();
    let late = intent_store::postgres::TenantId::new(&unseeded).unwrap();
    let row = intent_store::postgres::tenant_placement(&tenant_db, &late)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.status,
        intent_store::postgres::PlacementStatus::Suspended
    );
}

/// Resuming a suspended tenant marks its placement for the provisioner,
/// which moves it back to `active` once and queues the provisioned nudge in
/// the same transaction, so a server claims it without waiting for a tick.
#[tokio::test]
async fn a_resume_is_synced_to_the_placement_and_nudges_the_servers() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    let fake = Fake::default();
    h.service
        .provision_pending(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(nudges(&h, &tenant).await, 1);
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    h.service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(nudges(&h, &tenant).await, 1, "a suspension nudges no one");

    h.service.resume_tenant(&owner, &tenant).await.unwrap();
    assert_eq!(status(&h, &tenant).await, "active");
    assert!(placement_pending(&h, &tenant).await);
    let pass = h
        .service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!((pass.synced, pass.failed), (vec![tenant.clone()], vec![]));
    assert!(!placement_pending(&h, &tenant).await);
    assert_eq!(
        fake.synced(),
        [
            (tenant.clone(), PlacementTarget::Suspended),
            (tenant.clone(), PlacementTarget::Active)
        ]
    );
    assert_eq!(nudges(&h, &tenant).await, 2);

    let idle = h
        .service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert!(idle.synced.is_empty() && idle.failed.is_empty());
    assert_eq!(nudges(&h, &tenant).await, 2);
}

/// A tenant suspended before it was ever seeded goes back to
/// `provisioning` when resumed, not straight to `active`: it has no writer
/// row, so a token for it would reach nothing. The provisioner seeds it,
/// and its placement (left suspended by the suspension) moves to `active`.
#[tokio::test]
async fn resuming_a_tenant_suspended_before_its_seed_provisions_it() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    let fake = Fake::default();
    h.service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();

    h.service.resume_tenant(&owner, &tenant).await.unwrap();
    assert_eq!(status(&h, &tenant).await, "provisioning");
    assert!(placement_pending(&h, &tenant).await);
    assert_eq!(
        h.service.mint_tenant_token(&owner, &tenant).await,
        Err(intent_accounts::AccountError::TenantUnavailable)
    );
    let seeded = h
        .service
        .provision_pending(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(seeded.provisioned, std::slice::from_ref(&tenant));
    assert_eq!(status(&h, &tenant).await, "active");
    // Its placement is still marked (suspended in the tenant database), so
    // the seed leaves the nudge to the sync.
    assert_eq!(nudges(&h, &tenant).await, 0);
    let pass = h
        .service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(pass.synced, std::slice::from_ref(&tenant));
    assert_eq!(
        fake.synced().last(),
        Some(&(tenant.clone(), PlacementTarget::Active))
    );
    assert_eq!(nudges(&h, &tenant).await, 1);
    h.service.mint_tenant_token(&owner, &tenant).await.unwrap();
}

/// The running provisioner syncs a resume without waiting for its idle
/// poll: the resume wakes it.
#[tokio::test]
async fn resuming_a_tenant_wakes_the_provisioner() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    let fake = Arc::new(Fake::default());
    let runner = tokio::spawn(run_provisioner(
        Arc::clone(&h.service),
        Arc::clone(&fake) as Arc<dyn TenantProvisioner>,
        options(),
    ));
    wait_active(&h, &tenant).await;
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    let synced = |n: usize| {
        let fake = Arc::clone(&fake);
        async move {
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(10)),
                async {
                    while fake.synced().len() < n {
                        // timing-guard: polls the fake until the provisioner syncs.
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                },
            )
            .await
            .expect("the provisioner never synced the placement");
        }
    };
    synced(1).await;
    h.service.resume_tenant(&owner, &tenant).await.unwrap();
    synced(2).await;
    runner.abort();
    assert_eq!(
        fake.synced(),
        [
            (tenant.clone(), PlacementTarget::Suspended),
            (tenant, PlacementTarget::Active)
        ]
    );
}

/// Through the real tenant database: suspend, then resume, moves the
/// placement row to `suspended` and back to `active`, the write that makes
/// a dynamic server serve it again (intentd-server's
/// `a_suspended_tenant_stays_unclaimed_until_it_is_resumed`). A tenant
/// suspended before its seed ends up seeded, with an active row.
#[tokio::test]
async fn the_store_provisioner_resumes_the_placement() {
    use intent_store::postgres::PlacementStatus::{Active, Suspended};
    let Some(h) = Harness::new().await else {
        return;
    };
    let Some(tenant_db) = common::tenant_db().await else {
        return;
    };
    let store = StoreProvisioner::new(tenant_db.clone());
    let placement = |tenant: String| {
        let tenant_db = tenant_db.clone();
        async move {
            let id = intent_store::postgres::TenantId::new(&tenant).unwrap();
            intent_store::postgres::tenant_placement(&tenant_db, &id)
                .await
                .unwrap()
                .map(|row| row.status)
        }
    };
    let sync = || async {
        h.service
            .sync_placements(&store, &options(), &[], &[])
            .await
            .unwrap()
    };

    let (owner, tenant) = new_tenant(&h).await;
    h.service
        .provision_pending(&store, &options(), &[], &[])
        .await
        .unwrap();
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    sync().await;
    assert_eq!(placement(tenant.clone()).await, Some(Suspended));
    h.service.resume_tenant(&owner, &tenant).await.unwrap();
    assert_eq!(sync().await.synced, std::slice::from_ref(&tenant));
    assert_eq!(placement(tenant.clone()).await, Some(Active));

    // Suspended before its seed: the suspension left a suspended row. The
    // sync runs before the seed here (the loop's order), moves that row to
    // active, and the seed then adds the writer row.
    let (owner2, unseeded) = new_tenant(&h).await;
    h.service.suspend_tenant(&owner2, &unseeded).await.unwrap();
    sync().await;
    assert_eq!(placement(unseeded.clone()).await, Some(Suspended));
    h.service.resume_tenant(&owner2, &unseeded).await.unwrap();
    assert_eq!(sync().await.synced, std::slice::from_ref(&unseeded));
    assert_eq!(placement(unseeded.clone()).await, Some(Active));
    let seeded = h
        .service
        .provision_pending(&store, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(seeded.provisioned, std::slice::from_ref(&unseeded));
    let writers: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tenant_writer WHERE tenant_id = $1")
            .bind(&unseeded)
            .fetch_one(&tenant_db)
            .await
            .unwrap();
    assert_eq!(writers, 1);
    assert_eq!(placement(unseeded.clone()).await, Some(Active));
    assert_eq!(nudges(&h, &unseeded).await, 1);

    // The other order: the seed lands first and keeps the suspended row
    // suspended (no nudge yet); the sync then moves it to active and nudges.
    let (owner3, late) = new_tenant(&h).await;
    h.service.suspend_tenant(&owner3, &late).await.unwrap();
    sync().await;
    h.service.resume_tenant(&owner3, &late).await.unwrap();
    let seeded = h
        .service
        .provision_pending(&store, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(seeded.provisioned, std::slice::from_ref(&late));
    assert_eq!(placement(late.clone()).await, Some(Suspended));
    assert_eq!(nudges(&h, &late).await, 0);
    assert_eq!(sync().await.synced, std::slice::from_ref(&late));
    assert_eq!(placement(late.clone()).await, Some(Active));
    assert_eq!(nudges(&h, &late).await, 1);
}

/// A status change that arrives while the placement is being written waits
/// for the write, then marks the tenant again, so the next pass syncs it.
#[tokio::test]
async fn a_suspension_during_a_sync_marks_the_tenant_again() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    let fake = Fake::default();
    h.service
        .provision_pending(&fake, &options(), &[], &[])
        .await
        .unwrap();
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    let pause = PausePoint::new("placement sync writing");
    let slow = Arc::new(Fake {
        sync_pause: Some(Arc::clone(&pause)),
        ..Fake::default()
    });
    let mut sync = tokio::spawn({
        let (service, slow) = (Arc::clone(&h.service), Arc::clone(&slow));
        async move {
            service
                .sync_placements(slow.as_ref(), &options(), &[], &[])
                .await
        }
    });
    assert!(pause.reached(&mut sync).await.is_none());
    // Suspended again mid-write: it waits for the row the sync holds.
    let again = tokio::spawn({
        let (service, owner, tenant) = (Arc::clone(&h.service), owner.clone(), tenant.clone());
        async move { service.suspend_tenant(&owner, &tenant).await }
    });
    pause.release();
    let pass = sync.await.unwrap().unwrap();
    assert_eq!(pass.synced, std::slice::from_ref(&tenant));
    again.await.unwrap().unwrap();
    assert!(
        placement_pending(&h, &tenant).await,
        "the later change was lost"
    );
    let next = h
        .service
        .sync_placements(&fake, &options(), &[], &[])
        .await
        .unwrap();
    assert_eq!(next.synced, [tenant]);
}

/// A tenant the loop is backing off is left out of a pass.
#[tokio::test]
async fn a_sync_pass_leaves_out_the_tenants_it_is_told_to_skip() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, tenant) = new_tenant(&h).await;
    h.service.suspend_tenant(&owner, &tenant).await.unwrap();
    let fake = Fake::default();
    let pass = h
        .service
        .sync_placements(&fake, &options(), std::slice::from_ref(&tenant), &[])
        .await
        .unwrap();
    assert_eq!(pass, intent_accounts::provisioning::SyncPass::default());
    assert!(fake.synced().is_empty());
    assert!(placement_pending(&h, &tenant).await);
    assert_eq!(
        h.service
            .still_marked(std::slice::from_ref(&tenant))
            .await
            .unwrap(),
        [tenant]
    );
}

/// A full batch of suspended tenants whose placement writes keep failing
/// does not keep a later suspension from syncing: failed tenants back off
/// and go after the others.
#[tokio::test]
async fn placements_that_keep_failing_do_not_starve_a_later_suspension() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (owner, first) = new_tenant(&h).await;
    let org: String = sqlx::query_scalar("SELECT org_id FROM tenant WHERE id = $1")
        .bind(&first)
        .fetch_one(&h.pool)
        .await
        .unwrap();
    let mut failing = vec![first];
    for n in 1..50 {
        let tenant = h
            .service
            .create_tenant(&owner, &org, &format!("Broken {n}"))
            .await
            .unwrap();
        failing.push(tenant.id);
    }
    for tenant in &failing {
        h.service.suspend_tenant(&owner, tenant).await.unwrap();
    }
    // A later tenant whose id sorts after every failing one, so an id-ordered
    // batch of 50 never reaches it on its own.
    let later = "tzzzzzzzzzzzz".to_owned();
    sqlx::query(
        "INSERT INTO tenant (id, org_id, name, status, created_at, placement_pending) \
         VALUES ($1, $2, 'Later', 'suspended', now(), true)",
    )
    .bind(&later)
    .bind(&org)
    .execute(&h.pool)
    .await
    .unwrap();
    let fake = Arc::new(Fake {
        fail_sync: failing.iter().cloned().collect(),
        ..Fake::default()
    });
    let runner = tokio::spawn(run_provisioner(
        Arc::clone(&h.service),
        Arc::clone(&fake) as Arc<dyn TenantProvisioner>,
        options(),
    ));
    tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        async {
            while placement_pending(&h, &later).await {
                // timing-guard: polls the mark until the provisioner clears it.
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .expect("the later suspension never synced behind the failing batch");
    runner.abort();
    assert_eq!(fake.synced(), [(later, PlacementTarget::Suspended)]);
    for tenant in &failing {
        assert!(placement_pending(&h, tenant).await);
    }
}
