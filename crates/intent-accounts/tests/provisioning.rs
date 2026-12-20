//! Tenant provisioning (A0 §2 "Tenant creation"): a new tenant starts in
//! `provisioning`; the provisioner seeds it in the tenant database, then
//! marks it `active` and queues one `intent.tenant.provisioned` nudge in the
//! same transaction. A failed or repeated provision is retried safely.
//! Needs `--features postgres` and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use common::{profile, sign_in, Harness};
use intent_accounts::provisioning::{
    StoreProvisioner, TenantProvisioner, TENANT_PROVISIONED_SUBJECT,
};
use intent_accounts::{BoxFuture, Provider, TenantStatus};

/// Records calls; fails the first `fail_first` of them.
#[derive(Default)]
struct Fake {
    calls: AtomicUsize,
    fail_first: usize,
}

impl TenantProvisioner for Fake {
    fn provision<'a>(&'a self, _tenant_id: &'a str) -> BoxFuture<'a, Result<(), String>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        let fail = n < self.fail_first;
        Box::pin(async move {
            if fail {
                Err("tenant database unavailable".to_owned())
            } else {
                Ok(())
            }
        })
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
    let pass = h.service.provision_pending(&fake).await.unwrap();
    assert_eq!((pass.provisioned, pass.failed), (1, 0));
    assert_eq!(status(&h, &tenant).await, "active");
    assert_eq!(nudges(&h, &tenant).await, 1);
    // Nothing left to do.
    let again = h.service.provision_pending(&fake).await.unwrap();
    assert_eq!((again.provisioned, again.failed), (0, 0));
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
    let pass = h.service.provision_pending(&fake).await.unwrap();
    assert_eq!((pass.provisioned, pass.failed), (0, 1));
    assert_eq!(status(&h, &tenant).await, "provisioning");
    assert_eq!(nudges(&h, &tenant).await, 0);
    // No tokens for a tenant that is not provisioned.
    assert!(h.service.mint_tenant_token(&owner, &tenant).await.is_err());

    let pass = h.service.provision_pending(&fake).await.unwrap();
    assert_eq!((pass.provisioned, pass.failed), (1, 0));
    assert_eq!(status(&h, &tenant).await, "active");
    assert_eq!(nudges(&h, &tenant).await, 1);
    assert!(h.service.mint_tenant_token(&owner, &tenant).await.is_ok());
}

#[tokio::test]
async fn concurrent_provisioners_announce_a_tenant_once() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let (_, tenant) = new_tenant(&h).await;
    let (first, second) = (Fake::default(), Fake::default());
    let (one, other) = tokio::join!(
        h.service.provision_pending(&first),
        h.service.provision_pending(&second)
    );
    assert_eq!(one.unwrap().provisioned + other.unwrap().provisioned, 1);
    assert_eq!(status(&h, &tenant).await, "active");
    assert_eq!(nudges(&h, &tenant).await, 1);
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
    let pass = h.service.provision_pending(&store).await.unwrap();
    assert_eq!((pass.provisioned, pass.failed), (1, 0));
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
    let runner = tokio::spawn(intent_accounts::provisioning::run_provisioner(
        Arc::clone(&h.service),
        Arc::clone(&fake) as Arc<dyn TenantProvisioner>,
    ));
    // Its first pass activates the first tenant; it then idles for a
    // minute unless something wakes it.
    wait_active(&h, &first).await;
    let second = create("Second").await;
    wait_active(&h, &second).await;
    runner.abort();
}

async fn wait_active(h: &Harness, tenant: &str) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        async {
            while status(h, tenant).await != "active" {
                // timing-guard: polls the tenant row until the provisioner activates it.
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("the provisioner never activated {tenant}"));
}
