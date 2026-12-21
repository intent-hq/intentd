//! Revocations and the outbox that publishes them on NATS (A0 §3.5, §7,
//! §12 A1b). Needs `--features postgres` and Postgres (see common); the
//! NATS tests also need `nats-server` (skipped without one, as in
//! `intentd_test_support::nats`).

#![cfg(feature = "postgres")]

mod common;

use std::sync::Arc;

use chrono::TimeDelta;
use common::{profile, sign_in, wait_for_lock_waiters, Harness};
use futures_util::StreamExt as _;
use intent_accounts::revocations::{RevocationEvent, REVOCATIONS_SUBJECT, REVOCATION_ORDER_LOCK};
use intent_accounts::{AccountError, OrgRole, Provider, TokenGrant};
use intent_cloud_auth::{audience_for, TenantRole};
use intentd_test_support::nats::{FaultProxy, NatsServer};
use intentd_test_support::test_timeout;

async fn user(h: &Harness, code: &str) -> TokenGrant {
    h.github
        .add(code, profile(code, &format!("{code}@example.com")));
    sign_in(h, Provider::Github, code).await
}

/// Every revocation so far, oldest first.
async fn all(h: &Harness) -> Vec<RevocationEvent> {
    h.service.revocations_after(0, 1000).await.unwrap()
}

/// What a revocation names, without its id and time.
fn scope(event: &RevocationEvent) -> (Option<&str>, Option<&str>, Option<&str>) {
    (
        event.user.as_deref(),
        event.tenant.as_deref(),
        event.sid.as_deref(),
    )
}

/// An org owned by `owner` with `member` in it (role `member`) and one open
/// tenant.
async fn org_and_tenant(h: &Harness, owner: &TokenGrant, member: &TokenGrant) -> (String, String) {
    let org = h
        .service
        .create_org(&owner.access_token, "Acme")
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO org_member (org_id, user_id, role, added_at) VALUES ($1, $2, 'member', now())",
    )
    .bind(&org.id)
    .bind(&member.user.id)
    .execute(&h.pool)
    .await
    .unwrap();
    let tenant = h
        .service
        .create_tenant(&owner.access_token, &org.id, "Main")
        .await
        .unwrap();
    assert!(h.service.mark_tenant_provisioned(&tenant.id).await.unwrap());
    (org.id, tenant.id)
}

// ---- A0 §12 A1b red-first tests ----

#[tokio::test]
async fn disabling_a_user_writes_a_user_wide_revocation() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let alice = user(&h, "alice").await;
    h.service.disable_user(&alice.user.id).await.unwrap();
    let events = all(&h).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(
        scope(&events[0]),
        (Some(alice.user.id.as_str()), None, None)
    );
    assert!(events[0].not_before >= h.clock_now().timestamp());
}

#[tokio::test]
async fn sign_out_and_refresh_reuse_revoke_the_session() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let alice = user(&h, "alice").await;
    h.service.logout(&alice.access_token).await.unwrap();
    let bob = user(&h, "bob").await;
    h.service.refresh(&bob.refresh_token).await.unwrap();
    assert_eq!(
        h.service.refresh(&bob.refresh_token).await.map(|_| ()),
        Err(AccountError::RefreshReused)
    );
    let scopes: Vec<_> = all(&h)
        .await
        .iter()
        .map(|e| scope(e).2.map(str::to_owned))
        .collect();
    assert_eq!(
        scopes,
        vec![Some(alice.session_id.clone()), Some(bob.session_id.clone())]
    );
}

#[tokio::test]
async fn membership_changes_revoke_the_user_on_each_tenant_they_change() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let owner = user(&h, "owner").await;
    let member = user(&h, "member").await;
    let (org, tenant) = org_and_tenant(&h, &owner, &member).await;
    let m = member.user.id.as_str();
    let s = &h.service;
    // Joining a tenant revokes nothing: no token had access before.
    s.set_tenant_member(&owner.access_token, &tenant, m, TenantRole::Member)
        .await
        .unwrap();
    assert!(all(&h).await.is_empty());
    // Setting the same role again changes nothing.
    s.set_tenant_member(&owner.access_token, &tenant, m, TenantRole::Member)
        .await
        .unwrap();
    assert!(all(&h).await.is_empty());
    // A role change, a removal, an org role change and an org removal each
    // revoke the user's tokens for the tenant.
    s.set_tenant_member(&owner.access_token, &tenant, m, TenantRole::Admin)
        .await
        .unwrap();
    s.remove_tenant_member(&owner.access_token, &tenant, m)
        .await
        .unwrap();
    s.set_org_role(&owner.access_token, &org, m, OrgRole::Admin)
        .await
        .unwrap();
    s.remove_org_member(&owner.access_token, &org, m)
        .await
        .unwrap();
    // Suspending the tenant revokes everyone's tokens for it.
    s.suspend_tenant(&owner.access_token, &tenant)
        .await
        .unwrap();
    let events = all(&h).await;
    let scopes: Vec<_> = events.iter().map(scope).collect();
    let t = tenant.as_str();
    assert_eq!(
        scopes,
        vec![
            (Some(m), Some(t), None),
            (Some(m), Some(t), None),
            (Some(m), Some(t), None),
            (Some(m), Some(t), None),
            (None, Some(t), None),
        ]
    );
    let reasons: Vec<_> = events.iter().map(|e| e.reason.as_str()).collect();
    assert_eq!(
        reasons,
        [
            "tenant-role-changed",
            "tenant-member-removed",
            "org-role-changed",
            "org-member-removed",
            "tenant-suspended"
        ]
    );
}

#[tokio::test]
async fn the_catch_up_cursor_returns_later_revocations_in_order() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let mut users = Vec::new();
    for code in ["a", "b", "c", "d"] {
        users.push(user(&h, code).await);
    }
    for u in &users {
        h.service.disable_user(&u.user.id).await.unwrap();
    }
    let events = all(&h).await;
    assert_eq!(events.len(), 4);
    assert!(events.windows(2).all(|w| w[0].id < w[1].id));
    let after = h
        .service
        .revocations_after(events[1].id, 1000)
        .await
        .unwrap();
    assert_eq!(after, events[2..].to_vec());
    let page = h.service.revocations_after(0, 2).await.unwrap();
    assert_eq!(page, events[..2].to_vec());
    assert!(h
        .service
        .revocations_after(events[3].id, 1000)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_token_minted_earlier_in_the_same_second_is_still_revoked() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let owner = user(&h, "owner").await;
    let member = user(&h, "member").await;
    let (_org, tenant) = org_and_tenant(&h, &owner, &member).await;
    h.service
        .set_tenant_member(
            &owner.access_token,
            &tenant,
            &member.user.id,
            TenantRole::Member,
        )
        .await
        .unwrap();
    // Tokens carry whole seconds: mint at .3 s, revoke at .6 s.
    h.clock.advance(TimeDelta::milliseconds(300));
    let minted = h
        .service
        .mint_tenant_token(&member.access_token, &tenant)
        .await
        .unwrap();
    h.clock.advance(TimeDelta::milliseconds(300));
    h.service
        .remove_tenant_member(&owner.access_token, &tenant, &member.user.id)
        .await
        .unwrap();
    let iat = intent_cloud_auth::verify(
        &minted.access_token,
        &h.key_set().await,
        intent_cloud_auth::DEFAULT_ISSUER,
        &audience_for(&tenant),
        h.clock_now().timestamp(),
    )
    .unwrap()
    .iat;
    let events = all(&h).await;
    assert_eq!(events.len(), 1);
    assert!(
        iat < events[0].not_before,
        "iat {iat} is not before not_before {}",
        events[0].not_before
    );
}

#[tokio::test]
async fn the_outbox_publishes_after_a_nats_outage() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let watcher = async_nats::connect(server.url()).await.unwrap();
    let mut feed = watcher.subscribe(REVOCATIONS_SUBJECT).await.unwrap();
    watcher.flush().await.unwrap();
    let publisher_client = async_nats::ConnectOptions::new()
        .retry_on_initial_connect()
        .connect(proxy.url())
        .await
        .unwrap();
    let publisher = tokio::spawn(intent_accounts::revocations::run_outbox_publisher(
        Arc::clone(&h.service),
        publisher_client,
    ));

    // NATS goes away; revocations keep being written.
    proxy.set_down(true);
    proxy.cut();
    let alice = user(&h, "alice").await;
    let bob = user(&h, "bob").await;
    h.service.disable_user(&alice.user.id).await.unwrap();
    h.service.disable_user(&bob.user.id).await.unwrap();
    let written = all(&h).await;
    assert_eq!(written.len(), 2);

    // NATS comes back: both arrive, in order, without another write.
    proxy.set_down(false);
    let mut received = Vec::new();
    while received.len() < 2 {
        let message = tokio::time::timeout(
            test_timeout(std::time::Duration::from_secs(30)),
            feed.next(),
        )
        .await
        .expect("a revocation published after the outage")
        .expect("the subscription stays open");
        let event: RevocationEvent = serde_json::from_slice(&message.payload).unwrap();
        // At least once: a repeat of an id already seen is dropped.
        if received
            .last()
            .is_none_or(|last: &RevocationEvent| last.id < event.id)
        {
            received.push(event);
        }
    }
    assert_eq!(received, written);
    publisher.abort();
}

/// Unpublished outbox rows.
async fn unpublished(h: &Harness) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM outbox WHERE published_at IS NULL")
        .fetch_one(&h.pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_batch_is_marked_published_only_once_nats_has_it() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let Some(server) = NatsServer::start().await else {
        return;
    };
    let proxy = FaultProxy::start(server.addr()).await;
    let watcher = async_nats::connect(server.url()).await.unwrap();
    let mut feed = watcher.subscribe(REVOCATIONS_SUBJECT).await.unwrap();
    watcher.flush().await.unwrap();
    let client = async_nats::ConnectOptions::new()
        .retry_on_initial_connect()
        .connect(proxy.url())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let alice = user(&h, "alice").await;
    h.service.disable_user(&alice.user.id).await.unwrap();

    // The connection is up but nothing gets through: the bytes reach the
    // socket, and then the connection dies. The pass must not count them.
    proxy.pause();
    let pass = h
        .service
        .publish_outbox_within(&client, std::time::Duration::from_millis(300))
        .await;
    assert!(
        pass.is_err(),
        "a pass NATS never acknowledged succeeded: {pass:?}"
    );
    assert_eq!(unpublished(&h).await, 1);
    proxy.cut();
    proxy.resume();

    // After the reconnect the row goes out and only then is marked.
    let publisher = tokio::spawn(intent_accounts::revocations::run_outbox_publisher(
        Arc::clone(&h.service),
        client,
    ));
    let message = tokio::time::timeout(
        test_timeout(std::time::Duration::from_secs(30)),
        feed.next(),
    )
    .await
    .expect("the revocation after the reconnect")
    .expect("the subscription stays open");
    let event: RevocationEvent = serde_json::from_slice(&message.payload).unwrap();
    assert_eq!(event, all(&h).await[0]);
    publisher.abort();
}

#[tokio::test]
async fn revocations_commit_in_id_order() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let alice = user(&h, "alice").await;
    // Another transaction is between taking its revocation id and
    // committing: a later revocation must wait, or a consumer's cursor
    // could pass the earlier id before it is visible.
    let mut holder = h.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(REVOCATION_ORDER_LOCK)
        .execute(&mut *holder)
        .await
        .unwrap();
    let service = Arc::clone(&h.service);
    let id = alice.user.id.clone();
    let disable = tokio::spawn(async move { service.disable_user(&id).await });
    wait_for_lock_waiters(&h.pool, 1).await;
    assert!(all(&h).await.is_empty());
    holder.rollback().await.unwrap();
    disable.await.unwrap().unwrap();
    assert_eq!(all(&h).await.len(), 1);
}

#[tokio::test]
async fn not_before_is_taken_after_the_locks_a_mint_holds() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let owner = user(&h, "owner").await;
    let member = user(&h, "member").await;
    let (_org, tenant) = org_and_tenant(&h, &owner, &member).await;
    h.service
        .set_tenant_member(
            &owner.access_token,
            &tenant,
            &member.user.id,
            TenantRole::Member,
        )
        .await
        .unwrap();
    // A mint holds the tenant and user rows shared while it signs; hold
    // them the same way, and let the clock move on while the role change
    // and the disable wait.
    for (table, hold, id) in [
        (
            "tenant",
            "SELECT 1 FROM tenant WHERE id = $1 FOR SHARE",
            tenant.clone(),
        ),
        (
            "account_user",
            "SELECT 1 FROM account_user WHERE id = $1 FOR SHARE",
            member.user.id.clone(),
        ),
    ] {
        let mut minting = h.pool.begin().await.unwrap();
        sqlx::query(hold)
            .bind(&id)
            .execute(&mut *minting)
            .await
            .unwrap();
        let service = Arc::clone(&h.service);
        let (token, tenant_id, user_id) = (
            owner.access_token.clone(),
            tenant.clone(),
            member.user.id.clone(),
        );
        let change = tokio::spawn(async move {
            if table == "tenant" {
                service
                    .set_tenant_member(&token, &tenant_id, &user_id, TenantRole::Admin)
                    .await
            } else {
                service.disable_user(&user_id).await
            }
        });
        wait_for_lock_waiters(&h.pool, 1).await;
        h.clock.advance(TimeDelta::milliseconds(1500));
        // A token minted now, under the shared lock, has this `iat`.
        let iat = h.clock_now().timestamp();
        minting.commit().await.unwrap();
        change.await.unwrap().unwrap();
        let last = all(&h).await.pop().unwrap();
        assert!(
            iat < last.not_before,
            "{table}: a token minted at {iat} while the change waited escapes not_before {}",
            last.not_before
        );
    }
}
