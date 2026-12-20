//! Orgs, tenants, tenant membership and tenant tokens (A0 §2, §4, §12
//! A1b). Needs `--features postgres` and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use chrono::TimeDelta;
use common::{profile, sign_in, Harness};
use intent_accounts::{AccountError, OrgRole, Provider, TenantStatus, TokenGrant};
use intent_cloud_auth::{audience_for, TenantRole};

struct People {
    owner: TokenGrant,
    admin: TokenGrant,
    member: TokenGrant,
    outsider: TokenGrant,
}

async fn people(h: &Harness) -> People {
    for (code, subject) in [("o", "1"), ("a", "2"), ("m", "3"), ("x", "4")] {
        h.github
            .add(code, profile(subject, &format!("{subject}@example.com")));
    }
    People {
        owner: sign_in(h, Provider::Github, "o").await,
        admin: sign_in(h, Provider::Github, "a").await,
        member: sign_in(h, Provider::Github, "m").await,
        outsider: sign_in(h, Provider::Github, "x").await,
    }
}

/// Adds `user` to the org directly (invites come later, in A1c).
async fn join(h: &Harness, org: &str, user: &TokenGrant, role: &str) {
    sqlx::query(
        "INSERT INTO org_member (org_id, user_id, role, added_at) VALUES ($1, $2, $3, now())",
    )
    .bind(org)
    .bind(&user.user.id)
    .bind(role)
    .execute(&h.pool)
    .await
    .unwrap();
}

/// An org with owner, admin and member, and one open tenant.
async fn org_with_tenant(h: &Harness, p: &People) -> (String, String) {
    let org = h
        .service
        .create_org(&p.owner.access_token, "Acme")
        .await
        .unwrap();
    assert_eq!(org.role, OrgRole::Owner);
    join(h, &org.id, &p.admin, "admin").await;
    join(h, &org.id, &p.member, "member").await;
    let tenant = h
        .service
        .create_tenant(&p.owner.access_token, &org.id, "Main")
        .await
        .unwrap();
    assert_eq!(tenant.status, TenantStatus::Provisioning);
    assert!(h.service.mark_tenant_provisioned(&tenant.id).await.unwrap());
    (org.id, tenant.id)
}

// ---- A0 §12 A1b red-first tests ----

#[tokio::test]
async fn org_admin_gets_admin_on_every_org_tenant() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, first) = org_with_tenant(&h, &p).await;
    let second = h
        .service
        .create_tenant(&p.admin.access_token, &org, "Second")
        .await
        .unwrap();
    h.service.mark_tenant_provisioned(&second.id).await.unwrap();
    for tenant in [&first, &second.id] {
        for who in [&p.owner, &p.admin] {
            let minted = h
                .service
                .mint_tenant_token(&who.access_token, tenant)
                .await
                .unwrap();
            assert_eq!(minted.tenant.role, TenantRole::Admin);
            let claims = intent_cloud_auth::verify(
                &minted.access_token,
                &h.key_set().await,
                &audience_for(tenant),
                h.clock_now().timestamp(),
            )
            .unwrap();
            assert_eq!(claims.role, TenantRole::Admin);
            assert_eq!(claims.sub, who.user.id);
            assert_eq!(claims.sid, who.session_id);
            assert_eq!(claims.exp - claims.iat, 24 * 3600);
        }
    }
    let listed = h.service.list_tenants(&p.admin.access_token).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().all(|t| t.role == TenantRole::Admin));
    assert!(listed
        .iter()
        .all(|t| t.host == format!("{}.cloud.intentapp.dev", t.id)));
}

#[tokio::test]
async fn non_member_mint_is_forbidden() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (_, tenant) = org_with_tenant(&h, &p).await;
    // Outside the org, and an org member without a tenant membership.
    for who in [&p.outsider, &p.member] {
        assert_eq!(
            h.service
                .mint_tenant_token(&who.access_token, &tenant)
                .await,
            Err(AccountError::Forbidden)
        );
    }
    // An unknown tenant answers the same.
    assert_eq!(
        h.service
            .mint_tenant_token(&p.owner.access_token, "taaaaaaaaaaaa")
            .await,
        Err(AccountError::Forbidden)
    );
    assert!(h
        .service
        .list_tenants(&p.member.access_token)
        .await
        .unwrap()
        .is_empty());
    // A refresh token is no bearer here either.
    assert_eq!(
        h.service
            .mint_tenant_token(&p.owner.refresh_token, &tenant)
            .await,
        Err(AccountError::InvalidToken)
    );
}

#[tokio::test]
async fn kid_rotation_keeps_old_tenant_tokens_valid_for_25_hours() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (_, tenant) = org_with_tenant(&h, &p).await;
    let aud = audience_for(&tenant);
    // Just before the old key retires, mint a 24-hour token with it.
    h.clock.advance(TimeDelta::days(29));
    h.service.rotate_keys().await.unwrap();
    let owner = h.service.refresh(&p.owner.refresh_token).await.unwrap();
    h.clock.advance(TimeDelta::days(1) - TimeDelta::seconds(1));
    // The account token lasts 15 minutes; refresh for a fresh one.
    let owner = h.service.refresh(&owner.refresh_token).await.unwrap();
    let old = h
        .service
        .mint_tenant_token(&owner.access_token, &tenant)
        .await
        .unwrap();
    let old_kid = intent_cloud_auth::token_kid(&old.access_token).unwrap();
    h.clock.advance(TimeDelta::seconds(1));
    assert!(h.service.rotate_keys().await.unwrap().activated.is_some());
    let new = h
        .service
        .mint_tenant_token(&owner.access_token, &tenant)
        .await
        .unwrap();
    assert_ne!(
        intent_cloud_auth::token_kid(&new.access_token).unwrap(),
        old_kid
    );
    // To the end of its life, the old token verifies against the published
    // keys, and rotation keeps the old key that long.
    h.clock.advance(TimeDelta::hours(24));
    h.service.rotate_keys().await.unwrap();
    intent_cloud_auth::verify(
        &old.access_token,
        &h.key_set().await,
        &aud,
        h.clock_now().timestamp(),
    )
    .expect("old token still valid near its expiry");
    h.clock.advance(TimeDelta::hours(1) + TimeDelta::minutes(1));
    assert_eq!(
        h.service.rotate_keys().await.unwrap().deleted,
        vec![old_kid]
    );
}

// ---- membership rules ----

#[tokio::test]
async fn tenant_members_get_their_role_and_lose_it_with_the_org() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, tenant) = org_with_tenant(&h, &p).await;
    // Only org members can join a tenant.
    assert_eq!(
        h.service
            .set_tenant_member(
                &p.owner.access_token,
                &tenant,
                &p.outsider.user.id,
                TenantRole::Member
            )
            .await,
        Err(AccountError::NotFound)
    );
    // A plain member cannot add people.
    assert_eq!(
        h.service
            .set_tenant_member(
                &p.member.access_token,
                &tenant,
                &p.member.user.id,
                TenantRole::Admin
            )
            .await,
        Err(AccountError::Forbidden)
    );
    h.service
        .set_tenant_member(
            &p.admin.access_token,
            &tenant,
            &p.member.user.id,
            TenantRole::Member,
        )
        .await
        .unwrap();
    let first = h
        .service
        .mint_tenant_token(&p.member.access_token, &tenant)
        .await
        .unwrap();
    assert_eq!(first.tenant.role, TenantRole::Member);
    let first_gen = generation(&h, &tenant, &first.access_token).await;
    // A role change bumps the generation the token carries.
    h.service
        .set_tenant_member(
            &p.owner.access_token,
            &tenant,
            &p.member.user.id,
            TenantRole::Admin,
        )
        .await
        .unwrap();
    let second = h
        .service
        .mint_tenant_token(&p.member.access_token, &tenant)
        .await
        .unwrap();
    assert_eq!(second.tenant.role, TenantRole::Admin);
    assert!(generation(&h, &tenant, &second.access_token).await > first_gen);
    let members = h
        .service
        .tenant_members(&p.member.access_token, &tenant)
        .await
        .unwrap();
    assert_eq!(members.len(), 3);
    assert!(members
        .iter()
        .any(|m| m.user_id == p.member.user.id && !m.via_org));
    // Leaving the org ends the tenant membership too.
    h.service
        .remove_org_member(&p.member.access_token, &org, &p.member.user.id)
        .await
        .unwrap();
    assert_eq!(
        h.service
            .mint_tenant_token(&p.member.access_token, &tenant)
            .await,
        Err(AccountError::Forbidden)
    );
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM tenant_member")
        .fetch_one(&h.pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
}

/// The membership generation a tenant token carries.
async fn generation(h: &Harness, tenant: &str, token: &str) -> i64 {
    intent_cloud_auth::verify(
        token,
        &h.key_set().await,
        &audience_for(tenant),
        h.clock_now().timestamp(),
    )
    .unwrap()
    .generation
}

#[tokio::test]
async fn org_roles_keep_an_owner_and_only_owners_touch_owners() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _) = org_with_tenant(&h, &p).await;
    let owner_id = &p.owner.user.id;
    assert_eq!(
        h.service
            .set_org_role(&p.owner.access_token, &org, owner_id, OrgRole::Admin)
            .await,
        Err(AccountError::LastOwner)
    );
    assert_eq!(
        h.service
            .remove_org_member(&p.owner.access_token, &org, owner_id)
            .await,
        Err(AccountError::LastOwner)
    );
    assert_eq!(
        h.service
            .remove_org_member(&p.admin.access_token, &org, owner_id)
            .await,
        Err(AccountError::Forbidden)
    );
    assert_eq!(
        h.service
            .set_org_role(
                &p.admin.access_token,
                &org,
                &p.member.user.id,
                OrgRole::Owner
            )
            .await,
        Err(AccountError::Forbidden)
    );
    assert_eq!(
        h.service
            .set_org_role(
                &p.member.access_token,
                &org,
                &p.member.user.id,
                OrgRole::Admin
            )
            .await,
        Err(AccountError::Forbidden)
    );
    assert_eq!(
        h.service
            .set_org_role(
                &p.owner.access_token,
                &org,
                &p.outsider.user.id,
                OrgRole::Member
            )
            .await,
        Err(AccountError::NotFound)
    );
    // A second owner lets the first step down.
    h.service
        .set_org_role(
            &p.owner.access_token,
            &org,
            &p.admin.user.id,
            OrgRole::Owner,
        )
        .await
        .unwrap();
    h.service
        .set_org_role(&p.owner.access_token, &org, owner_id, OrgRole::Member)
        .await
        .unwrap();
    let orgs = h.service.list_orgs(&p.owner.access_token).await.unwrap();
    assert_eq!(orgs[0].role, OrgRole::Member);
    assert_eq!(
        h.service.org_members(&p.outsider.access_token, &org).await,
        Err(AccountError::Forbidden)
    );
    assert_eq!(
        h.service
            .org_members(&p.member.access_token, &org)
            .await
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn tenants_mint_only_while_active() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let org = h
        .service
        .create_org(&p.owner.access_token, "Acme")
        .await
        .unwrap();
    join(&h, &org.id, &p.admin, "admin").await;
    // Only owners and admins create tenants; names are checked.
    join(&h, &org.id, &p.member, "member").await;
    assert_eq!(
        h.service
            .create_tenant(&p.member.access_token, &org.id, "x")
            .await,
        Err(AccountError::Forbidden)
    );
    assert!(matches!(
        h.service
            .create_tenant(&p.owner.access_token, &org.id, "  ")
            .await,
        Err(AccountError::InvalidRequest(_))
    ));
    let tenant = h
        .service
        .create_tenant(&p.owner.access_token, &org.id, "Main")
        .await
        .unwrap();
    assert!(tenant.id.starts_with('t') && tenant.id.len() == 13);
    assert_eq!(
        h.service
            .mint_tenant_token(&p.owner.access_token, &tenant.id)
            .await,
        Err(AccountError::TenantUnavailable)
    );
    assert!(h.service.mark_tenant_provisioned(&tenant.id).await.unwrap());
    assert!(!h.service.mark_tenant_provisioned(&tenant.id).await.unwrap());
    h.service
        .mint_tenant_token(&p.owner.access_token, &tenant.id)
        .await
        .unwrap();
    let renamed = h
        .service
        .rename_tenant(&p.admin.access_token, &tenant.id, "Renamed")
        .await
        .unwrap();
    assert_eq!(renamed.name, "Renamed");
    assert_eq!(
        h.service
            .suspend_tenant(&p.member.access_token, &tenant.id)
            .await,
        Err(AccountError::Forbidden)
    );
    h.service
        .suspend_tenant(&p.admin.access_token, &tenant.id)
        .await
        .unwrap();
    assert_eq!(
        h.service
            .mint_tenant_token(&p.owner.access_token, &tenant.id)
            .await,
        Err(AccountError::TenantUnavailable)
    );
    // A suspended tenant cannot be reopened by the provisioner.
    assert!(!h.service.mark_tenant_provisioned(&tenant.id).await.unwrap());
}

#[tokio::test]
async fn disabled_user_cannot_mint() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (_, tenant) = org_with_tenant(&h, &p).await;
    h.service.disable_user(&p.admin.user.id).await.unwrap();
    assert_eq!(
        h.service
            .mint_tenant_token(&p.admin.access_token, &tenant)
            .await,
        Err(AccountError::AccountDisabled)
    );
}

/// A removal racing a mint: the mint either sees the member (and then its
/// token predates the removal's generation) or is refused. Never a token
/// for the removed member carrying the post-removal generation.
#[tokio::test]
async fn concurrent_removal_and_mint_never_mint_after_the_removal() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (_, tenant) = org_with_tenant(&h, &p).await;
    for _ in 0..10 {
        h.service
            .set_tenant_member(
                &p.owner.access_token,
                &tenant,
                &p.member.user.id,
                TenantRole::Member,
            )
            .await
            .unwrap();
        let (mint, remove) = tokio::join!(
            h.service.mint_tenant_token(&p.member.access_token, &tenant),
            h.service
                .remove_tenant_member(&p.owner.access_token, &tenant, &p.member.user.id),
        );
        remove.unwrap();
        let after: i64 = sqlx::query_scalar("SELECT member_generation FROM tenant WHERE id = $1")
            .bind(&tenant)
            .fetch_one(&h.pool)
            .await
            .unwrap();
        match mint {
            Ok(minted) => {
                let claims = intent_cloud_auth::verify(
                    &minted.access_token,
                    &h.key_set().await,
                    &audience_for(&tenant),
                    h.clock_now().timestamp(),
                )
                .unwrap();
                assert!(claims.generation < after);
            }
            Err(error) => assert_eq!(error, AccountError::Forbidden),
        }
    }
}
