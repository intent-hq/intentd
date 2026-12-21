//! Org and tenant invites (A0 §2, §12 A1c). Needs `--features postgres`
//! and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use chrono::TimeDelta;
use common::{profile, sign_in, wait_for_lock_waiters, Harness};
use intent_accounts::invites::MAX_PENDING_INVITES;
use intent_accounts::{AccountError, InviteTenant, NewInvite, OrgRole, Provider, TokenGrant};
use intent_cloud_auth::TenantRole;

struct People {
    owner: TokenGrant,
    member: TokenGrant,
    joiner: TokenGrant,
    other: TokenGrant,
}

async fn people(h: &Harness) -> People {
    for (code, subject) in [("o", "1"), ("m", "2"), ("j", "3"), ("x", "4")] {
        h.github
            .add(code, profile(subject, &format!("{subject}@example.com")));
    }
    People {
        owner: sign_in(h, Provider::Github, "o").await,
        member: sign_in(h, Provider::Github, "m").await,
        joiner: sign_in(h, Provider::Github, "j").await,
        other: sign_in(h, Provider::Github, "x").await,
    }
}

/// An org owned by `p.owner` with two open tenants; `p.member` is a plain
/// org member.
async fn org(h: &Harness, p: &People) -> (String, String, String) {
    let org = h
        .service
        .create_org(&p.owner.access_token, "Acme")
        .await
        .unwrap();
    let mut tenants = Vec::new();
    for name in ["Main", "Side"] {
        let tenant = h
            .service
            .create_tenant(&p.owner.access_token, &org.id, name)
            .await
            .unwrap();
        assert!(h.service.mark_tenant_provisioned(&tenant.id).await.unwrap());
        tenants.push(tenant.id);
    }
    let code = invite(h, &p.owner, &org.id, OrgRole::Member, &[]).await;
    h.service
        .accept_invite(&p.member.access_token, &code)
        .await
        .unwrap();
    let side = tenants.pop().unwrap();
    let main = tenants.pop().unwrap();
    (org.id, main, side)
}

fn new_invite(role: OrgRole, tenants: &[(&str, TenantRole)]) -> NewInvite {
    NewInvite {
        role,
        tenants: tenants
            .iter()
            .map(|(tenant_id, role)| InviteTenant {
                tenant_id: (*tenant_id).to_owned(),
                role: *role,
            })
            .collect(),
        expires_in_days: None,
    }
}

/// Creates an invite that must succeed; its code.
async fn invite(
    h: &Harness,
    by: &TokenGrant,
    org: &str,
    role: OrgRole,
    tenants: &[(&str, TenantRole)],
) -> String {
    h.service
        .create_invite(&by.access_token, org, new_invite(role, tenants))
        .await
        .unwrap()
        .code
}

/// `who`'s org role, read from the database.
async fn org_role_of(h: &Harness, org: &str, who: &TokenGrant) -> Option<OrgRole> {
    let role: Option<String> =
        sqlx::query_scalar("SELECT role FROM org_member WHERE org_id = $1 AND user_id = $2")
            .bind(org)
            .bind(&who.user.id)
            .fetch_optional(&h.pool)
            .await
            .unwrap();
    role.map(|r| serde_json::from_value(serde_json::Value::String(r)).unwrap())
}

// ---- A0 §12 A1c red-first tests ----

#[tokio::test]
async fn accept_adds_the_user_with_the_invited_role() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, main, side) = org(&h, &p).await;
    let before = tenant_generation(&h, &main).await;
    let code = invite(
        &h,
        &p.owner,
        &org,
        OrgRole::Member,
        &[(&main, TenantRole::Member), (&side, TenantRole::Admin)],
    )
    .await;
    assert!(code.starts_with("iinv_"), "{code}");

    let accepted = h
        .service
        .accept_invite(&p.joiner.access_token, &code)
        .await
        .unwrap();
    assert_eq!(accepted.org.id, org);
    assert_eq!(accepted.org.role, OrgRole::Member);
    let mut roles: Vec<(String, TenantRole)> = accepted
        .tenants
        .iter()
        .map(|t| (t.id.clone(), t.role))
        .collect();
    roles.sort_by(|a, b| a.0.cmp(&b.0));
    let mut expected = vec![
        (main.clone(), TenantRole::Member),
        (side.clone(), TenantRole::Admin),
    ];
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(roles, expected);

    // The membership is real: listed, mintable with that role, and the
    // tenant generation moved so servers re-read their member lists.
    assert_eq!(
        org_role_of(&h, &org, &p.joiner).await,
        Some(OrgRole::Member)
    );
    let minted = h
        .service
        .mint_tenant_token(&p.joiner.access_token, &main)
        .await
        .unwrap();
    assert_eq!(minted.tenant.role, TenantRole::Member);
    let minted = h
        .service
        .mint_tenant_token(&p.joiner.access_token, &side)
        .await
        .unwrap();
    assert_eq!(minted.tenant.role, TenantRole::Admin);
    let after = tenant_generation(&h, &main).await;
    assert!(after > before, "{before} -> {after}");
    let row_generation: i64 = sqlx::query_scalar(
        "SELECT generation FROM tenant_member WHERE tenant_id = $1 AND user_id = $2",
    )
    .bind(&main)
    .bind(&p.joiner.user.id)
    .fetch_one(&h.pool)
    .await
    .unwrap();
    assert_eq!(row_generation, after);
    let listed = h
        .service
        .internal_tenant_members(&main)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(listed.tenant.generation, after);
    assert!(listed.members.iter().any(|m| m.user == p.joiner.user.id));

    // An admin invite makes an org admin: admin on every tenant, with no
    // tenant rows of its own.
    let code = invite(&h, &p.owner, &org, OrgRole::Admin, &[]).await;
    let accepted = h
        .service
        .accept_invite(&p.other.access_token, &code)
        .await
        .unwrap();
    assert_eq!(accepted.org.role, OrgRole::Admin);
    assert_eq!(accepted.tenants.len(), 2);
    assert!(accepted.tenants.iter().all(|t| t.role == TenantRole::Admin));
}

#[tokio::test]
async fn a_member_invite_without_tenants_opens_no_tenant() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, main, _) = org(&h, &p).await;
    let code = invite(&h, &p.owner, &org, OrgRole::Member, &[]).await;
    let accepted = h
        .service
        .accept_invite(&p.joiner.access_token, &code)
        .await
        .unwrap();
    assert!(accepted.tenants.is_empty());
    assert_eq!(
        h.service
            .mint_tenant_token(&p.joiner.access_token, &main)
            .await
            .unwrap_err(),
        AccountError::Forbidden
    );
}

#[tokio::test]
async fn used_code_is_refused() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, main, _) = org(&h, &p).await;
    let code = invite(
        &h,
        &p.owner,
        &org,
        OrgRole::Member,
        &[(&main, TenantRole::Member)],
    )
    .await;
    h.service
        .accept_invite(&p.joiner.access_token, &code)
        .await
        .unwrap();
    // Neither someone else nor the same user can use it again.
    for who in [&p.other, &p.joiner] {
        assert_eq!(
            h.service
                .accept_invite(&who.access_token, &code)
                .await
                .unwrap_err(),
            AccountError::InviteInvalid
        );
    }
    assert_eq!(org_role_of(&h, &org, &p.other).await, None);
    // A used invite is no longer pending.
    let pending = h
        .service
        .list_invites(&p.owner.access_token, &org)
        .await
        .unwrap();
    assert!(pending.is_empty(), "{pending:?}");
}

#[tokio::test]
async fn expired_code_is_refused() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _, _) = org(&h, &p).await;
    let mut request = new_invite(OrgRole::Member, &[]);
    request.expires_in_days = Some(2);
    let created = h
        .service
        .create_invite(&p.owner.access_token, &org, request)
        .await
        .unwrap();
    assert_eq!(
        created.invite.expires_at,
        h.clock_now() + TimeDelta::days(2)
    );
    let default = h
        .service
        .create_invite(
            &p.owner.access_token,
            &org,
            new_invite(OrgRole::Member, &[]),
        )
        .await
        .unwrap();
    assert_eq!(
        default.invite.expires_at,
        h.clock_now() + TimeDelta::days(7)
    );
    h.clock.advance(TimeDelta::days(2));
    // Account access tokens last minutes: sign in again after the jump.
    let joiner = sign_in(&h, Provider::Github, "j").await;
    let owner = sign_in(&h, Provider::Github, "o").await;
    assert_eq!(
        h.service
            .accept_invite(&joiner.access_token, &created.code)
            .await
            .unwrap_err(),
        AccountError::InviteInvalid
    );
    assert_eq!(org_role_of(&h, &org, &p.joiner).await, None);
    // Expired invites are not pending; the other one still is.
    let pending = h
        .service
        .list_invites(&owner.access_token, &org)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, default.invite.id);
}

#[tokio::test]
async fn revoked_unknown_and_deleted_org_codes_are_refused() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _, _) = org(&h, &p).await;
    let created = h
        .service
        .create_invite(
            &p.owner.access_token,
            &org,
            new_invite(OrgRole::Member, &[]),
        )
        .await
        .unwrap();
    h.service
        .revoke_invite(&p.owner.access_token, &org, &created.invite.id)
        .await
        .unwrap();
    // Revoking again: it is no longer pending.
    assert_eq!(
        h.service
            .revoke_invite(&p.owner.access_token, &org, &created.invite.id)
            .await
            .unwrap_err(),
        AccountError::NotFound
    );
    for code in [created.code.as_str(), "iinv_nope", ""] {
        assert_eq!(
            h.service
                .accept_invite(&p.joiner.access_token, code)
                .await
                .unwrap_err(),
            AccountError::InviteInvalid,
            "{code:?}"
        );
    }
    let live = invite(&h, &p.owner, &org, OrgRole::Member, &[]).await;
    sqlx::query("UPDATE org SET status = 'deleted' WHERE id = $1")
        .bind(&org)
        .execute(&h.pool)
        .await
        .unwrap();
    assert_eq!(
        h.service
            .accept_invite(&p.joiner.access_token, &live)
            .await
            .unwrap_err(),
        AccountError::InviteInvalid
    );
}

#[tokio::test]
async fn only_org_owners_and_admins_manage_invites() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _, _) = org(&h, &p).await;
    let created = h
        .service
        .create_invite(
            &p.owner.access_token,
            &org,
            new_invite(OrgRole::Member, &[]),
        )
        .await
        .unwrap();
    for who in [&p.member, &p.other] {
        assert_eq!(
            h.service
                .create_invite(&who.access_token, &org, new_invite(OrgRole::Member, &[]))
                .await
                .unwrap_err(),
            AccountError::Forbidden
        );
        assert_eq!(
            h.service
                .list_invites(&who.access_token, &org)
                .await
                .unwrap_err(),
            AccountError::Forbidden
        );
        assert_eq!(
            h.service
                .revoke_invite(&who.access_token, &org, &created.invite.id)
                .await
                .unwrap_err(),
            AccountError::Forbidden
        );
    }
    // An org admin can.
    let code = invite(&h, &p.owner, &org, OrgRole::Admin, &[]).await;
    h.service
        .accept_invite(&p.joiner.access_token, &code)
        .await
        .unwrap();
    let listed = h
        .service
        .list_invites(&p.joiner.access_token, &org)
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, created.invite.id);
    assert_eq!(listed[0].created_by, p.owner.user.id);
    h.service
        .revoke_invite(&p.joiner.access_token, &org, &created.invite.id)
        .await
        .unwrap();
}

#[tokio::test]
async fn invite_requests_are_checked() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, main, _) = org(&h, &p).await;
    let other_org = h
        .service
        .create_org(&p.other.access_token, "Other")
        .await
        .unwrap();
    let foreign = h
        .service
        .create_tenant(&p.other.access_token, &other_org.id, "Theirs")
        .await
        .unwrap();
    let bad = [
        // Ownership is granted after joining, never by a code.
        new_invite(OrgRole::Owner, &[]),
        // Org admins already administer every tenant.
        new_invite(OrgRole::Admin, &[(&main, TenantRole::Member)]),
        new_invite(OrgRole::Member, &[(&foreign.id, TenantRole::Member)]),
        new_invite(OrgRole::Member, &[("tzzzzzzzzzzzz", TenantRole::Member)]),
        new_invite(
            OrgRole::Member,
            &[(&main, TenantRole::Member), (&main, TenantRole::Admin)],
        ),
        NewInvite {
            expires_in_days: Some(0),
            ..new_invite(OrgRole::Member, &[])
        },
        NewInvite {
            expires_in_days: Some(31),
            ..new_invite(OrgRole::Member, &[])
        },
    ];
    for request in bad {
        let shown = format!("{request:?}");
        let error = h
            .service
            .create_invite(&p.owner.access_token, &org, request)
            .await
            .unwrap_err();
        assert!(
            matches!(error, AccountError::InvalidRequest(_)),
            "{shown}: {error:?}"
        );
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM org_invite WHERE org_id = $1")
        .bind(&org)
        .fetch_one(&h.pool)
        .await
        .unwrap();
    // Only the setup's (used) invite.
    assert_eq!(count, 1);
}

#[tokio::test]
async fn an_existing_member_is_refused_and_the_code_stays_usable() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _, _) = org(&h, &p).await;
    let code = invite(&h, &p.owner, &org, OrgRole::Admin, &[]).await;
    assert_eq!(
        h.service
            .accept_invite(&p.member.access_token, &code)
            .await
            .unwrap_err(),
        AccountError::AlreadyMember
    );
    // The member's role did not change, and the invite is unused.
    assert_eq!(
        org_role_of(&h, &org, &p.member).await,
        Some(OrgRole::Member)
    );
    h.service
        .accept_invite(&p.joiner.access_token, &code)
        .await
        .unwrap();
}

#[tokio::test]
async fn codes_are_stored_hashed_and_never_listed() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _, _) = org(&h, &p).await;
    let created = h
        .service
        .create_invite(
            &p.owner.access_token,
            &org,
            new_invite(OrgRole::Member, &[]),
        )
        .await
        .unwrap();
    let stored: Vec<u8> = sqlx::query_scalar("SELECT code_hash FROM org_invite WHERE id = $1")
        .bind(&created.invite.id)
        .fetch_one(&h.pool)
        .await
        .unwrap();
    assert_eq!(stored, intent_accounts::ids::hash_secret(&created.code));
    let listed = h
        .service
        .list_invites(&p.owner.access_token, &org)
        .await
        .unwrap();
    let json = serde_json::to_string(&listed).unwrap();
    assert!(!json.contains(&created.code), "{json}");
}

#[tokio::test]
async fn two_users_racing_for_one_code_admit_exactly_one() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, main, _) = org(&h, &p).await;
    let code = invite(
        &h,
        &p.owner,
        &org,
        OrgRole::Member,
        &[(&main, TenantRole::Member)],
    )
    .await;
    let (a, b) = tokio::join!(
        h.service.accept_invite(&p.joiner.access_token, &code),
        h.service.accept_invite(&p.other.access_token, &code),
    );
    let outcomes = [a.is_ok(), b.is_ok()];
    assert_eq!(outcomes.iter().filter(|ok| **ok).count(), 1, "{a:?} {b:?}");
    for failed in [a, b].into_iter().filter_map(Result::err) {
        assert_eq!(failed, AccountError::InviteInvalid);
    }
    let members: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM org_member WHERE org_id = $1 AND user_id IN ($2, $3)",
    )
    .bind(&org)
    .bind(&p.joiner.user.id)
    .bind(&p.other.user.id)
    .fetch_one(&h.pool)
    .await
    .unwrap();
    assert_eq!(members, 1);
}

#[tokio::test]
async fn a_deleted_tenant_in_an_invite_is_skipped() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, main, side) = org(&h, &p).await;
    let code = invite(
        &h,
        &p.owner,
        &org,
        OrgRole::Member,
        &[(&main, TenantRole::Member), (&side, TenantRole::Member)],
    )
    .await;
    sqlx::query("UPDATE tenant SET status = 'deleted' WHERE id = $1")
        .bind(&side)
        .execute(&h.pool)
        .await
        .unwrap();
    let accepted = h
        .service
        .accept_invite(&p.joiner.access_token, &code)
        .await
        .unwrap();
    let ids: Vec<&str> = accepted.tenants.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, [main.as_str()]);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM tenant_member WHERE user_id = $1")
        .bind(&p.joiner.user.id)
        .fetch_one(&h.pool)
        .await
        .unwrap();
    assert_eq!(rows, 1);
}

#[tokio::test]
async fn a_disabled_user_cannot_accept() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _, _) = org(&h, &p).await;
    let code = invite(&h, &p.owner, &org, OrgRole::Member, &[]).await;
    h.service.disable_user(&p.joiner.user.id).await.unwrap();
    assert_eq!(
        h.service
            .accept_invite(&p.joiner.access_token, &code)
            .await
            .unwrap_err(),
        AccountError::AccountDisabled
    );
}

/// The tenant's current `member_generation`.
async fn tenant_generation(h: &Harness, tenant: &str) -> i64 {
    sqlx::query_scalar("SELECT member_generation FROM tenant WHERE id = $1")
        .bind(tenant)
        .fetch_one(&h.pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn an_admin_who_leaves_cannot_rejoin_with_their_own_codes() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, main, _) = org(&h, &p).await;
    // `joiner` becomes an org admin and makes codes, then is removed.
    let code = invite(&h, &p.owner, &org, OrgRole::Admin, &[]).await;
    h.service
        .accept_invite(&p.joiner.access_token, &code)
        .await
        .unwrap();
    let kept = invite(&h, &p.joiner, &org, OrgRole::Admin, &[]).await;
    let member_code = invite(
        &h,
        &p.joiner,
        &org,
        OrgRole::Member,
        &[(&main, TenantRole::Admin)],
    )
    .await;
    let owners = invite(&h, &p.owner, &org, OrgRole::Member, &[]).await;
    h.service
        .remove_org_member(&p.owner.access_token, &org, &p.joiner.user.id)
        .await
        .unwrap();
    for code in [&kept, &member_code] {
        assert_eq!(
            h.service
                .accept_invite(&p.joiner.access_token, code)
                .await
                .unwrap_err(),
            AccountError::InviteInvalid
        );
    }
    assert_eq!(org_role_of(&h, &org, &p.joiner).await, None);
    // Other managers' invites stay.
    let pending = h
        .service
        .list_invites(&p.owner.access_token, &org)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    h.service
        .accept_invite(&p.other.access_token, &owners)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_demoted_admin_s_codes_stop_working() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _, _) = org(&h, &p).await;
    let code = invite(&h, &p.owner, &org, OrgRole::Admin, &[]).await;
    h.service
        .accept_invite(&p.joiner.access_token, &code)
        .await
        .unwrap();
    let theirs = invite(&h, &p.joiner, &org, OrgRole::Admin, &[]).await;
    h.service
        .set_org_role(
            &p.owner.access_token,
            &org,
            &p.joiner.user.id,
            OrgRole::Member,
        )
        .await
        .unwrap();
    assert_eq!(
        h.service
            .accept_invite(&p.other.access_token, &theirs)
            .await
            .unwrap_err(),
        AccountError::InviteInvalid
    );
}

#[tokio::test]
async fn concurrent_creates_never_pass_the_pending_limit() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, _, _) = org(&h, &p).await;
    sqlx::query(
        "INSERT INTO org_invite (id, org_id, code_hash, role, created_by, created_at, expires_at) \
         SELECT 'seed' || n, $1, sha256(('seed' || n)::bytea), 'member', $2, $3, $3 + interval '7 days' \
         FROM generate_series(1, $4) AS n",
    )
    .bind(&org)
    .bind(&p.owner.user.id)
    .bind(h.clock_now())
    .bind(MAX_PENDING_INVITES - 1)
    .execute(&h.pool)
    .await
    .unwrap();
    // Inserts wait behind this lock, but reads do not: both creates count
    // before either inserts, unless creation is serialized per org.
    let mut blocker = h.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE org_invite IN SHARE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let service = h.service.clone();
    let token = p.owner.access_token.clone();
    let org_a = org.clone();
    let first = tokio::spawn(async move {
        service
            .create_invite(&token, &org_a, new_invite(OrgRole::Member, &[]))
            .await
    });
    let service = h.service.clone();
    let token = p.owner.access_token.clone();
    let org_b = org.clone();
    let second = tokio::spawn(async move {
        service
            .create_invite(&token, &org_b, new_invite(OrgRole::Member, &[]))
            .await
    });
    wait_for_lock_waiters(&h.pool, 2).await;
    blocker.rollback().await.unwrap();
    let outcomes = [first.await.unwrap(), second.await.unwrap()];
    assert_eq!(
        outcomes.iter().filter(|r| r.is_ok()).count(),
        1,
        "{outcomes:?}"
    );
    let pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM org_invite WHERE org_id = $1 AND accepted_by IS NULL",
    )
    .bind(&org)
    .fetch_one(&h.pool)
    .await
    .unwrap();
    assert_eq!(pending, MAX_PENDING_INVITES);
}

#[tokio::test]
async fn a_disable_racing_an_accept_still_moves_the_new_org_s_generation() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let p = people(&h).await;
    let (org, main, _) = org(&h, &p).await;
    let code = invite(
        &h,
        &p.owner,
        &org,
        OrgRole::Member,
        &[(&main, TenantRole::Member)],
    )
    .await;
    let before = tenant_generation(&h, &main).await;
    // Hold the joiner's user row shared: a disable that bumps its tenants
    // before taking the user row bumps the orgs the joiner is in now (none)
    // and then waits here, while the accept (which only shares the row)
    // joins and commits.
    let mut blocker = h.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM account_user WHERE id = $1 FOR SHARE")
        .bind(&p.joiner.user.id)
        .execute(&mut *blocker)
        .await
        .unwrap();
    let service = h.service.clone();
    let user = p.joiner.user.id.clone();
    let disable = tokio::spawn(async move { service.disable_user(&user).await });
    wait_for_lock_waiters(&h.pool, 1).await;
    let service = h.service.clone();
    let token = p.joiner.access_token.clone();
    let accept = tokio::spawn(async move { service.accept_invite(&token, &code).await });
    // Either the accept joins now, or (under a user-first disable) it is
    // queued behind the disable; give it the chance to finish first.
    let accepted = tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(2)),
        async {
            loop {
                if accept.is_finished() {
                    return;
                }
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE datname = current_database() AND wait_event_type = 'Lock'",
                )
                .fetch_one(&h.pool)
                .await
                .unwrap();
                if waiting >= 2 {
                    return;
                }
                // timing-guard: polls until the accept finishes or blocks.
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await;
    assert!(accepted.is_ok(), "the accept neither finished nor blocked");
    blocker.rollback().await.unwrap();
    disable.await.unwrap().unwrap();
    let accepted = accept.await.unwrap();
    let after = tenant_generation(&h, &main).await;
    match accepted {
        // Joined before the disable finished: servers that read the member
        // list with the joiner in it must see a newer generation.
        Ok(_) => assert_eq!(
            after,
            before + 2,
            "the disable left {main} at the accept's generation"
        ),
        Err(error) => {
            assert_eq!(error, AccountError::AccountDisabled);
            assert_eq!(after, before);
        }
    }
    let members = h
        .service
        .internal_tenant_members(&main)
        .await
        .unwrap()
        .unwrap();
    assert!(members.members.iter().all(|m| m.user != p.joiner.user.id));
}
