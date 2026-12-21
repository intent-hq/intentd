//! Sign-in, linking and session flows against a real account database
//! (A0 §12, A1a). Needs `--features postgres` and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use std::sync::Arc;
use std::time::Duration;

use chrono::TimeDelta;
use common::{browser, new_verifier, profile, sign_in, sign_in_flow, start_request, Harness};
use intent_accounts::{AccountError, Clock as _, Exchange, Provider};
use intentd_test_support::{test_timeout, PausePoint};

// ---- A0 §12 red-first tests ----

#[tokio::test]
async fn pkce_mismatch_is_refused_and_burns_the_code() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let flow = sign_in_flow(&h, Provider::Github, "gh-ada").await;
    let wrong = new_verifier();
    assert_eq!(
        h.service.exchange_code(&flow.code(), &wrong).await,
        Err(AccountError::InvalidGrant)
    );
    // The right verifier no longer helps: a failed attempt burns the code.
    assert_eq!(
        h.service.exchange_code(&flow.code(), &flow.verifier).await,
        Err(AccountError::InvalidGrant)
    );
}

#[tokio::test]
async fn code_is_single_use() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let flow = sign_in_flow(&h, Provider::Github, "gh-ada").await;
    let first = h
        .service
        .exchange_code(&flow.code(), &flow.verifier)
        .await
        .expect("first exchange");
    assert!(matches!(first, Exchange::SignedIn(_)));
    assert_eq!(
        h.service.exchange_code(&flow.code(), &flow.verifier).await,
        Err(AccountError::InvalidGrant)
    );
}

#[tokio::test]
async fn refresh_reuse_revokes_the_family() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let first = sign_in(&h, Provider::Github, "gh-ada").await;
    let second = h
        .service
        .refresh(&first.refresh_token)
        .await
        .expect("rotate");
    assert_eq!(second.session_id, first.session_id);
    assert_ne!(second.refresh_token, first.refresh_token);
    // The first token again: reuse.
    assert_eq!(
        h.service.refresh(&first.refresh_token).await,
        Err(AccountError::RefreshReused)
    );
    // The whole session is gone, including the newest token.
    assert_eq!(
        h.service.refresh(&second.refresh_token).await,
        Err(AccountError::InvalidGrant)
    );
    assert_eq!(
        h.service.me(&second.access_token).await,
        Err(AccountError::InvalidToken)
    );
    // Another session of the same user is untouched.
    let other = sign_in(&h, Provider::Github, "gh-ada").await;
    assert!(h.service.refresh(&other.refresh_token).await.is_ok());
}

#[tokio::test]
async fn same_verified_email_on_a_second_provider_refuses_with_a_link_prompt() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    h.google.add("go-ada", profile("g-77", "ADA@example.com"));
    let ada = sign_in(&h, Provider::Github, "gh-ada").await;

    let flow = sign_in_flow(&h, Provider::Google, "go-ada").await;
    assert_eq!(flow.param("error").as_deref(), Some("link_required"));
    assert_eq!(flow.param("existing_provider").as_deref(), Some("github"));
    assert!(flow.param("code").is_none());
    let users: i64 = sqlx::query_scalar("SELECT count(*) FROM account_user")
        .fetch_one(&h.pool)
        .await
        .unwrap();
    assert_eq!(users, 1, "no second user was created");

    // Linking from inside the GitHub session works, and then Google signs
    // in to the same user.
    let verifier = new_verifier();
    let url = h
        .service
        .start_link(
            &ada.access_token,
            Provider::Google,
            start_request(&verifier),
        )
        .await
        .expect("start link");
    let flow = browser(&h, Provider::Google, &url, "go-ada", verifier).await;
    let Exchange::Linked(user) = h
        .service
        .exchange_code(&flow.code(), &flow.verifier)
        .await
        .expect("link")
    else {
        panic!("a link code signed in instead");
    };
    assert_eq!(user.id, ada.user.id);
    assert_eq!(user.identities.len(), 2);
    let via_google = sign_in(&h, Provider::Google, "go-ada").await;
    assert_eq!(via_google.user.id, ada.user.id);
}

#[tokio::test]
async fn disabled_user_cannot_refresh() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let grant = sign_in(&h, Provider::Github, "gh-ada").await;
    h.service
        .disable_user(&grant.user.id)
        .await
        .expect("disable");
    assert_eq!(
        h.service.refresh(&grant.refresh_token).await,
        Err(AccountError::AccountDisabled)
    );
    assert_eq!(
        h.service.me(&grant.access_token).await,
        Err(AccountError::AccountDisabled)
    );
    // Nor sign in again.
    let flow = sign_in_flow(&h, Provider::Github, "gh-ada").await;
    assert_eq!(flow.param("error").as_deref(), Some("account_disabled"));
    let live: i64 = sqlx::query_scalar("SELECT count(*) FROM session WHERE revoked_at IS NULL")
        .fetch_one(&h.pool)
        .await
        .unwrap();
    assert_eq!(live, 0, "disabling revokes every session");
}

// ---- Further behaviour ----

#[tokio::test]
async fn code_expires_after_sixty_seconds() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let flow = sign_in_flow(&h, Provider::Github, "gh-ada").await;
    h.clock.advance(TimeDelta::seconds(61));
    assert_eq!(
        h.service.exchange_code(&flow.code(), &flow.verifier).await,
        Err(AccountError::InvalidGrant)
    );
}

#[tokio::test]
async fn pending_sign_in_expires_and_callback_is_single_use() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let verifier = new_verifier();
    let url = h
        .service
        .start_sign_in(Provider::Github, start_request(&verifier))
        .await
        .unwrap();
    let state = url::Url::parse(&url)
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();
    let params = |state: &str| intent_accounts::CallbackParams {
        state: Some(state.into()),
        code: Some("gh-ada".into()),
        error: None,
    };
    // Wrong provider for the state: no client to redirect to.
    assert!(h
        .service
        .callback(Provider::Google, params(&state))
        .await
        .is_err());
    h.clock.advance(TimeDelta::minutes(11));
    assert!(h
        .service
        .callback(Provider::Github, params(&state))
        .await
        .is_err());

    // A replayed provider redirect for a finished pending sign-in fails.
    let url = h
        .service
        .start_sign_in(Provider::Github, start_request(&verifier))
        .await
        .unwrap();
    let state = url::Url::parse(&url)
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();
    assert!(h
        .service
        .callback(Provider::Github, params(&state))
        .await
        .is_ok());
    assert!(h
        .service
        .callback(Provider::Github, params(&state))
        .await
        .is_err());
}

#[tokio::test]
async fn provider_denial_and_provider_failure_reach_the_client() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let verifier = new_verifier();
    let url = h
        .service
        .start_sign_in(Provider::Github, start_request(&verifier))
        .await
        .unwrap();
    let state = url::Url::parse(&url)
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();
    let redirect = h
        .service
        .callback(
            Provider::Github,
            intent_accounts::CallbackParams {
                state: Some(state),
                code: None,
                error: Some("access_denied".into()),
            },
        )
        .await
        .unwrap();
    assert!(redirect.contains("error=access_denied"), "{redirect}");
    assert!(redirect.contains("state=client-state-123"), "{redirect}");
    // An unknown provider code: the provider exchange fails.
    let flow = sign_in_flow(&h, Provider::Github, "no-such-code").await;
    assert_eq!(flow.param("error").as_deref(), Some("provider_error"));
}

#[tokio::test]
async fn start_validates_client_parameters() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let verifier = new_verifier();
    let mut bad_redirect = start_request(&verifier);
    bad_redirect.redirect_uri = "https://evil.example/callback".into();
    let mut plain = start_request(&verifier);
    plain.code_challenge_method = Some("plain".into());
    let mut short = start_request(&verifier);
    short.code_challenge = "abc".into();
    let mut no_state = start_request(&verifier);
    no_state.state = String::new();
    for request in [bad_redirect, plain, short, no_state] {
        assert!(matches!(
            h.service.start_sign_in(Provider::Github, request).await,
            Err(AccountError::InvalidRequest(_))
        ));
    }
}

#[tokio::test]
async fn unverified_email_is_never_linked_or_refused() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let mut unverified = profile("g-1", "ada@example.com");
    unverified.email_verified = false;
    h.google.add("go-other", unverified);
    let ada = sign_in(&h, Provider::Github, "gh-ada").await;
    let other = sign_in(&h, Provider::Google, "go-other").await;
    assert_ne!(other.user.id, ada.user.id);
}

#[tokio::test]
async fn link_refusals_and_unlink() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    h.github.add("gh-bob", profile("2002", "bob@example.com"));
    h.google.add("go-bob", profile("g-2", "bob@example.net"));
    let ada = sign_in(&h, Provider::Github, "gh-ada").await;
    let bob = sign_in(&h, Provider::Google, "go-bob").await;

    // Ada cannot link Bob's Google account.
    let verifier = new_verifier();
    let url = h
        .service
        .start_link(
            &ada.access_token,
            Provider::Google,
            start_request(&verifier),
        )
        .await
        .unwrap();
    let flow = browser(&h, Provider::Google, &url, "go-bob", verifier).await;
    assert_eq!(flow.param("error").as_deref(), Some("identity_in_use"));

    // Ada already has GitHub.
    let verifier = new_verifier();
    let url = h
        .service
        .start_link(
            &ada.access_token,
            Provider::Github,
            start_request(&verifier),
        )
        .await
        .unwrap();
    let flow = browser(&h, Provider::Github, &url, "gh-bob", verifier).await;
    assert_eq!(
        flow.param("error").as_deref(),
        Some("provider_already_linked")
    );

    // Bob cannot unlink his only identity, nor one he lacks.
    assert_eq!(
        h.service.unlink(&bob.access_token, Provider::Google).await,
        Err(AccountError::LastIdentity)
    );
    assert_eq!(
        h.service.unlink(&bob.access_token, Provider::Github).await,
        Err(AccountError::NotLinked(Provider::Github))
    );
    // A bogus bearer cannot start a link.
    assert_eq!(
        h.service
            .start_link("irt_nope", Provider::Google, start_request(&new_verifier()))
            .await,
        Err(AccountError::InvalidToken)
    );
    // Bob links GitHub, then unlinks Google.
    let verifier = new_verifier();
    let url = h
        .service
        .start_link(
            &bob.access_token,
            Provider::Github,
            start_request(&verifier),
        )
        .await
        .unwrap();
    let flow = browser(&h, Provider::Github, &url, "gh-bob", verifier).await;
    assert!(matches!(
        h.service.exchange_code(&flow.code(), &flow.verifier).await,
        Ok(Exchange::Linked(_))
    ));
    let user = h
        .service
        .unlink(&bob.access_token, Provider::Google)
        .await
        .unwrap();
    assert_eq!(user.identities.len(), 1);
    assert_eq!(user.identities[0].provider, Provider::Github);
}

#[tokio::test]
async fn sessions_expire_idle_and_absolute() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    // Idle: 30 days without a refresh.
    let idle = sign_in(&h, Provider::Github, "gh-ada").await;
    h.clock.advance(TimeDelta::days(30));
    assert_eq!(
        h.service.refresh(&idle.refresh_token).await,
        Err(AccountError::InvalidGrant)
    );
    // Absolute: refreshing every 20 days still ends at 180 days.
    let start = h.clock.now();
    let mut grant = sign_in(&h, Provider::Github, "gh-ada").await;
    for _ in 0..8 {
        h.clock.advance(TimeDelta::days(20));
        grant = h
            .service
            .refresh(&grant.refresh_token)
            .await
            .expect("rolling");
    }
    // Day 160: the idle expiry is capped at the absolute end (day 180).
    assert_eq!(grant.refresh_expires_at, start + TimeDelta::days(180));
    h.clock.advance(TimeDelta::days(20));
    assert_eq!(
        h.service.refresh(&grant.refresh_token).await,
        Err(AccountError::InvalidGrant)
    );
}

#[tokio::test]
async fn logout_ends_only_that_session_and_profile_updates_on_sign_in() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let a = sign_in(&h, Provider::Github, "gh-ada").await;
    let mut renamed = profile("1001", "ada@new.example");
    renamed.display_name = Some("Ada L".into());
    h.github.add("gh-ada-2", renamed);
    let b = sign_in(&h, Provider::Github, "gh-ada-2").await;
    assert_eq!(b.user.id, a.user.id);
    assert_eq!(b.user.display_name, "Ada L");
    assert_eq!(
        b.user.identities[0].email.as_deref(),
        Some("ada@new.example")
    );
    h.service.logout(&a.access_token).await.expect("logout");
    assert_eq!(
        h.service.me(&a.access_token).await,
        Err(AccountError::InvalidToken)
    );
    assert_eq!(h.service.me(&b.access_token).await.unwrap().id, a.user.id);
}

// ---- Sessions behind pending links, and races ----

#[tokio::test]
async fn a_pending_link_dies_with_the_session_that_started_it() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    h.google.add("go-ada", profile("g-77", "ada@example.com"));

    // Logged out between the callback and the exchange.
    let ada = sign_in(&h, Provider::Github, "gh-ada").await;
    let verifier = new_verifier();
    let url = h
        .service
        .start_link(
            &ada.access_token,
            Provider::Google,
            start_request(&verifier),
        )
        .await
        .expect("start link");
    let flow = browser(&h, Provider::Google, &url, "go-ada", verifier).await;
    h.service.logout(&ada.access_token).await.expect("logout");
    assert_eq!(
        h.service.exchange_code(&flow.code(), &flow.verifier).await,
        Err(AccountError::InvalidGrant)
    );

    // Logged out before the callback: the browser sees the refusal.
    let ada = sign_in(&h, Provider::Github, "gh-ada").await;
    let verifier = new_verifier();
    let url = h
        .service
        .start_link(
            &ada.access_token,
            Provider::Google,
            start_request(&verifier),
        )
        .await
        .expect("start link");
    h.service.logout(&ada.access_token).await.expect("logout");
    let flow = browser(&h, Provider::Google, &url, "go-ada", verifier).await;
    assert_eq!(flow.param("error").as_deref(), Some("invalid_grant"));

    let identities: i64 = sqlx::query_scalar("SELECT count(*) FROM user_identity")
        .fetch_one(&h.pool)
        .await
        .unwrap();
    assert_eq!(identities, 1, "neither link went through");
}

#[tokio::test]
async fn concurrent_refreshes_of_one_token_revoke_the_session() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let grant = sign_in(&h, Provider::Github, "gh-ada").await;
    let (a, b) = tokio::join!(
        h.service.refresh(&grant.refresh_token),
        h.service.refresh(&grant.refresh_token)
    );
    let (winner, loser) = match (a, b) {
        (Ok(winner), loser) | (loser, Ok(winner)) => (winner, loser),
        other => panic!("neither refresh won: {other:?}"),
    };
    assert_eq!(loser, Err(AccountError::RefreshReused));
    assert_eq!(
        h.service.refresh(&winner.refresh_token).await,
        Err(AccountError::InvalidGrant),
        "the reuse revoked the winner's token too"
    );
}

#[tokio::test]
async fn concurrent_first_sign_ins_with_one_email_create_one_user() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    h.google.add("go-ada", profile("g-77", "Ada@Example.com"));
    // Both pass the callback's early check: no user exists yet.
    let github = sign_in_flow(&h, Provider::Github, "gh-ada").await;
    let google = sign_in_flow(&h, Provider::Google, "go-ada").await;
    let (github_code, google_code) = (github.code(), google.code());
    let (a, b) = tokio::join!(
        h.service.exchange_code(&github_code, &github.verifier),
        h.service.exchange_code(&google_code, &google.verifier)
    );
    let signed_in = [&a, &b]
        .iter()
        .filter(|r| matches!(r, Ok(Exchange::SignedIn(_))))
        .count();
    let refused = [&a, &b]
        .iter()
        .filter(|r| matches!(r, Err(AccountError::LinkRequired { .. })))
        .count();
    assert_eq!((signed_in, refused), (1, 1), "{a:?} / {b:?}");
    let users: i64 = sqlx::query_scalar("SELECT count(*) FROM account_user")
        .fetch_one(&h.pool)
        .await
        .unwrap();
    assert_eq!(users, 1);
}

#[tokio::test]
async fn concurrent_first_sign_ins_of_one_identity_without_email_both_succeed() {
    let Some(h) = Harness::new().await else {
        return;
    };
    let mut no_email = profile("1001", "unused@example.com");
    no_email.email = None;
    no_email.email_verified = false;
    h.github.add("gh-ada", no_email);
    let first = sign_in_flow(&h, Provider::Github, "gh-ada").await;
    let second = sign_in_flow(&h, Provider::Github, "gh-ada").await;
    let (first_code, second_code) = (first.code(), second.code());
    let (a, b) = tokio::join!(
        h.service.exchange_code(&first_code, &first.verifier),
        h.service.exchange_code(&second_code, &second.verifier)
    );
    let (Ok(Exchange::SignedIn(a)), Ok(Exchange::SignedIn(b))) = (&a, &b) else {
        panic!("both sign-ins must succeed: {a:?} / {b:?}");
    };
    assert_eq!(a.user.id, b.user.id, "one user for one identity");
}

#[tokio::test]
async fn disabling_while_refreshing_or_signing_in_leaves_no_live_session() {
    let Some(h) = Harness::new().await else {
        return;
    };
    for round in 0..10 {
        let code = format!("gh-{round}");
        h.github.add(
            &code,
            profile(&format!("s-{round}"), &format!("u{round}@example.com")),
        );
        let grant = sign_in(&h, Provider::Github, &code).await;
        let pending = sign_in_flow(&h, Provider::Github, &code).await;
        let pending_code = pending.code();
        let (_, _, disabled) = tokio::join!(
            h.service.refresh(&grant.refresh_token),
            h.service.exchange_code(&pending_code, &pending.verifier),
            h.service.disable_user(&grant.user.id)
        );
        disabled.expect("disable");
        let live: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM session WHERE user_id = $1 AND revoked_at IS NULL",
        )
        .bind(&grant.user.id)
        .fetch_one(&h.pool)
        .await
        .unwrap();
        assert_eq!(live, 0, "round {round}: a session outlived the disable");
    }
}

#[tokio::test]
async fn revoking_while_refreshing_leaves_no_live_token() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let live_in = |family: String| {
        let pool = h.pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM session WHERE family_id = $1 AND revoked_at IS NULL",
            )
            .bind(family)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    for round in 0..10 {
        // Logout racing a refresh of the same token.
        let grant = sign_in(&h, Provider::Github, "gh-ada").await;
        let (_, logout) = tokio::join!(
            h.service.refresh(&grant.refresh_token),
            h.service.logout(&grant.access_token)
        );
        if logout.is_ok() {
            assert_eq!(
                live_in(grant.session_id.clone()).await,
                0,
                "round {round}: a token outlived the logout"
            );
        }

        // Reuse of the old token racing a refresh of the new one.
        let old = sign_in(&h, Provider::Github, "gh-ada").await;
        let new = h.service.refresh(&old.refresh_token).await.expect("rotate");
        let (_, reused) = tokio::join!(
            h.service.refresh(&new.refresh_token),
            h.service.refresh(&old.refresh_token)
        );
        assert_eq!(reused.map(|_| ()), Err(AccountError::RefreshReused));
        assert_eq!(
            live_in(old.session_id.clone()).await,
            0,
            "round {round}: a token outlived the reuse revocation"
        );
    }
}

#[tokio::test]
async fn concurrent_sign_ins_through_two_identities_of_one_user_both_succeed() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    // Different emails: no shared email lock serialises the two.
    h.google
        .add("go-ada", profile("g-77", "ada.lovelace@gmail.com"));
    let ada = sign_in(&h, Provider::Github, "gh-ada").await;
    let verifier = new_verifier();
    let url = h
        .service
        .start_link(
            &ada.access_token,
            Provider::Google,
            start_request(&verifier),
        )
        .await
        .expect("start link");
    let flow = browser(&h, Provider::Google, &url, "go-ada", verifier).await;
    h.service
        .exchange_code(&flow.code(), &flow.verifier)
        .await
        .expect("link");

    for round in 0..10 {
        let github = sign_in_flow(&h, Provider::Github, "gh-ada").await;
        let google = sign_in_flow(&h, Provider::Google, "go-ada").await;
        let (github_code, google_code) = (github.code(), google.code());
        let (a, b) = tokio::join!(
            h.service.exchange_code(&github_code, &github.verifier),
            h.service.exchange_code(&google_code, &google.verifier)
        );
        assert!(
            matches!(a, Ok(Exchange::SignedIn(_))) && matches!(b, Ok(Exchange::SignedIn(_))),
            "round {round}: {a:?} / {b:?}"
        );
    }
}

#[tokio::test]
async fn same_email_on_a_new_subject_at_the_same_provider_is_email_in_use() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-old", profile("1001", "ada@example.com"));
    h.github.add("gh-new", profile("2002", "ada@example.com"));
    sign_in(&h, Provider::Github, "gh-old").await;

    // A new GitHub account now holds Ada's verified email. Linking it to
    // the existing user can never work (one identity per provider), so the
    // answer is not `link_required`.
    let flow = sign_in_flow(&h, Provider::Github, "gh-new").await;
    assert_eq!(flow.param("error").as_deref(), Some("email_in_use"));
    assert!(flow.param("existing_provider").is_none());
    assert!(flow.param("code").is_none());

    // With a second provider on the user, the answer is the same: the user
    // already has a GitHub identity.
    h.google.add("go-ada", profile("g-1", "ada@example.com"));
    let flow = sign_in_flow(&h, Provider::Google, "go-ada").await;
    assert_eq!(flow.param("error").as_deref(), Some("link_required"));
    let flow = sign_in_flow(&h, Provider::Github, "gh-new").await;
    assert_eq!(flow.param("error").as_deref(), Some("email_in_use"));
}

#[tokio::test]
async fn account_token_ends_with_its_session_and_refuses_other_tokens() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let grant = sign_in(&h, Provider::Github, "gh-ada").await;
    assert_eq!(
        h.service.me(&grant.access_token).await.unwrap().id,
        grant.user.id
    );
    // The refresh token is never a bearer.
    assert_eq!(
        h.service.me(&grant.refresh_token).await,
        Err(AccountError::InvalidToken)
    );
    // A token from a key the account API never published.
    let stranger = intent_cloud_auth::Es256Signer::generate("stranger").unwrap();
    let now = h.clock_now().timestamp();
    let forged = stranger
        .sign_account(&intent_cloud_auth::AccountClaims {
            iss: intent_cloud_auth::DEFAULT_ISSUER.into(),
            aud: intent_cloud_auth::ACCOUNTS_AUDIENCE.into(),
            sub: grant.user.id.clone(),
            sid: grant.session_id.clone(),
            iat: now,
            nbf: now,
            exp: now + 60,
            jti: "j".into(),
        })
        .unwrap();
    assert_eq!(h.service.me(&forged).await, Err(AccountError::InvalidToken));
    // It expires after 15 minutes.
    h.clock.advance(TimeDelta::minutes(16));
    assert_eq!(
        h.service.me(&grant.access_token).await,
        Err(AccountError::InvalidToken)
    );
    // A refresh mints a new one; a logout ends it at once.
    let fresh = h.service.refresh(&grant.refresh_token).await.unwrap();
    h.service.me(&fresh.access_token).await.unwrap();
    h.service.logout(&fresh.access_token).await.unwrap();
    assert_eq!(
        h.service.me(&fresh.access_token).await,
        Err(AccountError::InvalidToken)
    );
}

#[tokio::test]
async fn kid_rotation_publishes_next_early_and_keeps_old_keys_25_hours() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let kid_of = |token: &str| intent_cloud_auth::token_kid(token).unwrap();
    let first = sign_in(&h, Provider::Github, "gh-ada").await;
    let old_kid = kid_of(&first.access_token);
    assert_eq!(h.key_set().await.len(), 1);

    // A day before the 30-day mark, the next key is published but does not
    // sign yet.
    h.clock.advance(TimeDelta::days(29));
    let done = h.service.rotate_keys().await.unwrap();
    let next_kid = done.published_next.clone().expect("next key published");
    let keys = h.key_set().await;
    assert!(keys.contains(&old_kid) && keys.contains(&next_kid));
    let grant = h.service.refresh(&first.refresh_token).await.unwrap();
    let last_old_at = h.clock_now().timestamp();
    assert_eq!(kid_of(&grant.access_token), old_kid);
    assert!(!h.service.rotate_keys().await.unwrap().changed());

    // At 30 days the next key signs; the old one stays published.
    h.clock.advance(TimeDelta::days(1));
    let done = h.service.rotate_keys().await.unwrap();
    assert_eq!(done.activated.as_deref(), Some(next_kid.as_str()));
    let last_old = grant.access_token.clone();
    let grant = h.service.refresh(&grant.refresh_token).await.unwrap();
    assert_eq!(kid_of(&grant.access_token), next_kid);
    // The service's own verifier follows the rotation: its cached key set
    // reloads, and the token from the new key works as a bearer.
    assert_eq!(
        h.service.me(&grant.access_token).await.unwrap().id,
        first.user.id
    );

    // A token the old key signed still checks out for 25 hours.
    h.clock
        .advance(TimeDelta::hours(25) - TimeDelta::minutes(1));
    assert!(h.service.rotate_keys().await.unwrap().deleted.is_empty());
    let keys = h.key_set().await;
    assert!(keys.contains(&old_kid));
    assert_eq!(kid_of(&last_old), old_kid);
    intent_cloud_auth::verify_account(
        &last_old,
        &keys,
        intent_cloud_auth::DEFAULT_ISSUER,
        last_old_at,
    )
    .expect("the old key still verifies what it signed");
    h.clock.advance(TimeDelta::minutes(2));
    let done = h.service.rotate_keys().await.unwrap();
    assert_eq!(done.deleted, vec![old_kid.clone()]);
    let keys = h.key_set().await;
    assert!(!keys.contains(&old_kid) && keys.contains(&next_kid));
}

#[tokio::test]
async fn concurrent_rotations_create_one_key_per_state() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.clock.advance(TimeDelta::days(29));
    let mut steps = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let service = std::sync::Arc::clone(&h.service);
        steps.spawn(async move { service.rotate_keys().await });
    }
    let published = steps
        .join_all()
        .await
        .into_iter()
        .map(Result::unwrap)
        .filter(|s| s.published_next.is_some())
        .count();
    assert_eq!(published, 1);
    let states: Vec<String> = sqlx::query_scalar("SELECT state FROM signing_key ORDER BY state")
        .fetch_all(&h.pool)
        .await
        .unwrap();
    assert_eq!(states, ["active", "next"]);
}

#[tokio::test]
async fn refresh_tokens_as_bearers_never_touch_the_session() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let first = sign_in(&h, Provider::Github, "gh-ada").await;
    let current = h.service.refresh(&first.refresh_token).await.unwrap();
    // The rotated token and the current one, on every bearer call: refused,
    // and neither counts as reuse.
    for token in [&first.refresh_token, &current.refresh_token] {
        assert_eq!(h.service.me(token).await, Err(AccountError::InvalidToken));
        assert_eq!(
            h.service.logout(token).await,
            Err(AccountError::InvalidToken)
        );
        assert_eq!(
            h.service.unlink(token, Provider::Github).await,
            Err(AccountError::InvalidToken)
        );
    }
    h.service
        .me(&current.access_token)
        .await
        .expect("session live");
    h.service
        .refresh(&current.refresh_token)
        .await
        .expect("refresh still works");
}

#[tokio::test]
async fn a_key_planted_in_the_database_is_never_published_or_trusted() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let grant = sign_in(&h, Provider::Github, "gh-ada").await;
    // Load the service's verify keys first.
    h.service.me(&grant.access_token).await.unwrap();
    // Someone with database write access but not the keyring adds a key
    // row (it cannot be sealed under the real keyring) and signs with
    // their own key.
    let attacker = intent_cloud_auth::Es256Signer::generate("planted").unwrap();
    sqlx::query(
        "INSERT INTO signing_key (kid, key_id, nonce, ciphertext, state, created_at) \
         VALUES ('planted', 'test-key', $1, $2, 'next', now())",
    )
    .bind(vec![7u8; 24])
    .bind(vec![9u8; 64])
    .execute(&h.pool)
    .await
    .unwrap();
    // The published set refuses to include it: the row does not open.
    assert!(matches!(
        h.service.jwks().await,
        Err(AccountError::Internal(_))
    ));
    let now = h.clock_now().timestamp();
    let forged = attacker
        .sign_account(&intent_cloud_auth::AccountClaims {
            iss: intent_cloud_auth::DEFAULT_ISSUER.into(),
            aud: intent_cloud_auth::ACCOUNTS_AUDIENCE.into(),
            sub: grant.user.id.clone(),
            sid: grant.session_id.clone(),
            iat: now,
            nbf: now,
            exp: now + 60,
            jti: "j".into(),
        })
        .unwrap();
    assert_eq!(h.service.me(&forged).await, Err(AccountError::InvalidToken));
    // Genuine tokens keep working on the cached set.
    h.service.me(&grant.access_token).await.unwrap();
}

#[tokio::test]
async fn a_new_process_answers_no_request_before_its_first_key_load() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let grant = sign_in(&h, Provider::Github, "gh-ada").await;
    let fresh = h.fresh_service();
    // Hold the key table, so the new process's first key load waits.
    let mut holder = h.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE signing_key IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let me = |service: Arc<intent_accounts::AccountService>, token: String| {
        tokio::spawn(async move { service.me(&token).await.map(|_| ()) })
    };
    let first = me(Arc::clone(&fresh), grant.access_token.clone());
    common::wait_for_lock_waiters(&h.pool, 1).await;
    let mut second = me(Arc::clone(&fresh), grant.access_token.clone());
    // The second request must wait for the load in flight; answering now
    // can only refuse a valid token.
    // fixed-deadline: allow — expected to elapse; an answer before it is the bug.
    let early = tokio::time::timeout(Duration::from_millis(300), &mut second).await;
    assert!(
        early.is_err(),
        "a request answered before the first key load: {:?}",
        early.map(|joined| joined.unwrap())
    );
    holder.rollback().await.unwrap();
    assert_eq!(first.await.unwrap(), Ok(()));
    assert_eq!(second.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn a_failed_first_key_load_is_a_server_error_and_recovers_at_once() {
    let Some(h) = Harness::new().await else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let grant = sign_in(&h, Provider::Github, "gh-ada").await;
    let fresh = h.fresh_service();
    sqlx::query("ALTER TABLE signing_key RENAME TO signing_key_away")
        .execute(&h.pool)
        .await
        .unwrap();
    let down = fresh.me(&grant.access_token).await.map(|_| ());
    let error = down.expect_err("keys could not load");
    assert!(error.status() >= 500, "a valid token refused: {error:?}");
    sqlx::query("ALTER TABLE signing_key_away RENAME TO signing_key")
        .execute(&h.pool)
        .await
        .unwrap();
    // No retry window: the next request loads the keys (same clock reading).
    fresh
        .me(&grant.access_token)
        .await
        .expect("keys load again");
}

#[tokio::test]
async fn a_callback_gives_up_on_a_provider_that_stalls() {
    let Some(h) = Harness::with_config(|c| c.provider_budget = Duration::from_millis(200)).await
    else {
        return;
    };
    h.github.add("gh-ada", profile("1001", "ada@example.com"));
    let pause = PausePoint::new("provider code exchange");
    h.github.pause_exchanges(Arc::clone(&pause));
    let mut flow = Box::pin(sign_in_flow(&h, Provider::Github, "gh-ada"));
    assert!(
        pause.reached(&mut flow).await.is_none(),
        "the callback ended before calling the provider"
    );
    // The provider stays held: the callback must answer on its own, with
    // the provider error, inside the load balancer's request timeout.
    let flow = tokio::time::timeout(test_timeout(Duration::from_secs(10)), flow)
        .await
        .expect("the callback waited on the stalled provider");
    assert_eq!(flow.param("error").as_deref(), Some("provider_error"));
    assert_eq!(flow.param("code"), None);
    pause.release();
}
