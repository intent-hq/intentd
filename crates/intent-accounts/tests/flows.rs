//! Sign-in, linking and session flows against a real account database
//! (A0 §12, A1a). Needs `--features postgres` and Postgres (see common).

#![cfg(feature = "postgres")]

mod common;

use chrono::TimeDelta;
use common::{browser, new_verifier, profile, sign_in, sign_in_flow, start_request, Harness};
use intent_accounts::{AccountError, Clock as _, Exchange, Provider};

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
        h.service.me(&second.refresh_token).await,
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
            &ada.refresh_token,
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
        h.service.me(&grant.refresh_token).await,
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
            &ada.refresh_token,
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
            &ada.refresh_token,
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
        h.service.unlink(&bob.refresh_token, Provider::Google).await,
        Err(AccountError::LastIdentity)
    );
    assert_eq!(
        h.service.unlink(&bob.refresh_token, Provider::Github).await,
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
            &bob.refresh_token,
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
        .unlink(&bob.refresh_token, Provider::Google)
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
    h.service.logout(&a.refresh_token).await.expect("logout");
    assert_eq!(
        h.service.me(&a.refresh_token).await,
        Err(AccountError::InvalidToken)
    );
    assert_eq!(h.service.me(&b.refresh_token).await.unwrap().id, a.user.id);
}
