//! Shared test support: a throwaway account database per test, a fake
//! provider, and a driver for the browser leg of a sign-in.
//!
//! Needs `INTENT_STORE_TEST_PG_URL`; skips without it unless
//! `INTENT_STORE_REQUIRE_PG=1` (as on CI and under `make ... PG=1`).

#![allow(dead_code, reason = "each test binary uses part of it")]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use chrono::{TimeZone as _, Utc};
use intent_accounts::{
    pkce, AccountService, AccountsConfig, AuthorizeRequest, BoxFuture, CallbackParams, Exchange,
    ManualClock, Provider, ProviderClient, ProviderProfile, Result, StartRequest,
};
use intentd_test_support::PausePoint;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use url::Url;

// Keep generated names (`<prefix><unix_secs>_<uuid32>`) <= 63 bytes
// (PostgreSQL `NAMEDATALEN - 1`). A 64-byte name is silently truncated by
// Postgres on `CREATE DATABASE` while PgBouncer routes by the full string.
const DB_PREFIX: &str = "intent_acct_";
const STALE_AFTER_SECS: u64 = 3600;
pub const CLIENT_REDIRECT: &str = "http://127.0.0.1:53682/callback";
pub const CLIENT_STATE: &str = "client-state-123";

/// A fresh, migrated account database, or `None` (skip) without Postgres.
pub async fn test_db() -> Option<PgPool> {
    let url = fresh_db().await?;
    let options = intent_store::postgres::connect_options(&url).expect("parse the test url");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect_with(options)
        .await
        .expect("connect to the test database");
    intent_accounts::migrate(&pool).await.expect("migrate");
    Some(pool)
}

/// A fresh tenant database (the intentd store's Postgres schema), for the
/// provisioner, or `None` (skip) without Postgres.
pub async fn tenant_db() -> Option<PgPool> {
    let url = fresh_db().await?;
    let pool = intent_store::postgres::connect(&url, 4)
        .await
        .expect("connect to the tenant test database");
    intent_store::postgres::migrate(&pool)
        .await
        .expect("migrate the tenant database");
    Some(pool)
}

/// A new, empty database: its URL.
async fn fresh_db() -> Option<String> {
    let Ok(base) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let server_options =
        intent_store::postgres::connect_options(&base).expect("parse the test server url");
    let server = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(server_options)
        .await
        .expect("connect to the test server");
    drop_stale(&server, now).await;
    let name = format!("{DB_PREFIX}{now}_{}", uuid::Uuid::new_v4().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&server)
        .await
        .expect("create test database");
    server.close().await;
    let mut url = Url::parse(&base).expect("test url");
    url.set_path(&format!("/{name}"));
    Some(url.into())
}

async fn drop_stale(server: &PgPool, now: u64) {
    let names: Vec<String> =
        sqlx::query_scalar("SELECT datname::text FROM pg_database WHERE starts_with(datname, $1)")
            .bind(DB_PREFIX)
            .fetch_all(server)
            .await
            .expect("list test databases");
    for name in names {
        let created = name
            .strip_prefix(DB_PREFIX)
            .and_then(|rest| rest.split('_').next())
            .and_then(|secs| secs.parse::<u64>().ok());
        if created.is_some_and(|t| now.saturating_sub(t) > STALE_AFTER_SECS) {
            let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS {name}"
            )))
            .execute(server)
            .await;
        }
    }
}

/// A provider whose codes map to canned profiles.
#[derive(Default)]
pub struct FakeProvider {
    profiles: Mutex<HashMap<String, ProviderProfile>>,
    /// When set, every code exchange waits here first.
    exchange_pause: Mutex<Option<Arc<PausePoint>>>,
}

impl FakeProvider {
    /// Holds every later code exchange at `pause` until it is released.
    pub fn pause_exchanges(&self, pause: Arc<PausePoint>) {
        *self.exchange_pause.lock().unwrap() = Some(pause);
    }

    /// Makes `code` return `profile`.
    pub fn add(&self, code: &str, profile: ProviderProfile) {
        self.profiles
            .lock()
            .unwrap()
            .insert(code.to_owned(), profile);
    }
}

impl ProviderClient for FakeProvider {
    fn authorize_url(&self, request: &AuthorizeRequest<'_>) -> String {
        let mut url = Url::parse("https://provider.invalid/authorize").unwrap();
        url.query_pairs_mut()
            .append_pair("state", request.state)
            .append_pair("redirect_uri", request.redirect_uri)
            .append_pair("code_challenge", request.code_challenge);
        url.into()
    }

    fn exchange<'a>(
        &'a self,
        code: &'a str,
        _redirect_uri: &'a str,
        _code_verifier: &'a str,
    ) -> BoxFuture<'a, Result<ProviderProfile>> {
        let profile = self.profiles.lock().unwrap().get(code).cloned();
        let pause = self.exchange_pause.lock().unwrap().clone();
        Box::pin(async move {
            if let Some(pause) = pause {
                pause.pause().await;
            }
            profile.ok_or_else(|| intent_accounts::AccountError::Provider("bad code".into()))
        })
    }
}

/// A profile with a verified email.
pub fn profile(subject: &str, email: &str) -> ProviderProfile {
    ProviderProfile {
        subject: subject.into(),
        email: Some(email.into()),
        email_verified: true,
        login: Some(format!("login-{subject}")),
        display_name: Some(format!("User {subject}")),
        avatar_url: None,
    }
}

pub struct Harness {
    pub service: Arc<AccountService>,
    pub pool: PgPool,
    pub clock: ManualClock,
    pub keyring: intent_accounts::keys::Keyring,
    pub github: Arc<FakeProvider>,
    pub google: Arc<FakeProvider>,
}

impl Harness {
    pub async fn new() -> Option<Self> {
        Self::with_config(|_| {}).await
    }

    /// As [`Harness::new`], with `adjust` applied to the default settings.
    pub async fn with_config(adjust: impl FnOnce(&mut AccountsConfig)) -> Option<Self> {
        let pool = test_db().await?;
        let clock = ManualClock::new(Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap());
        let github = Arc::new(FakeProvider::default());
        let google = Arc::new(FakeProvider::default());
        let mut providers: BTreeMap<Provider, Arc<dyn ProviderClient>> = BTreeMap::new();
        providers.insert(Provider::Github, github.clone());
        providers.insert(Provider::Google, google.clone());
        let mut config = AccountsConfig::new(Url::parse("https://accounts.test/").unwrap());
        adjust(&mut config);
        let keyring = intent_accounts::keys::Keyring::random("test-key");
        let service = Arc::new(AccountService::new(
            pool.clone(),
            config,
            providers,
            Arc::new(clock.clone()),
            keyring.clone(),
        ));
        service.rotate_keys().await.expect("first signing key");
        Some(Self {
            service,
            pool,
            clock,
            keyring,
            github,
            google,
        })
    }

    /// Another API process on the same database and keyring, with
    /// nothing cached yet (a new replica, or a restart).
    pub fn fresh_service(&self) -> Arc<AccountService> {
        Arc::new(AccountService::new(
            self.pool.clone(),
            AccountsConfig::new(Url::parse("https://accounts.test/").unwrap()),
            BTreeMap::new(),
            Arc::new(self.clock.clone()),
            self.keyring.clone(),
        ))
    }

    /// The harness clock's reading.
    pub fn clock_now(&self) -> chrono::DateTime<Utc> {
        intent_accounts::Clock::now(&self.clock)
    }

    /// The published keys as a verifier would load them.
    pub async fn key_set(&self) -> intent_cloud_auth::KeySet {
        intent_cloud_auth::KeySet::from_jwks(&self.service.jwks().await.expect("jwks"))
            .expect("usable keys")
    }

    pub fn provider(&self, provider: Provider) -> &FakeProvider {
        match provider {
            Provider::Github => &self.github,
            Provider::Google => &self.google,
        }
    }
}

/// The client side of one browser round trip.
#[derive(Debug)]
pub struct Flow {
    pub verifier: String,
    pub redirect: Url,
}

impl Flow {
    pub fn param(&self, name: &str) -> Option<String> {
        self.redirect
            .query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    }

    pub fn code(&self) -> String {
        self.param("code")
            .unwrap_or_else(|| panic!("no code in the client redirect {}", self.redirect))
    }
}

pub fn new_verifier() -> String {
    intent_accounts::ids::random_token(32)
}

pub fn start_request(verifier: &str) -> StartRequest {
    StartRequest {
        code_challenge: pkce::challenge(verifier),
        code_challenge_method: Some("S256".into()),
        state: CLIENT_STATE.into(),
        redirect_uri: CLIENT_REDIRECT.into(),
        device_name: Some("test laptop".into()),
    }
}

/// Runs the browser leg: the provider returns `provider_code` to the
/// callback. `authorize_url` is what the start call returned.
pub async fn browser(
    h: &Harness,
    provider: Provider,
    authorize_url: &str,
    provider_code: &str,
    verifier: String,
) -> Flow {
    let url = Url::parse(authorize_url).expect("authorize url");
    let state = url
        .query_pairs()
        .find(|(k, _)| k == "state")
        .map(|(_, v)| v.into_owned())
        .expect("state in the authorize url");
    let redirect = h
        .service
        .callback(
            provider,
            CallbackParams {
                state: Some(state),
                code: Some(provider_code.into()),
                error: None,
            },
        )
        .await
        .expect("callback redirects to the client");
    let redirect = Url::parse(&redirect).expect("client redirect");
    assert!(redirect.as_str().starts_with(CLIENT_REDIRECT), "{redirect}");
    let flow = Flow { verifier, redirect };
    assert_eq!(flow.param("state").as_deref(), Some(CLIENT_STATE));
    flow
}

/// Starts a sign-in and runs the browser leg.
pub async fn sign_in_flow(h: &Harness, provider: Provider, provider_code: &str) -> Flow {
    let verifier = new_verifier();
    let url = h
        .service
        .start_sign_in(provider, start_request(&verifier))
        .await
        .expect("start sign-in");
    browser(h, provider, &url, provider_code, verifier).await
}

/// A full sign-in that must succeed.
pub async fn sign_in(
    h: &Harness,
    provider: Provider,
    provider_code: &str,
) -> intent_accounts::TokenGrant {
    let flow = sign_in_flow(h, provider, provider_code).await;
    match h
        .service
        .exchange_code(&flow.code(), &flow.verifier)
        .await
        .expect("exchange")
    {
        Exchange::SignedIn(grant) => grant,
        Exchange::Linked(_) => panic!("a sign-in code linked instead"),
    }
}

/// Waits until at least `n` queries on this test's database are blocked on
/// a lock.
pub async fn wait_for_lock_waiters(pool: &PgPool, n: i64) {
    tokio::time::timeout(
        intentd_test_support::test_timeout(std::time::Duration::from_secs(10)),
        async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE datname = current_database() AND wait_event_type = 'Lock'",
                )
                .fetch_one(pool)
                .await
                .unwrap();
                if waiting >= n {
                    return;
                }
                // timing-guard: polls Postgres until the queries are blocked.
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("fewer than {n} queries ever blocked on a lock"));
}
