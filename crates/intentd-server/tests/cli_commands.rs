//! The orchestrator binary's non-serving commands, which the container
//! image and the rollout's migrate job run: `--version` / `-V` and
//! `migrate`.
//!
//! The migrate case needs `INTENT_STORE_TEST_PG_URL` (the `store-postgres`
//! CI job sets it); skipped without it unless `INTENT_STORE_REQUIRE_PG=1`.
#![cfg(all(feature = "postgres", unix))]

use std::process::{Command, Output, Stdio};

use intent_store::postgres;

fn run(args: &[&str], url: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_intentd-server"));
    command
        .args(args)
        .env_remove("INTENTD_POSTGRES_URL")
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .stdin(Stdio::null());
    if let Some(url) = url {
        command.env("INTENTD_POSTGRES_URL", url);
    }
    command.output().expect("run intentd-server")
}

fn log(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr)
}

#[test]
fn version_prints_the_name_and_version_without_any_setup() {
    for flag in ["--version", "-V"] {
        let out = run(&[flag], None);
        assert_eq!(out.status.code(), Some(0), "{flag}: {}", log(&out));
        let stdout = String::from_utf8_lossy(&out.stdout);
        let line = stdout.trim_end();
        assert!(
            line.starts_with(&format!("intentd-server {} (", env!("CARGO_PKG_VERSION")))
                && line.ends_with(')'),
            "{flag}: {line:?}"
        );
        assert_eq!(stdout.lines().count(), 1, "{flag}: one line: {stdout:?}");
        // No Postgres URL, yet no process setup or error ran.
        assert!(!log(&out).contains("fd limit"), "{flag}: {}", log(&out));
    }
}

#[test]
fn migrate_without_a_url_fails_naming_the_variable() {
    let out = run(&["migrate"], None);
    assert_eq!(out.status.code(), Some(1), "{}", log(&out));
    assert!(log(&out).contains("INTENTD_POSTGRES_URL"), "{}", log(&out));
}

#[track_caller]
fn url() -> Option<String> {
    let Ok(url) = std::env::var("INTENT_STORE_TEST_PG_URL") else {
        assert!(
            std::env::var("INTENT_STORE_REQUIRE_PG").as_deref() != Ok("1"),
            "INTENT_STORE_REQUIRE_PG=1 but INTENT_STORE_TEST_PG_URL is unset"
        );
        eprintln!("skipping: INTENT_STORE_TEST_PG_URL is unset");
        return None;
    };
    Some(url)
}

/// `url` with its database name replaced by `name`.
fn with_database(url: &str, name: &str) -> String {
    let (head, query) = url
        .split_once('?')
        .map_or((url, None), |(h, q)| (h, Some(q)));
    let base = head.rsplit_once('/').map_or(head, |(b, _)| b);
    match query {
        Some(q) => format!("{base}/{name}?{q}"),
        None => format!("{base}/{name}"),
    }
}

/// A fresh database the test owns, so the binary is the one migrating it:
/// the name to drop it by and its URL.
async fn fresh_database(url: &str) -> (String, String) {
    let admin = postgres::connect(url, 1).await.expect("connect");
    let name = format!("migrate_cmd_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .expect("create the database");
    admin.close().await;
    let db_url = with_database(url, &name);
    (name, db_url)
}

#[tokio::test]
async fn migrate_brings_a_fresh_database_current_and_can_run_again() {
    let Some(url) = url() else { return };
    let (name, db_url) = fresh_database(&url).await;

    let first = run(&["migrate"], Some(&db_url));
    assert_eq!(first.status.code(), Some(0), "{}", log(&first));
    assert!(
        log(&first).contains("the tenant schema is current"),
        "{}",
        log(&first)
    );
    // The schema the serving processes check is now in place.
    let pool = postgres::connect(&db_url, 2).await.expect("connect");
    postgres::check_schema(&pool)
        .await
        .expect("a migrated database passes the schema gate");
    let report = postgres::migrate(&pool).await.expect("migrate in process");
    assert!(report.applied.is_empty(), "nothing left: {report:?}");
    pool.close().await;

    let again = run(&["migrate"], Some(&db_url));
    assert_eq!(again.status.code(), Some(0), "a re-run: {}", log(&again));

    let admin = postgres::connect(&url, 1).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await
    .expect("drop the database");
}
