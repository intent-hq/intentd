//! Schema lint for the multi-tenant Postgres migrations in
//! `crates/intent-store/postgres/migrations/`.
//!
//! A Postgres store handle serves exactly one tenant, and tenants share one
//! database, so every row, key and trigger statement must carry `tenant_id`:
//! - every table starts with `tenant_id text NOT NULL`; it leads the primary
//!   key and every unique constraint;
//! - every index leads with `tenant_id` (listed GIN search indexes excepted);
//! - every foreign key pairs `tenant_id` on both sides, so cascades stay
//!   inside one tenant;
//! - every trigger statement filters each table it reads or writes by the
//!   triggering row's tenant in the same query (not only in a subquery), and
//!   every trigger INSERT sets `tenant_id`; tenant provisioning functions do
//!   the same with their `p_tenant` parameter.
//!
//! It also pairs migrations: each `SQLite` migration after the baseline needs
//! a `-- sqlite: <file>` line in the Postgres schema where it is ported, or an
//! entry with a reason in `postgres/sqlite-noop.txt`. And each transfer
//! table must export the same columns on both backends; the Postgres side
//! is read from the schema file, so this runs without a database.
//!
//! Limit: a text-level check of the generated DDL shapes, not a SQL parser.
//! A table reference spelled through a CTE or a view is not seen.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use intent_store::{Store, AGENT_SESSION_PROMPT_COLUMNS, TRANSFER_TABLES};

#[path = "support/postgres_schema.rs"]
mod postgres_schema;
#[path = "support/postgres_sql.rs"]
mod postgres_sql;
use postgres_schema::{add_table_columns, migrations, paren_body, table_columns, without_comments};
use postgres_sql::{same_level, table_refs};

/// Last `SQLite` migration in the generated part of the Postgres schema's
/// tables (`0001_schema.sql`); later ones carry a `-- sqlite: <file>` line.
const SQLITE_BASELINE_LAST: u32 = 196;

/// GIN full-text indexes cannot lead with a text column without `btree_gin`;
/// every query on them filters `tenant_id` from the btree primary key instead.
const GIN_EXCEPTIONS: &[&str] = &["agent_message_search_tsv", "note_search_tsv"];

/// Tables keyed by the tenant alone (`PRIMARY KEY (tenant_id)`): one row
/// per tenant (`tenant_config`: the tenant's one settings document;
/// `tenant_agent_counts`: its owner's published agent counts).
/// Every other table's key leads with `tenant_id` and has more.
const ONE_ROW_PER_TENANT: &[&str] = &[
    "queue_order_tag",
    "tenant_agent_counts",
    "tenant_config",
    "tenant_object_usage",
    "tenant_provider_profiles",
    "tenant_provider_remote_choices",
    "tenant_tls_cert",
    "tenant_writer",
];

/// Cluster-scoped tables that intentionally omit `tenant_id` and live on
/// Neki's default shard group (`server_process`: live `intentd-server`
/// process addresses, queried in a separate single-shard step after
/// resolving the tenant lease holder; `tenant_placement`: the tenants
/// dynamic servers place, listed in one single-shard read).
const CLUSTER_TABLES: &[&str] = &["server_process", "tenant_placement"];

/// Postgres-only columns that export never reads: the tenant key, the
/// rowid order (`row_seq`), the multi-process claim leases, the cloud
/// repository service id (`workspace.repo_id`), and cloud object-storage
/// pointers (`attachments.object_key`, `attachments.sha256`).
const POSTGRES_ONLY_COLUMNS: &[&str] = &[
    "tenant_id",
    "row_seq",
    "claim_epoch",
    "claim_token",
    "claim_expires_at",
    "repo_id",
    "object_key",
    "sha256",
];

fn store_dir() -> PathBuf {
    intentd_test_support::source_lint::package_dir()
}

fn word_after<'a>(s: &'a str, keyword: &str) -> Option<&'a str> {
    let rest = s.trim_start().strip_prefix(keyword)?;
    rest.split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .find(|w| !w.is_empty())
}

#[derive(Default)]
struct Findings(Vec<String>);

impl Findings {
    fn fail(&mut self, file: &str, what: &str) {
        self.0.push(format!("{file}: {what}"));
    }
}

fn check_tables(file: &str, sql: &str, out: &mut Findings) -> usize {
    let mut count = 0;
    let upper = sql.to_uppercase();
    let mut from = 0;
    while let Some(pos) = upper[from..].find("CREATE TABLE ") {
        let start = from + pos;
        let name = word_after(&sql[start..], "CREATE TABLE IF NOT EXISTS")
            .or_else(|| word_after(&sql[start..], "CREATE TABLE"))
            .unwrap_or("?")
            .to_owned();
        let open = start + sql[start..].find('(').expect("table body");
        let body = paren_body(sql, open);
        count += 1;
        if CLUSTER_TABLES.contains(&name.as_str()) {
            from = open + body.len();
            continue;
        }
        let first = body.trim_start().lines().next().unwrap_or("").trim();
        if !first.starts_with("tenant_id text NOT NULL") {
            out.fail(
                file,
                &format!("table {name}: first column must be `tenant_id text NOT NULL`"),
            );
        }
        let one_row_per_tenant =
            ONE_ROW_PER_TENANT.contains(&name.as_str()) && body.contains("PRIMARY KEY (tenant_id)");
        if !body.contains("PRIMARY KEY (tenant_id,") && !one_row_per_tenant {
            out.fail(
                file,
                &format!("table {name}: primary key must lead with tenant_id"),
            );
        }
        for (i, _) in body.match_indices("UNIQUE (") {
            if !body[i..].starts_with("UNIQUE (tenant_id,") {
                out.fail(
                    file,
                    &format!("table {name}: unique constraint must lead with tenant_id"),
                );
            }
        }
        from = open + body.len();
    }
    count
}

fn check_indexes(file: &str, sql: &str, out: &mut Findings) -> usize {
    let mut count = 0;
    for stmt in sql.split(';') {
        let s = stmt.trim();
        let upper = s.to_uppercase();
        if !(upper.starts_with("CREATE INDEX") || upper.starts_with("CREATE UNIQUE INDEX")) {
            continue;
        }
        count += 1;
        let name = s
            .split_whitespace()
            .skip_while(|w| !w.eq_ignore_ascii_case("INDEX"))
            .skip(1)
            .find(|w| !["IF", "NOT", "EXISTS"].contains(&w.to_uppercase().as_str()))
            .unwrap_or("?");
        let on = upper.find(" ON ").expect("index ON");
        let open = on + s[on..].find('(').expect("index columns");
        let cols = paren_body(s, open).trim_start();
        if upper.contains("USING GIN") && GIN_EXCEPTIONS.contains(&name) {
            continue;
        }
        if !cols.starts_with("tenant_id,") {
            out.fail(
                file,
                &format!("index {name}: columns must lead with tenant_id"),
            );
        }
    }
    count
}

fn check_foreign_keys(file: &str, sql: &str, out: &mut Findings) -> usize {
    let mut count = 0;
    for (i, _) in sql.match_indices("FOREIGN KEY (") {
        count += 1;
        let rest = &sql[i..];
        let stmt = &rest[..rest.find(';').unwrap_or(rest.len())];
        let refs = stmt.find("REFERENCES").map(|r| &stmt[r..]);
        let paired = stmt.starts_with("FOREIGN KEY (tenant_id,")
            && refs.is_some_and(|r| r.contains("(tenant_id,"));
        if !paired {
            out.fail(
                file,
                &format!(
                    "foreign key must pair tenant_id on both sides: {}",
                    stmt.lines().next().unwrap_or("")
                ),
            );
        }
    }
    count
}

/// The expression a function's statements must compare `tenant_id` with:
/// the triggering row for `trg_*`, the `p_tenant` parameter otherwise.
fn tenant_of(name: &str, body: &str) -> String {
    let lower = body.to_lowercase();
    if !name.starts_with("trg_") {
        return "p_tenant".to_owned();
    }
    if lower.contains("old.tenant_id") && !lower.contains("new.tenant_id") {
        "old.tenant_id".to_owned()
    } else {
        "new.tenant_id".to_owned()
    }
}

fn check_functions(file: &str, sql: &str, out: &mut Findings) -> usize {
    let mut count = 0;
    let mut rest = sql;
    while let Some(pos) = rest.find("CREATE OR REPLACE FUNCTION ") {
        let after = &rest[pos..];
        let name = word_after(after, "CREATE OR REPLACE FUNCTION")
            .unwrap_or("?")
            .to_owned();
        let body_start = after.find("$$").expect("function body") + 2;
        let body_len = after[body_start..].find("$$").expect("function body end");
        let body = &after[body_start..body_start + body_len];
        rest = &after[body_start + body_len + 2..];
        if !name.starts_with("trg_") && !body.contains("p_tenant") {
            continue; // compat helpers touch no tenant table
        }
        count += 1;
        let tenant = tenant_of(&name, body);
        for stmt in body.split(';') {
            let lower = stmt.to_lowercase();
            for r in table_refs(&lower) {
                let ok = if r.keyword == "INTO" {
                    let after_insert = lower[..r.at].trim_end().ends_with("insert");
                    !after_insert
                        || lower
                            .find(&format!("into {} (", r.table))
                            .is_some_and(|i| lower[i..].contains("(tenant_id,"))
                } else {
                    same_level(&lower, r.at).contains(&format!("{}.tenant_id = {tenant}", r.alias))
                };
                if !ok {
                    out.fail(
                        file,
                        &format!(
                            "{name}: {} {} is not filtered by {tenant} in the same query",
                            r.keyword, r.table
                        ),
                    );
                }
            }
        }
    }
    count
}

#[test]
fn every_postgres_object_is_tenant_scoped() {
    let mut out = Findings::default();
    let (mut tables, mut indexes, mut fks, mut triggers) = (0, 0, 0, 0);
    for (file, text) in migrations() {
        let sql = without_comments(&text);
        tables += check_tables(&file, &sql, &mut out);
        indexes += check_indexes(&file, &sql, &mut out);
        fks += check_foreign_keys(&file, &sql, &mut out);
        triggers += check_functions(&file, &sql, &mut out);
    }
    assert!(tables > 50 && indexes > 50 && fks > 50 && triggers > 50, "scanned too little: {tables} tables, {indexes} indexes, {fks} foreign keys, {triggers} trigger functions");
    assert!(
        out.0.is_empty(),
        "tenant scoping violations:\n{}",
        out.0.join("\n")
    );
}

#[test]
fn every_sqlite_migration_after_the_baseline_has_a_postgres_counterpart() {
    let sqlite: BTreeSet<String> = std::fs::read_dir(store_dir().join("migrations"))
        .expect("read migrations")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .filter(|n| {
            n.split('_')
                .next()
                .and_then(|v| v.parse::<u32>().ok())
                .is_some_and(|v| v > SQLITE_BASELINE_LAST)
        })
        .collect();
    let mut covered: BTreeSet<String> = migrations()
        .iter()
        .flat_map(|(_, text)| {
            text.lines()
                .filter_map(|l| l.trim().strip_prefix("-- sqlite: "))
                .map(|s| s.trim().to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    let noop = store_dir().join("postgres/sqlite-noop.txt");
    if let Ok(text) = std::fs::read_to_string(noop) {
        for line in text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
        {
            let (file, reason) = line.split_once(' ').unwrap_or((line, ""));
            assert!(
                !reason.trim().is_empty(),
                "sqlite-noop.txt: {file} needs a reason"
            );
            covered.insert(file.to_owned());
        }
    }
    let missing: Vec<_> = sqlite.difference(&covered).collect();
    assert!(
        missing.is_empty(),
        "SQLite migrations without a Postgres counterpart (port it in \
         postgres/migrations/0001_schema.sql with `-- sqlite: <file>`, or a reasoned line in postgres/sqlite-noop.txt): {missing:?}"
    );
}

/// Archives move between backends, so each transfer table exports the same
/// columns on both: the live `SQLite` columns (plus the
/// `agent_session_prompt` columns export joins into `agent_session`) against
/// the Postgres schema file. `postgres_backend`'s
/// `the_schema_file_columns_match_the_migrated_database` checks that reading
/// against a live Postgres.
#[tokio::test]
async fn transfer_tables_export_the_same_columns_on_both_backends() {
    let postgres = table_columns();
    let dir = tempfile::tempdir().expect("temp dir");
    let sqlite = Store::open(&dir.path().join("intent.db"))
        .await
        .expect("open sqlite store");
    let mut diffs = Vec::new();
    for (table, _) in TRANSFER_TABLES {
        let mut lite: BTreeSet<String> = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(
            format!("SELECT name FROM pragma_table_info('{table}')"),
        ))
        .fetch_all(sqlite.read_pool())
        .await
        .expect("sqlite columns")
        .into_iter()
        .collect();
        if *table == "agent_session" {
            lite.extend(AGENT_SESSION_PROMPT_COLUMNS.map(String::from));
        }
        let pg: BTreeSet<String> = postgres
            .get(*table)
            .into_iter()
            .flatten()
            .filter(|c| !POSTGRES_ONLY_COLUMNS.contains(&c.as_str()))
            .cloned()
            .collect();
        let only_sqlite: Vec<_> = lite.difference(&pg).collect();
        let only_postgres: Vec<_> = pg.difference(&lite).collect();
        if !only_sqlite.is_empty() || !only_postgres.is_empty() {
            diffs.push(format!(
                "{table}: only in SQLite {only_sqlite:?}, only in Postgres {only_postgres:?}"
            ));
        }
    }
    assert!(
        diffs.is_empty(),
        "transfer tables export different columns on SQLite and Postgres (port the \
         column in postgres/migrations/0001_schema.sql, or the SQLite migration):\n{}",
        diffs.join("\n")
    );
}

/// The schema reader on the shapes that could make it drop or invent a
/// column: literals holding `)`, `,` or `--`, case folding, generated vs
/// identity columns, and column-changing statements spelled across lines.
#[test]
fn the_schema_reader_keeps_every_stored_column() {
    let schema = "CREATE TABLE IF NOT EXISTS sample (
        tenant_id text NOT NULL,
        label text NOT NULL DEFAULT ')', -- a ( comment
        sep text CHECK (sep IN ('(', ',', '--')),
        \"MixedCase\" text,
        CreatedAt text,
        search tsvector GENERATED ALWAYS AS (to_tsvector('simple', label)) STORED,
        seq bigint GENERATED ALWAYS AS IDENTITY,
        PRIMARY KEY (tenant_id, label)
    );
    CREATE TABLE next_one (tenant_id text NOT NULL, x int);
    ALTER TABLE
        next_one DROP CONSTRAINT IF EXISTS k, ADD CONSTRAINT k UNIQUE (tenant_id, x);";
    let mut tables = BTreeMap::new();
    add_table_columns("sample.sql", schema, &mut tables);
    let names = |cols: &[&str]| {
        cols.iter()
            .map(|c| (*c).to_owned())
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(
        tables,
        BTreeMap::from([
            (
                "sample".to_owned(),
                names(&["tenant_id", "label", "sep", "MixedCase", "createdat", "seq"])
            ),
            ("next_one".to_owned(), names(&["tenant_id", "x"])),
        ])
    );
    for unmodelled in [
        "ALTER TABLE\n    sample ADD COLUMN y int;",
        "ALTER  TABLE sample\tADD y int;",
        "ALTER TABLE sample RENAME COLUMN label TO title;",
        "DROP TABLE\nsample;",
    ] {
        let caught = std::panic::catch_unwind(|| {
            add_table_columns("change.sql", unmodelled, &mut BTreeMap::new());
        });
        assert!(caught.is_err(), "not rejected: {unmodelled:?}");
    }
}

/// Text-search configurations the store may name: Postgres built-ins only.
const BUILTIN_TS_CONFIGS: &[&str] = &["english", "simple"];

/// Text-search functions whose first argument may name a configuration.
const TS_CONFIG_FUNCTIONS: &[&str] = &[
    "to_tsvector(",
    "to_tsquery(",
    "plainto_tsquery(",
    "phraseto_tsquery(",
    "websearch_to_tsquery(",
    "ts_headline(",
    "ts_debug(",
];

/// Text-search objects the store must not depend on beyond the built-ins.
/// `PlanetScale` Neki rejects user-created text-search dictionaries and
/// configurations ("creating a text search dictionary/configuration through
/// the router is not supported; router-side text-search evaluation supports
/// only `PostgreSQL` built-ins", router errors 302/303), so a migration that
/// creates one, or a query that names one, fails on the production target.
fn text_search_violations(sql: &str) -> Vec<String> {
    let flat = sql
        .to_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let mut out = Vec::new();
    for kind in ["dictionary", "configuration", "parser", "template"] {
        if flat.contains(&format!("create text search {kind}")) {
            out.push(format!("creates a text search {kind}"));
        }
    }
    let mut named = Vec::new();
    for function in TS_CONFIG_FUNCTIONS {
        for (at, _) in flat.match_indices(function) {
            let rest = flat[at + function.len()..].trim_start();
            if let Some(name) = rest.strip_prefix('\'').and_then(|r| r.split('\'').next()) {
                named.push(name.to_owned());
            }
        }
    }
    for (at, _) in flat.match_indices("'::regconfig") {
        if let Some(open) = flat[..at].rfind('\'') {
            named.push(flat[open + 1..at].to_owned());
        }
    }
    for name in named {
        if !BUILTIN_TS_CONFIGS.contains(&name.as_str()) {
            out.push(format!("names text search configuration {name:?}"));
        }
    }
    out
}

#[test]
fn full_text_search_uses_only_builtin_configurations() {
    let mut findings = Vec::new();
    for (file, text) in migrations() {
        for v in text_search_violations(&without_comments(&text)) {
            findings.push(format!("postgres/migrations/{file}: {v}"));
        }
    }
    let src = store_dir().join("src/postgres");
    for entry in std::fs::read_dir(&src).expect("read src/postgres") {
        let path = entry.expect("entry").path();
        if path.extension().is_some_and(|e| e == "rs") {
            let text = std::fs::read_to_string(&path).expect("read");
            for v in text_search_violations(&text) {
                findings.push(format!("{}: {v}", path.display()));
            }
        }
    }
    assert!(
        findings.is_empty(),
        "Neki supports only the built-in text search configurations:\n{}",
        findings.join("\n")
    );
}

#[test]
fn the_text_search_rule_catches_custom_objects() {
    assert!(text_search_violations(
        "SELECT to_tsvector('english', x) || to_tsvector( 'simple', x), \
         to_tsquery('simple', $3[1]), 'english'::regconfig"
    )
    .is_empty());
    for bad in [
        "CREATE TEXT SEARCH DICTIONARY d (TEMPLATE = snowball, Language = english)",
        "create text  search\nconfiguration c (copy = english)",
        "CREATE TEXT SEARCH PARSER p (START = s, GETTOKEN = g, END = e, LEXTYPES = l)",
        "CREATE TEXT SEARCH TEMPLATE t (LEXIZE = l)",
        "SELECT to_tsquery('intent_search', $1)",
        "SELECT ts_headline('french', body, q)",
        "SELECT 'custom'::regconfig",
    ] {
        assert!(!text_search_violations(bad).is_empty(), "{bad}");
    }
}

#[test]
fn only_listed_tables_may_be_keyed_by_the_tenant_alone() {
    let table = |name: &str| {
        format!("CREATE TABLE IF NOT EXISTS {name} (\n    tenant_id text NOT NULL,\n    PRIMARY KEY (tenant_id)\n);\n")
    };
    let mut listed = Findings::default();
    check_tables("x.sql", &table("tenant_writer"), &mut listed);
    assert!(listed.0.is_empty(), "{:?}", listed.0);
    let mut other = Findings::default();
    check_tables("x.sql", &table("settings_cache"), &mut other);
    assert_eq!(
        other.0,
        ["x.sql: table settings_cache: primary key must lead with tenant_id"]
    );
}

#[test]
fn only_listed_cluster_tables_may_omit_tenant_id() {
    let table = |name: &str| {
        format!(
            "CREATE TABLE IF NOT EXISTS {name} (\n    instance_id text PRIMARY KEY,\n    internal_addr text NOT NULL\n);\n"
        )
    };
    let mut listed = Findings::default();
    check_tables("x.sql", &table("server_process"), &mut listed);
    assert!(listed.0.is_empty(), "{:?}", listed.0);
    let mut other = Findings::default();
    check_tables("x.sql", &table("unlisted_cluster"), &mut other);
    assert_eq!(
        other.0,
        [
            "x.sql: table unlisted_cluster: first column must be `tenant_id text NOT NULL`",
            "x.sql: table unlisted_cluster: primary key must lead with tenant_id",
        ]
    );
}
