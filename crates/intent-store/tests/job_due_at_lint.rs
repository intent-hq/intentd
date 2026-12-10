//! Source lint: test code must not hand-write SQL `UPDATE job SET ... due_at`
//! (or `wake_due_at`) statements outside the store helpers.
//!
//! Background jobs schedule `due_at` on the database clock while in-memory
//! caches and timers use Tokio's test clock. Tests that hand-backdate `job`
//! rows drift from Tokio time, break Postgres parity (`SQLite` integer epochs
//! vs Postgres `timestamptz`), and leave fragile magic-duration ordering
//! assumptions (intentd#4219).
//!
//! Use the shared helpers instead:
//! - [`intent_store::JobTestClock`] to advance Tokio time and stored job rows
//!   together on `SQLite` and Postgres;
//! - [`intent_store::Store::age_all_jobs`] / [`intent_store::Store::age_job`]
//!   when a test runs a real-time runner and only shifts stored job rows;
//! - [`intent_store::Store::make_job_due_before`] /
//!   [`intent_store::Store::make_jobs_due_in_order`] to order due jobs without
//!   relying on insertion timing or `job_key` sort order.
//!
//! This lint scans test code across all crates (whole test files and
//! `#[cfg(test)]` / `#[cfg(all(test, ...))]` items as
//! `source_lint::test_code_files` defines them) and fails naming `file:line`
//! on any string literal containing an `UPDATE [schema.]job ... SET ...
//! due_at =` or `wake_due_at =` assignment outside [`EXEMPT_FILES`].
//!
//! Opt out with a standalone `// job-due-at: allow — <reason>` on the line
//! above the literal (or the line above the `sqlx::query` call opening it).
//! Malformed or stale markers also fail. Limit: SQL built dynamically across
//! separate string variables or formatted at runtime is not assembled.

use std::collections::BTreeSet;
use std::fs;

use intentd_test_support::source_lint::{
    lex, markers_by_line, split_statements, test_code_files, workspace_root, Marker, TestCodeText,
};

const TAG: &str = "job-due-at";

/// Store implementation files that own the `job` table and its test helpers,
/// plus this lint itself (for its fixture unit tests).
const EXEMPT_FILES: &[&str] = &[
    "crates/intent-store/src/job_repo.rs",
    "crates/intent-store/src/keyed_job_repo.rs",
    "crates/intent-store/src/postgres/jobs.rs",
    "crates/intent-store/src/postgres/keyed_jobs.rs",
    "crates/intent-store/tests/job_due_at_lint.rs",
];

#[derive(Debug, PartialEq, Eq)]
enum SqlTok {
    Word(String),
    Eq,
    Dot,
    Semi,
    Other,
}

/// Tokenizes SQL text into lowercase words (stripping SQL identifier quotes)
/// and the few punctuation marks needed to match `UPDATE [schema.]job SET ...
/// due_at =`.
fn sql_tokens(sql: &str) -> Vec<SqlTok> {
    let mut out = Vec::new();
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Skip single-quoted SQL string literals so string values cannot
        // impersonate keywords or column names.
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            out.push(SqlTok::Other);
            continue;
        }
        // Quoted SQL identifiers: "job", `job`, [job].
        if matches!(b, b'"' | b'`' | b'[') {
            let close = if b == b'[' { b']' } else { b };
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != close {
                i += 1;
            }
            let ident = sql[start..i].to_ascii_lowercase();
            if i < bytes.len() {
                i += 1;
            }
            if !ident.is_empty() {
                out.push(SqlTok::Word(ident));
            }
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            out.push(SqlTok::Word(sql[start..i].to_ascii_lowercase()));
            continue;
        }
        match b {
            b'=' => out.push(SqlTok::Eq),
            b'.' => out.push(SqlTok::Dot),
            b';' => out.push(SqlTok::Semi),
            _ => out.push(SqlTok::Other),
        }
        i += 1;
    }
    out
}

fn is_word(tok: &SqlTok, expected: &str) -> bool {
    matches!(tok, SqlTok::Word(w) if w == expected)
}

/// Returns `true` when `sql` contains an `UPDATE [schema.]job ... SET ...`
/// statement that assigns `due_at` or `wake_due_at`.
fn is_handwritten_job_due_at_update(sql: &str) -> bool {
    let toks = sql_tokens(sql);
    let mut i = 0;
    while i < toks.len() {
        if !is_word(&toks[i], "update") {
            i += 1;
            continue;
        }
        let mut j = i + 1;
        // Skip SQLite `OR <conflict>` or Postgres `ONLY`.
        if j + 1 < toks.len() && is_word(&toks[j], "or") {
            j += 2;
        } else if j < toks.len() && is_word(&toks[j], "only") {
            j += 1;
        }
        // Optional `schema.` prefix before the table name.
        if j + 2 < toks.len() && matches!(toks[j], SqlTok::Word(_)) && toks[j + 1] == SqlTok::Dot {
            j += 2;
        }
        if j >= toks.len() || !is_word(&toks[j], "job") {
            i += 1;
            continue;
        }
        j += 1;
        // Skip optional table alias before SET (e.g. `UPDATE job AS j SET`).
        while j < toks.len() && !is_word(&toks[j], "set") && toks[j] != SqlTok::Semi {
            j += 1;
        }
        if j >= toks.len() || !is_word(&toks[j], "set") {
            i = j + 1;
            continue;
        }
        j += 1;
        // Scan assignments in the SET clause until WHERE, RETURNING, FROM, or `;`.
        while j < toks.len()
            && toks[j] != SqlTok::Semi
            && !is_word(&toks[j], "where")
            && !is_word(&toks[j], "returning")
            && !is_word(&toks[j], "from")
        {
            if (is_word(&toks[j], "due_at") || is_word(&toks[j], "wake_due_at"))
                && j + 1 < toks.len()
                && toks[j + 1] == SqlTok::Eq
            {
                return true;
            }
            j += 1;
        }
        i = j + 1;
    }
    false
}

/// Maps each 1-based line number to the starting line of its enclosing
/// statement in `blanked`, so an opt-out marker placed above `sqlx::query(`
/// covers the SQL string literal on the next line too.
fn statement_start_for_line(blanked: &str, line: usize) -> Option<usize> {
    let stmts = split_statements(blanked);
    let mut best = None;
    for stmt in stmts {
        let span_lines = stmt.text.bytes().filter(|&b| b == b'\n').count();
        let end_line = stmt.line + span_lines;
        if stmt.line <= line && line <= end_line {
            best = Some(stmt.line);
        }
    }
    best
}

fn offenders_in(rel: &str, src: &str, whole: bool) -> Vec<String> {
    let lexed = lex(src);
    let text = TestCodeText::new(src, whole);
    let markers = markers_by_line(src, &lexed.line_comments, TAG);
    let mut used_markers = BTreeSet::new();
    let mut offenders = Vec::new();

    for (line, &state) in markers.iter().enumerate() {
        if state == Marker::Malformed {
            offenders.push(format!(
                "{rel}:{line}: malformed `{TAG}` opt-out marker (expected `// {TAG}: allow — <reason>`)"
            ));
        }
    }

    for lit in &lexed.literals {
        if !text.in_test(lit.offset) {
            continue;
        }
        let cooked = lit.cooked();
        if !is_handwritten_job_due_at_update(&cooked) {
            continue;
        }
        let candidate_lines = [
            lit.line.checked_sub(1),
            statement_start_for_line(&lexed.blanked, lit.line)
                .and_then(|start| start.checked_sub(1)),
        ];
        let mut allowed_by = None;
        for line in candidate_lines.into_iter().flatten() {
            if markers.get(line) == Some(&Marker::WithReason) {
                allowed_by = Some(line);
                break;
            }
        }
        if let Some(marker_line) = allowed_by {
            used_markers.insert(marker_line);
        } else {
            offenders.push(format!(
                "{rel}:{}: hand-written `UPDATE job SET ... due_at` in test code; use \
                 `intent_store::JobTestClock`, `Store::age_all_jobs` / `Store::age_job`, \
                 or `Store::make_job_due_before` / `Store::make_jobs_due_in_order`",
                lit.line
            ));
        }
    }

    for (line, &state) in markers.iter().enumerate() {
        if state == Marker::WithReason && !used_markers.contains(&line) {
            offenders.push(format!(
                "{rel}:{line}: stale `{TAG}` opt-out marker covers no `UPDATE job SET ... due_at` literal"
            ));
        }
    }

    offenders
}

#[test]
fn no_handwritten_job_due_at_updates_in_tests() {
    let root = workspace_root();
    let files = test_code_files(&root);
    assert!(!files.is_empty(), "found no Rust files under crates/");
    let mut offenders = Vec::new();
    for file in &files {
        if EXEMPT_FILES.contains(&file.rel.as_str()) {
            continue;
        }
        offenders.extend(offenders_in(&file.rel, &file.src, file.whole));
    }
    assert!(
        offenders.is_empty(),
        "hand-written `UPDATE job SET ... due_at` found in test code:\n{}",
        offenders.join("\n")
    );
}

#[test]
fn exempt_store_files_exist_and_define_shared_helpers() {
    let root = workspace_root();
    for rel in EXEMPT_FILES {
        assert!(
            root.join(rel).is_file(),
            "EXEMPT_FILES entry missing: {rel}"
        );
    }
    let sqlite = fs::read_to_string(root.join("crates/intent-store/src/keyed_job_repo.rs"))
        .expect("read keyed_job_repo.rs");
    let pg = fs::read_to_string(root.join("crates/intent-store/src/postgres/keyed_jobs.rs"))
        .expect("read postgres/keyed_jobs.rs");
    for method in ["age_job", "age_all_jobs", "make_job_due_before"] {
        assert!(
            sqlite.contains(&format!("pub async fn {method}(")),
            "keyed_job_repo.rs no longer defines `{method}`"
        );
        assert!(
            pg.contains(&format!("pub async fn {method}(")),
            "postgres/keyed_jobs.rs no longer defines `{method}`"
        );
    }
}

#[test]
fn catches_sqlite_postgres_multiline_and_quoted_backdates() {
    let cases = [
        r#"
#[tokio::test]
async fn t() {
    sqlx::query("UPDATE job SET due_at = 0 WHERE kind = ?").execute(p).await;
}
"#,
        r#"
#[tokio::test]
async fn t() {
    sqlx::query("update job set attempt = 0, DUE_AT = due_at - 1000 WHERE kind = ?").execute(p).await;
}
"#,
        r#"
#[tokio::test]
async fn t() {
    sqlx::query(
        "UPDATE public.job
         SET due_at = clock_timestamp() - interval '1 minute'
         WHERE tenant_id = $1"
    ).execute(p).await;
}
"#,
        r##"
#[tokio::test]
async fn t() {
    sqlx::query(r#"UPDATE "job" SET "wake_due_at" = 0 WHERE kind = ?"#).execute(p).await;
}
"##,
        r#"
#[tokio::test]
async fn t() {
    sqlx::query("UPDATE OR IGNORE job SET due_at = 0").execute(p).await;
}
"#,
    ];
    for (idx, src) in cases.iter().enumerate() {
        let hits = offenders_in("crates/example/tests/fake.rs", src, true);
        assert_eq!(
            hits.len(),
            1,
            "case {idx} should produce exactly 1 hit, got {hits:?}"
        );
    }
}

#[test]
fn allows_reads_inserts_non_due_updates_and_valid_markers() {
    let clean = r#"
#[tokio::test]
async fn t() {
    // UPDATE job SET due_at = 0 in a comment is ignored.
    let _ = sqlx::query("SELECT due_at FROM job WHERE kind = ?");
    let _ = sqlx::query("INSERT INTO job (kind, job_key, period_ms, due_at, created_at) VALUES (?, ?, ?, ?, ?)");
    let _ = sqlx::query("UPDATE job SET state = 'dead' WHERE due_at <= 0");
    let _ = sqlx::query("UPDATE workspace SET last_content_activity = ? WHERE id = ?");
    let _ = sqlx::query("UPDATE job SET last_error = 'due_at = 0' WHERE kind = ?");
    // job-due-at: allow — deliberate regression fixture for schema test
    let _ = sqlx::query("UPDATE job SET due_at = 0 WHERE kind = ?");
}
"#;
    let hits = offenders_in("crates/example/tests/clean.rs", clean, true);
    assert!(hits.is_empty(), "expected clean file, got {hits:?}");

    let malformed = r#"
#[tokio::test]
async fn t() {
    // job-due-at: allow
    let _ = sqlx::query("UPDATE job SET due_at = 0");
}
"#;
    let hits = offenders_in("crates/example/tests/bad_marker.rs", malformed, true);
    assert!(
        hits.iter().any(|h| h.contains("malformed")),
        "expected malformed marker error, got {hits:?}"
    );

    let stale = r#"
#[tokio::test]
async fn t() {
    // job-due-at: allow — leftover comment
    let _ = sqlx::query("SELECT due_at FROM job");
}
"#;
    let hits = offenders_in("crates/example/tests/stale_marker.rs", stale, true);
    assert!(
        hits.iter().any(|h| h.contains("stale")),
        "expected stale marker error, got {hits:?}"
    );
}
