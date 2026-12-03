//! Source lint: the shared e2e waits stay capped below nextest's kill.
//!
//! `INTENTD_TEST_TIMEOUT_MULTIPLIER` (3 under coverage) stretches test
//! budgets, but nextest's kill (`intentd_test_support::NEXTEST_KILL`, 180 s)
//! does not stretch. A 60 s daemon startup wait reached 180 s at 3x, so a
//! daemon that never came up was reported as a bare "timed out" instead of
//! the helper's message (intentd#3972, intentd#4002). The shared helpers in
//! `tests/common` and the suites that promise capped waits therefore use
//! `intentd_test_support::capped_test_timeout` or `TestBudget`.
//!
//! This lint fails, naming `file:line`, on any use of the uncapped stretch
//! in those files: the stretch functions, `TIMEOUT_MULTIPLIER_ENV`,
//! `mul_f64`/`mul_f32`, and `std::env::var("INTENTD_TEST_TIMEOUT_MULTIPLIER")`
//! (forwarding the variable with `var_os` to a child is fine). The one
//! exception is the `common::test_timeout` re-export itself, which other
//! suites call. There is no opt-out marker: a wait that must be longer than
//! `STEP_CEILING` cannot fit in nextest's kill anyway.
//!
//! Limits: it scans only the files below, so a new suite that promises
//! capped waits must be added to `FILES`, and it cannot see a multiplier
//! parsed by other means.

use std::path::{Path, PathBuf};

use intentd_test_support::source_lint::{lex, matching_close, tokenize, workspace_root, Token};

/// Identifiers that stretch a budget without the cap.
const UNCAPPED: &[&str] = &[
    "test_timeout",
    "scale_test_timeout",
    "test_timeout_multiplier",
    "timeout_multiplier",
    "TIMEOUT_MULTIPLIER_ENV",
    "mul_f64",
    "mul_f32",
];

const MULTIPLIER_ENV: &str = "INTENTD_TEST_TIMEOUT_MULTIPLIER";

/// Directories scanned recursively, relative to the workspace root.
const DIRS: &[&str] = &[
    "crates/intentd/tests/common",
    "crates/intentd/tests/e2e_remote_launch",
];

/// Single files scanned, relative to the workspace root.
const FILES: &[&str] = &[
    "crates/intentd/tests/e2e_pty_job_control.rs",
    "crates/intentd/tests/e2e_remote_launch.rs",
    "crates/intentd/tests/e2e_wss_agent_watch.rs",
    "crates/intentd/tests/e2e_wss_archive_parks_wakes.rs",
    "crates/intentd/tests/e2e_wss_report_debounce.rs",
];

/// 1-based lines of `src` that use an uncapped stretch, outside the body of
/// a `fn test_timeout` (the re-export) and outside comments and literals.
fn uncapped_uses(src: &str) -> Vec<usize> {
    let lexed = lex(src);
    let chars: Vec<char> = lexed.blanked.chars().collect();
    let tokens = tokenize(&chars);
    let mut lines = Vec::new();
    let mut i = 0;
    while let Some(token) = tokens.get(i) {
        if token.is("fn") && tokens.get(i + 1).is_some_and(|t| t.is("test_timeout")) {
            i = re_export_end(&tokens, i).unwrap_or(i + 2);
            continue;
        }
        if token.is_ident() && UNCAPPED.contains(&token.text.as_str()) {
            lines.push(token.line);
        }
        i += 1;
    }
    for literal in lexed.literals.iter().filter(|l| l.text == MULTIPLIER_ENV) {
        let before = tokens.partition_point(|t| t.end <= literal.offset);
        if before >= 2 && tokens[before - 1].is("(") && tokens[before - 2].is("var") {
            lines.push(literal.line);
        }
    }
    lines.sort_unstable();
    lines.dedup();
    lines
}

/// Index past the body of the `fn` at `at`.
fn re_export_end(tokens: &[Token], at: usize) -> Option<usize> {
    let open = at + tokens[at..].iter().position(|t| t.is("{"))?;
    matching_close(tokens, open).map(|close| close + 1)
}

fn rust_files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display())) {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            rust_files_under(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn shared_waits_never_use_the_uncapped_stretch() {
    let root = workspace_root();
    let mut files: Vec<PathBuf> = FILES.iter().map(|f| root.join(f)).collect();
    for dir in DIRS {
        rust_files_under(&root.join(dir), &mut files);
    }
    let mut offenders = Vec::new();
    for file in &files {
        let src = std::fs::read_to_string(file).unwrap_or_else(|e| {
            panic!(
                "{}: {e} (renamed? update shared_budget_lint)",
                file.display()
            )
        });
        for line in uncapped_uses(&src) {
            offenders.push(format!(
                "{}:{line}",
                file.strip_prefix(&root).unwrap().display()
            ));
        }
    }
    assert!(
        offenders.is_empty(),
        "these waits use the uncapped test_timeout stretch, which reaches nextest's kill at \
         the 3x coverage multiplier and turns a stall into a bare \"timed out\"; use \
         intentd_test_support::capped_test_timeout or TestBudget::step: {offenders:?}"
    );
}

#[test]
fn scanner_finds_uncapped_uses_only() {
    let src = r#"
pub fn test_timeout(base: Duration) -> Duration {
    intentd_test_support::test_timeout(base)
}
fn a() -> Duration { capped_test_timeout(Duration::from_secs(60)) }
// test_timeout(Duration::from_secs(60)) in a comment
fn b() -> &'static str { "test_timeout(x)" }
fn c() -> Duration { common::test_timeout(Duration::from_secs(60)) }
fn d() -> f64 { intentd_test_support::test_timeout_multiplier() }
use intentd_test_support::scale_test_timeout as stretch;
fn e() -> Duration { test_timeout(Duration::from_secs(1)).min(CAP) + test_timeout(ONE) }
fn f() -> Duration { BASE.mul_f64(3.0) }
fn g() -> Option<String> { std::env::var("INTENTD_TEST_TIMEOUT_MULTIPLIER").ok() }
fn h(cmd: &mut Command) { cmd.env("INTENTD_TEST_TIMEOUT_MULTIPLIER", std::env::var_os("INTENTD_TEST_TIMEOUT_MULTIPLIER").unwrap()); }
fn i() -> Option<String> { std::env::var(intentd_test_support::TIMEOUT_MULTIPLIER_ENV).ok() }
"#;
    assert_eq!(uncapped_uses(src), vec![8, 9, 10, 11, 12, 13, 15]);
}
