//! Source lint: test waits stay capped below nextest's kill.
//!
//! `INTENTD_TEST_TIMEOUT_MULTIPLIER` (3 under coverage) stretches test
//! budgets, but nextest's kill (`intentd_test_support::NEXTEST_KILL`, 180 s)
//! does not stretch. A 60 s daemon startup wait reached 180 s at 3x, so a
//! daemon that never came up was reported as a bare "timed out" instead of
//! the helper's message (intentd#3972, intentd#4002). So
//! `intentd_test_support::test_timeout` caps every stretched wait at
//! `STEP_CEILING`, and `TestBudget` bounds a whole multi-step test.
//!
//! This lint keeps the uncapped stretch rare and explained. Across every
//! `.rs` file under `crates/`, each use of `uncapped_test_timeout`,
//! `scale_test_timeout`, `test_timeout_multiplier`,
//! `intentd_test_support::timeout_multiplier` (also under a renamed import)
//! or a `std::env::var` read of the multiplier setting needs a
//! standalone `// uncapped-budget: allow — <reason>` comment above it: on the
//! line above, or above the first line of its expression (comment and blank
//! lines in between are fine; a line ending in `;`, `{`, `}` or `,` ends the
//! search). The reason says why the value is not a wait, or why the test
//! may outlive the default kill (a manual `#[ignore]` fixture, a nextest
//! override that raises the kill).
//!
//! The shared helpers in `tests/common` and the suites listed below promise
//! capped waits outright: there, all of the above fail even with a marker,
//! and so do `mul_f64` / `mul_f32` and `TIMEOUT_MULTIPLIER_ENV` (forwarding
//! the variable to a child with `var_os` is fine everywhere).
//!
//! Limits: a multiplier parsed without `std::env::var`, or one of these
//! functions reached through a module alias, is not seen.

use std::path::{Path, PathBuf};

use intentd_test_support::source_lint::{
    lex, markers_by_line, rust_files, tokenize, workspace_root, Marker, Token,
};

const TAG: &str = "uncapped-budget";

/// The uncapped stretch, wherever it appears.
const UNCAPPED: &[&str] = &[
    "uncapped_test_timeout",
    "scale_test_timeout",
    "test_timeout_multiplier",
];

/// Raw multiplier arithmetic, forbidden only in the [`STRICT_FILES`] /
/// [`STRICT_DIRS`] that promise capped waits.
const RAW: &[&str] = &["TIMEOUT_MULTIPLIER_ENV", "mul_f64", "mul_f32"];

const MULTIPLIER_ENV: &str = "INTENTD_TEST_TIMEOUT_MULTIPLIER";

/// Files that define the stretch rather than use it.
const DEFINERS: &[&str] = &[
    "crates/intentd-test-support/src/timeout.rs",
    "crates/intentd-test-support/src/lib.rs",
];

const STRICT_DIRS: &[&str] = &[
    "crates/intentd/tests/common",
    "crates/intentd/tests/e2e_remote_launch",
];

const STRICT_FILES: &[&str] = &[
    "crates/intentd/tests/e2e_pty_job_control.rs",
    "crates/intentd/tests/e2e_remote_launch.rs",
    "crates/intentd/tests/e2e_wss_agent_watch.rs",
    "crates/intentd/tests/e2e_wss_archive_parks_wakes.rs",
    "crates/intentd/tests/e2e_wss_report_debounce.rs",
];

/// Lines (1-based) of `src` that break the rules, each with what it found.
fn findings(src: &str, strict: bool) -> Vec<(usize, &'static str)> {
    let lexed = lex(src);
    let chars: Vec<char> = lexed.blanked.chars().collect();
    let blanked_lines: Vec<&str> = lexed.blanked.lines().collect();
    let markers = markers_by_line(src, &lexed.line_comments, TAG);
    let tokens = tokenize(&chars);
    let in_use = use_statement_mask(&tokens);
    let aliases = renamed_imports(&tokens, &in_use);
    let mut hits: Vec<usize> = Vec::new();
    let mut out = Vec::new();
    for (i, token) in tokens.iter().enumerate() {
        if in_use[i] || !token.is_ident() {
            continue;
        }
        let name = token.text.as_str();
        let via_support =
            i >= 2 && tokens[i - 1].is("::") && tokens[i - 2].is("intentd_test_support");
        if UNCAPPED.contains(&name)
            || aliases.iter().any(|a| a == name)
            || (name == "timeout_multiplier" && via_support)
        {
            hits.push(i);
        } else if strict && RAW.contains(&name) {
            out.push((token.line, "raw multiplier in a capped-only file"));
        } else if name == "TIMEOUT_MULTIPLIER_ENV" && reads_env(&tokens, i) {
            hits.push(i);
        }
    }
    for literal in lexed.literals.iter().filter(|l| l.text == MULTIPLIER_ENV) {
        let at = tokens.partition_point(|t| t.end <= literal.offset);
        if at >= 2 && tokens[at - 1].is("(") && tokens[at - 2].is("var") {
            hits.push(at - 2);
        }
    }
    for i in hits {
        out.extend(judge(strict, &markers, &blanked_lines, &tokens[i]));
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// A use of the uncapped stretch at `token`: never allowed in a strict file,
/// elsewhere only under a well-formed marker.
fn judge(
    strict: bool,
    markers: &[Marker],
    blanked_lines: &[&str],
    token: &Token,
) -> Option<(usize, &'static str)> {
    if strict {
        return Some((token.line, "uncapped stretch in a capped-only file"));
    }
    match marker_above(markers, blanked_lines, token) {
        Marker::WithReason => None,
        Marker::Malformed => Some((token.line, "malformed uncapped-budget marker")),
        Marker::Absent => Some((token.line, "uncapped stretch without a marker")),
    }
}

/// Whether the token at `i` is the argument of `std::env::var(` (possibly
/// path-qualified), i.e. a read of the multiplier setting.
fn reads_env(tokens: &[Token], i: usize) -> bool {
    let mut j = i;
    while j >= 2 && tokens[j - 1].is("::") && tokens[j - 2].is_ident() {
        j -= 2;
    }
    j >= 2 && tokens[j - 1].is("(") && tokens[j - 2].is("var")
}

/// Which tokens sit inside a `use …;` statement.
fn use_statement_mask(tokens: &[Token]) -> Vec<bool> {
    let mut mask = vec![false; tokens.len()];
    let mut inside = false;
    for (i, token) in tokens.iter().enumerate() {
        if token.is("use") {
            inside = true;
        }
        mask[i] = inside;
        if inside && token.is(";") {
            inside = false;
        }
    }
    mask
}

/// Local names that stand for the uncapped stretch after an import: a
/// renamed import (`uncapped_test_timeout as step`) and a bare imported
/// `timeout_multiplier`.
fn renamed_imports(tokens: &[Token], in_use: &[bool]) -> Vec<String> {
    let mut out = Vec::new();
    for (i, token) in tokens.iter().enumerate() {
        let name = token.text.as_str();
        if !in_use[i] || !(UNCAPPED.contains(&name) || name == "timeout_multiplier") {
            continue;
        }
        let renamed = tokens.get(i + 1).is_some_and(|t| t.is("as"));
        match tokens.get(i + 2) {
            Some(alias) if renamed && alias.is_ident() => out.push(alias.text.clone()),
            _ if name == "timeout_multiplier" => out.push(name.to_owned()),
            _ => {}
        }
    }
    out
}

/// The marker on the comment lines above `token`'s expression.
fn marker_above(markers: &[Marker], blanked_lines: &[&str], token: &Token) -> Marker {
    for line in (1..token.line).rev() {
        match markers.get(line) {
            Some(Marker::WithReason) => return Marker::WithReason,
            Some(Marker::Malformed) => return Marker::Malformed,
            _ => {}
        }
        let text = blanked_lines.get(line - 1).map_or("", |l| l.trim_end());
        if text.ends_with([';', '{', '}', ',']) {
            break;
        }
    }
    Marker::Absent
}

fn rel(root: &Path, path: &Path) -> String {
    path.strip_prefix(root).unwrap().display().to_string()
}

#[test]
fn test_waits_never_use_the_uncapped_stretch_unexplained() {
    let root = workspace_root();
    let mut strict: Vec<PathBuf> = STRICT_FILES.iter().map(|f| root.join(f)).collect();
    for dir in STRICT_DIRS {
        strict.extend(rust_files(&root.join(dir)));
    }
    for file in &strict {
        assert!(
            file.is_file(),
            "{} is gone: update shared_budget_lint",
            rel(&root, file)
        );
    }
    let mut offenders = Vec::new();
    for file in rust_files(&root.join("crates")) {
        let path = rel(&root, &file);
        if DEFINERS.contains(&path.as_str()) {
            continue;
        }
        let Ok(src) = std::fs::read_to_string(&file) else {
            continue;
        };
        for (line, what) in findings(&src, strict.contains(&file)) {
            offenders.push(format!("{path}:{line}: {what}"));
        }
    }
    assert!(
        offenders.is_empty(),
        "intentd_test_support::test_timeout caps a wait below nextest's kill, so a stall \
         fails with its own message instead of a bare \"timed out\" at the 3x coverage \
         multiplier. Use it (or TestBudget::step). For a value that is not a wait, a manual \
         #[ignore] fixture, or a test under a raised-kill override, call \
         uncapped_test_timeout with `// uncapped-budget: allow — <reason>` above it:\n{}",
        offenders.join("\n")
    );
}

#[test]
fn scanner_flags_unmarked_and_raw_stretches() {
    let src = r#"
use intentd_test_support::{test_timeout, uncapped_test_timeout};
fn a() -> Duration { test_timeout(Duration::from_secs(600)) }
fn b() -> Duration { uncapped_test_timeout(Duration::from_secs(600)) }
fn c() -> Duration {
    // uncapped-budget: allow — a backoff instant, not a wait
    uncapped_test_timeout(Duration::from_secs(600))
}
fn d() -> Slot {
    Slot {
        interval: 5,
        // uncapped-budget: allow — a flow expiry, not a wait
        deadline: Instant::now()
            + intentd_test_support::uncapped_test_timeout(Duration::from_secs(600)),
    }
}
fn e() -> f64 {
    // uncapped-budget: allow
    intentd_test_support::test_timeout_multiplier()
}
fn f() -> f64 { intentd_test_support::timeout_multiplier(None) }
fn g(m: Option<&str>) -> Duration { scale_test_timeout(ONE, m) }
// uncapped-budget: allow — too far away
fn h() -> Duration {
    uncapped_test_timeout(ONE)
}
fn i() -> Duration { BASE.mul_f64(3.0) }
fn j() -> Option<String> { std::env::var("INTENTD_TEST_TIMEOUT_MULTIPLIER").ok() }
fn k(cmd: &mut Command) { cmd.env("INTENTD_TEST_TIMEOUT_MULTIPLIER", std::env::var_os("INTENTD_TEST_TIMEOUT_MULTIPLIER").unwrap()); }
// "uncapped_test_timeout(x)" in a comment
use intentd_test_support::uncapped_test_timeout as stretch;
fn l() -> Duration { stretch(ONE) }
use intentd_test_support::timeout_multiplier;
fn m() -> f64 { timeout_multiplier(None) }
fn n() -> Option<String> { std::env::var(intentd_test_support::TIMEOUT_MULTIPLIER_ENV).ok() }
"#;
    let lines = |strict| {
        findings(src, strict)
            .into_iter()
            .map(|(line, _)| line)
            .collect::<Vec<_>>()
    };
    assert_eq!(lines(false), vec![4, 19, 21, 22, 25, 28, 32, 34, 35]);
    assert_eq!(
        lines(true),
        vec![4, 7, 14, 19, 21, 22, 25, 27, 28, 32, 34, 35]
    );
    assert_eq!(
        findings(src, true)[1],
        (7, "uncapped stretch in a capped-only file")
    );
    assert_eq!(
        findings(src, false)[1].1,
        "malformed uncapped-budget marker"
    );
}
