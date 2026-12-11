//! Source lint: every production [`JobHandler`] across all crates must have a
//! cancel-at-every-waiting-point test in `crates/intent-app/tests/job_cancel_safety.rs`
//! calling `sweep_job_handler_cancellations`, and `crates/intent-services/src/jobs/tests.rs`
//! must keep cancel-at-every-waiting-point sweeps for both `JobRunner::pass`
//! (`take`) and `Services::run_job_now`.
//!
//! Three replica-work bugs escaped unit tests until long two-daemon stress runs
//! hit them (~1-2 in 100 runs): split hook outcome writes (intentd#4306),
//! leaked runner take leases (intentd#4309), and leaked `run_job_now` leases
//! (intentd#4315). Running each job handler under cancel injection catches any
//! new split-write or lease-leak bug deterministically in the PR that adds it.
//!
//! Heuristic: scans non-test files under `crates/*/src/**` (blanking comments,
//! literals, and `#[cfg(test)]` items via `intentd_test_support::source_lint`)
//! for `impl [path::]JobHandler for <Type>`, then checks that every discovered
//! `<Type>` appears inside a `#[tokio::test]` function in
//! `crates/intent-app/tests/job_cancel_safety.rs` whose body calls
//! `sweep_job_handler_cancellations`. Also verifies `jobs/tests.rs` has
//! `#[tokio::test]` functions calling both `cancel_at_point_local` (or
//! `cancel_at_point`) and `cancel_after_pending` on both `runner.pass()` and
//! `run_job_now`. No opt-out marker: every registered job handler must be
//! cancel-safe.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use intentd_test_support::source_lint::{
    blank_cfg_test_items, crate_src_files, is_conventional_test_file, lex, matching_close,
    tokenize_str, workspace_root, Token,
};

/// Test-only `src/` files that define test-fixture `JobHandler`s under
/// `cfg(any(test, feature = "test-hooks"))` (not production handlers).
const TEST_ONLY_HANDLER_FILES: &[&str] = &[
    "crates/intent-services/src/jobs/cancel_harness.rs",
    "crates/intent-services/src/jobs/keyed_tests.rs",
    "crates/intent-services/src/jobs/test_block.rs",
];

fn is_ident(tok: &Token) -> bool {
    tok.text
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
}

/// Finds every `impl [path::]JobHandler for <Type>` in already-blanked code,
/// returning `(type_name, line)`.
fn find_job_handler_impls(code: &str) -> Vec<(String, usize)> {
    let tokens = tokenize_str(code);
    let mut found = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i].text != "impl" {
            i += 1;
            continue;
        }
        let impl_line = tokens[i].line;
        let mut j = i + 1;
        // Skip optional generic parameter list `impl<...>`.
        if j < tokens.len() && tokens[j].text == "<" {
            let mut depth = 1usize;
            j += 1;
            while j < tokens.len() && depth > 0 {
                if tokens[j].text == "<" {
                    depth += 1;
                } else if tokens[j].text == ">" {
                    depth -= 1;
                }
                j += 1;
            }
        }
        // Walk a trait path (`[crate::jobs::]JobHandler`) up to `for`.
        let mut last_segment: Option<&str> = None;
        while j < tokens.len()
            && tokens[j].text != "for"
            && (is_ident(&tokens[j]) || tokens[j].text == "::")
        {
            if is_ident(&tokens[j]) {
                last_segment = Some(&tokens[j].text);
            }
            j += 1;
        }
        if last_segment == Some("JobHandler")
            && j + 1 < tokens.len()
            && tokens[j].text == "for"
            && is_ident(&tokens[j + 1])
        {
            found.push((tokens[j + 1].text.clone(), impl_line));
            i = j + 2;
        } else {
            i += 1;
        }
    }
    found
}

/// Extracts the token slices of every `#[tokio::test ...]` function body in
/// `src`, paired with the function name.
fn tokio_test_bodies(src: &str) -> Vec<(String, Vec<Token>)> {
    let lexed = lex(src);
    let tokens = tokenize_str(&lexed.blanked);
    let mut out = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i].text != "#" || i + 1 >= tokens.len() || tokens[i + 1].text != "[" {
            i += 1;
            continue;
        }
        let Some(attr_close) = matching_close(&tokens, i + 1) else {
            break;
        };
        let is_tokio_test = tokens[i + 2..attr_close]
            .windows(3)
            .any(|w| w[0].text == "tokio" && w[1].text == "::" && w[2].text == "test");
        if !is_tokio_test {
            i = attr_close + 1;
            continue;
        }
        // Advance past any additional attributes and `async fn <name>(...) { ... }`.
        let mut j = attr_close + 1;
        while j < tokens.len() && tokens[j].text == "#" {
            if j + 1 < tokens.len() && tokens[j + 1].text == "[" {
                if let Some(c) = matching_close(&tokens, j + 1) {
                    j = c + 1;
                    continue;
                }
            }
            break;
        }
        while j < tokens.len() && tokens[j].text != "fn" && tokens[j].text != "{" {
            j += 1;
        }
        if j + 1 >= tokens.len() || tokens[j].text != "fn" {
            i = attr_close + 1;
            continue;
        }
        let fn_name = tokens[j + 1].text.clone();
        // Find opening `{` of the function body at the same bracket depth.
        let mut k = j + 2;
        while k < tokens.len() && tokens[k].text != "{" {
            k += 1;
        }
        if k >= tokens.len() {
            break;
        }
        let Some(body_close) = matching_close(&tokens, k) else {
            break;
        };
        out.push((fn_name, tokens[k + 1..body_close].to_vec()));
        i = body_close + 1;
    }
    out
}

fn body_calls(body: &[Token], callee: &str) -> bool {
    body.windows(2)
        .any(|w| w[0].text == callee && w[1].text == "(")
}

fn body_contains_ident(body: &[Token], ident: &str) -> bool {
    body.iter().any(|t| t.text == ident)
}

#[test]
fn every_production_job_handler_has_cancel_safety_test() {
    let root = workspace_root();
    let mut handlers: BTreeMap<String, String> = BTreeMap::new();

    for path in crate_src_files(&root) {
        let rel = path.strip_prefix(&root).unwrap_or(&path);
        let rel_str = rel.to_string_lossy().replace('\\', "/");
        if is_conventional_test_file(rel)
            || TEST_ONLY_HANDLER_FILES.iter().any(|skip| rel_str == *skip)
        {
            continue;
        }
        let src = fs::read_to_string(&path).expect("read crate source");
        let lexed = lex(&src);
        let prod = blank_cfg_test_items(&lexed.blanked);
        for (ty, line) in find_job_handler_impls(&prod) {
            handlers.insert(ty, format!("{rel_str}:{line}"));
        }
    }

    assert!(
        !handlers.is_empty(),
        "expected to discover production JobHandler implementations under crates/*/src/"
    );

    let suite_path = root.join("crates/intent-app/tests/job_cancel_safety.rs");
    let suite_src = fs::read_to_string(&suite_path).expect("read job_cancel_safety.rs");
    let bodies = tokio_test_bodies(&suite_src);

    let mut covered: BTreeSet<String> = BTreeSet::new();
    for (_name, body) in &bodies {
        if !body_calls(body, "sweep_job_handler_cancellations") {
            continue;
        }
        for ty in handlers.keys() {
            if body_contains_ident(body, ty) {
                covered.insert(ty.clone());
            }
        }
    }

    let missing: Vec<String> = handlers
        .iter()
        .filter(|(ty, _)| !covered.contains(*ty))
        .map(|(ty, loc)| format!("  - {ty} ({loc})"))
        .collect();

    assert!(
        missing.is_empty(),
        "every production JobHandler must have a #[tokio::test] in \
         crates/intent-app/tests/job_cancel_safety.rs calling \
         sweep_job_handler_cancellations:\n{}",
        missing.join("\n")
    );
}

#[test]
fn runner_take_and_run_job_now_have_cancel_safety_sweeps() {
    let root = workspace_root();
    let jobs_tests = root.join("crates/intent-services/src/jobs/tests.rs");
    let src = fs::read_to_string(&jobs_tests).expect("read jobs/tests.rs");
    let bodies = tokio_test_bodies(&src);

    let has_boundary_sweep = |body: &[Token]| {
        body_calls(body, "cancel_at_point_local") || body_calls(body, "cancel_at_point")
    };

    let has_runner_pass_sweep = bodies.iter().any(|(_, body)| {
        has_boundary_sweep(body)
            && body_calls(body, "cancel_after_pending")
            && body
                .windows(3)
                .any(|w| w[0].text == "runner" && w[1].text == "." && w[2].text == "pass")
    });
    assert!(
        has_runner_pass_sweep,
        "crates/intent-services/src/jobs/tests.rs must keep a #[tokio::test] sweeping \
         both cancel_at_point[_local] and cancel_after_pending over runner.pass() (intentd#4309)"
    );

    let has_run_job_now_sweep = bodies.iter().any(|(_, body)| {
        has_boundary_sweep(body)
            && body_calls(body, "cancel_after_pending")
            && body_calls(body, "run_job_now")
    });
    assert!(
        has_run_job_now_sweep,
        "crates/intent-services/src/jobs/tests.rs must keep a #[tokio::test] sweeping \
         both cancel_at_point[_local] and cancel_after_pending over run_job_now (intentd#4315)"
    );
}

#[test]
fn finder_recognizes_qualified_and_generic_job_handler_impls() {
    let sample = r"
        impl JobHandler for PlainJob {}
        impl crate::jobs::JobHandler for QualifiedJob {}
        impl<T> intent_services::jobs::JobHandler for GenericJob {}
        impl OtherTrait for IgnoredType {}
    ";
    let found: Vec<String> = find_job_handler_impls(sample)
        .into_iter()
        .map(|(ty, _)| ty)
        .collect();
    assert_eq!(found, vec!["PlainJob", "QualifiedJob", "GenericJob"]);
}

#[test]
fn test_only_handler_files_all_exist() {
    let root = workspace_root();
    for rel in TEST_ONLY_HANDLER_FILES {
        assert!(
            Path::new(&root).join(rel).is_file(),
            "stale TEST_ONLY_HANDLER_FILES entry: {rel}"
        );
    }
}
