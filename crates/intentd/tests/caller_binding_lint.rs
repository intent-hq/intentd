//! Source lint: service-layer background tasks bind a `Caller`.
//!
//! Every `intent-services` capability gate refuses an unbound request
//! (`current_caller() == None`, fail-closed — multiplayer w3). `Caller` is a
//! `tokio::task_local!`, so a bare `tokio::spawn` drops the binding and the
//! spawned work reaches the gates unbound: the event fan-out, refreshers,
//! timers and finalisers would all be refused. Production code in
//! `intent-services` and the `intentd` composition root therefore spawns
//! daemon-internal work through `intent_core::spawn_daemon` (binds
//! `Caller::Daemon`) or re-establishes the request's caller with
//! `intent_core::with_caller`; this lint fails naming the `file:line` of every
//! bare `tokio::spawn(` (or `intent_core::spawn_detached(`, which binds no
//! caller either) in that production code. (The transport re-binds the
//! request caller in its own spawn sites and is covered by its e2e suite.)
//!
//! Test code is exempt as `source_lint::test_code_files` classifies it: whole
//! test files (`tests.rs`, `*_tests.rs`, `tests/` dirs, out-of-line test
//! modules such as `source_tests/`) and every `#[cfg(test)]`,
//! `#[cfg(all(test, …))]` and `#[cfg(any(test, feature = "test-hooks"))]`
//! item, which makes `test_support` test code too. A hand-rolled check that knew
//! only an exact `#[cfg(test)]` line ejected intentd#3391 from the merge
//! queue over a `#[cfg(all(test, debug_assertions))]` module (merge-group run
//! 43704464258).
//!
//! A spawn that provably never reaches the service layer may opt out with
//! `// caller-binding: allow — <reason>` on the line above or trailing the
//! spawn's line; the reason is required.
//!
//! A second lint here keeps the request-write scope's tripwire complete
//! (stateless replicas stage C, `intent_core::request_scope`): a task does not
//! inherit the scope, so work spawned from an allow-listed request writes as
//! the owner, unseen. In `intent-services` and `intent-store` production code,
//! detached work goes through a helper that records the tripwire
//! (`spawn_daemon`, `spawn_with_current_caller`, `spawn_detached`). A raw
//! `tokio::spawn(` / `tokio::task::spawn(`, or a `JoinSet` (its tasks run
//! outside the scope too), needs `// request-scope: allow — <reason>` in the
//! comment block right above it or trailing its line.

use intentd_test_support::source_lint::{
    classify_marker, test_code_files, tokenize, workspace_root, Marker, TestCodeText, Token,
};

const TAG: &str = "caller-binding";
const SCANNED: &[&str] = &["crates/intent-services/src/", "crates/intentd/src/"];

/// The line of every `tokio::spawn(` outside test code in `src` with no
/// well-formed marker above it or trailing it.
fn bare_spawns(src: &str, whole: bool) -> Vec<usize> {
    if whole {
        return Vec::new();
    }
    let text = TestCodeText::new(src, false);
    let allowed = |line: usize| {
        text.lexed.line_comments.iter().any(|c| {
            let adjacent = if c.standalone {
                c.line + 1 == line
            } else {
                c.line == line
            };
            adjacent && classify_marker(&c.text, TAG) == Marker::WithReason
        })
    };
    let tokens = tokenize(&text.chars);
    let mut lines: Vec<usize> = tokens
        .windows(4)
        .filter_map(|window| {
            let [krate, sep, spawn, open] = window else {
                return None;
            };
            (krate.is("tokio")
                && sep.is("::")
                && spawn.is("spawn")
                && open.is("(")
                && !text.in_test(krate.start)
                && !allowed(krate.line))
            .then_some(krate.line)
        })
        .collect();
    // `intent_core::spawn_detached` binds no caller either: same rule.
    lines.extend(tokens.windows(3).filter_map(|window| {
        let [before, spawn, open] = window else {
            return None;
        };
        ((spawn.is("spawn_detached")
            || spawn.is("spawn_detached_on")
            || spawn.is("spawn_detached_on_carrying_scope"))
            && open.is("(")
            && !before.is("fn")
            && !text.in_test(spawn.start)
            && !allowed(spawn.line))
        .then_some(spawn.line)
    }));
    lines.sort_unstable();
    lines
}

#[test]
fn service_layer_spawns_bind_a_caller() {
    let root = workspace_root();
    let mut scanned = 0;
    let mut offenders = Vec::new();
    for file in test_code_files(&root) {
        if !SCANNED.iter().any(|dir| file.rel.starts_with(dir)) {
            continue;
        }
        scanned += 1;
        for line in bare_spawns(&file.src, file.whole) {
            offenders.push(format!("{}:{line}", file.rel));
        }
    }
    assert!(scanned > 0, "no sources found under {SCANNED:?}");
    assert!(
        offenders.is_empty(),
        "bare `tokio::spawn(` in service-layer production code drops the task-local `Caller`; \
         use `intent_core::spawn_daemon` (or re-bind with `with_caller`), or annotate a spawn \
         that provably never reaches a capability gate with `// {TAG}: allow — <reason>`:\n  {}",
        offenders.join("\n  ")
    );
}

#[test]
fn markers_need_a_reason_and_adjacency() {
    let src = "\
fn a() {
    tokio::spawn(async move {});
    tokio::spawn(async move {}); // caller-binding: allow
    tokio::spawn(async move {}); // caller-binding: allow —
    tokio::spawn(async move {}); // caller-binding: allow — never touches the api
    // caller-binding: allow — never touches the api
    tokio::spawn(async move {});
    // caller-binding: allow — too far away

    tokio::spawn(async move {});
    // tokio::spawn(async move {});
    let s = \"tokio::spawn(\";
    spawn_daemon(async move {});
    tokio::spawn(with_caller(caller, future));
    ::tokio::spawn(
        async move {},
    );
    intent_core::spawn_detached(async move {});
    // caller-binding: allow — never touches the api
    spawn_detached(async move {});
    intent_core::caller::spawn_detached_on_carrying_scope(&runtime, async move {});
}
pub fn spawn_detached<F>(f: F) {}
";
    assert_eq!(bare_spawns(src, false), vec![2, 3, 4, 10, 14, 15, 18, 21]);
    assert!(bare_spawns(src, true).is_empty());
}

#[test]
fn test_modules_are_skipped_whatever_their_cfg() {
    let src = "\
fn prod() {
    tokio::spawn(async {});
}
#[cfg(test)]
mod tests {
    fn t() {
        tokio::spawn(async {});
    }
}
#[cfg(all(test, debug_assertions))]
mod debug_tests {
    fn t() {
        tokio::spawn(async {});
    }
}
#[cfg(any(test, feature = \"test-hooks\"))]
pub(crate) fn hook() { tokio::spawn(async {}); }
#[cfg(not(test))]
fn not_test() { tokio::spawn(async {}); }
fn after() { tokio::spawn(async {}); }
";
    assert_eq!(bare_spawns(src, false), vec![2, 19, 20]);
}

const SCOPE_TAG: &str = "request-scope";
const SCOPE_SCANNED: &[&str] = &["crates/intent-services/src/", "crates/intent-store/src/"];

/// The line of every raw spawn outside test code in `src` (`tokio::spawn(`,
/// `tokio::task::spawn(`, `spawn_local(`, `thread::spawn(`, a
/// `runtime` / `handle` / `rt` / `Handle::current()` `.spawn(`, and any
/// `JoinSet::` path) with no
/// well-formed `request-scope` marker in the comment block right above it
/// or trailing its line.
fn unscoped_spawns(src: &str, whole: bool) -> Vec<usize> {
    if whole {
        return Vec::new();
    }
    let text = TestCodeText::new(src, false);
    let comments = &text.lexed.line_comments;
    let marked = |line: usize| {
        let has_marker = |l: usize, standalone: bool| {
            comments.iter().any(|c| {
                c.line == l
                    && c.standalone == standalone
                    && classify_marker(&c.text, SCOPE_TAG) == Marker::WithReason
            })
        };
        if has_marker(line, false) {
            return true;
        }
        // Walk up the contiguous run of comment-only lines above `line`.
        let mut above = line - 1;
        while above > 0 && comments.iter().any(|c| c.line == above && c.standalone) {
            if has_marker(above, true) {
                return true;
            }
            above -= 1;
        }
        false
    };
    let tokens = tokenize(&text.chars);
    let is = |t: &[Token], words: &[&str]| {
        t.len() >= words.len() && t.iter().zip(words).all(|(t, w)| t.is(w))
    };
    let mut lines = Vec::new();
    for i in 0..tokens.len() {
        let rest = &tokens[i..];
        let hit = is(rest, &["tokio", "::", "spawn", "("])
            || is(rest, &["tokio", "::", "task", "::", "spawn", "("])
            || is(rest, &["spawn_local", "("])
            || is(rest, &["thread", "::", "spawn", "("])
            || is(rest, &["runtime", ".", "spawn", "("])
            || is(rest, &["handle", ".", "spawn", "("])
            || is(rest, &["rt", ".", "spawn", "("])
            || is(
                rest,
                &["Handle", "::", "current", "(", ")", ".", "spawn", "("],
            )
            || is(rest, &["JoinSet", "::"]);
        let start = &tokens[i];
        if hit && !text.in_test(start.start) && !marked(start.line) {
            lines.push(start.line);
        }
    }
    lines
}

#[test]
fn service_and_store_spawns_keep_the_request_scope_visible() {
    let root = workspace_root();
    let mut scanned = 0;
    let mut offenders = Vec::new();
    for file in test_code_files(&root) {
        if !SCOPE_SCANNED.iter().any(|dir| file.rel.starts_with(dir)) {
            continue;
        }
        scanned += 1;
        for line in unscoped_spawns(&file.src, file.whole) {
            offenders.push(format!("{}:{line}", file.rel));
        }
    }
    assert!(scanned > 0, "no sources found under {SCOPE_SCANNED:?}");
    assert!(
        offenders.is_empty(),
        "a task spawned from a request-write scope drops it and writes as the owner, unseen \
         (intent_core::request_scope); spawn detached work with `intent_core::spawn_daemon`, \
         `spawn_with_current_caller` or `spawn_detached` (each records the tripwire), or \
         annotate a spawn or JoinSet that cannot write under a scope with \
         `// {SCOPE_TAG}: allow — <reason>`:\n  {}",
        offenders.join("\n  ")
    );
}

#[test]
fn request_scope_markers_need_a_reason_and_adjacency() {
    let src = "\
fn a() {
    tokio::spawn(async move {});
    tokio::task::spawn(async move {}); // request-scope: allow —
    tokio::spawn(async move {}); // request-scope: allow — awaited in place
    // caller-binding: allow — pipe I/O only
    // request-scope: allow — pipe I/O only, no store access
    tokio::spawn(async move {});
    // request-scope: allow — too far away

    tokio::spawn(async move {});
    let mut set = tokio::task::JoinSet::new();
    let set: JoinSet<()> = JoinSet::default();
    // request-scope: allow — joined in place, read-only probes
    let mut probes = JoinSet::new();
    intent_core::spawn_detached(async move {});
    spawn_daemon(async move {});
    // tokio::spawn(async move {});
    let s = \"tokio::spawn(\";
    runtime.spawn(async move {});
    std::thread::spawn(move || {});
    let typed = JoinSet::<u8>::new();
    tokio::runtime::Handle::current().spawn(async {});
    intent_core::caller::spawn_detached_on(&runtime, async {});
}
#[cfg(test)]
mod tests {
    fn t() { tokio::spawn(async {}); }
}
";
    assert_eq!(
        unscoped_spawns(src, false),
        vec![2, 3, 10, 11, 12, 19, 20, 21, 22]
    );
    assert!(unscoped_spawns(src, true).is_empty());
}
