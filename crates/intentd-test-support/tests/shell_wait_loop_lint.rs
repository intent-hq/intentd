//! Unbounded shell file-wait loop lint.
//!
//! Test helper scripts used to hand-write shell loops such as
//! `while [ ! -f "$RELEASE" ]; do sleep 0.01; done`. When a test panics,
//! fails, or is killed by a nextest timeout before writing the marker file,
//! a fake helper script (especially one detached or trapping `SIGTERM`) can
//! spin indefinitely on the host — as happened with the fake `npx` helper in
//! `e2e_wss_host.rs` (intent-hq/intentd#4671) and earlier with sitter fakes
//! (intent-hq/intentd#2667).
//!
//! `intentd_test_support::Barrier` provides [`Barrier::sh_wait`] (for a known
//! Rust path) and [`Barrier::sh_wait_expr`] (for a runtime shell variable or
//! positional parameter such as `"$RELEASE"` or `"$1"`). Both stop
//! automatically with [`Barrier::ABANDONED_EXIT_CODE`] (124) once the
//! barrier's directory disappears or its scaled hold deadline elapses.
//!
//! This source-scanning test fails, naming `file:line`, wherever test code
//! (`source_lint::test_code_files`, covering `crates/*/tests/**`,
//! `#[cfg(test)]` / `#[cfg(all(…, test, …))]` / `#[cfg(any(test, feature =
//! "test-hooks"))]` items, `tests.rs` / `*_tests.rs`, and `src/**/tests/**`)
//! contains a string literal with a shell `while` or `until` loop whose
//! condition tests file existence/presence (`[ ! -f … ]`, `[ ! -e … ]`,
//! `[[ ! -f … ]]`, `test ! -f …`, `! [ -f … ]`, `until [ -f … ]`,
//! `while [ -f … ]`, etc.) followed by `do`.
//!
//! Not flagged:
//!
//! - Stay-alive loops keyed on a directory continuing to exist
//!   (`while [ -d "$DATA_DIR" ]; do …; done` and
//!   `until [ ! -d "$DATA_DIR" ]; do …; done`), which already stop when the
//!   test's `TempDir` disappears.
//! - Counter, argument, or non-file loops (`while [ $i -lt 200 ]; do …`,
//!   `while [ $# -gt 0 ]; do …`, `while [ "$1" != -- ]; do …`,
//!   `while :; do …`).
//! - `crates/intentd-test-support/src/barrier.rs` (which implements `Barrier`)
//!   and this lint file itself (whose unit tests embed fixture strings).
//! - String literals outside test code (production code in `crates/*/src/`).
//! - Any literal suppressed with `// shell-wait-loop: allow — <reason>` on the
//!   line immediately above the loop's line, above the string literal's
//!   opening line, or above its enclosing statement (shared grammar in
//!   `source_lint::markers_by_line`). A malformed marker never suppresses a
//!   hit and is reported.
//!
//! Zero baseline exceptions: every suite has been migrated to `Barrier`.

use intentd_test_support::source_lint::{
    markers_by_line, statement_line, test_code_files, workspace_root, Literal, Marker, TestCodeText,
};

const OPT_OUT_TAG: &str = "shell-wait-loop";
const BARRIER_FILE: &str = "crates/intentd-test-support/src/barrier.rs";
const SELF_FILE: &str = "crates/intentd-test-support/tests/shell_wait_loop_lint.rs";
const EXCERPT_CHARS: usize = 120;
/// Maximum char span scanned after `while` / `until` when looking for its `do`.
const MAX_CONDITION_CHARS: usize = 512;

/// Unary POSIX/bash file-test flags that wait for a file or directory to exist.
const ALL_FILE_FLAGS: &[&str] = &[
    "-e", "-f", "-d", "-s", "-r", "-w", "-x", "-L", "-h", "-p", "-S",
];

/// Non-directory file-test flags: even an unnegated `while [ -f … ]` waits on
/// a marker file (for removal), unlike `while [ -d "$DATA_DIR" ]`.
const NON_DIR_FILE_FLAGS: &[&str] = &["-e", "-f", "-s", "-r", "-w", "-x", "-L", "-h", "-p", "-S"];

#[derive(Debug, Clone, PartialEq, Eq)]
struct Hit {
    line: usize,
    excerpt: String,
    marker_malformed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoopKind {
    While,
    Until,
}

fn is_shell_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '/')
}

/// Evaluates `lit` like `source_lint::cook` while tracking the exact 1-based
/// source line of every produced character.
fn cooked_with_lines(lit: &Literal) -> Vec<(char, usize)> {
    let chars: Vec<char> = lit.text.chars().collect();
    let mut out = Vec::with_capacity(chars.len());
    let mut line = lit.line;
    if lit.raw {
        for c in chars {
            out.push((c, line));
            if c == '\n' {
                line += 1;
            }
        }
        return out;
    }
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        if c == '\n' {
            out.push(('\n', line));
            line += 1;
            continue;
        }
        if c != '\\' {
            out.push((c, line));
            continue;
        }
        let Some(&e) = chars.get(i) else {
            out.push((c, line));
            break;
        };
        i += 1;
        match e {
            'n' => out.push(('\n', line)),
            'r' => out.push(('\r', line)),
            't' => out.push(('\t', line)),
            '0' => out.push(('\0', line)),
            '\\' | '"' | '\'' => out.push((e, line)),
            '\n' => {
                line += 1;
                while i < chars.len() && chars[i].is_whitespace() {
                    if chars[i] == '\n' {
                        line += 1;
                    }
                    i += 1;
                }
            }
            'x' => {
                let hex: String = chars[i..chars.len().min(i + 2)].iter().collect();
                let byte = u8::from_str_radix(&hex, 16).ok().filter(|_| hex.len() == 2);
                if let Some(b) = byte {
                    out.push((b as char, line));
                    i += 2;
                } else {
                    out.push(('\\', line));
                    out.push(('x', line));
                }
            }
            'u' if chars.get(i) == Some(&'{') => {
                let close = chars[i..].iter().position(|&ch| ch == '}');
                let cooked = close.and_then(|len| {
                    let hex: String = chars[i + 1..i + len]
                        .iter()
                        .filter(|&&ch| ch != '_')
                        .collect();
                    u32::from_str_radix(&hex, 16)
                        .ok()
                        .and_then(char::from_u32)
                        .map(|ch| (ch, len))
                });
                if let Some((ch, len)) = cooked {
                    out.push((ch, line));
                    i += len + 1;
                } else {
                    out.push(('\\', line));
                    out.push(('u', line));
                }
            }
            _ => {
                out.push(('\\', line));
                out.push((e, line));
            }
        }
    }
    out
}

/// Blanks full-line `#` shell comments (`^[\t ]*#...`) in `cooked` (keeping
/// `\n` and source lines intact) so a commented-out shell loop inside a script
/// does not trigger, while `$#` and `${x#y}` remain untouched.
fn blank_shell_comment_lines(cooked: &[(char, usize)]) -> Vec<(char, usize)> {
    let mut out = cooked.to_vec();
    let mut i = 0;
    let mut at_line_start = true;
    while i < out.len() {
        let c = out[i].0;
        if c == '\n' {
            at_line_start = true;
            i += 1;
        } else if at_line_start && matches!(c, ' ' | '\t' | '\r') {
            i += 1;
        } else if at_line_start && c == '#' {
            while i < out.len() && out[i].0 != '\n' {
                out[i].0 = ' ';
                i += 1;
            }
        } else {
            at_line_start = false;
            i += 1;
        }
    }
    out
}

/// Whether `kw` appears at `idx` in `chars` with shell word boundaries on both
/// sides and is followed by horizontal whitespace or a newline.
fn matches_keyword(chars: &[char], idx: usize, kw: &str) -> bool {
    let kw_len = kw.len();
    if idx + kw_len > chars.len() {
        return false;
    }
    if idx > 0 && is_shell_word_char(chars[idx - 1]) {
        return false;
    }
    if !kw
        .chars()
        .enumerate()
        .all(|(k, want)| chars[idx + k] == want)
    {
        return false;
    }
    chars
        .get(idx + kw_len)
        .is_some_and(|c| c.is_whitespace() || matches!(c, ';' | '\n'))
}

/// Finds the start index of the `do` keyword closing the condition that begins
/// at `start`, stopping if another loop/block delimiter is reached first.
fn find_loop_do(chars: &[char], start: usize) -> Option<usize> {
    let limit = chars.len().min(start + MAX_CONDITION_CHARS);
    let mut i = start;
    while i < limit {
        let at_do_boundary = i == start
            || chars[i - 1].is_whitespace()
            || matches!(chars[i - 1], ';' | '\n' | '&' | '|');
        if at_do_boundary {
            if matches_keyword(chars, i, "do") {
                return Some(i);
            }
            if matches_keyword(chars, i, "while")
                || matches_keyword(chars, i, "until")
                || matches_keyword(chars, i, "done")
                || matches_keyword(chars, i, "esac")
            {
                return None;
            }
        }
        i += 1;
    }
    None
}

/// Splits a shell condition string on `;`, `\n`, `&&`, and `||` into simple
/// commands, leaving `&&` / `||` inside bash `[[ ... ]]` compound tests intact
/// for [`command_is_file_wait`].
fn split_condition_commands(cond: &str) -> Vec<&str> {
    let bytes = cond.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let mut double_bracket_depth = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'[' if bytes.get(i + 1) == Some(&b'[')
                && (i == 0 || bytes[i - 1].is_ascii_whitespace())
                && bytes.get(i + 2).is_some_and(u8::is_ascii_whitespace) =>
            {
                double_bracket_depth += 1;
                i += 2;
            }
            b']' if double_bracket_depth > 0 && bytes.get(i + 1) == Some(&b']') => {
                double_bracket_depth -= 1;
                i += 2;
            }
            b';' | b'\n' => {
                parts.push(&cond[start..i]);
                double_bracket_depth = 0;
                i += 1;
                start = i;
            }
            b'&' if double_bracket_depth == 0 && bytes.get(i + 1) == Some(&b'&') => {
                parts.push(&cond[start..i]);
                i += 2;
                start = i;
            }
            b'|' if double_bracket_depth == 0 && bytes.get(i + 1) == Some(&b'|') => {
                parts.push(&cond[start..i]);
                i += 2;
                start = i;
            }
            _ => i += 1,
        }
    }
    parts.push(&cond[start..]);
    parts
}

/// Whether one simple command inside a `while` / `until` condition performs a
/// file-wait test (as defined in the module doc).
fn command_is_file_wait(cmd: &str, kind: LoopKind) -> bool {
    let words: Vec<&str> = cmd.split_whitespace().collect();
    if words.is_empty() {
        return false;
    }
    let mut idx = 0;
    let mut outer_negated = false;
    while words.get(idx) == Some(&"!") {
        outer_negated = !outer_negated;
        idx += 1;
    }
    let Some(&head) = words.get(idx) else {
        return false;
    };
    if !matches!(head, "[" | "[[" | "test") {
        return false;
    }
    idx += 1;
    let end = if head == "[" || head == "[[" {
        let closer = if head == "[" { "]" } else { "]]" };
        words[idx..]
            .iter()
            .position(|&w| w == closer)
            .map_or(words.len(), |p| idx + p)
    } else {
        words.len()
    };
    let expr = &words[idx..end];
    if expr.is_empty() {
        return false;
    }

    // Split compound expressions inside `[ ... ]` / `[[ ... ]]` (`-a`, `-o`,
    // `&&`, `||`) and check each sub-expression.
    for sub in expr.split(|w| matches!(*w, "-a" | "-o" | "&&" | "||")) {
        if sub.is_empty() {
            continue;
        }
        let mut neg = outer_negated;
        let mut k = 0;
        while sub.get(k) == Some(&"!") {
            neg = !neg;
            k += 1;
        }
        let Some(&flag) = sub.get(k) else {
            continue;
        };
        // A unary file test takes an operand after the flag.
        if sub.get(k + 1).is_none() {
            continue;
        }
        let is_wait = match kind {
            LoopKind::While => {
                (neg && ALL_FILE_FLAGS.contains(&flag))
                    || (!neg && NON_DIR_FILE_FLAGS.contains(&flag))
            }
            LoopKind::Until => {
                (!neg && ALL_FILE_FLAGS.contains(&flag))
                    || (neg && NON_DIR_FILE_FLAGS.contains(&flag))
            }
        };
        if is_wait {
            return true;
        }
    }
    false
}

/// Returns the 1-based source lines of every raw shell file-wait loop inside
/// `lit`.
fn find_file_wait_lines(lit: &Literal) -> Vec<usize> {
    let cooked = blank_shell_comment_lines(&cooked_with_lines(lit));
    let chars: Vec<char> = cooked.iter().map(|&(c, _)| c).collect();
    let mut lines = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let kind = if matches_keyword(&chars, i, "while") {
            Some((LoopKind::While, 5))
        } else if matches_keyword(&chars, i, "until") {
            Some((LoopKind::Until, 5))
        } else {
            None
        };
        let Some((kind, kw_len)) = kind else {
            i += 1;
            continue;
        };
        let cond_start = i + kw_len;
        if let Some(do_pos) = find_loop_do(&chars, cond_start) {
            let cond: String = chars[cond_start..do_pos].iter().collect();
            if split_condition_commands(&cond)
                .into_iter()
                .any(|cmd| command_is_file_wait(cmd, kind))
            {
                lines.push(cooked[i].1);
                i = do_pos + 2;
                continue;
            }
        }
        i += kw_len;
    }
    lines
}

fn excerpt(line: &str) -> String {
    let collapsed = line.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out: String = collapsed.chars().take(EXCERPT_CHARS).collect();
    if out.len() < collapsed.len() {
        out.push('…');
    }
    out
}

/// Scans one Rust source file (`whole` = entire file is test code; otherwise
/// only `#[cfg(test)]` / `test-hooks` regions count) and returns every raw
/// shell file-wait loop not suppressed by a reasoned opt-out marker.
fn scan_source(src: &str, whole: bool) -> Vec<Hit> {
    let text = TestCodeText::new(src, whole);
    let markers = markers_by_line(src, &text.lexed.line_comments, OPT_OUT_TAG);
    let marker_above = |line: usize| {
        line.checked_sub(1)
            .and_then(|above| markers.get(above))
            .copied()
            .unwrap_or(Marker::Absent)
    };
    let lines: Vec<&str> = src.lines().collect();
    let mut hits = Vec::new();

    for lit in &text.lexed.literals {
        if !text.in_test(lit.offset) {
            continue;
        }
        let loop_lines = find_file_wait_lines(lit);
        if loop_lines.is_empty() {
            continue;
        }
        let stmt_line = statement_line(&text.chars, lit.offset);
        for hit_line in loop_lines {
            let consulted = [
                marker_above(hit_line),
                marker_above(lit.line),
                marker_above(stmt_line),
            ];
            if consulted.contains(&Marker::WithReason) {
                continue;
            }
            hits.push(Hit {
                line: hit_line,
                excerpt: excerpt(lines.get(hit_line - 1).copied().unwrap_or_default()),
                marker_malformed: consulted.contains(&Marker::Malformed),
            });
        }
    }
    hits
}

#[test]
fn no_raw_shell_file_wait_loops_in_test_code() {
    let root = workspace_root();
    let files = test_code_files(&root);
    let mut saw_barrier = false;
    let mut saw_self = false;
    let mut failures = Vec::new();

    for file in &files {
        if file.rel == BARRIER_FILE {
            saw_barrier = true;
            continue;
        }
        if file.rel == SELF_FILE {
            saw_self = true;
            continue;
        }
        if !file.src.contains("while") && !file.src.contains("until") {
            continue;
        }
        for hit in scan_source(&file.src, file.whole) {
            let note = if hit.marker_malformed {
                format!(
                    " (the `{OPT_OUT_TAG}: allow` marker above it is malformed: it must be \
                     exactly `// {OPT_OUT_TAG}: allow — <reason>` with a nonempty reason)"
                )
            } else {
                String::new()
            };
            failures.push(format!("{}:{}: {}{note}", file.rel, hit.line, hit.excerpt));
        }
    }

    assert!(
        saw_barrier,
        "{BARRIER_FILE} moved; update BARRIER_FILE in {SELF_FILE}"
    );
    assert!(
        saw_self,
        "{SELF_FILE} moved; update SELF_FILE so the lint keeps skipping its own fixtures"
    );
    assert!(
        failures.is_empty(),
        "\n\nRaw shell file-wait loops in test code can spin forever if the test fails or is \
         killed before creating the marker file (intent-hq/intentd#4671). Use \
         `intentd_test_support::Barrier::new` / `Barrier::at` with `.sh_wait()`, or \
         `Barrier::sh_wait_expr(\"$VAR\")` for a runtime shell variable/argument — or put \
         `// {OPT_OUT_TAG}: allow — <reason>` above the loop, literal, or statement for an \
         intentional exception.\n\n{}\n",
        failures.join("\n")
    );
}

#[cfg(test)]
mod heuristic {
    use super::scan_source;

    fn hit_lines(src: &str, whole: bool) -> Vec<usize> {
        scan_source(src, whole)
            .into_iter()
            .map(|h| h.line)
            .collect()
    }

    #[test]
    fn raw_while_and_until_file_wait_loops_hit() {
        let src = r#"
fn scripts() {
    let a = "while [ ! -f '/tmp/go' ]; do sleep \"$t\"; done";
    let b = "while [ ! -e \"$RELEASE\" ]; do /bin/sleep \"$t\"; done";
    let c = "while [[ ! -f \"$1\" ]]; do :; done";
    let d = "while test ! -e \"$go\"; do :; done";
    let e = "while ! [ -f \"$go\" ]; do :; done";
    let f = "while ! test -e \"$go\"; do :; done";
    let g = "until [ -f \"$go\" ]; do :; done";
    let h = "until test -e \"$go\"; do :; done";
    let i = "while [ -f \"$lock\" ]; do :; done";
    let j = "while [ ! -f \"$A\" ] && [ -d \"$(dirname \"$A\")\" ]; do :; done";
    let k = "sh -c 'while [ ! -e \"x\" ]; do :; done'";
    let l = "while [[ -d \"$DIR\" && ! -f \"$RELEASE\" ]]; do :; done";
    let m = "while [[ $n -lt 100 && ! -e \"$GO\" ]]; do :; done";
    let n = "while [[ ! -f \"$GO\" || ! -f \"$ALT\" ]]; do :; done";
    let o = "while [[ -d \"$DIR\" ]] && [ ! -f \"$GO\" ]; do :; done";
}
"#;
        assert_eq!(
            hit_lines(src, true),
            vec![3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17]
        );
    }

    #[test]
    fn multiline_raw_and_escaped_strings_report_exact_lines() {
        let src = "\
fn multiline() {
    let raw = r#\"#!/bin/sh
echo start
while [ ! -f \"$GO\" ]; do
  :
done
echo mid
until [ -e \"$DONE\" ]
do
  :
done
\"#;
    let escaped = \"#!/bin/sh\\nwhile [ ! -e x ]; do :; done\\n\";
}
";
        assert_eq!(hit_lines(src, true), vec![4, 8, 13]);
    }

    #[test]
    fn directory_stay_alive_and_counter_or_arg_loops_do_not_hit() {
        let src = r##"
fn safe() {
    let stay_alive = "while [ -d \"$INTENTD_DATA_DIR\" ]; do :; done";
    let stay_alive_compound = "while [[ -d \"$INTENTD_DATA_DIR\" && $n -lt 100 ]]; do :; done";
    let stay_until = "until [ ! -d \"$INTENTD_DATA_DIR\" ]; do :; done";
    let counter = "i=0; while [ $i -lt 200 ]; do echo $i; i=$((i+1)); done";
    let args = "while [ \"$#\" -gt 0 ]; do shift; done";
    let flags = "while [ \"$1\" != -- ]; do shift; done";
    let forever = "while :; do :; done";
    let if_then_counter = "if [ -e \"$p\" ]; then i=0; while [ $i -lt 300 ]; do echo $i; i=$((i+1)); done; fi";
    let commented = "#!/bin/sh\n# while [ ! -f x ]; do :; done\necho ok\n";
    let prose = "wait while [ ! -f x ] is not yet created";
}
"##;
        assert_eq!(hit_lines(src, true), Vec::<usize>::new());
    }

    #[test]
    fn only_test_code_is_scanned_in_library_files() {
        let src = r#"
fn prod() -> &'static str {
    "while [ ! -f /tmp/prod ]; do :; done"
}
#[cfg(test)]
mod tests {
    fn fake() -> &'static str {
        "while [ ! -f /tmp/test ]; do :; done"
    }
}
"#;
        assert_eq!(hit_lines(src, false), vec![8]);
        assert_eq!(hit_lines(src, true), vec![3, 8]);
    }

    #[test]
    fn reasoned_marker_above_loop_literal_or_statement_suppresses() {
        let src = "\
fn opt_outs() {
    // shell-wait-loop: allow — unit test fixture for another lint
    let a = \"while [ ! -f x ]; do :; done\";
    // shell-wait-loop: allow - hyphen separator works too
    let b = format!(
        r#\"#!/bin/sh
echo hi
while [ ! -e y ]; do :; done
\"#
    );
    let c = format!(
        // shell-wait-loop: allow — directly above literal opening line
        r#\"#!/bin/sh
while [ ! -e z ]; do :; done
\"#
    );
    // shell-wait-loop: allow — two lines above does not count

    let d = \"while [ ! -f w ]; do :; done\";
}
";
        assert_eq!(hit_lines(src, true), vec![19]);
    }

    #[test]
    fn malformed_marker_does_not_suppress_and_is_reported() {
        let src = "\
fn bad_markers() {
    // shell-wait-loop: allow
    let a = \"while [ ! -f x ]; do :; done\";
    // shell-wait-loop: allow —
    let b = \"while [ ! -f y ]; do :; done\";
    // shell-wait-loop: allowance — wrong token
    let c = \"while [ ! -f z ]; do :; done\";
    let d = 1; // shell-wait-loop: allow — trailing comment is not standalone
    let e = \"while [ ! -f w ]; do :; done\";
}
";
        let hits = scan_source(src, true);
        assert_eq!(
            hits.iter()
                .map(|h| (h.line, h.marker_malformed))
                .collect::<Vec<_>>(),
            vec![(3, true), (5, true), (7, true), (9, false)]
        );
    }
}
