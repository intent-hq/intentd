//! Source lint: every production handler that reads per-connection state
//! (`client.hello`, bound `client_id`, `reverse_guard`, `desktop::current_connection`,
//! `subs.app`, `subs.pairing`, `subs.presence`, subscriptions, stream pumps, or
//! direct `reverse.request`) must be registered in
//! `crates/intent-transport/src/forward_conn_state.rs` (and frozen in
//! `crates/intent-transport/tests/goldens/replica_conn_state.txt`).
//!
//! Four forwarded-path bugs escaped unit tests until multi-process end-to-end
//! testing (intentd#4560, #4562, #4558, #4570). This lint fails as soon as a
//! new handler or branch reads per-connection state without declaring its
//! forwarding treatment and joining the direct-vs-replica parity test
//! (`crates/intentd-server/tests/forward_conn_state_parity.rs`).
//!
//! Heuristic:
//! 1. Scans non-test files under `crates/*/src/**` (comments, literals, and
//!    `#[cfg(test)]` items blanked via `intentd_test_support::source_lint`) for
//!    watched per-connection state reads and requires every enclosing
//!    `(file, fn)` to be listed in `REGISTERED_READERS` (with staleness check).
//! 2. Walks top-level statements and branches inside
//!    `crates/intent-transport/src/conn.rs::process_captured_frame` and fails
//!    if any unregistered branch or statement reads `reverse_guard`,
//!    `client_id`, `subs.hello`, `subs.app`, `subs.pairing`, `subs.presence`,
//!    `subs.presence_registry`, `subs.worker_subs`, `subs.traffic_stream_pump`,
//!    `subs.stream_pumps`, `subs.local_event_subs`, `subs.stream_ledger`,
//!    `reverse.may_host_browser`, or `browser_message_ingress`.
//! 3. Extracts method literals from each connection-state classifier and
//!    dispatcher (`browser::classify`, `backends::classify`, `drafts::classify`,
//!    `presence::classify`, `client::classify`, `app_conn::is_attach`,
//!    `pairing::classify_self`, `ForwardStreamKind::from_open_method`,
//!    `conn::browser_message_ingress`, `router.rs` `dispatch_desktop` arms,
//!    and `catalog::SUBSCRIPTION_CHANNEL_METHODS`) and fails if any method is
//!    missing from `intent_transport::forward_conn_state::CONN_STATE_METHODS`.
//!
//! No opt-out marker: every handler that reads per-connection state must have
//! an explicit forwarding treatment in `forward_conn_state.rs`.

use std::collections::BTreeSet;
use std::fs;

use intent_transport::forward_conn_state::CONN_STATE_METHODS;
use intentd_test_support::source_lint::{
    blank_cfg_test_items, crate_src_files, is_conventional_test_file, lex, matching_close,
    tokenize_str, workspace_root, Literal, Token,
};

const SUBS_CONN_FIELDS: &[&str] = &[
    "hello",
    "presence_registry",
    "app",
    "pairing",
    "presence",
    "worker_subs",
    "traffic_stream_pump",
    "stream_pumps",
    "local_event_subs",
    "stream_ledger",
];

/// Every non-test `(rel_path, fn_name)` allowed to read a watched per-connection
/// state accessor. Keep sorted; any stale row fails the lint.
const REGISTERED_READERS: &[(&str, &str)] = &[
    (
        "crates/intent-store/src/event_repo.rs",
        "push_event_query_filters",
    ),
    (
        "crates/intent-store/src/postgres/events.rs",
        "query_event_search_chunk",
    ),
    ("crates/intent-store/src/postgres/events.rs", "query_events"),
    ("crates/intent-transport/src/browser.rs", "exec"),
    (
        "crates/intent-transport/src/conn.rs",
        "bind_forwarded_hello",
    ),
    ("crates/intent-transport/src/conn.rs", "build_forward_req"),
    ("crates/intent-transport/src/conn.rs", "handle_fast_path"),
    (
        "crates/intent-transport/src/conn.rs",
        "handle_sub_fast_path",
    ),
    (
        "crates/intent-transport/src/conn.rs",
        "handle_workers_subscribe",
    ),
    (
        "crates/intent-transport/src/conn.rs",
        "process_captured_frame",
    ),
    ("crates/intent-transport/src/conn.rs", "spawn_forwarder"),
    ("crates/intent-transport/src/conn/recovery.rs", "allowed"),
    ("crates/intent-transport/src/context.rs", "capture"),
    ("crates/intent-transport/src/host.rs", "open_in_editor"),
    (
        "crates/intent-transport/src/listener.rs",
        "handle_connection",
    ),
    ("crates/intent-transport/src/router.rs", "dispatch_desktop"),
    ("crates/intent-transport/src/ws.rs", "connection_loop"),
    (
        "crates/intent-transport/src/ws.rs",
        "dispatch_forwarded_unary_with_sessions",
    ),
    (
        "crates/intent-transport/src/ws.rs",
        "open_forwarded_app_session",
    ),
];

/// Files where the watched accessors themselves are defined or where the
/// registry lives.
const SKIP_READER_FILES: &[&str] = &[
    "crates/intent-core/src/desktop.rs",
    "crates/intent-transport/src/forward_conn_state.rs",
    "crates/intent-transport/src/reverse/primary.rs",
];

#[derive(Debug, Clone)]
struct FnSpan {
    name: String,
    body_open: usize,
    body_close: usize,
    start_line: usize,
    end_line: usize,
}

fn is_ident(tok: &Token) -> bool {
    tok.text
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
}

/// Find every `fn <name>(...) { ... }` definition in `tokens`, including nested
/// functions and methods inside `impl` blocks.
fn find_fn_spans(tokens: &[Token]) -> Vec<FnSpan> {
    let mut spans = Vec::new();
    let mut i = 0;
    while i + 2 < tokens.len() {
        if tokens[i].text != "fn" || !is_ident(&tokens[i + 1]) {
            i += 1;
            continue;
        }
        // Skip `extern "C" fn` / `fn(...)` pointer types where `(` follows `fn`.
        let name = tokens[i + 1].text.clone();
        let mut j = i + 2;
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
        if j >= tokens.len() || tokens[j].text != "(" {
            i += 1;
            continue;
        }
        let Some(params_close) = matching_close(tokens, j) else {
            i += 1;
            continue;
        };
        let mut k = params_close + 1;
        while k < tokens.len() && tokens[k].text != "{" && tokens[k].text != ";" {
            if tokens[k].text == "(" || tokens[k].text == "[" {
                if let Some(c) = matching_close(tokens, k) {
                    k = c + 1;
                    continue;
                }
            }
            k += 1;
        }
        if k < tokens.len() && tokens[k].text == "{" {
            if let Some(body_close) = matching_close(tokens, k) {
                spans.push(FnSpan {
                    name,
                    body_open: k,
                    body_close,
                    start_line: tokens[k].line,
                    end_line: tokens[body_close].line,
                });
            }
        }
        i += 1;
    }
    spans
}

/// Innermost enclosing function name for token index `idx`.
fn enclosing_fn(spans: &[FnSpan], idx: usize) -> Option<&str> {
    spans
        .iter()
        .filter(|s| idx > s.body_open && idx < s.body_close)
        .min_by_key(|s| s.body_close - s.body_open)
        .map(|s| s.name.as_str())
}

#[derive(Debug, Clone)]
struct ReaderHit {
    line: usize,
    fn_name: String,
    what: String,
}

fn scan_file_readers(rel_path: &str, src: &str) -> Vec<ReaderHit> {
    let lexed = lex(src);
    let blanked = blank_cfg_test_items(&lexed.blanked);
    let tokens = tokenize_str(&blanked);
    let spans = find_fn_spans(&tokens);
    let in_transport = rel_path.starts_with("crates/intent-transport/src/");
    let mut hits = Vec::new();

    for i in 0..tokens.len() {
        let what: Option<String> = if i + 2 < tokens.len()
            && tokens[i].text == "."
            && tokens[i + 1].text == "bound_client_id"
            && tokens[i + 2].text == "("
        {
            Some(".bound_client_id()".to_owned())
        } else if i + 1 < tokens.len()
            && matches!(
                tokens[i].text.as_str(),
                "current_connection" | "event_visible"
            )
            && tokens[i + 1].text == "("
            && (i == 0 || !matches!(tokens[i - 1].text.as_str(), "fn" | "."))
        {
            Some(format!("desktop::{}()", tokens[i].text))
        } else if in_transport
            && i + 2 < tokens.len()
            && tokens[i].text == "subs"
            && tokens[i + 1].text == "."
            && SUBS_CONN_FIELDS.contains(&tokens[i + 2].text.as_str())
        {
            Some(format!("subs.{}", tokens[i + 2].text))
        } else if in_transport
            && i + 3 < tokens.len()
            && tokens[i].text == "reverse_guard"
            && tokens[i + 1].text == "."
            && matches!(
                tokens[i + 2].text.as_str(),
                "registry" | "desktop_connection"
            )
            && tokens[i + 3].text == "("
        {
            Some(format!("reverse_guard.{}()", tokens[i + 2].text))
        } else if in_transport
            && i + 3 < tokens.len()
            && tokens[i].text == "reverse"
            && tokens[i + 1].text == "."
            && matches!(tokens[i + 2].text.as_str(), "request" | "may_host_browser")
            && tokens[i + 3].text == "("
        {
            Some(format!("reverse.{}()", tokens[i + 2].text))
        } else if in_transport
            && i + 1 < tokens.len()
            && matches!(
                tokens[i].text.as_str(),
                "browser_message_ingress" | "with_browser_message_ingress"
            )
            && tokens[i + 1].text == "("
            && (i == 0 || tokens[i - 1].text != "fn")
        {
            Some(format!("{}()", tokens[i].text))
        } else {
            None
        };

        if let Some(what) = what {
            let fn_name = enclosing_fn(&spans, i).unwrap_or("<top-level>").to_owned();
            hits.push(ReaderHit {
                line: tokens[i].line,
                fn_name,
                what,
            });
        }
    }
    hits
}

/// Split a `{ ... }` block (tokens strictly inside its braces) into top-level
/// statements (either `if ... { ... } [else ...]` or `;`-terminated statements).
fn block_statements(
    tokens: &[Token],
    open_brace: usize,
    close_brace: usize,
) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut i = open_brace + 1;
    while i < close_brace {
        let start = i;
        if tokens[i].text == "if" {
            // Walk condition to `{`, skip block, and include any chained `else`.
            let mut j = i + 1;
            while j < close_brace && tokens[j].text != "{" {
                if matches!(tokens[j].text.as_str(), "(" | "[") {
                    if let Some(c) = matching_close(tokens, j) {
                        j = c + 1;
                        continue;
                    }
                }
                j += 1;
            }
            if j < close_brace && tokens[j].text == "{" {
                if let Some(c) = matching_close(tokens, j) {
                    j = c + 1;
                    while j < close_brace && tokens[j].text == "else" {
                        j += 1;
                        if j < close_brace && tokens[j].text == "if" {
                            j += 1;
                            while j < close_brace && tokens[j].text != "{" {
                                if matches!(tokens[j].text.as_str(), "(" | "[") {
                                    if let Some(cc) = matching_close(tokens, j) {
                                        j = cc + 1;
                                        continue;
                                    }
                                }
                                j += 1;
                            }
                        }
                        if j < close_brace && tokens[j].text == "{" {
                            if let Some(cc) = matching_close(tokens, j) {
                                j = cc + 1;
                            } else {
                                break;
                            }
                        } else {
                            break;
                        }
                    }
                    out.push((start, j));
                    i = j;
                    continue;
                }
            }
            i += 1;
            continue;
        }
        // Regular statement up to top-level `;` or trailing expression at `close_brace`.
        let mut j = i;
        while j < close_brace && tokens[j].text != ";" {
            if matches!(tokens[j].text.as_str(), "(" | "[" | "{") {
                if let Some(c) = matching_close(tokens, j) {
                    j = c + 1;
                    continue;
                }
            }
            j += 1;
        }
        if j < close_brace && tokens[j].text == ";" {
            j += 1;
        }
        out.push((start, j));
        i = j;
    }
    out
}

fn slice_reads_conn_state(tokens: &[Token]) -> Option<String> {
    for i in 0..tokens.len() {
        if tokens[i].text == "reverse_guard" {
            return Some("reverse_guard".to_owned());
        }
        if tokens[i].text == "client_id" {
            return Some("client_id".to_owned());
        }
        if tokens[i].text == "browser_message_ingress" {
            return Some("browser_message_ingress".to_owned());
        }
        if i + 2 < tokens.len()
            && tokens[i].text == "subs"
            && tokens[i + 1].text == "."
            && SUBS_CONN_FIELDS.contains(&tokens[i + 2].text.as_str())
        {
            return Some(format!("subs.{}", tokens[i + 2].text));
        }
        if i + 2 < tokens.len()
            && tokens[i].text == "reverse"
            && tokens[i + 1].text == "."
            && matches!(tokens[i + 2].text.as_str(), "request" | "may_host_browser")
        {
            return Some(format!("reverse.{}", tokens[i + 2].text));
        }
    }
    None
}

fn stmt_header_text(tokens: &[Token], start: usize, end: usize) -> (String, usize, usize) {
    let mut header_end = end;
    for (offset, tok) in tokens[start..end].iter().enumerate() {
        if tok.text == "{" {
            header_end = start + offset;
            break;
        }
    }
    let text = tokens[start..header_end]
        .iter()
        .map(|t| t.text.as_str())
        .collect::<Vec<_>>()
        .join(" ");
    let first_line = tokens[start].line;
    let last_line = tokens[header_end.saturating_sub(1).max(start)].line;
    (text, first_line, last_line)
}

fn literals_in_lines(literals: &[Literal], start_line: usize, end_line: usize) -> Vec<String> {
    literals
        .iter()
        .filter(|lit| lit.line >= start_line && lit.line <= end_line)
        .map(Literal::cooked)
        .collect()
}

/// Find the `{ ... }` body brace indices of a compound statement starting at `start`.
fn stmt_body_braces(tokens: &[Token], start: usize, end: usize) -> Option<(usize, usize)> {
    let mut brace = start;
    while brace < end && tokens[brace].text != "{" {
        brace += 1;
    }
    if brace < end {
        let close = matching_close(tokens, brace)?;
        if close < end {
            return Some((brace, close));
        }
    }
    None
}

/// Classify a statement inside `process_captured_frame` (descending into
/// `if let Some(value) = &parsed`, `if let Some(server_info) = server_pairing_info`,
/// and the `api.is_replica()` forwarding block so every individual handler/sub-branch
/// that reads per-connection state is audited).
/// Returns `Ok(())` when every branch is a registered connection-state handler,
/// or `Err(descriptions)` for any new unrecognized handler/statement.
fn check_process_captured_frame_src(src: &str) -> Result<(), Vec<String>> {
    let lexed = lex(src);
    let blanked = blank_cfg_test_items(&lexed.blanked);
    let tokens = tokenize_str(&blanked);
    let spans = find_fn_spans(&tokens);
    let Some(pcf) = spans.iter().find(|s| s.name == "process_captured_frame") else {
        return Err(vec![
            "process_captured_frame not found in conn.rs".to_owned()
        ]);
    };

    let mut errors = Vec::new();
    let check_stmt = |start: usize, end: usize, errors: &mut Vec<String>| {
        let Some(state) = slice_reads_conn_state(&tokens[start..end]) else {
            return;
        };
        let (header, line_a, line_b) = stmt_header_text(&tokens, start, end);
        let lits = literals_in_lines(&lexed.literals, line_a, line_b);

        let recognized = header.contains("subs . app . note_frame")
            || header.contains("subs . app . forwarded_in_tx")
            || header.contains("subs . app . bound")
            || header.contains("app_conn :: is_attach")
            || header.contains("channel || is_workers_sub")
            || header.contains("ForwardStreamKind :: from_open_method")
            || (header.contains("method ==")
                && lits
                    .iter()
                    .any(|s| matches!(s.as_str(), "app.session.open" | "remoteLinkTraffic.stop")))
            || header.contains("let req = build_forward_req")
            || header.contains("pairing :: classify_self")
            || header.contains("browser :: classify")
            || header.contains("client :: classify")
            || header.contains("backends :: classify")
            || header.contains("drafts :: classify")
            || header.contains("presence :: classify")
            || header.contains("let browser_ingress =")
            || header.contains("subs . track_rpc_task");

        if !recognized {
            errors.push(format!(
                "conn.rs:{line_a}: unregistered branch/statement in process_captured_frame \
                 reads per-connection state `{state}` (header: `{header}`). Register its \
                 method(s) in crates/intent-transport/src/forward_conn_state.rs, regenerate \
                 replica_conn_state.txt, add a parity case in \
                 crates/intentd-server/tests/forward_conn_state_parity.rs, and register \
                 the branch in forward_conn_state_lint.rs."
            ));
        }
    };

    let descend_headers = [
        "if let Some ( value ) = & parsed",
        "if let Some ( server_info ) = server_pairing_info",
        "if ! method . is_empty ( ) && api . is_replica ( )",
        "if decision == crate :: replica_gate :: ReplicaDecision :: Forward",
        "if let Some ( conn_fwd ) = subs . forward . clone ( )",
    ];

    let mut worklist = block_statements(&tokens, pcf.body_open, pcf.body_close);
    let mut idx = 0;
    while idx < worklist.len() {
        let (start, end) = worklist[idx];
        idx += 1;
        let (header, _, _) = stmt_header_text(&tokens, start, end);
        if descend_headers.contains(&header.as_str()) {
            if let Some((brace, close)) = stmt_body_braces(&tokens, start, end) {
                worklist.extend(block_statements(&tokens, brace, close));
                continue;
            }
        }
        check_stmt(start, end, &mut errors);
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// Extract cooked string literals inside `fn <fn_name>` in `src` that match `pred`.
fn method_literals_in_fn(
    src: &str,
    fn_name: &str,
    pred: impl Fn(&str) -> bool,
) -> Result<Vec<String>, String> {
    let lexed = lex(src);
    let blanked = blank_cfg_test_items(&lexed.blanked);
    let tokens = tokenize_str(&blanked);
    let spans = find_fn_spans(&tokens);
    let Some(span) = spans.iter().find(|s| s.name == fn_name) else {
        return Err(format!("function `{fn_name}` not found"));
    };
    let mut methods: Vec<String> = lexed
        .literals
        .iter()
        .filter(|lit| lit.line >= span.start_line && lit.line <= span.end_line)
        .map(Literal::cooked)
        .filter(|s| pred(s))
        .collect();
    methods.sort();
    methods.dedup();
    Ok(methods)
}

/// Extract every `"desktop.*"` match-arm literal that dispatches to `dispatch_desktop(` in `src`.
fn desktop_dispatch_methods(src: &str) -> Vec<String> {
    let lexed = lex(src);
    let blanked = blank_cfg_test_items(&lexed.blanked);
    let tokens = tokenize_str(&blanked);
    let mut call_lines = BTreeSet::new();
    for i in 0..tokens.len().saturating_sub(1) {
        if tokens[i].text == "dispatch_desktop"
            && tokens[i + 1].text == "("
            && (i == 0 || tokens[i - 1].text != "fn")
        {
            call_lines.insert(tokens[i].line);
        }
    }
    let mut methods = BTreeSet::new();
    for lit in &lexed.literals {
        let cooked = lit.cooked();
        if !cooked.starts_with("desktop.") {
            continue;
        }
        // Match-arm pattern sits on the same line or the line just above `dispatch_desktop(`.
        if call_lines.contains(&lit.line) || call_lines.contains(&(lit.line + 1)) {
            methods.insert(cooked);
        }
    }
    methods.into_iter().collect()
}

/// Extract every string literal in `const SUBSCRIPTION_CHANNEL_METHODS: &[&str] = &[ ... ];`.
fn subscription_channel_methods(catalog_src: &str) -> Vec<String> {
    let lexed = lex(catalog_src);
    let blanked = blank_cfg_test_items(&lexed.blanked);
    let tokens = tokenize_str(&blanked);
    for i in 0..tokens.len() {
        if tokens[i].text == "SUBSCRIPTION_CHANNEL_METHODS" {
            let mut j = i + 1;
            while j < tokens.len() && tokens[j].text != "[" {
                j += 1;
            }
            // Skip `&[&str]` type annotation to find `= &[ ... ]`.
            while j < tokens.len() && tokens[j].text != "=" {
                j += 1;
            }
            while j < tokens.len() && tokens[j].text != "[" {
                j += 1;
            }
            if j < tokens.len() {
                if let Some(close) = matching_close(&tokens, j) {
                    let start_line = tokens[j].line;
                    let end_line = tokens[close].line;
                    return lexed
                        .literals
                        .iter()
                        .filter(|lit| lit.line >= start_line && lit.line <= end_line)
                        .map(Literal::cooked)
                        .collect();
                }
            }
        }
    }
    Vec::new()
}

#[test]
fn no_unregistered_conn_state_readers() {
    let root = workspace_root();
    let registered: BTreeSet<(&str, &str)> = REGISTERED_READERS.iter().copied().collect();
    for pair in REGISTERED_READERS.windows(2) {
        assert!(
            pair[0] < pair[1],
            "REGISTERED_READERS must be strictly sorted at {:?}",
            pair[1]
        );
    }

    let mut matched = BTreeSet::new();
    let mut violations = Vec::new();

    for path in crate_src_files(&root) {
        let rel = path.strip_prefix(&root).expect("under root");
        if is_conventional_test_file(rel) {
            continue;
        }
        let rel_str = rel.to_string_lossy().replace('\\', "/");
        if SKIP_READER_FILES.contains(&rel_str.as_str()) {
            continue;
        }
        let src =
            fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        for hit in scan_file_readers(&rel_str, &src) {
            if registered.contains(&(rel_str.as_str(), hit.fn_name.as_str())) {
                matched.insert((rel_str.clone(), hit.fn_name.clone()));
            } else {
                violations.push(format!(
                    "{rel_str}:{} (`fn {}`) reads per-connection state `{}`. \
                     Declare its method's forwarding treatment in \
                     crates/intent-transport/src/forward_conn_state.rs, regenerate \
                     replica_conn_state.txt, add a parity case in \
                     crates/intentd-server/tests/forward_conn_state_parity.rs, and \
                     register the reader in forward_conn_state_lint.rs.",
                    hit.line, hit.fn_name, hit.what
                ));
            }
        }
    }

    let stale: Vec<String> = REGISTERED_READERS
        .iter()
        .filter(|(p, f)| !matched.contains(&((*p).to_owned(), (*f).to_owned())))
        .map(|(p, f)| format!("{p}::{f}"))
        .collect();

    assert!(
        violations.is_empty(),
        "Unregistered per-connection state readers found:\n  {}",
        violations.join("\n  ")
    );
    assert!(
        stale.is_empty(),
        "Stale REGISTERED_READERS entries (no longer reading watched state):\n  {}",
        stale.join("\n  ")
    );
}

#[test]
fn no_unregistered_conn_state_branch_in_process_captured_frame() {
    let root = workspace_root();
    let conn_path = root.join("crates/intent-transport/src/conn.rs");
    let src = fs::read_to_string(&conn_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", conn_path.display()));
    if let Err(errors) = check_process_captured_frame_src(&src) {
        panic!(
            "Unregistered per-connection state branch in conn.rs:\n  {}",
            errors.join("\n  ")
        );
    }
}

#[test]
fn every_conn_state_classifier_method_is_listed_in_golden() {
    let root = workspace_root();
    let read = |rel: &str| {
        let p = root.join(rel);
        fs::read_to_string(&p).unwrap_or_else(|e| panic!("read {}: {e}", p.display()))
    };

    let listed: BTreeSet<&str> = CONN_STATE_METHODS.iter().map(|e| e.method).collect();
    let mut discovered: BTreeSet<String> = BTreeSet::new();

    let extract = |rel: &str, fn_name: &str, pred: fn(&str) -> bool| {
        let src = read(rel);
        let found =
            method_literals_in_fn(&src, fn_name, pred).unwrap_or_else(|e| panic!("{rel}: {e}"));
        assert!(
            !found.is_empty(),
            "{rel}::{fn_name}: expected at least one method literal"
        );
        found
    };

    discovered.extend(extract(
        "crates/intent-transport/src/conn.rs",
        "browser_message_ingress",
        |s| s.contains('.') && !s.contains(' '),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/browser.rs",
        "classify",
        |s| s.starts_with("browser."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/backends.rs",
        "classify",
        |s| s.starts_with("backends."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/drafts.rs",
        "classify",
        |s| s.starts_with("drafts."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/presence.rs",
        "classify",
        |s| s.starts_with("presence.") || s.starts_with("note.presence."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/client.rs",
        "classify",
        |s| s.starts_with("client."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/app_conn.rs",
        "is_attach",
        |s| s.starts_with("app."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/pairing.rs",
        "classify_self",
        |s| s.starts_with("pairing."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/events.rs",
        "classify",
        |s| s.starts_with("events."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/agent_workers.rs",
        "classify",
        |s| s.starts_with("agent.workers."),
    ));
    discovered.extend(extract(
        "crates/intent-transport/src/forward.rs",
        "from_open_method",
        |s| s.contains('.') && !s.contains(' '),
    ));

    let desktop = desktop_dispatch_methods(&read("crates/intent-transport/src/router.rs"));
    assert!(
        !desktop.is_empty(),
        "router.rs: expected at least one desktop.* dispatch_desktop arm"
    );
    discovered.extend(desktop);

    let sub_channels =
        subscription_channel_methods(&read("crates/intent-transport/src/catalog.rs"));
    assert!(
        !sub_channels.is_empty(),
        "catalog.rs: expected non-empty SUBSCRIPTION_CHANNEL_METHODS"
    );
    discovered.extend(sub_channels);

    for extra in [
        "app.session.open",
        "host.openInEditor",
        "remoteLinkTraffic.stop",
    ] {
        discovered.insert(extra.to_owned());
    }

    let missing: Vec<&String> = discovered
        .iter()
        .filter(|m| !listed.contains(m.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "Per-connection state methods discovered in source are missing from \
         CONN_STATE_METHODS (crates/intent-transport/src/forward_conn_state.rs):\n  {missing:?}"
    );
}

// ---------------------------------------------------------------------------
// Negative fixture tests: prove the lint rejects a new handler that reads
// `hello`, the bound `client_id`, `reverse_guard`, or `desktop::current_connection`.

#[test]
fn rejects_new_handler_reading_hello_or_bound_client_id() {
    let new_fn_src = r"
        async fn handle_widget(reverse_guard: &PrimaryReverseGuard) {
            let _id = reverse_guard.bound_client_id();
        }
    ";
    let hits = scan_file_readers("crates/intent-transport/src/widget.rs", new_fn_src);
    assert_eq!(hits.len(), 1, "expected bound_client_id hit: {hits:?}");
    assert_eq!(hits[0].fn_name, "handle_widget");
    assert_eq!(hits[0].what, ".bound_client_id()");

    let desktop_fn_src = r"
        use intent_core::desktop::{current_connection, event_visible};
        async fn handle_screen() {
            let _conn = intent_core::desktop::current_connection();
        }
        async fn handle_unqualified() {
            let _conn = current_connection();
        }
        async fn handle_filter(ev: &Event) -> bool {
            event_visible(ev)
        }
    ";
    let hits = scan_file_readers("crates/intent-services/src/screen.rs", desktop_fn_src);
    assert_eq!(
        hits.len(),
        3,
        "expected qualified/unqualified current_connection and event_visible hits: {hits:?}"
    );
    assert_eq!(hits[0].fn_name, "handle_screen");
    assert_eq!(hits[1].fn_name, "handle_unqualified");
    assert_eq!(hits[2].fn_name, "handle_filter");

    let new_branch_inside_replica = r#"
        async fn process_captured_frame() {
            if let Some(value) = &parsed {
                if !method.is_empty() && api.is_replica() {
                    if decision == crate::replica_gate::ReplicaDecision::Forward {
                        if let Some(conn_fwd) = subs.forward.clone() {
                            if method == "widget.customForward" {
                                let _h = subs.hello.as_ref();
                            }
                        }
                    }
                }
                if let Some(server_info) = server_pairing_info {
                    if let Some(req) = widget::classify_pairing(value) {
                        let _p = &subs.pairing;
                    }
                }
            }
        }
    "#;
    let err = check_process_captured_frame_src(new_branch_inside_replica).expect_err(
        "unregistered branches inside api.is_replica() and server_pairing_info must fail",
    );
    assert_eq!(
        err.len(),
        2,
        "expected both nested unregistered branches to be caught: {err:?}"
    );

    let new_branch_hello = r"
        async fn process_captured_frame() {
            if let Some(value) = &parsed {
                if let Some(req) = widget::classify(value) {
                    let _h = subs.hello.as_ref();
                }
            }
        }
    ";
    let err = check_process_captured_frame_src(new_branch_hello)
        .expect_err("new branch reading subs.hello must fail");
    assert!(
        err.iter().any(|m| m.contains("subs.hello")),
        "error should name subs.hello: {err:?}"
    );

    let new_branch_client_id = r#"
        async fn process_captured_frame() {
            if let Some(value) = &parsed {
                if method == "widget.save" {
                    save_widget(client_id);
                }
            }
        }
    "#;
    let err = check_process_captured_frame_src(new_branch_client_id)
        .expect_err("new branch reading client_id must fail");
    assert!(
        err.iter().any(|m| m.contains("client_id")),
        "error should name client_id: {err:?}"
    );
}

#[test]
fn rejects_new_method_added_to_browser_message_ingress_or_desktop_dispatch() {
    let ingress_src = r#"
        fn browser_message_ingress(frame: &Value) {
            let m = frame["method"].as_str()?;
            if matches!(m, "agent.sendMessage" | "agent.unlistedDoor") {
                return Some(());
            }
            None
        }
    "#;
    let found = method_literals_in_fn(ingress_src, "browser_message_ingress", |s| {
        s.contains('.') && !s.contains(' ')
    })
    .unwrap();
    let listed: BTreeSet<&str> = CONN_STATE_METHODS.iter().map(|e| e.method).collect();
    assert!(
        found
            .iter()
            .any(|m| m == "agent.unlistedDoor" && !listed.contains(m.as_str())),
        "new ingress method must be detected as unlisted: {found:?}"
    );

    let router_src = r#"
        fn dispatch() {
            match method {
                "desktop.getState" => dispatch_desktop(api, "desktop.getState", params).await,
                "desktop.unlistedOp" => dispatch_desktop(api, "desktop.unlistedOp", params).await,
                _ => {}
            }
        }
    "#;
    let found = desktop_dispatch_methods(router_src);
    assert!(
        found
            .iter()
            .any(|m| m == "desktop.unlistedOp" && !listed.contains(m.as_str())),
        "new desktop arm must be detected as unlisted: {found:?}"
    );
}
