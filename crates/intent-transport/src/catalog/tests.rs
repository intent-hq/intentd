//! Golden freeze tests for the v2.0 protocol catalog.
//!
//! These tests enforce that any surface drift (added/removed/renamed methods)
//! fails CI with a clear "update the catalog + docs/protocol/ + bump protocol
//! version" message.
//!
//! Router and fast-path methods are mechanically extracted from source at test
//! runtime to detect drift. Every catalog entry (router, fast path, aliases,
//! notifications, reverse RPCs) is also frozen by name in the checked-in
//! golden `tests/goldens/method_catalog.txt` ([`method_catalog_matches_golden`]);
//! notifications and reverse RPCs are not extracted from source (reverse
//! `.request("...")` call sites would be fragile), so the golden is their only
//! freeze.

use super::{
    canonical_method, collaborator_may_call, PayloadClass, COLLABORATOR_METHODS, FASTPATH_METHODS,
    METHOD_ALIASES, NOTIFICATIONS, PAYLOAD_CLASSES, READ_PAYLOAD_BUDGET_BYTES, REVERSE_METHODS,
    ROUTER_METHODS, SNAPSHOT_CHANNELS,
};
use std::collections::{BTreeSet, HashSet};
use std::fmt::Write as _;

/// Extract router methods from the actual source code at test runtime.
///
/// Assumptions: router.rs uses single-line match arms of the form `"method.name" => ...`
/// or `"alias1" | "alias2" => ...`; no escaped quotes in method names; assumes inline
/// comments (if any) appear after the match arm and are tolerated. Namespaces may be
/// hyphenated (`accept-changes.*`, `file-tracking.*`).
fn extract_router_methods() -> HashSet<String> {
    // Read source at runtime to detect drift even after the test is compiled
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let router_path = std::path::Path::new(manifest_dir).join("src/router.rs");
    let source =
        std::fs::read_to_string(&router_path).expect("Failed to read router.rs at test time");

    let mut methods = HashSet::new();

    // Match patterns like: "method.name" => or "git.diffs" | "git.diff" =>
    for line in source.lines() {
        // Look for quoted method names followed by => (with possible | for aliases)
        if let Some(start) = line.find('"') {
            if line[start..].contains("=>") {
                // Extract all quoted strings before =>
                let before_arrow = &line[..line.find("=>").unwrap_or(line.len())];
                for part in before_arrow.split('"') {
                    let trimmed = part.trim();
                    // Check if it looks like a method name (has a dot and alphanumeric)
                    if trimmed.contains('.')
                        && trimmed
                            .chars()
                            .all(|c| c.is_alphanumeric() || c == '.' || c == '_' || c == '-')
                    {
                        methods.insert(trimmed.to_string());
                    }
                }
            }
        }
    }

    methods
}

/// Extract fast-path methods from source files at test runtime.
///
/// Assumption: each fast-path module (events.rs, client.rs, etc.) contains methods
/// exclusively from one namespace prefix (e.g., events.rs contains only events.* methods).
fn extract_fastpath_methods() -> HashSet<String> {
    let mut methods = HashSet::new();
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let base_path = std::path::Path::new(manifest_dir).join("src");

    // Extract from each fast-path module
    // Look for match arms and direct comparisons (like client.hello)
    for (filename, prefix) in [
        ("events.rs", "events."),
        ("client.rs", "client."),
        ("drafts.rs", "drafts."),
        ("browser.rs", "browser."),
        ("host.rs", "host."),
        ("control.rs", "system."),
        ("startup.rs", "system."),
        ("pairing.rs", "pairing."),
        ("server.rs", "server."),
        ("invite.rs", "invite."),
        ("invite.rs", "workspace.invite."),
        ("invite.rs", "host.invite."),
        ("presence.rs", "presence."),
        ("presence.rs", "note.presence."),
        ("agent_workers.rs", "agent.workers."),
        ("backends.rs", "backends."),
        ("app_conn.rs", "app.session."),
    ] {
        let source = std::fs::read_to_string(base_path.join(filename))
            .unwrap_or_else(|_| panic!("Failed to read {filename} at test time"));
        for line in source.lines() {
            let trimmed = line.trim();
            // Skip comments
            if trimmed.starts_with("//") {
                continue;
            }
            // Only process lines that are match arms (contain =>) or comparisons (!= or ==)
            let is_match_arm =
                trimmed.contains("=>") && !trimmed.contains("//") && trimmed.contains('"');
            let is_comparison = (trimmed.contains("!=") || trimmed.contains("=="))
                && trimmed.contains('"')
                && trimmed.contains(prefix);

            if is_match_arm || is_comparison {
                // Extract quoted strings
                let mut start_idx = 0;
                while let Some(start) = line[start_idx..].find('"') {
                    let abs_start = start_idx + start;
                    if let Some(end) = line[abs_start + 1..].find('"') {
                        let method = &line[abs_start + 1..abs_start + 1 + end];
                        if method.starts_with(prefix)
                            && method
                                .chars()
                                .all(|c| c.is_alphanumeric() || c == '.' || c == '_' || c == '-')
                        {
                            methods.insert(method.to_string());
                        }
                        start_idx = abs_start + 1 + end + 1;
                    } else {
                        break;
                    }
                }
            }
        }
    }

    methods
}

#[test]
fn router_methods_match_actual_source() {
    let actual = extract_router_methods();
    let catalog: HashSet<String> = ROUTER_METHODS
        .iter()
        .map(std::string::ToString::to_string)
        .collect();

    // Combine catalog + aliases for comparison
    let mut expected = catalog.clone();
    for (alias, _) in METHOD_ALIASES {
        expected.insert(alias.to_string());
    }

    // Find methods in router.rs but not in catalog
    let missing: Vec<_> = actual
        .difference(&expected)
        .map(std::string::String::as_str)
        .collect();

    // Find methods in catalog but not in router.rs
    let extra: Vec<_> = catalog
        .difference(&actual)
        .map(std::string::String::as_str)
        .collect();

    if !missing.is_empty() || !extra.is_empty() {
        let mut msg = String::from(
            "Router method drift detected!\n\
             Update ROUTER_METHODS in catalog.rs, update docs/protocol/05-method-catalog.md, and bump the protocol version.\n"
        );

        if !missing.is_empty() {
            let _ = writeln!(
                msg,
                "\nMethods in router.rs but NOT in catalog ({}):",
                missing.len()
            );
            for m in missing.iter().take(10) {
                let _ = writeln!(msg, "  - {m}");
            }
            if missing.len() > 10 {
                let _ = writeln!(msg, "  ... and {} more", missing.len() - 10);
            }
        }

        if !extra.is_empty() {
            let _ = writeln!(
                msg,
                "\nMethods in catalog but NOT in router.rs ({}):",
                extra.len()
            );
            for m in extra.iter().take(10) {
                let _ = writeln!(msg, "  - {m}");
            }
            if extra.len() > 10 {
                let _ = writeln!(msg, "  ... and {} more", extra.len() - 10);
            }
        }

        panic!("{}", msg);
    }
}

#[test]
fn fastpath_methods_match_actual_source() {
    let actual = extract_fastpath_methods();
    let catalog: HashSet<String> = FASTPATH_METHODS
        .iter()
        .map(std::string::ToString::to_string)
        .collect();

    let missing: Vec<_> = actual
        .difference(&catalog)
        .map(std::string::String::as_str)
        .collect();

    let extra: Vec<_> = catalog
        .difference(&actual)
        .map(std::string::String::as_str)
        .collect();

    if !missing.is_empty() || !extra.is_empty() {
        let mut msg = String::from(
            "Fast-path method drift detected!\n\
             Update FASTPATH_METHODS in catalog.rs, update docs/protocol/05-method-catalog.md, and bump the protocol version.\n"
        );

        if !missing.is_empty() {
            let _ = writeln!(
                msg,
                "\nMethods in source but NOT in catalog ({}):",
                missing.len()
            );
            for m in &missing {
                let _ = writeln!(msg, "  - {m}");
            }
        }

        if !extra.is_empty() {
            let _ = writeln!(
                msg,
                "\nMethods in catalog but NOT in source ({}):",
                extra.len()
            );
            for m in &extra {
                let _ = writeln!(msg, "  - {m}");
            }
        }

        panic!("{}", msg);
    }
}

/// Checked-in golden list of every catalog entry, relative to the crate root.
///
/// Bare count constants used to freeze the catalog, but two PRs that each add
/// a method make the identical `405 → 406` edit, which git merges silently and
/// CI then rejects as off by one (intentd#2605). With one sorted line per
/// entry, concurrent additions either conflict textually at merge time or
/// merge into a list that is still correct.
const METHOD_GOLDEN_REL: &str = "tests/goldens/method_catalog.txt";

/// Set to `1` to rewrite the golden from `catalog.rs` instead of asserting.
const UPDATE_GOLDENS_ENV: &str = "INTENTD_UPDATE_GOLDENS";

const METHOD_GOLDEN_REGENERATE: &str = "INTENTD_UPDATE_GOLDENS=1 cargo test -p intent-transport --lib catalog::tests::method_catalog_matches_golden";

/// The catalog surface a golden is rendered from (parameterized for tests).
struct CatalogSurface<'a> {
    router: &'a [&'a str],
    fastpath: &'a [&'a str],
    aliases: &'a [(&'a str, &'a str)],
    notifications: &'a [&'a str],
    reverse: &'a [&'a str],
}

const LIVE_SURFACE: CatalogSurface<'static> = CatalogSurface {
    router: ROUTER_METHODS,
    fastpath: FASTPATH_METHODS,
    aliases: METHOD_ALIASES,
    notifications: NOTIFICATIONS,
    reverse: REVERSE_METHODS,
};

/// One `<kind> <name>` line per entry (`alias <from> -> <to>` for aliases),
/// sorted, so the file orders by kind then name. Duplicates are kept so
/// [`duplicate_lines`] can name them.
fn method_golden_entries(surface: &CatalogSurface<'_>) -> Vec<String> {
    let tagged = |kind: &str, names: &[&str]| -> Vec<String> {
        names.iter().map(|name| format!("{kind} {name}")).collect()
    };
    let mut entries = Vec::new();
    entries.extend(tagged("router", surface.router));
    entries.extend(tagged("fastpath", surface.fastpath));
    entries.extend(tagged("notification", surface.notifications));
    entries.extend(tagged("reverse", surface.reverse));
    entries.extend(
        surface
            .aliases
            .iter()
            .map(|(from, to)| format!("alias {from} -> {to}")),
    );
    entries.sort();
    entries
}

/// Each line that appears more than once in sorted `lines`, once.
fn duplicate_lines(lines: &[String]) -> Vec<&str> {
    let mut dups: Vec<&str> = lines
        .windows(2)
        .filter(|pair| pair[0] == pair[1])
        .map(|pair| pair[0].as_str())
        .collect();
    dups.dedup();
    dups
}

fn render_method_golden(surface: &CatalogSurface<'_>) -> String {
    let mut out = String::from(
        "# Golden list of every intentd protocol catalog entry, one `<kind> <name>` per line.\n\
         # Generated from crates/intent-transport/src/catalog.rs; do not hand-edit. Regenerate:\n",
    );
    let _ = writeln!(out, "#   {METHOD_GOLDEN_REGENERATE}");
    for entry in method_golden_entries(surface) {
        out.push_str(&entry);
        out.push('\n');
    }
    out
}

/// The golden's entry lines, sorted, duplicates kept.
fn parse_method_golden(text: &str) -> Vec<String> {
    let mut lines: Vec<String> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_string)
        .collect();
    lines.sort();
    lines
}

/// `None` when `actual` (the checked-in golden) is exactly `expected`, up to
/// CRLF line endings; otherwise a failure message listing the drifted entries
/// and the fix.
fn method_golden_drift(expected: &str, actual: &str) -> Option<String> {
    let actual = actual.replace("\r\n", "\n");
    if expected == actual {
        return None;
    }
    let want = parse_method_golden(expected);
    let have_lines = parse_method_golden(&actual);
    let have_dups = duplicate_lines(&have_lines);
    let want: BTreeSet<String> = want.into_iter().collect();
    let have: BTreeSet<String> = have_lines.iter().cloned().collect();
    let mut msg = String::from("Protocol method catalog drift: ");
    if want == have && !have_dups.is_empty() {
        msg.push_str("the golden repeats entries (a conflict resolution kept both sides?).\n");
        for dup in have_dups {
            let _ = writeln!(msg, "  duplicate line in the golden: {dup}");
        }
    } else if want == have {
        msg.push_str(
            "the golden lists the right entries but is not in canonical form (order, comments, or whitespace).\n",
        );
    } else {
        msg.push_str("catalog.rs and the checked-in golden disagree.\n");
        for missing in want.difference(&have) {
            let _ = writeln!(msg, "  in catalog.rs but not in the golden: {missing}");
        }
        for extra in have.difference(&want) {
            let _ = writeln!(msg, "  in the golden but not in catalog.rs: {extra}");
        }
    }
    let _ = write!(
        msg,
        "If you added/removed/renamed methods, update the catalog in catalog.rs, \
         update docs/protocol/05-method-catalog.md, and bump the protocol version; \
         then regenerate {METHOD_GOLDEN_REL} with:\n  {METHOD_GOLDEN_REGENERATE}"
    );
    Some(msg)
}

#[test]
fn method_catalog_matches_golden() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(METHOD_GOLDEN_REL);
    let expected = render_method_golden(&LIVE_SURFACE);
    if std::env::var(UPDATE_GOLDENS_ENV).is_ok_and(|v| v == "1") {
        std::fs::create_dir_all(path.parent().expect("golden has a parent dir"))
            .expect("create golden dir");
        std::fs::write(&path, &expected).expect("write method golden");
        return;
    }
    let actual = std::fs::read_to_string(&path).unwrap_or_else(|e| {
        panic!(
            "cannot read {}: {e}. Generate it with:\n  {METHOD_GOLDEN_REGENERATE}",
            path.display()
        )
    });
    if let Some(msg) = method_golden_drift(&expected, &actual) {
        panic!("{msg}");
    }
}

#[test]
fn method_golden_renders_sorted_kind_name_lines() {
    let surface = CatalogSurface {
        router: &["b.two", "a.one"],
        fastpath: &["c.fast"],
        aliases: &[("old.name", "a.one")],
        notifications: &["events.event"],
        reverse: &["a.one"],
    };
    let body: Vec<String> = render_method_golden(&surface)
        .lines()
        .filter(|l| !l.starts_with('#'))
        .map(str::to_string)
        .collect();
    assert_eq!(
        body,
        [
            "alias old.name -> a.one",
            "fastpath c.fast",
            "notification events.event",
            "reverse a.one",
            "router a.one",
            "router b.two",
        ]
    );
}

#[test]
fn method_golden_drift_reports_missing_and_extra_entries() {
    let golden = "# header\nrouter a.one\nrouter b.two\n";
    let catalog = "# header\nrouter a.one\nrouter c.three\n";
    assert_eq!(method_golden_drift(golden, golden), None);
    let msg = method_golden_drift(catalog, golden).expect("drift detected");
    assert!(
        msg.contains("in catalog.rs but not in the golden: router c.three"),
        "{msg}"
    );
    assert!(
        msg.contains("in the golden but not in catalog.rs: router b.two"),
        "{msg}"
    );
    assert!(msg.contains("docs/protocol/05-method-catalog.md"), "{msg}");
    assert!(msg.contains(METHOD_GOLDEN_REGENERATE), "{msg}");
}

#[test]
fn method_golden_drift_flags_non_canonical_order() {
    let canonical = "# header\nrouter a.one\nrouter b.two\n";
    let shuffled = "# header\nrouter b.two\nrouter a.one\n";
    let msg = method_golden_drift(canonical, shuffled).expect("order drift detected");
    assert!(msg.contains("not in canonical form"), "{msg}");
    assert!(msg.contains(METHOD_GOLDEN_REGENERATE), "{msg}");
}

#[test]
fn method_golden_drift_names_duplicate_lines() {
    let canonical = "# header\nrouter a.one\nrouter b.two\n";
    let doubled = "# header\nrouter a.one\nrouter b.two\nrouter b.two\n";
    let msg = method_golden_drift(canonical, doubled).expect("duplicate detected");
    assert!(
        msg.contains("duplicate line in the golden: router b.two"),
        "{msg}"
    );
    assert!(!msg.contains("router a.one"), "{msg}");
}

#[test]
fn method_golden_drift_ignores_crlf_line_endings() {
    let canonical = "# header\nrouter a.one\nrouter b.two\n";
    let crlf = canonical.replace('\n', "\r\n");
    assert_eq!(method_golden_drift(canonical, &crlf), None);
}

/// Every catalog entry renders to a distinct golden line: within one kind a
/// name is listed once (a name may appear under two kinds, e.g. a dual-role
/// reverse RPC that is also a router method).
#[test]
fn live_method_golden_has_no_duplicate_entries() {
    let entries = method_golden_entries(&LIVE_SURFACE);
    let dups = duplicate_lines(&entries);
    assert!(
        dups.is_empty(),
        "catalog.rs lists these entries more than once: {dups:?}"
    );
}

#[test]
fn router_methods_are_sorted() {
    let mut sorted = ROUTER_METHODS.to_vec();
    sorted.sort_unstable();
    assert_eq!(
        ROUTER_METHODS,
        &sorted[..],
        "ROUTER_METHODS must be sorted alphabetically for readability"
    );
}

#[test]
fn fastpath_methods_are_sorted() {
    let mut sorted = FASTPATH_METHODS.to_vec();
    sorted.sort_unstable();
    assert_eq!(
        FASTPATH_METHODS,
        &sorted[..],
        "FASTPATH_METHODS must be sorted alphabetically for readability"
    );
}

#[test]
fn no_duplicate_router_methods() {
    let mut seen = std::collections::HashSet::new();
    for method in ROUTER_METHODS {
        assert!(seen.insert(method), "Duplicate router method: {method}");
    }
}

#[test]
fn no_duplicate_fastpath_methods() {
    let mut seen = std::collections::HashSet::new();
    for method in FASTPATH_METHODS {
        assert!(seen.insert(method), "Duplicate fast-path method: {method}");
    }
}

#[test]
fn no_overlap_between_router_and_fastpath() {
    let router_set: std::collections::HashSet<_> = ROUTER_METHODS.iter().collect();
    for method in FASTPATH_METHODS {
        assert!(
            !router_set.contains(method),
            "Method {method} appears in both ROUTER_METHODS and FASTPATH_METHODS"
        );
    }
}

#[test]
fn aliases_point_to_router_methods() {
    let router_set: std::collections::HashSet<_> = ROUTER_METHODS.iter().collect();
    for (alias, canonical) in METHOD_ALIASES {
        assert!(
            router_set.contains(canonical),
            "Alias {alias} points to {canonical}, but {canonical} is not in ROUTER_METHODS"
        );
    }
}

/// Multiplayer w2 — the frozen set of user-origin chat entry points (Product
/// Brief "Chat attribution"). Each is a `(method, how the human principal
/// stamp reaches the persisted row / queue entry)` tuple; the service-side
/// matrix (`intent_services::agent_ops::tests::principal_stamp_overwrites_client_value_on_every_user_origin_entry_point`)
/// proves the stamp per row, and this golden freezes the set so a new entry
/// point cannot be added without classifying it.
const USER_ORIGIN_MESSAGE_ENTRY_POINTS: &[(&str, &str)] = &[
    (
        "agent.appendMessage",
        "role `user` rows are stamped in `WorkspaceApi::agent_append_message`; other roles strip",
    ),
    (
        "agent.create",
        "stores `initialMessage` on the session only — no transcript row; the kickoff arrives through agent.sendMessage",
    ),
    (
        "agent.editAndRegenerate",
        "the edited message is a fresh user row stamped with the editor in `WorkspaceApi::agent_edit_and_regenerate`",
    ),
    (
        "agent.editQueuedMessage",
        "a wire edit of a human-authored entry (stamped, or user-origin) re-stamps the editor; agent/daemon edits keep the author",
    ),
    (
        "agent.queueMessage",
        "stamped on the queue entry in `WorkspaceApi::agent_queue_message`; the drain re-persists it",
    ),
    (
        "agent.retry",
        "re-delivers the requeued entry with the stamp captured at enqueue / wake delivery — the retrier is never the author (`wake_stamp_survives_terminal_failure_requeue_over_wss`)",
    ),
    (
        "agent.sendMessage",
        "user-origin sends are stamped in `WorkspaceApi::agent_send_message`; direct persist, busy enqueue and auto-queue share it",
    ),
    (
        "agent.sendQueuedMessageNow",
        "drains the entry with the stamp captured at enqueue (the drainer is not the author)",
    ),
    (
        "agent.sendQueuedMessagesNow",
        "drains the selected entries with their captured stamps; the drainer is not the author (WSS explicit batch coverage)",
    ),
    (
        "agent.sendToTask",
        "stamped in `WorkspaceApi::agent_send_to_task` before the assignee delivery",
    ),
    (
        "agent.wakeOrCreate",
        "stamped on the input in `WorkspaceApi::agent_wake_or_create`; the wake row, parked queue entry and worker options carry it",
    ),
    (
        "secret.dismiss",
        "the declined notice is a user-origin row delivered through `WorkspaceApi::agent_send_message`, which stamps it",
    ),
    (
        "secret.provide",
        "the provided notice (name only, never the value) is a user-origin row delivered through `WorkspaceApi::agent_send_message`, which stamps it",
    ),
    (
        "workspace.create",
        "the `initialAgent.prompt` kickoff is the creator's first user row, stamped in `WorkspaceApi::create_workspace` before the runtime / store-only delivery",
    ),
];

/// The complement of [`USER_ORIGIN_MESSAGE_ENTRY_POINTS`]: every other method
/// in the full catalog (router + fast path), each affirmed NOT to write a
/// human-authored chat row or queue entry. Together the two ledgers must
/// partition the catalog exactly ([`chat_write_classification`]), so adding
/// ANY method — with or without a `messageMetadata` param — fails CI until it
/// is placed in one list or the other.
///
/// Classification notes for the entries a reader might question:
/// - `agent.replaceMessages` swaps the transcript wholesale (compaction /
///   restore); it re-persists rows with the metadata they already carry and
///   is not a human authoring event, so the Product Brief's entry-point set
///   excludes it. Provenance is intentionally preserved verbatim there —
///   including any `fromPrincipalId` on restored user rows — because it is an
///   administrator-only historical restore/compaction operation: wave-3
///   enforcement removes it from `COLLABORATOR_METHODS`, so collaborators
///   cannot reach it and no non-owner caller can author a row through it.
/// - `agent.dismissQuestions` delivers a daemon-authored system notice
///   (`type: questions_dismissed`, `source: system` — agent/automatic to
///   the author projection), never a human row; `agent.respondPermission`
///   and `agent.stop` drive turn control without appending a chat row
///   (question answers travel as `agent.sendMessage` content).
/// - `agent.setGoal` (and a `/goal` command) appends only the daemon-authored
///   `goal_command` system notice, never a human row.
/// - `discussion.*` uses its own human-only store, never the agent transcript.
/// - `note.*`, `comment.*`, `task.*`, `github.*` write notes, comments and
///   forge objects — never the agent transcript; `accept-changes.*` and
///   `file-tracking.*` drive the worktree / PR flow the same way.
const NON_USER_ORIGIN_METHODS: &[&str] = &[
    "accept-changes.addRemote",
    "accept-changes.execute",
    "accept-changes.getStatus",
    "accept-changes.mergePR",
    "accept-changes.prepare",
    "accept-changes.reconcile",
    "accept-changes.release",
    "agent.cancelDelete",
    "agent.cancelSubscriptions",
    "agent.completeOnce",
    "agent.delegate",
    "agent.delete",
    "agent.diagnostics",
    "agent.dismissQuestions",
    "agent.enhancePrompt",
    "agent.get",
    "agent.getConversation",
    "agent.getCreationPreferences",
    "agent.getMessageBlock",
    "agent.getModels",
    "agent.getQueue",
    "agent.getSession",
    "agent.getSessionStats",
    "agent.getSubscriptions",
    "agent.importSession",
    "agent.importableSessions.list",
    "agent.list",
    "agent.listActive",
    "agent.listInterrupted",
    "agent.listUserMessages",
    "agent.markSeen",
    "agent.memoryUsage",
    "agent.pendingPermissions",
    "agent.removeQueuedMessage",
    "agent.rename",
    "agent.replaceMessages",
    "agent.reportToParent",
    "agent.resolveInterrupted",
    "agent.resolveProposal",
    "agent.resolveRpcProposal",
    "agent.respondPermission",
    "agent.restore",
    "agent.retire",
    "agent.retrySetup",
    "agent.rpcMethods",
    "agent.setGoal",
    "agent.setModel",
    "agent.stop",
    "agent.subscribe",
    "agent.summary",
    "agent.unsubscribe",
    "agent.update",
    "agent.workers.list",
    "agent.workers.stop",
    "agent.workers.subscribe",
    "app.approve",
    "app.audit.list",
    "app.complete",
    "app.exec.run",
    "app.fs.delete",
    "app.fs.list",
    "app.fs.mkdir",
    "app.fs.read",
    "app.fs.stat",
    "app.fs.write",
    "app.get",
    "app.install",
    "app.list",
    "app.models.list",
    "app.network.fetch",
    "app.notify",
    "app.pendingPermissions",
    "app.readBundle",
    "app.respondPermission",
    "app.revoke",
    "app.secrets.dismiss",
    "app.secrets.forget",
    "app.secrets.list",
    "app.secrets.provide",
    "app.secrets.request",
    "app.session.attach",
    "app.session.close",
    "app.session.grantPath",
    "app.session.open",
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "app.uninstall",
    "backends.report",
    "browser.closeTab",
    "browser.exec",
    "browser.listTabs",
    "browser.navigateTab",
    "browser.removeTab",
    "browser.syncTabs",
    "browser.upsertTab",
    "client.hello",
    "client.list",
    "cloudMachines.configure",
    "cloudMachines.kill",
    "cloudMachines.list",
    "cloudMachines.pause",
    "cloudMachines.remove",
    "comment.add",
    "comment.delete",
    "comment.getThread",
    "comment.list",
    "comment.resolveThread",
    "comment.respond",
    "crossWorkspace.listNotes",
    "crossWorkspace.listSiblings",
    "crossWorkspace.readNote",
    "debug.sampleStacks",
    "desktop.getState",
    "desktop.respondPermission",
    "desktop.revoke",
    "desktop.setPermission",
    "discussion.conversations",
    "discussion.delete",
    "discussion.list",
    "discussion.react",
    "discussion.recipients",
    "discussion.rename",
    "discussion.retryAgent",
    "discussion.send",
    "discussion.stopAgent",
    "drafts.clear",
    "drafts.get",
    "drafts.set",
    "event.agentActivity",
    "event.query",
    "event.workspaceSummary",
    "events.fence",
    "events.subscribe",
    "events.unsubscribe",
    "executor.invite.create",
    "executor.list",
    "executor.mint",
    "executor.revoke",
    "file-tracking.getAgentLocks",
    "file-tracking.getChanges",
    "file-tracking.loadCommits",
    "file-tracking.stage",
    "file-tracking.unstage",
    "file.attachmentUpload.abort",
    "file.attachmentUpload.begin",
    "file.attachmentUpload.chunk",
    "file.attachmentUpload.commit",
    "file.delete",
    "file.exists",
    "file.getAttachmentInfo",
    "file.list",
    "file.mkdir",
    "file.placeAttachment",
    "file.read",
    "file.readChunk",
    "file.rename",
    "file.stat",
    "file.tree",
    "file.write",
    "git.agentCommit",
    "git.branchDiff",
    "git.branchStatus",
    "git.changes",
    "git.checkMergeConflicts",
    "git.checkoutBranch",
    "git.clone",
    "git.commitDetails",
    "git.commits",
    "git.createBranch",
    "git.diffs",
    "git.discard",
    "git.fetch",
    "git.getBranches",
    "git.getConfig",
    "git.getRemoteUrl",
    "git.numstat",
    "git.pull",
    "git.push",
    "git.removeLockFile",
    "git.renameBranch",
    "git.showFile",
    "git.showFileChunk",
    "git.stage",
    "git.stageHunk",
    "git.status",
    "git.unstage",
    "git.unstageHunk",
    "gitRoot.list",
    "github.authStatus",
    "github.branches.list",
    "github.branches.listCached",
    "github.cancelAuth",
    "github.connect",
    "github.getReviewThreads",
    "github.getUser",
    "github.identityProof.create",
    "github.identityProof.delete",
    "github.issues.get",
    "github.issues.list",
    "github.issues.search",
    "github.listReviewComments",
    "github.pulls.checks",
    "github.pulls.create",
    "github.pulls.files",
    "github.pulls.get",
    "github.pulls.list",
    "github.pulls.merge",
    "github.pulls.reviews",
    "github.pulls.search",
    "github.pulls.updateBranch",
    "github.relatedRepos.list",
    "github.replyReviewComment",
    "github.repoConfig.get",
    "github.repos.create",
    "github.repos.get",
    "github.repos.list",
    "github.repos.owners",
    "github.repos.search",
    "github.resolveThread",
    "github.revoke",
    "github.unresolveThread",
    "github.users.search",
    "hook.cancel",
    "hook.list",
    "hook.runNow",
    "host.checkAuggie",
    "host.checkGh",
    "host.checkGit",
    "host.checkNode",
    "host.createDirectory",
    "host.directoryStatus",
    "host.env",
    "host.exec",
    "host.execStream",
    "host.execStream.cancel",
    "host.execStream.write",
    "host.executionContext",
    "host.findApp",
    "host.findBinary",
    "host.invite.create",
    "host.invite.list",
    "host.invite.revoke",
    "host.invite.searchAccounts",
    "host.listDirectory",
    "host.listInstalledEditors",
    "host.members.list",
    "host.members.remove",
    "host.openInEditor",
    "host.prepareProviderAdapters",
    "host.providerAuthStatus",
    "host.providerDiscovery",
    "host.providerTestPrompt",
    "host.status",
    "host.toolAvailability",
    "identity.authStatus",
    "identity.cancelAuth",
    "identity.connect",
    "identity.getUser",
    "identity.revoke",
    "identity.select",
    "input.autocomplete",
    "invite.accept",
    "invite.challenge",
    "invite.inspect",
    "invite.prove",
    "linear.authStatus",
    "linear.createIssue",
    "linear.getIssue",
    "linear.listIssues",
    "linear.listLabels",
    "linear.listProjects",
    "linear.listTeams",
    "linear.listWorkflowStates",
    "linear.searchIssues",
    "linear.updateIssue",
    "linear.viewer",
    "mcp.oauth.delete",
    "mcp.oauth.get",
    "mcp.oauth.list",
    "mcp.oauth.set",
    "mcp.servers.create",
    "mcp.servers.delete",
    "mcp.servers.getStatus",
    "mcp.servers.list",
    "mcp.servers.restart",
    "mcp.servers.toggle",
    "mcp.servers.update",
    "mcp.testConnection",
    "metrics.getAgentStats",
    "models.list",
    "note.add",
    "note.create",
    "note.delete",
    "note.edit",
    "note.editLines",
    "note.get",
    "note.getVersion",
    "note.lineAttribution.computeNow",
    "note.lineAttribution.load",
    "note.list",
    "note.listTasks",
    "note.listVersions",
    "note.presence.update",
    "note.readAsset",
    "note.readAssetChunk",
    "note.restoreVersion",
    "note.saveAsset",
    "note.setContent",
    "note.update",
    "note.updateMetadata",
    "pairing.getInfo",
    "pairing.getSelfInfo",
    "plugin.install",
    "plugin.list",
    "plugin.toggle",
    "plugin.uninstall",
    "plugin.update",
    "pr.refresh",
    "prMonitor.cancel",
    "prMonitor.flush",
    "prMonitor.list",
    "presence.snapshot",
    "presence.update",
    "primitive.addAgentAction",
    "primitive.addCli",
    "primitive.addPatch",
    "primitive.addReference",
    "principal.list",
    "principal.me",
    "principal.revokeSelf",
    "providers.catalog",
    "providers.profiles.create",
    "providers.profiles.delete",
    "providers.profiles.list",
    "providers.profiles.reorder",
    "providers.profiles.update",
    "providers.profiles.updateDefault",
    "push.createLink",
    "push.revokeLink",
    "push.status",
    "remoteLinkTraffic.snapshot",
    "remoteLinkTraffic.start",
    "remoteLinkTraffic.stop",
    "remoteMachines.add",
    "remoteMachines.backendInfo",
    "remoteMachines.claim",
    "remoteMachines.list",
    "remoteMachines.models",
    "remoteMachines.order",
    "remoteMachines.refresh",
    "remoteMachines.remove",
    "remoteMachines.setOrder",
    "remoteMachines.setStrategy",
    "repo.list",
    "repo.remove",
    "repo.warmCache",
    "repoConfig.ensureDir",
    "repoConfig.get",
    "repoConfig.has",
    "repoConfig.save",
    "rules.get",
    "rules.list",
    "rules.update",
    "script.archive",
    "script.create",
    "script.get",
    "script.list",
    "script.output",
    "script.remove",
    "script.restart",
    "script.restore",
    "script.run",
    "script.start",
    "script.status",
    "script.stop",
    "scriptMonitor.cancel",
    "scriptMonitor.cancelRun",
    "scriptMonitor.get",
    "scriptMonitor.list",
    "search.cancel",
    "search.codebase",
    "search.events",
    "search.fileNames",
    "search.inFiles",
    "search.messages",
    "search.notes",
    "secret.forget",
    "secret.list",
    "sentry.assignIssue",
    "sentry.authStatus",
    "sentry.getIssue",
    "sentry.ignoreIssue",
    "sentry.listIssues",
    "sentry.listProjects",
    "sentry.resolveIssue",
    "sentry.searchIssues",
    "server.pairingInfo",
    "server.rotateToken",
    "settings.get",
    "settings.list",
    "settings.reset",
    "settings.update",
    "skill.list",
    "sourceControl.authStatus",
    "sourceControl.cancelAuth",
    "sourceControl.checkout.branches",
    "sourceControl.checkout.capture",
    "sourceControl.checkout.createProject",
    "sourceControl.checkout.namespaces",
    "sourceControl.checkout.project",
    "sourceControl.checkout.projects",
    "sourceControl.checkout.release",
    "sourceControl.checkout.repoConfig",
    "sourceControl.checkout.warm",
    "sourceControl.connect",
    "sourceControl.getUser",
    "sourceControl.gitlab.childGit.get",
    "sourceControl.gitlab.childGit.set",
    "sourceControl.identityProof.create",
    "sourceControl.identityProof.delete",
    "sourceControl.read.capture",
    "sourceControl.read.captureScoped",
    "sourceControl.read.detail",
    "sourceControl.read.detailScoped",
    "sourceControl.read.discussions",
    "sourceControl.read.list",
    "sourceControl.read.release",
    "sourceControl.read.releaseScoped",
    "sourceControl.read.resolveKnownRepository",
    "sourceControl.revoke",
    "specialist.create",
    "specialist.delete",
    "specialist.edit",
    "specialist.get",
    "specialist.list",
    "stats.getRateHistory",
    "stats.getUsage",
    "system.capabilities",
    "system.gitCredential",
    "system.requestUpdate",
    "system.shutdown",
    "system.startupStatus",
    "system.status",
    "task.assignAgent",
    "task.convertBlocks",
    "task.createPrerequisite",
    "task.get",
    "task.getMyTask",
    "task.linkAgent",
    "task.list",
    "task.listAgentLinks",
    "task.markAsTask",
    "task.removeAgentFromAllTasks",
    "task.setRelations",
    "task.unlinkAgent",
    "task.update",
    "task.updateNoteStatus",
    "task.updateStatus",
    "terminal.create",
    "terminal.getBuffer",
    "terminal.kill",
    "terminal.list",
    "terminal.readOutput",
    "terminal.resize",
    "terminal.write",
    "unsloth.status",
    "unsloth.stop",
    "voice.getWorkspaceVocabulary",
    "voice.transcribe",
    "workspace.archive",
    "workspace.cancelDelete",
    "workspace.cleanup",
    "workspace.delete",
    "workspace.detectProjectType",
    "workspace.diskUsage",
    "workspace.dismissAttention",
    "workspace.export.abort",
    "workspace.export.finalize",
    "workspace.export.read",
    "workspace.export.start",
    "workspace.findByPullRequest",
    "workspace.findRepositories",
    "workspace.generateSetupScript",
    "workspace.get",
    "workspace.getAutoCommit",
    "workspace.getBrowserClient",
    "workspace.getContext",
    "workspace.getSetupScript",
    "workspace.getTokenUsage",
    "workspace.getUiContext",
    "workspace.import.abort",
    "workspace.import.begin",
    "workspace.import.chunk",
    "workspace.import.commit",
    "workspace.initializeRepository",
    "workspace.invite.create",
    "workspace.invite.list",
    "workspace.invite.revoke",
    "workspace.list",
    "workspace.localChanges",
    "workspace.markSeen",
    "workspace.members.add",
    "workspace.members.leave",
    "workspace.members.list",
    "workspace.members.remove",
    "workspace.members.setRole",
    "workspace.repositoryContext",
    "workspace.repositoryContext.capture",
    "workspace.repositoryContext.release",
    "workspace.repositorySelection.capture",
    "workspace.repositorySelection.reconcile",
    "workspace.repositorySelection.release",
    "workspace.repositorySelection.reset",
    "workspace.repositorySelection.save",
    "workspace.restore",
    "workspace.retire",
    "workspace.saveSetupScript",
    "workspace.setAutoCommit",
    "workspace.setBrowserClient",
    "workspace.setHome",
    "workspace.transfer.plan",
    "workspace.unarchive",
    "workspace.update",
    "workspace.updateContext",
    "workspace.updateUiContext",
];

/// Partition check shared by the golden and its negative control: every
/// catalog method must be in exactly one ledger, and every ledger entry must
/// name a catalog method. Returns `(unclassified, doubly_classified, stale)`.
fn chat_write_classification(catalog: &[&str]) -> (Vec<String>, Vec<String>, Vec<String>) {
    let catalog: HashSet<&str> = catalog.iter().copied().collect();
    let user_write: HashSet<&str> = USER_ORIGIN_MESSAGE_ENTRY_POINTS
        .iter()
        .map(|(m, _)| *m)
        .collect();
    let non_write: HashSet<&str> = NON_USER_ORIGIN_METHODS.iter().copied().collect();
    let mut unclassified: Vec<String> = catalog
        .iter()
        .filter(|m| !user_write.contains(*m) && !non_write.contains(*m))
        .map(ToString::to_string)
        .collect();
    let mut doubly: Vec<String> = user_write
        .intersection(&non_write)
        .map(ToString::to_string)
        .collect();
    let mut stale: Vec<String> = user_write
        .union(&non_write)
        .filter(|m| !catalog.contains(*m))
        .map(ToString::to_string)
        .collect();
    unclassified.sort();
    doubly.sort();
    stale.sort();
    (unclassified, doubly, stale)
}

/// Router arms whose body reads a `messageMetadata` param, attributed to the
/// arm's method name(s). Same single-line-arm assumption as
/// [`extract_router_methods`].
fn router_arms_reading_message_metadata() -> HashSet<String> {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let router_path = std::path::Path::new(manifest_dir).join("src/router.rs");
    let source =
        std::fs::read_to_string(&router_path).expect("Failed to read router.rs at test time");
    let mut current: Vec<String> = Vec::new();
    let mut methods = HashSet::new();
    for line in source.lines() {
        let trimmed = line.trim_start();
        // A non-indented line is a top-level item boundary (the dispatch
        // function ended; free helpers below mention the param in errors).
        if !line.is_empty() && !line.starts_with(' ') {
            current.clear();
        }
        if trimmed.starts_with('"') && line.contains("=>") {
            let before_arrow = &line[..line.find("=>").unwrap_or(line.len())];
            current = before_arrow
                .split('"')
                .map(str::trim)
                .filter(|part| {
                    part.contains('.')
                        && part
                            .chars()
                            .all(|c| c.is_alphanumeric() || c == '.' || c == '_')
                })
                .map(str::to_string)
                .collect();
        }
        if line.contains("\"messageMetadata\"") && !trimmed.starts_with("//") {
            methods.extend(current.iter().cloned());
        }
    }
    methods
}

#[test]
fn user_origin_message_entry_points_frozen() {
    let router_set: HashSet<&str> = ROUTER_METHODS.iter().copied().collect();
    let mut seen = HashSet::new();
    let mut previous: Option<&str> = None;
    for (method, note) in USER_ORIGIN_MESSAGE_ENTRY_POINTS {
        assert!(
            router_set.contains(method),
            "{method} is classified as a user-origin message entry point but is not in ROUTER_METHODS"
        );
        assert!(
            !note.trim().is_empty(),
            "{method}: the classification note must explain how the stamp reaches the row"
        );
        assert!(seen.insert(*method), "{method} is classified twice");
        if let Some(prev) = previous {
            assert!(
                prev < *method,
                "USER_ORIGIN_MESSAGE_ENTRY_POINTS must be sorted: {prev} before {method}"
            );
        }
        previous = Some(method);
    }
    assert_eq!(
        USER_ORIGIN_MESSAGE_ENTRY_POINTS.len(),
        14,
        "the user-origin entry points including explicit queue batching, \
         workspace.create's initialAgent kickoff and the §5.56 secret-request \
         notices; a change here needs \
         attribution coverage and docs/protocol/ updated alongside"
    );

    // Exhaustive partition of the FULL catalog (router + fast path): a new
    // method — content-only or metadata-carrying — cannot land unclassified.
    let full_catalog: Vec<&str> = ROUTER_METHODS
        .iter()
        .chain(FASTPATH_METHODS.iter())
        .copied()
        .collect();
    let (unclassified, doubly, stale) = chat_write_classification(&full_catalog);
    assert!(
        unclassified.is_empty(),
        "catalog methods with no chat-write classification — add each to \
         USER_ORIGIN_MESSAGE_ENTRY_POINTS (and stamp the human principal) or to \
         NON_USER_ORIGIN_METHODS (affirming it writes no human chat row): {unclassified:?}"
    );
    assert!(
        doubly.is_empty(),
        "methods classified as both user-write and non-write: {doubly:?}"
    );
    assert!(
        stale.is_empty(),
        "classified methods that are no longer in the catalog: {stale:?}"
    );
    assert_eq!(
        USER_ORIGIN_MESSAGE_ENTRY_POINTS.len() + NON_USER_ORIGIN_METHODS.len(),
        full_catalog.len(),
        "the two ledgers must partition the catalog exactly"
    );
    let mut previous: Option<&str> = None;
    for method in NON_USER_ORIGIN_METHODS {
        if let Some(prev) = previous {
            assert!(
                prev < *method,
                "NON_USER_ORIGIN_METHODS must be sorted and duplicate-free: {prev} before {method}"
            );
        }
        previous = Some(method);
    }

    // Belt and braces: every router arm that reads `messageMetadata` must be
    // on the user-write side (or classified non-write on purpose).
    let reading = router_arms_reading_message_metadata();
    assert!(
        !reading.is_empty(),
        "no router arm reads \"messageMetadata\" — the source scan is broken"
    );
    let mut unclassified: Vec<_> = reading
        .iter()
        .filter(|m| !seen.contains(m.as_str()))
        .cloned()
        .collect();
    unclassified.sort();
    assert!(
        unclassified.is_empty(),
        "router arms read `messageMetadata` without a USER_ORIGIN_MESSAGE_ENTRY_POINTS \
         classification (stamp the human principal or classify why not): {unclassified:?}"
    );
}

/// Negative control for [`user_origin_message_entry_points_frozen`]: a
/// content-only method (no `messageMetadata` param, so invisible to the
/// source scan) added to the catalog is reported as unclassified until a
/// ledger names it.
#[test]
fn content_only_new_method_is_reported_unclassified() {
    let mut probed: Vec<&str> = ROUTER_METHODS
        .iter()
        .chain(FASTPATH_METHODS.iter())
        .copied()
        .collect();
    probed.push("agent.newHumanWrite");
    let (unclassified, doubly, stale) = chat_write_classification(&probed);
    assert_eq!(unclassified, vec!["agent.newHumanWrite".to_string()]);
    assert!(doubly.is_empty() && stale.is_empty());

    // And removing a classified method from the catalog surfaces as stale.
    let shrunk: Vec<&str> = probed
        .iter()
        .copied()
        .filter(|m| *m != "agent.newHumanWrite" && *m != "agent.appendMessage")
        .collect();
    let (_, _, stale) = chat_write_classification(&shrunk);
    assert_eq!(stale, vec!["agent.appendMessage".to_string()]);
}

// ---------------------------------------------------------------------------
// Collaborator allowlist goldens (multiplayer w3)
// ---------------------------------------------------------------------------

/// Subscription-channel fast paths (`subscriptions.rs`): the `*.subscribe` /
/// `*.unsubscribe` arms the connection task intercepts before the router.
/// They are not part of `ROUTER_METHODS` / `FASTPATH_METHODS` (that extractor
/// walks one namespace per file), so the allowlist universe adds them here,
/// extracted from source like the other two so a new channel cannot slip in
/// unclassified. `agent.subscribe` / `agent.unsubscribe` also have router
/// arms and are already cataloged there.
fn extract_subscription_channel_methods() -> HashSet<String> {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let path = std::path::Path::new(manifest_dir).join("src/subscriptions.rs");
    let source =
        std::fs::read_to_string(&path).expect("Failed to read subscriptions.rs at test time");
    let mut methods = HashSet::new();
    for line in source.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("//") {
            continue;
        }
        let mut rest = trimmed;
        while let Some(start) = rest.find('"') {
            let after = &rest[start + 1..];
            let Some(end) = after.find('"') else { break };
            let candidate = &after[..end];
            if (candidate.ends_with(".subscribe") || candidate.ends_with(".unsubscribe"))
                && candidate
                    .chars()
                    .all(|c| c.is_alphanumeric() || c == '.' || c == '_')
            {
                methods.insert(candidate.to_string());
            }
            rest = &after[end + 1..];
        }
    }
    assert!(
        methods.contains("chat.subscribe") && methods.contains("workspace.unsubscribe"),
        "subscription-channel extraction broke: {methods:?}"
    );
    methods
}

/// Every method a client can put on the wire: router arms, fast paths, and
/// the subscription channels.
pub(crate) fn client_callable_universe() -> BTreeSet<String> {
    ROUTER_METHODS
        .iter()
        .chain(FASTPATH_METHODS.iter())
        .map(std::string::ToString::to_string)
        .chain(extract_subscription_channel_methods())
        .collect()
}

/// Golden: every client-callable method a non-administrator may **not** call.
/// `client_callable_universe() \ COLLABORATOR_METHODS` must equal this list
/// exactly, so adding a method to the wire surface fails CI until it is
/// classified — either allowed with a vetting note in `COLLABORATOR_METHODS`
/// or named here. The failure message prints the recomputed golden.
///
/// Owner-only families: `host.*` but the two display probes, `browser.*`,
/// `forward.*`, `terminal.*`, script definition writes, `github.*`, `linear.*`, `sentry.*`,
/// `voice.*`, `input.autocomplete` (spends the owner's service key),
/// `settings.*`, `repo.*` / `repoConfig.*`, `mcp.*`, `server.*`,
/// `pairing.*`, `system.*` (but `system.capabilities`
/// and `system.status`),
/// `rules.list` / `rules.update`, `sandbox.*`, `unsloth.*`, `debug.*`, workspace lifecycle /
/// export / import / setup / browser-client pinning, `git.clone`,
/// `git.agentCommit` (agent-only), agent delegation (`agent.delegate`,
/// `agent.wakeOrCreate`), agent deletion / proposals /
/// one-shot completions, `agent.replaceMessages` (persists client-supplied user rows
/// verbatim, so a non-owner could forge `fromPrincipalId`), hook run/cancel,
/// PR-monitor cancel/flush, daemon-wide metrics, and the `accept-changes.*` /
/// `file-tracking.*` publishing flow (stages, commits, pushes and merges as
/// the primary user; refused as a family pending a per-method decision),
/// and every `app.*` method (the Intent apps library is owner-only, §5.60).
const COLLABORATOR_REFUSED_METHODS: &[&str] = &[
    "accept-changes.addRemote",
    "accept-changes.execute",
    "accept-changes.getStatus",
    "accept-changes.mergePR",
    "accept-changes.prepare",
    "accept-changes.reconcile",
    "accept-changes.release",
    "agent.cancelDelete",
    "agent.completeOnce",
    "agent.delegate",
    "agent.delete",
    "agent.diagnostics",
    "agent.enhancePrompt",
    "agent.importSession",
    "agent.importableSessions.list",
    "agent.memoryUsage",
    "agent.replaceMessages",
    "agent.reportToParent",
    "agent.resolveProposal",
    "agent.resolveRpcProposal",
    "agent.retrySetup",
    "agent.rpcMethods",
    "agent.wakeOrCreate",
    "app.approve",
    "app.audit.list",
    "app.complete",
    "app.exec.run",
    "app.fs.delete",
    "app.fs.list",
    "app.fs.mkdir",
    "app.fs.read",
    "app.fs.stat",
    "app.fs.write",
    "app.get",
    "app.install",
    "app.list",
    "app.models.list",
    "app.network.fetch",
    "app.notify",
    "app.pendingPermissions",
    "app.readBundle",
    "app.respondPermission",
    "app.revoke",
    "app.secrets.dismiss",
    "app.secrets.forget",
    "app.secrets.list",
    "app.secrets.provide",
    "app.secrets.request",
    "app.session.attach",
    "app.session.close",
    "app.session.grantPath",
    "app.session.open",
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "app.uninstall",
    "backends.report",
    "browser.closeTab",
    "browser.exec",
    "browser.listTabs",
    "browser.navigateTab",
    "browser.removeTab",
    "browser.syncTabs",
    "browser.upsertTab",
    "cloudMachines.configure",
    "cloudMachines.kill",
    "cloudMachines.list",
    "cloudMachines.pause",
    "cloudMachines.remove",
    "debug.sampleStacks",
    "desktop.getState",
    "desktop.respondPermission",
    "desktop.setPermission",
    "executor.invite.create",
    "executor.list",
    "executor.mint",
    "executor.revoke",
    "file-tracking.getAgentLocks",
    "file-tracking.getChanges",
    "file-tracking.loadCommits",
    "file-tracking.stage",
    "file-tracking.unstage",
    "git.agentCommit",
    "git.clone",
    "github.authStatus",
    "github.branches.list",
    "github.branches.listCached",
    "github.cancelAuth",
    "github.connect",
    "github.getReviewThreads",
    "github.getUser",
    "github.identityProof.create",
    "github.identityProof.delete",
    "github.issues.get",
    "github.issues.list",
    "github.issues.search",
    "github.listReviewComments",
    "github.pulls.checks",
    "github.pulls.create",
    "github.pulls.files",
    "github.pulls.get",
    "github.pulls.list",
    "github.pulls.merge",
    "github.pulls.reviews",
    "github.pulls.search",
    "github.pulls.updateBranch",
    "github.relatedRepos.list",
    "github.replyReviewComment",
    "github.repoConfig.get",
    "github.repos.create",
    "github.repos.get",
    "github.repos.list",
    "github.repos.owners",
    "github.repos.search",
    "github.resolveThread",
    "github.revoke",
    "github.unresolveThread",
    "github.users.search",
    "hook.cancel",
    "hook.runNow",
    "host.checkAuggie",
    "host.checkGh",
    "host.checkGit",
    "host.checkNode",
    "host.createDirectory",
    "host.directoryStatus",
    "host.env",
    "host.exec",
    "host.execStream",
    "host.execStream.cancel",
    "host.execStream.write",
    "host.executionContext",
    "host.findApp",
    "host.findBinary",
    "host.invite.create",
    "host.invite.list",
    "host.invite.revoke",
    "host.invite.searchAccounts",
    "host.listDirectory",
    "host.listInstalledEditors",
    "host.members.list",
    "host.members.remove",
    "host.openInEditor",
    "host.prepareProviderAdapters",
    "host.providerAuthStatus",
    "host.providerDiscovery",
    "host.providerTestPrompt",
    "identity.authStatus",
    "identity.cancelAuth",
    "identity.connect",
    "identity.getUser",
    "identity.revoke",
    "identity.select",
    "input.autocomplete",
    "invite.accept",
    "invite.challenge",
    "invite.inspect",
    "invite.prove",
    "linear.authStatus",
    "linear.createIssue",
    "linear.getIssue",
    "linear.listIssues",
    "linear.listLabels",
    "linear.listProjects",
    "linear.listTeams",
    "linear.listWorkflowStates",
    "linear.searchIssues",
    "linear.updateIssue",
    "linear.viewer",
    "mcp.oauth.delete",
    "mcp.oauth.get",
    "mcp.oauth.list",
    "mcp.oauth.set",
    "mcp.servers.create",
    "mcp.servers.delete",
    "mcp.servers.getStatus",
    "mcp.servers.list",
    "mcp.servers.restart",
    "mcp.servers.toggle",
    "mcp.servers.update",
    "mcp.testConnection",
    "pairing.getInfo",
    "plugin.install",
    "plugin.list",
    "plugin.toggle",
    "plugin.uninstall",
    "plugin.update",
    "prMonitor.cancel",
    "prMonitor.flush",
    "principal.list",
    "providers.profiles.create",
    "providers.profiles.delete",
    "providers.profiles.list",
    "providers.profiles.reorder",
    "providers.profiles.update",
    "providers.profiles.updateDefault",
    "remoteLinkTraffic.snapshot",
    "remoteLinkTraffic.start",
    "remoteLinkTraffic.stop",
    "remoteMachines.add",
    "remoteMachines.backendInfo",
    "remoteMachines.claim",
    "remoteMachines.list",
    "remoteMachines.models",
    "remoteMachines.order",
    "remoteMachines.refresh",
    "remoteMachines.remove",
    "remoteMachines.setOrder",
    "remoteMachines.setStrategy",
    "repo.list",
    "repo.remove",
    "repo.warmCache",
    "repoConfig.ensureDir",
    "repoConfig.get",
    "repoConfig.has",
    "repoConfig.save",
    "rules.list",
    "rules.update",
    "script.archive",
    "script.create",
    "script.remove",
    "script.restore",
    "scriptMonitor.cancel",
    "scriptMonitor.cancelRun",
    "sentry.assignIssue",
    "sentry.authStatus",
    "sentry.getIssue",
    "sentry.ignoreIssue",
    "sentry.listIssues",
    "sentry.listProjects",
    "sentry.resolveIssue",
    "sentry.searchIssues",
    "server.pairingInfo",
    "server.rotateToken",
    "settings.get",
    "settings.list",
    "settings.reset",
    "settings.update",
    "sourceControl.authStatus",
    "sourceControl.cancelAuth",
    "sourceControl.connect",
    "sourceControl.getUser",
    "sourceControl.gitlab.childGit.get",
    "sourceControl.gitlab.childGit.set",
    "sourceControl.identityProof.create",
    "sourceControl.identityProof.delete",
    "sourceControl.read.resolveKnownRepository",
    "sourceControl.revoke",
    "specialist.create",
    "specialist.delete",
    "specialist.edit",
    "system.gitCredential",
    "system.requestUpdate",
    "system.shutdown",
    "system.startupStatus",
    "terminal.create",
    "terminal.getBuffer",
    "terminal.kill",
    "terminal.list",
    "terminal.readOutput",
    "terminal.resize",
    "terminal.write",
    "unsloth.status",
    "unsloth.stop",
    "voice.getWorkspaceVocabulary",
    "voice.transcribe",
    "workspace.archive",
    "workspace.cancelDelete",
    "workspace.cleanup",
    "workspace.create",
    "workspace.delete",
    "workspace.detectProjectType",
    "workspace.diskUsage",
    "workspace.export.abort",
    "workspace.export.finalize",
    "workspace.export.read",
    "workspace.export.start",
    "workspace.findRepositories",
    "workspace.generateSetupScript",
    "workspace.getBrowserClient",
    "workspace.getSetupScript",
    "workspace.import.abort",
    "workspace.import.begin",
    "workspace.import.chunk",
    "workspace.import.commit",
    "workspace.initializeRepository",
    "workspace.invite.create",
    "workspace.invite.list",
    "workspace.invite.revoke",
    "workspace.members.add",
    "workspace.members.remove",
    "workspace.restore",
    "workspace.retire",
    "workspace.saveSetupScript",
    "workspace.setAutoCommit",
    "workspace.setBrowserClient",
    "workspace.setHome",
    "workspace.transfer.plan",
    "workspace.unarchive",
];

#[test]
fn collaborator_methods_are_sorted_unique_and_vetted() {
    let mut sorted: Vec<&str> = COLLABORATOR_METHODS.iter().map(|(m, _)| *m).collect();
    let listed = sorted.clone();
    sorted.sort_unstable();
    assert_eq!(
        listed, sorted,
        "COLLABORATOR_METHODS must be sorted alphabetically by method"
    );
    let mut seen = HashSet::new();
    for (method, note) in COLLABORATOR_METHODS {
        assert!(
            seen.insert(method),
            "Duplicate collaborator method: {method}"
        );
        assert!(
            !note.trim().is_empty(),
            "Collaborator method {method} has no vetting note — every allowed entry must say what it reads or mutates, why a guest needs it, and why it cannot reach the host or another workspace"
        );
    }
}

#[test]
fn collaborator_methods_are_canonical_and_cataloged() {
    let universe = client_callable_universe();
    let aliases: HashSet<&str> = METHOD_ALIASES.iter().map(|(alias, _)| *alias).collect();
    for (method, _) in COLLABORATOR_METHODS {
        assert!(
            !aliases.contains(method),
            "COLLABORATOR_METHODS lists alias {method}; list the canonical method ({}) instead — aliases are canonicalised before the lookup",
            canonical_method(method)
        );
        assert!(
            universe.contains(*method),
            "COLLABORATOR_METHODS lists {method}, which is not in ROUTER_METHODS, FASTPATH_METHODS, or the subscription channels"
        );
    }
}

#[test]
fn collaborator_refused_remainder_is_classified() {
    let allowed: HashSet<&str> = COLLABORATOR_METHODS.iter().map(|(m, _)| *m).collect();
    let refused: Vec<String> = client_callable_universe()
        .into_iter()
        .filter(|m| !allowed.contains(m.as_str()))
        .collect();
    let golden: Vec<String> = COLLABORATOR_REFUSED_METHODS
        .iter()
        .map(std::string::ToString::to_string)
        .collect();
    if refused != golden {
        let mut msg = String::from(
            "Collaborator allowlist drift: a client-callable method is neither in COLLABORATOR_METHODS nor in COLLABORATOR_REFUSED_METHODS (or a refused entry is stale).\n\
             Classify it: allow it in catalog.rs COLLABORATOR_METHODS with a vetting note, or name it in the refused golden below and mirror the change in docs/protocol/.\n",
        );
        let refused_set: BTreeSet<&str> = refused.iter().map(String::as_str).collect();
        let golden_set: BTreeSet<&str> = golden.iter().map(String::as_str).collect();
        let unclassified: Vec<_> = refused_set.difference(&golden_set).collect();
        let stale: Vec<_> = golden_set.difference(&refused_set).collect();
        if !unclassified.is_empty() {
            let _ = writeln!(
                msg,
                "\nUnclassified (refused by default, not in the golden):"
            );
            for m in unclassified {
                let _ = writeln!(msg, "  - {m}");
            }
        }
        if !stale.is_empty() {
            let _ = writeln!(
                msg,
                "\nStale golden entries (no longer client-callable or now allowed):"
            );
            for m in stale {
                let _ = writeln!(msg, "  - {m}");
            }
        }
        let _ = writeln!(msg, "\nRecomputed COLLABORATOR_REFUSED_METHODS golden:");
        for m in &refused {
            let _ = writeln!(msg, "    \"{m}\",");
        }
        panic!("{msg}");
    }
}

#[test]
fn collaborator_refused_golden_is_sorted_unique_and_disjoint() {
    let mut sorted = COLLABORATOR_REFUSED_METHODS.to_vec();
    sorted.sort_unstable();
    assert_eq!(
        COLLABORATOR_REFUSED_METHODS,
        &sorted[..],
        "COLLABORATOR_REFUSED_METHODS must be sorted alphabetically"
    );
    let allowed: HashSet<&str> = COLLABORATOR_METHODS.iter().map(|(m, _)| *m).collect();
    let mut seen = HashSet::new();
    for method in COLLABORATOR_REFUSED_METHODS {
        assert!(seen.insert(method), "Duplicate refused method: {method}");
        assert!(
            !allowed.contains(method),
            "{method} is both allowed and refused"
        );
    }
}

#[test]
fn retired_rpc_names_are_absent_from_catalog_and_authorization() {
    for method in [
        "git.diff",
        "git.log",
        "pr.status",
        "file-tracking.getLineStats",
        "metrics.getWorkspaceStats",
        "metrics.getAllWorkspaceStats",
        "metrics.clearAgentStats",
        "forward.create",
        "forward.list",
        "forward.close",
    ] {
        assert!(!ROUTER_METHODS.contains(&method), "{method}");
        assert!(!FASTPATH_METHODS.contains(&method), "{method}");
        assert_eq!(canonical_method(method), method);
        assert!(!collaborator_may_call(method), "{method}");
        assert!(!super::member_may_call(method), "{method}");
    }
}

#[test]
fn collaborator_lookup_canonicalises_aliases_and_denies_by_default() {
    for (alias, canonical) in METHOD_ALIASES {
        assert_eq!(canonical_method(alias), *canonical);
        assert_eq!(
            collaborator_may_call(alias),
            collaborator_may_call(canonical),
            "alias {alias} must classify exactly like {canonical}"
        );
    }
    assert_eq!(canonical_method("note.get"), "note.get");
    assert!(!collaborator_may_call("git.diff"));
    assert!(!collaborator_may_call("git.log"));
    assert!(collaborator_may_call("git.diffs"));
    assert!(collaborator_may_call("git.commits"));
    for allowed in [
        "client.hello",
        "events.fence",
        "events.subscribe",
        "chat.subscribe",
        "workspace.subscribe",
        "system.capabilities",
        "system.status",
        "host.status",
        "principal.me",
        "pr.refresh",
        "prMonitor.list",
        "presence.snapshot",
        "presence.update",
        "note.presence.subscribe",
        "agent.rename",
        "agent.update",
        "agent.stop",
        "agent.sendMessage",
        "agent.setGoal",
        "agent.setModel",
        "hook.list",
        "git.push",
    ] {
        assert!(collaborator_may_call(allowed), "{allowed} must be allowed");
    }
    for refused in [
        "host.exec",
        "host.openInEditor",
        "browser.exec",
        "browser.listTabs",
        "github.authStatus",
        "github.pulls.create",
        "github.pulls.get",
        "mcp.servers.list",
        "prMonitor.cancel",
        "settings.get",
        "system.shutdown",
        "system.requestUpdate",
        "repo.list",
        "voice.transcribe",
        "workspace.create",
        "git.clone",
        "agent.delegate",
        "agent.wakeOrCreate",
        "agent.delete",
        "agent.cancelDelete",
        "agent.replaceMessages",
        "terminal.list",
        "debug.sampleStacks",
    ] {
        assert!(!collaborator_may_call(refused), "{refused} must be refused");
    }
    // Default-deny: anything not cataloged is refused too.
    assert!(!collaborator_may_call("totally.unknown"));
    assert!(!collaborator_may_call(""));
}

#[test]
fn reverse_methods_are_never_on_the_collaborator_allowlist() {
    for method in REVERSE_METHODS {
        assert!(
            !collaborator_may_call(method),
            "reverse RPC {method} must not be callable by a non-administrator"
        );
    }
}

/// Freeze a separate member remainder; the guest golden remains unchanged.
#[test]
fn member_methods_and_administrator_remainder_are_classified() {
    const REFUSED: &[&str] = &[
        "agent.importSession",
        "agent.importableSessions.list",
        "agent.memoryUsage",
        "agent.replaceMessages",
        "agent.reportToParent",
        "agent.resolveRpcProposal",
        "agent.retrySetup",
        "agent.rpcMethods",
        "app.approve",
        "app.audit.list",
        "app.complete",
        "app.exec.run",
        "app.fs.delete",
        "app.fs.list",
        "app.fs.mkdir",
        "app.fs.read",
        "app.fs.stat",
        "app.fs.write",
        "app.get",
        "app.install",
        "app.list",
        "app.models.list",
        "app.network.fetch",
        "app.notify",
        "app.pendingPermissions",
        "app.readBundle",
        "app.respondPermission",
        "app.revoke",
        "app.secrets.dismiss",
        "app.secrets.forget",
        "app.secrets.list",
        "app.secrets.provide",
        "app.secrets.request",
        "app.session.attach",
        "app.session.close",
        "app.session.grantPath",
        "app.session.open",
        "app.storage.delete",
        "app.storage.get",
        "app.storage.list",
        "app.storage.set",
        "app.uninstall",
        "backends.report",
        "cloudMachines.configure",
        "cloudMachines.remove",
        "debug.sampleStacks",
        "executor.invite.create",
        "executor.list",
        "executor.mint",
        "executor.revoke",
        "github.authStatus",
        "github.cancelAuth",
        "github.connect",
        "github.getUser",
        "github.identityProof.create",
        "github.identityProof.delete",
        "github.revoke",
        "host.checkAuggie",
        "host.checkGh",
        "host.checkGit",
        "host.checkNode",
        "host.createDirectory",
        "host.directoryStatus",
        "host.env",
        "host.exec",
        "host.execStream",
        "host.execStream.cancel",
        "host.execStream.write",
        "host.findApp",
        "host.findBinary",
        "host.invite.create",
        "host.invite.list",
        "host.invite.revoke",
        "host.invite.searchAccounts",
        "host.listDirectory",
        "host.listInstalledEditors",
        "host.members.list",
        "host.members.remove",
        "host.openInEditor",
        "host.prepareProviderAdapters",
        "host.providerTestPrompt",
        "identity.authStatus",
        "identity.cancelAuth",
        "identity.connect",
        "identity.getUser",
        "identity.revoke",
        "identity.select",
        "invite.accept",
        "invite.challenge",
        "invite.inspect",
        "invite.prove",
        "linear.authStatus",
        "mcp.oauth.delete",
        "mcp.oauth.get",
        "mcp.oauth.list",
        "mcp.oauth.set",
        "mcp.servers.create",
        "mcp.servers.delete",
        "mcp.servers.getStatus",
        "mcp.servers.list",
        "mcp.servers.restart",
        "mcp.servers.update",
        "mcp.testConnection",
        "pairing.getInfo",
        "plugin.install",
        "plugin.list",
        "plugin.toggle",
        "plugin.uninstall",
        "plugin.update",
        "providers.profiles.create",
        "providers.profiles.delete",
        "providers.profiles.list",
        "providers.profiles.reorder",
        "providers.profiles.update",
        "providers.profiles.updateDefault",
        "remoteLinkTraffic.snapshot",
        "remoteLinkTraffic.start",
        "remoteLinkTraffic.stop",
        "remoteMachines.add",
        "remoteMachines.backendInfo",
        "remoteMachines.claim",
        "remoteMachines.list",
        "remoteMachines.models",
        "remoteMachines.refresh",
        "remoteMachines.remove",
        "remoteMachines.setOrder",
        "remoteMachines.setStrategy",
        "repo.remove",
        "rules.update",
        "sentry.authStatus",
        "server.pairingInfo",
        "server.rotateToken",
        "settings.get",
        "settings.list",
        "settings.reset",
        "settings.update",
        "sourceControl.authStatus",
        "sourceControl.cancelAuth",
        "sourceControl.connect",
        "sourceControl.getUser",
        "sourceControl.gitlab.childGit.get",
        "sourceControl.gitlab.childGit.set",
        "sourceControl.identityProof.create",
        "sourceControl.identityProof.delete",
        "sourceControl.read.resolveKnownRepository",
        "sourceControl.revoke",
        "specialist.create",
        "specialist.delete",
        "specialist.edit",
        "system.gitCredential",
        "system.requestUpdate",
        "system.shutdown",
        "system.startupStatus",
        "unsloth.status",
        "unsloth.stop",
    ];
    let universe: BTreeSet<_> = ROUTER_METHODS
        .iter()
        .chain(FASTPATH_METHODS)
        .copied()
        .collect();
    let allowed: BTreeSet<_> = super::MEMBER_METHODS.iter().copied().collect();
    assert_eq!(allowed.len(), super::MEMBER_METHODS.len());
    assert!(allowed
        .iter()
        .all(|m| universe.contains(m) && !collaborator_may_call(m)));
    assert_eq!(
        allowed.iter().copied().collect::<Vec<_>>(),
        super::MEMBER_METHODS
    );
    let refused: Vec<_> = universe
        .into_iter()
        .filter(|m| !super::member_may_call(m))
        .collect();
    assert_eq!(refused, REFUSED);
    for (alias, canonical) in METHOD_ALIASES {
        assert_eq!(
            super::member_may_call(alias),
            super::member_may_call(canonical)
        );
    }
    assert!(!super::member_may_call("unknown.method"));
    for method in REVERSE_METHODS {
        assert_eq!(super::member_may_call(method), *method == "browser.exec");
    }
}

#[test]
fn removed_git_commit_is_not_advertised_or_authorized() {
    assert!(!super::ROUTER_METHODS.contains(&"git.commit"));
    assert!(!super::collaborator_may_call("git.commit"));
    assert!(!super::collaborator_may_call("git.agentCommit"));
    assert!(super::member_may_call("git.agentCommit"));
}

// ---------------------------------------------------------------------------
// Payload budget classification (PAYLOAD_CLASSES / SNAPSHOT_CHANNELS)
// ---------------------------------------------------------------------------

/// Router and fast-path methods: the set `PAYLOAD_CLASSES` must cover.
fn payload_universe() -> BTreeSet<&'static str> {
    ROUTER_METHODS
        .iter()
        .chain(FASTPATH_METHODS.iter())
        .copied()
        .collect()
}

/// The coverage problems of `classified` against `universe`, or `None`
/// when every method is classified exactly once and nothing is stale.
fn payload_classification_drift(universe: &BTreeSet<&str>, classified: &[&str]) -> Option<String> {
    let mut seen = BTreeSet::new();
    let duplicates: BTreeSet<&str> = classified
        .iter()
        .copied()
        .filter(|m| !seen.insert(*m))
        .collect();
    let unclassified: Vec<&str> = universe.difference(&seen).copied().collect();
    let stale: Vec<&str> = seen.difference(universe).copied().collect();
    if duplicates.is_empty() && unclassified.is_empty() && stale.is_empty() {
        return None;
    }
    let mut msg = String::from(
        "Payload classification drift: every method in ROUTER_METHODS and FASTPATH_METHODS must appear exactly once in catalog.rs PAYLOAD_CLASSES.\n",
    );
    if !unclassified.is_empty() {
        let _ = writeln!(
            msg,
            "\nUnclassified — add a row to PAYLOAD_CLASSES (bounded / bulk / proxy / subscription / mutation) with a short reason:"
        );
        for m in &unclassified {
            let _ = writeln!(msg, "  {m}");
        }
    }
    if !duplicates.is_empty() {
        let _ = writeln!(msg, "\nDuplicate — keep exactly one row for:");
        for m in &duplicates {
            let _ = writeln!(msg, "  {m}");
        }
    }
    if !stale.is_empty() {
        let _ = writeln!(
            msg,
            "\nStale — no longer a router or fast-path method; remove the row:"
        );
        for m in &stale {
            let _ = writeln!(msg, "  {m}");
        }
    }
    Some(msg)
}

#[test]
fn payload_classes_cover_every_method_exactly_once() {
    let classified: Vec<&str> = PAYLOAD_CLASSES.iter().map(|row| row.method).collect();
    if let Some(msg) = payload_classification_drift(&payload_universe(), &classified) {
        panic!("{msg}");
    }
}

#[test]
fn payload_classification_drift_reports_unclassified_duplicate_and_stale() {
    let universe: BTreeSet<&str> = ["a.read", "b.write", "c.new"].into_iter().collect();
    assert_eq!(
        payload_classification_drift(&universe, &["a.read", "b.write", "c.new"]),
        None
    );
    let msg = payload_classification_drift(&universe, &["a.read", "a.read", "b.write", "z.gone"])
        .expect("drift must be reported");
    assert!(
        msg.contains("Unclassified") && msg.contains("  c.new"),
        "{msg}"
    );
    assert!(
        msg.contains("Duplicate") && msg.contains("  a.read"),
        "{msg}"
    );
    assert!(msg.contains("Stale") && msg.contains("  z.gone"), "{msg}");
}

#[test]
fn payload_classes_are_sorted_and_explained() {
    let listed: Vec<&str> = PAYLOAD_CLASSES.iter().map(|row| row.method).collect();
    let mut sorted = listed.clone();
    sorted.sort_unstable();
    assert_eq!(
        listed, sorted,
        "PAYLOAD_CLASSES must be sorted alphabetically by method"
    );
    for row in PAYLOAD_CLASSES {
        assert!(
            !row.reason.trim().is_empty(),
            "PAYLOAD_CLASSES row {} has no reason — say what it returns or does",
            row.method
        );
    }
}

#[test]
fn payload_class_parameters_are_well_formed() {
    const PROXY_NAMESPACES: &[&str] = &["github.", "linear.", "sentry.", "sourceControl."];
    for row in PAYLOAD_CLASSES {
        match row.class {
            PayloadClass::BulkTransfer {
                cap_param,
                max_bytes,
            } => {
                assert!(
                    max_bytes > READ_PAYLOAD_BUDGET_BYTES
                        && max_bytes <= crate::MAX_OUTBOUND_MESSAGE_BYTES,
                    "BulkTransfer {}: max_bytes {max_bytes} must exceed the read budget (else classify it BoundedRead) and fit the outbound frame cap",
                    row.method
                );
                if let Some(param) = cap_param {
                    assert!(
                        !param.trim().is_empty(),
                        "BulkTransfer {}: name the param that shrinks one response, or use None for a server-side bound",
                        row.method
                    );
                }
            }
            PayloadClass::ExternalProxy { page_param } => {
                assert!(
                    PROXY_NAMESPACES.iter().any(|ns| row.method.starts_with(ns)),
                    "ExternalProxy {} is not a GitHub, Linear, Sentry or source-control method",
                    row.method
                );
                if let Some(param) = page_param {
                    assert!(
                        !param.trim().is_empty(),
                        "ExternalProxy {}: page_param must name the clamped page-size param or be None",
                        row.method
                    );
                }
            }
            PayloadClass::BoundedRead | PayloadClass::Subscription | PayloadClass::Mutation => {}
        }
    }
}

/// Regression: every bulk row's cap matches what its handler enforces, and
/// only intentional downloads are bulk. `workspace.export.read`'s `seq`
/// selects a chunk rather than sizing it. `terminal.getBuffer` must stay a
/// `BoundedRead`: scrollback replay runs on every terminal open, so moving
/// it to bulk would silently drop it from the payload sweep; so must
/// `agent.getMessageBlock`, which pages under the read budget. Update this
/// list together with the handler.
#[test]
fn bulk_transfer_caps_match_handlers() {
    let chunk = intent_services::feature_api::feature_ports::IMPORT_MAX_CHUNK_BYTES;
    let expected: BTreeSet<(&str, Option<&str>, usize)> = [
        ("file.readChunk", Some("length"), chunk),
        ("git.showFileChunk", Some("length"), chunk),
        ("app.readBundle", None, 16 * 1024 * 1024),
        ("app.fs.read", Some("length"), 16 * 1024 * 1024),
        ("note.readAssetChunk", Some("length"), chunk),
        ("workspace.export.read", None, chunk),
    ]
    .into_iter()
    .collect();
    let actual: BTreeSet<(&str, Option<&str>, usize)> = PAYLOAD_CLASSES
        .iter()
        .filter_map(|row| match row.class {
            PayloadClass::BulkTransfer {
                cap_param,
                max_bytes,
            } => Some((row.method, cap_param, max_bytes)),
            _ => None,
        })
        .collect();
    assert_eq!(
        actual, expected,
        "BulkTransfer rows changed: check each cap against its handler and update this list"
    );
    let terminal = PAYLOAD_CLASSES
        .iter()
        .find(|row| row.method == "terminal.getBuffer")
        .expect("terminal.getBuffer is classified");
    assert_eq!(
        terminal.class,
        PayloadClass::BoundedRead,
        "terminal.getBuffer is a normal operation (replay on every terminal open); keep it BoundedRead so the payload sweep covers it"
    );
    let block = PAYLOAD_CLASSES
        .iter()
        .find(|row| row.method == "agent.getMessageBlock")
        .expect("agent.getMessageBlock is classified");
    assert_eq!(
        block.class,
        PayloadClass::BoundedRead,
        "agent.getMessageBlock pages each block under the read budget; keep it BoundedRead so the payload sweep covers it"
    );
}

/// `*.subscribe` methods whose subscribe sends **no** seq-0 snapshot. Every
/// other subscribe method must be in [`SNAPSHOT_CHANNELS`].
const SNAPSHOT_FREE_SUBSCRIBE_METHODS: &[&str] = &[
    // The event stream only tails live events; there is no initial state.
    "events.subscribe",
];

#[test]
fn snapshot_channels_list_every_snapshot_subscribe_method() {
    let subscribe: BTreeSet<String> = client_callable_universe()
        .into_iter()
        .filter(|m| m.ends_with(".subscribe"))
        .collect();
    let listed: BTreeSet<String> = SNAPSHOT_CHANNELS
        .iter()
        .map(|(m, _)| *m)
        .chain(SNAPSHOT_FREE_SUBSCRIBE_METHODS.iter().copied())
        .map(str::to_string)
        .collect();
    let unclassified: Vec<_> = subscribe.difference(&listed).collect();
    let stale: Vec<_> = listed.difference(&subscribe).collect();
    assert!(
        unclassified.is_empty() && stale.is_empty(),
        "Snapshot channel drift.\n\
         Unclassified subscribe methods {unclassified:?}: if the subscribe sends a seq-0 snapshot, add it to catalog.rs SNAPSHOT_CHANNELS with what the snapshot holds (the payload sweep subscribes to each); otherwise name it in SNAPSHOT_FREE_SUBSCRIBE_METHODS in catalog/tests.rs.\n\
         Stale entries {stale:?}: no such subscribe method any more; remove them."
    );
}

#[test]
fn snapshot_channels_are_sorted_unique_and_explained() {
    let listed: Vec<&str> = SNAPSHOT_CHANNELS.iter().map(|(m, _)| *m).collect();
    let mut sorted = listed.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(
        listed, sorted,
        "SNAPSHOT_CHANNELS must be sorted alphabetically with no duplicates"
    );
    for (method, note) in SNAPSHOT_CHANNELS {
        assert!(
            !note.trim().is_empty(),
            "SNAPSHOT_CHANNELS {method} must say what its seq-0 snapshot holds"
        );
        assert!(
            !SNAPSHOT_FREE_SUBSCRIBE_METHODS.contains(method),
            "{method} is listed as both snapshot and snapshot-free"
        );
        if let Some(row) = PAYLOAD_CLASSES.iter().find(|row| row.method == *method) {
            assert_eq!(
                row.class,
                PayloadClass::Subscription,
                "{method} sends a seq-0 snapshot, so its PAYLOAD_CLASSES row must be Subscription"
            );
        }
    }
}

/// Intent apps (§5.60) golden: the exact app allowlists. A change here is a
/// change of what an app can reach and must be mirrored in
/// `docs/protocol/methods/apps.md` first.
const APP_LEVEL1_GOLDEN: &[&str] = &[
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "principal.me",
];
const APP_LEVEL2_GOLDEN: &[&str] = &[
    "app.complete",
    "app.models.list",
    "app.notify",
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "principal.me",
];
/// Level 3 (M3): level 2 plus 10 privileged methods, 18 in all.
const APP_LEVEL3_GOLDEN: &[&str] = &[
    "app.complete",
    "app.exec.run",
    "app.fs.delete",
    "app.fs.list",
    "app.fs.mkdir",
    "app.fs.read",
    "app.fs.stat",
    "app.fs.write",
    "app.models.list",
    "app.network.fetch",
    "app.notify",
    "app.secrets.list",
    "app.secrets.request",
    "app.storage.delete",
    "app.storage.get",
    "app.storage.list",
    "app.storage.set",
    "principal.me",
];

#[test]
fn app_allowlists_are_frozen() {
    use super::{APP_LEVEL1_METHODS, APP_LEVEL2_METHODS, APP_LEVEL3_METHODS};
    assert_eq!(APP_LEVEL1_METHODS, APP_LEVEL1_GOLDEN);
    assert_eq!(APP_LEVEL2_METHODS, APP_LEVEL2_GOLDEN);
    assert_eq!(APP_LEVEL3_METHODS, APP_LEVEL3_GOLDEN);
    assert_eq!(APP_LEVEL1_METHODS.len(), 5);
    assert_eq!(APP_LEVEL2_METHODS.len(), 8);
    assert_eq!(APP_LEVEL3_METHODS.len(), 18);
    for list in [APP_LEVEL1_METHODS, APP_LEVEL2_METHODS, APP_LEVEL3_METHODS] {
        let mut sorted = list.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted, list, "app allowlists are sorted and unique");
        for m in list {
            assert!(
                ROUTER_METHODS.contains(m),
                "{m} is on an app allowlist but is not a router method"
            );
            assert!(
                !m.starts_with("app.session."),
                "{m}: no session method is app-callable"
            );
        }
    }
    assert!(APP_LEVEL1_METHODS
        .iter()
        .all(|m| APP_LEVEL2_METHODS.contains(m)));
    assert!(APP_LEVEL2_METHODS
        .iter()
        .all(|m| APP_LEVEL3_METHODS.contains(m)));
    // The user-only and administrator M3 methods are never app-callable.
    for m in [
        "app.audit.list",
        "app.pendingPermissions",
        "app.respondPermission",
        "app.secrets.dismiss",
        "app.secrets.forget",
        "app.secrets.provide",
        "app.session.grantPath",
    ] {
        assert!(ROUTER_METHODS.contains(&m), "{m}");
        assert!(!APP_LEVEL3_METHODS.contains(&m), "{m}");
    }
}

/// Security sweep: at every level, every client-callable method outside
/// the level's list is refused, and so are unknown and look-alike names.
#[test]
fn app_allowlist_refuses_everything_else() {
    use super::{app_may_call, APP_LEVEL1_METHODS, APP_LEVEL2_METHODS, APP_LEVEL3_METHODS};
    let universe = client_callable_universe();
    for (level, list) in [
        (1u8, APP_LEVEL1_METHODS),
        (2, APP_LEVEL2_METHODS),
        (3, APP_LEVEL3_METHODS),
    ] {
        for method in &universe {
            assert_eq!(
                app_may_call(level, method),
                list.contains(&method.as_str()),
                "level {level}: {method}"
            );
        }
        for probe in [
            "",
            "app.session.attach",
            "app.session.open",
            "app.approve",
            "App.storage.get",
            "app.storage.get ",
            "app.storage.get\u{0}",
            "principal.me.x",
            "agent.completeOnce",
            "models.list",
            "events.subscribe",
            "client.hello",
            "host.exec",
            "no.such.method",
        ] {
            assert!(
                !list.contains(&probe) || app_may_call(level, probe),
                "level {level}: {probe:?}"
            );
            if !list.contains(&probe) {
                assert!(
                    !app_may_call(level, probe),
                    "level {level}: {probe:?} must be refused"
                );
            }
        }
    }
    for level in [0u8, 4, 255] {
        assert!(
            !app_may_call(level, "principal.me"),
            "level {level} has no list"
        );
    }
}
