//! Source lint: static payload-budget catalog and router-parameter coverage.
//!
//! Verifies that every `BoundedRead` and `ExternalProxy` method in
//! `intent_transport::catalog::PAYLOAD_CLASSES` has a sweep row (or reasoned
//! `CANNOT_EXERCISE` golden) in `crates/intent-app/tests/payload_budget/rows.rs`,
//! every parameter a router arm or typed params struct reads is exercised by a
//! variant (or listed in `unexercised` with a reason), every
//! `SNAPSHOT_CHANNELS` entry is swept, and every `BulkTransfer` method is
//! covered by `bulk.rs`.
//!
//! Kept separate from the heavy runtime daemon sweep
//! (`crates/intent-app/tests/payload_budget/main.rs`) so router parameter drift
//! fails in seconds in `check-lint`, `check-contracts`, `make lint-sources`,
//! `make test-changed`, and `make test-select` instead of surfacing minutes
//! later in `coverage-changed` (intentd#4680).

#[path = "payload_budget/params_scan.rs"]
mod params_scan;
#[expect(
    dead_code,
    reason = "runtime-only helpers and Proof fields are used by tests/payload_budget/main.rs"
)]
#[path = "payload_budget/rows.rs"]
mod rows;
#[expect(
    dead_code,
    reason = "runtime-only Seeded fields are used by tests/payload_budget/seed.rs and bulk.rs"
)]
#[path = "payload_budget/seed_spec.rs"]
mod seed_spec;

use std::collections::{BTreeMap, BTreeSet};

use intent_transport::catalog::{PayloadClass, PAYLOAD_CLASSES, SNAPSHOT_CHANNELS};
use params_scan::ArmParams;
use rows::{Proof, Row, CANNOT_EXERCISE};

fn bounded_methods() -> Vec<&'static str> {
    PAYLOAD_CLASSES
        .iter()
        .filter(|r| r.class == PayloadClass::BoundedRead)
        .map(|r| r.method)
        .collect()
}

fn class_methods(pick: fn(&PayloadClass) -> bool) -> Vec<&'static str> {
    PAYLOAD_CLASSES
        .iter()
        .filter(|r| pick(&r.class))
        .map(|r| r.method)
        .collect()
}

/// A context with placeholder ids: enough for the static checks, which only
/// look at methods, variant names and param keys.
fn placeholder_ctx(seeded: &seed_spec::Seeded) -> rows::Ctx<'_> {
    rows::Ctx {
        ws: "ws".into(),
        agent: "agent".into(),
        note: "note".into(),
        versioned_note: "note-v".into(),
        task_note: "task".into(),
        thread: "thread".into(),
        conversation: "conversation".into(),
        script: "script".into(),
        huge_script: "huge-script".into(),
        monitor: "monitor".into(),
        worktree: "/tmp".into(),
        specialist: "specialist".into(),
        message_id: "message".into(),
        big_block_message_id: "message".into(),
        tool_message_id: "message".into(),
        tool_block_id: "block".into(),
        member_principal: "member".into(),
        seeded,
    }
}

/// Drift between one sweep table and its catalog class: missing,
/// duplicate or stale rows, unnamed or duplicate variants, `Fixed` proofs
/// without a reason, and router params no variant sets.
fn table_problems(
    class: &str,
    table: &[Row],
    goldens: &[(&str, &str, &str)],
    universe: &[&'static str],
) -> Vec<String> {
    let derived = params_scan::router_params(universe);
    table_problems_with_derived(class, table, goldens, universe, &derived)
}

fn table_problems_with_derived(
    class: &str,
    table: &[Row],
    goldens: &[(&str, &str, &str)],
    universe: &[&'static str],
    derived: &BTreeMap<String, ArmParams>,
) -> Vec<String> {
    let mut problems = Vec::new();
    let universe_set: BTreeSet<&str> = universe.iter().copied().collect();
    let mut covered = BTreeSet::new();
    for row in table {
        if !covered.insert(row.method) {
            problems.push(format!("{}: listed twice", row.method));
        }
    }
    for (method, _, reason) in goldens {
        if reason.trim().is_empty() {
            problems.push(format!("{method}: cannot-exercise golden needs a reason"));
        }
        if !covered.insert(method) {
            problems.push(format!("{method}: both a row and a cannot-exercise golden"));
        }
    }
    for (method, _, _) in goldens {
        if derived.get(*method).is_some_and(|a| a.opaque)
            && params_scan::opaque_source(method, None) == params_scan::OpaqueSource::Unknown
        {
            problems.push(format!(
                "{method}: golden whose router arm passes its params on with no typed struct \
                 to derive them from"
            ));
        }
    }
    for m in universe_set.difference(&covered) {
        problems.push(format!(
            "{m}: {class} in PAYLOAD_CLASSES but has no sweep row — add one to \
             crates/intent-app/tests/payload_budget/rows.rs (variants for no params, the \
             largest limit, every optional param, and a `max` variant with every include \
             flag on), or a reasoned cannot-exercise golden"
        ));
    }
    for m in covered.difference(&universe_set) {
        problems.push(format!(
            "{m}: has a sweep row but is not {class} in PAYLOAD_CLASSES — drop the row"
        ));
    }

    for row in table {
        let mut names = BTreeSet::new();
        let mut set: BTreeSet<String> = BTreeSet::new();
        let mut has_fixed = false;
        for v in &row.variants {
            if !names.insert(v.name) {
                problems.push(format!("{} {}: duplicate variant name", row.method, v.name));
            }
            if v.name.contains(char::is_whitespace) {
                problems.push(format!(
                    "{} {:?}: variant names must not contain whitespace (baseline format)",
                    row.method, v.name
                ));
            }
            has_fixed |= matches!(v.proof, Proof::Fixed(_));
            set.extend(v.params.keys());
        }
        if has_fixed && row.small_by_design.is_none() {
            problems.push(format!(
                "{}: a variant proves with Fixed, so the row needs a small_by_design reason",
                row.method
            ));
        }
        if row.variants.is_empty() {
            problems.push(format!("{}: row has no variants", row.method));
        }
        if let Some(arm) = derived.get(row.method).filter(|a| a.opaque) {
            let mut needed: Vec<String> = Vec::new();
            match params_scan::opaque_source(row.method, row.parse) {
                params_scan::OpaqueSource::Struct { keys, .. } => needed.extend(keys),
                params_scan::OpaqueSource::ParseFn { keys, dynamic } => {
                    needed.extend(keys);
                    if dynamic && row.declared.is_empty() {
                        problems.push(format!(
                            "{}: its parse fn reads a key through a variable; name it in the \
                             row's `declared` keys with where it comes from",
                            row.method
                        ));
                    }
                }
                params_scan::OpaqueSource::Unknown => problems.push(format!(
                    "{}: the router arm passes its params object on and they cannot be \
                     derived — deserialize into a typed struct, or name the function that \
                     reads them with `parsed_by`",
                    row.method
                )),
            }
            needed.extend(row.declared.iter().map(|(k, _)| (*k).to_string()));
            needed.extend(arm.keys.iter().cloned());
            for key in needed {
                if !set.contains(&key) && !row.unexercised.iter().any(|(k, _)| *k == key) {
                    problems.push(format!(
                        "{}: the handler reads param `{key}` but no variant sets it — add it \
                         to a variant (or to `unexercised` with a reason)",
                        row.method
                    ));
                }
            }
        } else if let Some(arm) = derived.get(row.method) {
            for key in &arm.keys {
                let skipped = row.unexercised.iter().any(|(k, _)| k == key);
                if !set.contains(key) && !skipped {
                    problems.push(format!(
                        "{}: the router reads param `{key}` but no variant sets it — add it \
                         to a variant (or to `unexercised` with a reason)",
                        row.method
                    ));
                }
            }
        }
        for (key, _) in row.unexercised {
            if derived
                .get(row.method)
                .is_some_and(|arm| !arm.keys.contains(*key))
            {
                problems.push(format!(
                    "{}: `unexercised` names `{key}`, which the router no longer reads",
                    row.method
                ));
            }
        }
    }
    problems
}

/// Static coverage: every `BoundedRead` and `ExternalProxy` method has a
/// sweep row (or a reasoned golden), every router param is exercised, and
/// every snapshot channel and bulk method is swept.
#[test]
fn payload_budget_rows_cover_the_catalog() {
    let seeded = seed_spec::Seeded::default();
    let ctx = placeholder_ctx(&seeded);
    let mut problems = table_problems(
        "BoundedRead",
        &rows::rows(&ctx),
        CANNOT_EXERCISE,
        &bounded_methods(),
    );
    problems.extend(table_problems(
        "ExternalProxy",
        &rows::proxy_rows(),
        rows::PROXY_CANNOT_EXERCISE,
        &class_methods(|c| matches!(c, PayloadClass::ExternalProxy { .. })),
    ));

    let snapshot_rows = rows::snapshot_rows(&ctx);
    let mut swept: BTreeSet<&str> = snapshot_rows.iter().map(|r| r.method).collect();
    for (channel, reason) in rows::SNAPSHOT_CANNOT_EXERCISE {
        if reason.trim().is_empty() || !swept.insert(channel) {
            problems.push(format!(
                "{channel}: SNAPSHOT_CANNOT_EXERCISE needs a reason and must not also have a row"
            ));
        }
    }
    for (channel, _) in SNAPSHOT_CHANNELS {
        if !swept.contains(channel) {
            problems.push(format!(
                "{channel}: in SNAPSHOT_CHANNELS but has no snapshot_rows() entry"
            ));
        }
    }
    for channel in &swept {
        if !SNAPSHOT_CHANNELS.iter().any(|(c, _)| c == channel) {
            problems.push(format!(
                "{channel}: snapshot row for a channel not in SNAPSHOT_CHANNELS"
            ));
        }
    }
    for (method, reason) in rows::VOLATILE {
        if reason.trim().is_empty() || !bounded_methods().contains(method) {
            problems.push(format!(
                "{method}: VOLATILE entries need a reason and a BoundedRead method"
            ));
        }
    }
    for method in class_methods(|c| matches!(c, PayloadClass::BulkTransfer { .. })) {
        if !seed_spec::BULK_METHODS.contains(&method) {
            problems.push(format!(
                "{method}: BulkTransfer in PAYLOAD_CLASSES but bulk.rs does not check its cap"
            ));
        }
    }
    for method in seed_spec::BULK_METHODS {
        if !matches!(
            PAYLOAD_CLASSES
                .iter()
                .find(|r| r.method == *method)
                .map(|r| r.class),
            Some(PayloadClass::BulkTransfer { .. })
        ) {
            problems.push(format!(
                "{method}: bulk.rs checks a method that is not BulkTransfer"
            ));
        }
    }

    assert!(
        problems.is_empty(),
        "payload sweep table drift:\n  {}",
        problems.join("\n  ")
    );
}

/// The router-param derivation sees the params of a few well-known arms
/// (guards the scanner against silently matching nothing).
#[test]
fn payload_budget_param_scan_reads_router_arms() {
    let derived = params_scan::router_params(&[
        "agent.getConversation",
        "git.commits",
        "discussion.recipients",
        "script.list",
    ]);
    let keys = |m: &str| derived[m].keys.iter().cloned().collect::<Vec<_>>();
    for key in [
        "agentId",
        "limit",
        "workspaceId",
        "nextToken",
        "aroundMessageId",
        "aroundIndex",
        "projection",
        "includeInProgress",
    ] {
        assert!(
            keys("agent.getConversation").contains(&key.to_string()),
            "agent.getConversation: {key} missing from {:?}",
            keys("agent.getConversation")
        );
    }
    for key in ["page", "limit", "nextToken", "gitRootId", "workspaceId"] {
        assert!(
            keys("git.commits").contains(&key.to_string()),
            "git.commits: {key}"
        );
    }
    for key in ["query", "afterPrincipalId", "limit", "beforeId"] {
        assert!(
            keys("discussion.recipients").contains(&key.to_string()),
            "discussion.recipients: {key}"
        );
    }
    assert!(
        derived["script.list"].opaque,
        "script.list passes params through"
    );
}

/// Typed params structs and pass-through parse functions are derived from
/// source; pin a few known shapes so the derivation cannot silently match
/// nothing.
#[test]
fn payload_budget_opaque_params_are_derived() {
    use params_scan::OpaqueSource;
    let set = |keys: &[&str]| keys.iter().map(|k| (*k).to_string()).collect();
    assert_eq!(
        params_scan::opaque_source("workspace.repositoryContext", None),
        OpaqueSource::Struct {
            name: "RepositoryContextBoundQuery".into(),
            keys: set(&["workspaceId", "gitRootId", "repositoryLifetimeId"]),
        }
    );
    assert_eq!(
        params_scan::opaque_source("sourceControl.read.resolveKnownRepository", None),
        OpaqueSource::Struct {
            name: "RepositoryKnownQuery".into(),
            keys: set(&["context", "readLifetimeId", "path"]),
        }
    );
    assert_eq!(
        params_scan::opaque_source("sourceControl.gitlab.childGit.get", None),
        OpaqueSource::Struct {
            name: "GitlabChildGitPolicyQuery".into(),
            keys: set(&[]),
        }
    );
    assert_eq!(
        params_scan::opaque_source(
            "script.list",
            Some(("intent-core/src/script_lists.rs", "parse", "value"))
        ),
        OpaqueSource::ParseFn {
            keys: set(&["view", "limit", "cursor"]),
            dynamic: true,
        }
    );
    assert_eq!(
        params_scan::opaque_source("script.list", None),
        OpaqueSource::Unknown
    );
}

/// Adding a `params.get(...)` check to a shared match arm (as intentd#4680 did
/// for `secretEnv` on `script.*`) must be flagged when no sweep variant or
/// `unexercised` entry accounts for it.
#[test]
fn payload_budget_shared_arm_unlisted_param_is_flagged() {
    let synthetic_router = r#"
async fn dispatch(method: &str, params: &Map<String, Value>) {
    match method {
        "demo.read"
        | "demo.other" => {
            let _ = params.get("workspaceId");
            if params.get("unlistedFlag").is_some() {
                return;
            }
        }
        _ => {}
    }
}
"#;
    let derived = params_scan::router_params_from_source(synthetic_router, &["demo.read"]);
    let row = Row {
        method: "demo.read",
        variants: vec![rows::Variant {
            name: "default",
            params: rows::Params::Static(serde_json::json!({ "workspaceId": "ws" })),
            proof: Proof::Items("/items", 1),
        }],
        small_by_design: None,
        unexercised: &[],
        parse: None,
        declared: &[],
    };
    let problems =
        table_problems_with_derived("BoundedRead", &[row], &[], &["demo.read"], &derived);
    assert_eq!(problems.len(), 1, "{problems:#?}");
    assert!(
        problems[0].contains("demo.read") && problems[0].contains("unlistedFlag"),
        "{problems:#?}"
    );
}
