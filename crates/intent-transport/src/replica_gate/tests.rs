//! The replica decision table: every client-callable method (router arms,
//! fast paths and subscription channels) has a decision, frozen in the
//! golden `tests/goldens/replica_methods.txt`, so a new method is refused
//! on a replica until someone serves it there deliberately.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use serde_json::json;

use super::*;
use crate::catalog::tests::client_callable_universe;

const GOLDEN_REL: &str = "tests/goldens/replica_methods.txt";
const REGENERATE: &str = "INTENTD_UPDATE_GOLDENS=1 cargo test -p intent-transport --lib replica_gate::tests::every_method_has_a_replica_decision";

fn render_golden() -> String {
    let mut out = String::from(
        "# Golden list of every client-callable method's decision on a replica (stage D / P1):\n\
         # local (served in the replica's request scope), local-unscoped (served outside\n\
         # it), forward (forwarded to the resource holder when INTENTD_SERVER_FORWARDING=1;\n\
         # refused with -32003, data.code \"owner-required\" when off), or refuse (non-unary\n\
         # channels and streams, refused until P3). Generated from\n\
         # crates/intent-transport/src/replica_gate.rs; do not hand-edit. Regenerate:\n",
    );
    let _ = writeln!(out, "#   {REGENERATE}");
    for method in client_callable_universe() {
        let mut line = format!(
            "{method} {}",
            method_decision_with_forwarding(&method, true).as_str()
        );
        // The two router methods that are also subscription channels.
        if let Some((_, channel)) = AGENT_CHANNEL.iter().find(|(m, _)| *m == method) {
            let _ = write!(line, " channel={}", channel.as_str());
        }
        out.push_str(&line);
        out.push('\n');
    }
    out
}

fn entries(text: &str) -> BTreeSet<String> {
    text.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_string)
        .collect()
}

/// Every router method and every fast-path method has a replica
/// decision, and a change to one shows up as a changed golden row.
#[test]
fn every_method_has_a_replica_decision() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(GOLDEN_REL);
    let expected = render_golden();
    if std::env::var("INTENTD_UPDATE_GOLDENS").is_ok_and(|v| v == "1") {
        std::fs::write(&path, &expected).expect("write the replica golden");
        return;
    }
    let actual = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| {
            panic!(
                "cannot read {}: {e}. Generate it with:\n  {REGENERATE}",
                path.display()
            )
        })
        .replace("\r\n", "\n");
    if actual == expected {
        return;
    }
    let (want, have) = (entries(&expected), entries(&actual));
    let mut msg = String::from(
        "Replica decision drift: a client-callable method's decision on a replica changed (or \
         a new method appeared, refused by default). Serving a method on a replica needs a \
         proof (a request-safe fixture, or a REPLICA_READS entry run by the orchestrator's \
         replica_reads_touch_only_the_store); then regenerate the golden.\n",
    );
    for row in want.difference(&have) {
        let _ = writeln!(msg, "  + {row}");
    }
    for row in have.difference(&want) {
        let _ = writeln!(msg, "  - {row}");
    }
    let _ = write!(msg, "Regenerate with:\n  {REGENERATE}");
    panic!("{msg}");
}

fn sorted_unique(names: &[&str], what: &str) {
    let mut sorted = names.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(names, sorted.as_slice(), "{what} must be sorted and unique");
}

/// Each list names what it claims to: the refused request-safe methods are
/// request-safe, the replica reads are read-only router methods, and the
/// methods outside the router are fast paths or channels the catalog knows.
#[test]
fn the_lists_name_what_they_claim() {
    let universe = client_callable_universe();
    for (list, label, what) in [
        (
            REPLICA_REFUSED_REQUEST_SAFE,
            RequestLabel::RequestSafe,
            "REPLICA_REFUSED_REQUEST_SAFE",
        ),
        (REPLICA_READS, RequestLabel::ReadOnly, "REPLICA_READS"),
        (
            REPLICA_PROCESS_READS,
            RequestLabel::ReadOnly,
            "REPLICA_PROCESS_READS",
        ),
    ] {
        let names: Vec<&str> = list.iter().map(|(m, _)| *m).collect();
        sorted_unique(&names, what);
        for (method, why) in list {
            assert_eq!(request_role::label(method), Some(label), "{what}: {method}");
            assert!(!why.trim().is_empty(), "{what}: {method} needs a reason");
        }
    }
    let outside: Vec<&str> = REPLICA_OUTSIDE_ROUTER.iter().map(|(m, _, _)| *m).collect();
    sorted_unique(&outside, "REPLICA_OUTSIDE_ROUTER");
    sorted_unique(REPLICA_NON_UNARY_REFUSED, "REPLICA_NON_UNARY_REFUSED");
    for method in REPLICA_NON_UNARY_REFUSED {
        assert!(universe.contains(*method), "{method} is not cataloged");
        assert_eq!(
            method_decision_with_forwarding(method, true),
            ReplicaDecision::Refuse,
            "{method}: non-unary method stays refused in P1"
        );
    }
    for (method, decision, why) in REPLICA_OUTSIDE_ROUTER {
        assert!(universe.contains(*method), "{method} is not cataloged");
        assert_eq!(
            request_role::label(method),
            None,
            "{method} is a router method"
        );
        assert_ne!(
            *decision,
            ReplicaDecision::Refuse,
            "{method}: list only served methods"
        );
        assert!(!why.trim().is_empty(), "{method} needs a reason");
    }
}

/// The request-safe methods a replica serves are exactly the labelled ones
/// but the two app storage writes.
#[test]
fn a_replica_serves_the_request_safe_methods_but_app_storage() {
    for method in request_role::methods_labelled(RequestLabel::RequestSafe) {
        let expected = if listed(REPLICA_REFUSED_REQUEST_SAFE, method) {
            ReplicaDecision::Refuse
        } else {
            ReplicaDecision::Local
        };
        assert_eq!(method_decision(method), expected, "{method}");
    }
    for method in request_role::methods_labelled(RequestLabel::OwnerOnly) {
        assert_eq!(method_decision(method), ReplicaDecision::Refuse, "{method}");
    }
}

/// `workspace.update` is served only with request-safe fields; any other
/// field is owner work and is refused.
#[test]
fn workspace_update_is_served_only_with_request_safe_fields() {
    let params = |v: Value| v.as_object().unwrap().clone();
    assert_eq!(
        call_decision(
            "workspace.update",
            &params(json!({ "workspaceId": "w", "title": "t" })),
            false
        ),
        ReplicaDecision::Local
    );
    for field in ["archived", "repositoryPath", "aFieldAddedLater"] {
        assert_eq!(
            call_decision(
                "workspace.update",
                &params(json!({ "workspaceId": "w", "title": "t", field: null })),
                false
            ),
            ReplicaDecision::Refuse,
            "{field}"
        );
    }
}

/// The two names that are both router methods and channels: the router
/// forms are owner work, the agent channel is refused (its snapshot is the
/// owner's live agent list) and its unsubscribe is local.
#[test]
fn the_agent_channel_and_its_router_twins() {
    let none = Map::new();
    assert_eq!(
        call_decision("agent.subscribe", &none, false),
        ReplicaDecision::Refuse
    );
    assert_eq!(
        call_decision("agent.subscribe", &none, true),
        ReplicaDecision::Refuse
    );
    assert_eq!(
        call_decision("agent.unsubscribe", &none, false),
        ReplicaDecision::Refuse
    );
    assert_eq!(
        call_decision("agent.unsubscribe", &none, true),
        ReplicaDecision::LocalUnscoped
    );
    assert_eq!(
        call_decision("no.such.method", &none, false),
        ReplicaDecision::Refuse,
        "an unknown name is refused"
    );
}

/// The refusal is the documented envelope (protocol §9).
#[test]
fn the_refusal_names_the_method_and_the_lease_holder() {
    let (code, message, data) = refusal("workspace.archive", Some("orch-a"));
    assert_eq!(code, -32003);
    assert_eq!(
        message,
        "workspace.archive runs only on the tenant's lease holder, instance orch-a; this \
         process is a replica and ran nothing"
    );
    assert_eq!(
        data,
        json!({
            "code": "owner-required",
            "method": "workspace.archive",
            "leaseHolder": "orch-a",
            "retryable": true,
        })
    );
    let (_, message, data) = refusal("host.exec", None);
    assert_eq!(
        message,
        "host.exec runs only on the tenant's lease holder; this process is a replica and ran \
         nothing"
    );
    assert_eq!(data["leaseHolder"], Value::Null);
}

#[test]
fn const_method_decision_matches_runtime_decision_for_every_method() {
    for method in client_callable_universe() {
        assert_eq!(
            const_method_decision(&method),
            method_decision(&method),
            "const_method_decision diverged from method_decision for {method}"
        );
    }
    assert_eq!(
        const_method_decision("no.such.method"),
        method_decision("no.such.method")
    );
}
