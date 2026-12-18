//! The forwarded-call deadline table: every forwarded method's deadline is
//! frozen in the golden
//! `tests/goldens/replica_forward_deadlines.txt`, and each holder-side budget
//! the table knows stays below the deadline it gives.

use std::fmt::Write as _;
use std::time::Duration;

use intent_services::forward_budgets as budget;

use super::*;
use crate::catalog::tests::client_callable_universe;
use crate::replica_gate::{method_decision_with_forwarding, ReplicaDecision};

const GOLDEN_REL: &str = "tests/goldens/replica_forward_deadlines.txt";
const REGENERATE: &str = "INTENTD_UPDATE_GOLDENS=1 cargo test -p intent-transport --lib forward_deadline::tests::every_forwarded_method_has_a_deadline";

fn forwarded_methods() -> Vec<String> {
    client_callable_universe()
        .into_iter()
        .filter(|m| method_decision_with_forwarding(m, true) == ReplicaDecision::Forward)
        .collect()
}

fn render_golden() -> String {
    let mut out = String::from(
        "# Golden list of every forwarded unary method's deadline on a replica. Past it the\n\
         # client gets forward-timeout (outcome unknown). on-client-gone is what the holder\n\
         # does on Cancel, ParentConnDropped, its own deadline or peer-link loss: finish (run\n\
         # to completion, as for a direct client that disconnected) or drop (read-only only).\n\
         # budget=bounded:<s> is the holder's own bound, budget=capped:<s> a cap for unbounded\n\
         # work; home-routed: the call goes to the workspace's home when it has one, and the\n\
         # budget covers that. Generated from crates/intent-transport/src/forward_deadline.rs;\n\
         # do not hand-edit. Regenerate:\n",
    );
    let _ = writeln!(out, "#   {REGENERATE}");
    for method in forwarded_methods() {
        let _ = write!(
            out,
            "{method} deadline={}s on-client-gone={}",
            forward_deadline(&method).as_secs(),
            if dropped_when_client_leaves(&method) {
                "drop"
            } else {
                "finish"
            }
        );
        match holder_budget(&method) {
            Some(HolderBudget::Bounded(d)) => {
                let _ = write!(out, " budget=bounded:{}s", d.as_secs());
            }
            Some(HolderBudget::Capped(d)) => {
                let _ = write!(out, " budget=capped:{}s", d.as_secs());
            }
            None => {}
        }
        if home_routed_budget(&method).is_some() {
            out.push_str(" home-routed");
        }
        out.push('\n');
    }
    out
}

/// A new forwarded method shows up in the golden with the default deadline,
/// so a reviewer sees it; a method that can run longer on the holder needs a
/// `METHOD_BUDGETS` row first.
#[test]
fn every_forwarded_method_has_a_deadline() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(GOLDEN_REL);
    let expected = render_golden();
    if std::env::var("INTENTD_UPDATE_GOLDENS").is_ok_and(|v| v == "1") {
        std::fs::write(&path, &expected).expect("write the forward deadline golden");
        return;
    }
    let actual = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        actual == expected,
        "{GOLDEN_REL} is stale. If a forwarded method can take longer than \
         {}s on the holder, add it to METHOD_BUDGETS in forward_deadline.rs \
         with its holder-side budget; then regenerate:\n  {REGENERATE}",
        DEFAULT_FORWARD_DEADLINE.as_secs()
    );
}

/// Every table row names a forwarded method, and the table stays sorted for
/// its binary search.
#[test]
fn budget_rows_name_forwarded_methods_and_are_sorted() {
    let forwarded = forwarded_methods();
    for (method, _) in METHOD_BUDGETS {
        assert!(
            forwarded.iter().any(|m| m == method),
            "METHOD_BUDGETS row {method} is not a forwarded method"
        );
    }
    for pair in METHOD_BUDGETS.windows(2) {
        assert!(
            pair[0].0 < pair[1].0,
            "METHOD_BUDGETS not sorted at {}",
            pair[1].0
        );
    }
    for (prefix, _) in PREFIX_BUDGETS {
        assert!(
            forwarded.iter().any(|m| m.starts_with(prefix)),
            "PREFIX_BUDGETS {prefix} matches no forwarded method"
        );
    }
}

/// The deadline of each method with a holder-side budget exceeds that
/// budget by the margin, read from the holder's source constant.
#[test]
fn deadline_exceeds_each_holder_side_budget() {
    let cases: &[(&str, Duration)] = &[
        ("host.exec", budget::HOST_EXEC),
        ("git.clone", budget::GIT_CLONE),
        ("git.fetch", budget::GIT_FETCH),
        ("git.pull", budget::GIT_PULL),
        ("workspace.create", budget::REPO_CACHE_CHECKOUT),
        (
            "sourceControl.checkout.createProject",
            budget::REPO_CACHE_CHECKOUT,
        ),
        ("plugin.install", budget::PLUGIN_CLONE),
        ("plugin.update", budget::PLUGIN_CLONE),
        ("host.providerTestPrompt", budget::PROVIDER_TEST_PROMPT),
        ("agent.resolveRpcProposal", budget::APPROVAL_RUN),
        ("providers.authFlow.start", budget::BUNDLED_CLI_INSTALL),
        ("hook.runNow", budget::HOOK_EVAL),
        ("cloudMachines.remove", CLOUD_START_WAIT),
        ("remoteMachines.add", REMOTE_MACHINE_CAP),
        ("cloudMachines.list", REMOTE_MACHINE_CAP),
    ];
    for (method, holder) in cases {
        let deadline = forward_deadline(method);
        assert!(
            deadline >= *holder + FORWARD_DEADLINE_MARGIN,
            "{method}: forward deadline {deadline:?} must exceed the holder-side budget \
             {holder:?} by {FORWARD_DEADLINE_MARGIN:?}"
        );
    }
}

/// Unbounded holder work gets the documented cap plus the margin.
#[test]
fn unbounded_methods_are_capped() {
    for method in [
        "script.run",
        "workspace.export.start",
        "workspace.export.finalize",
        "workspace.import.commit",
        "remoteMachines.transferExport",
        "remoteMachines.transferImport",
    ] {
        assert_eq!(
            holder_budget(method),
            Some(HolderBudget::Capped(LONG_UNBOUNDED_CAP)),
            "{method}"
        );
        assert_eq!(
            forward_deadline(method),
            LONG_UNBOUNDED_CAP + FORWARD_DEADLINE_MARGIN
        );
    }
    for method in ["accept-changes.execute", "accept-changes.mergePR"] {
        assert_eq!(
            holder_budget(method),
            Some(HolderBudget::Capped(GIT_WRITE_UNBOUNDED_CAP)),
            "{method}"
        );
    }
    // `host.exec` without `timeoutMs` is unbounded; its home wait is longer
    // than the local cap, so the cap is the home budget.
    assert!(matches!(
        holder_budget("host.exec"),
        Some(HolderBudget::Capped(cap)) if cap > LONG_UNBOUNDED_CAP
    ));
    // On a workspace with a home the home pushes first, then the capped
    // local push.
    assert_eq!(
        holder_budget("git.push"),
        Some(HolderBudget::Capped(
            HOME_READY_WAIT + HOME_PUSH_WAIT + GIT_WRITE_UNBOUNDED_CAP
        ))
    );
}

/// A method with no longer holder-side work keeps the default.
#[test]
fn other_methods_keep_the_default() {
    for method in ["workspace.list", "note.update", "agent.list", "host.status"] {
        assert_eq!(
            forward_deadline(method),
            DEFAULT_FORWARD_DEADLINE,
            "{method}"
        );
    }
}

/// Every method the home router can route gets at least the routed-call
/// budget: the cloud-home wait, the call's own timeout and reply grace,
/// one home re-open and a second send, plus the margin.
#[test]
fn home_routed_methods_cover_a_routed_call() {
    let routed: Vec<String> = forwarded_methods()
        .into_iter()
        .filter(|m| budget::home_routed(m))
        .collect();
    assert!(routed.iter().any(|m| m == "git.status"), "{routed:?}");
    assert!(routed.iter().any(|m| m == "host.exec"), "{routed:?}");
    for method in &routed {
        let call = budget::home_call_timeout(method) + HOME_REPLY_GRACE;
        let floor = if method == "git.push" {
            HOME_READY_WAIT + HOME_PUSH_WAIT
        } else {
            HOME_READY_WAIT + call + HOME_OPEN_WAIT + call
        };
        assert!(
            forward_deadline(method) >= floor + FORWARD_DEADLINE_MARGIN,
            "{method}: forward deadline {:?} must cover a routed call ({floor:?}) plus the margin",
            forward_deadline(method)
        );
    }
}

/// Only read-only methods are dropped when the client goes away.
#[test]
fn only_read_only_methods_are_dropped() {
    assert!(dropped_when_client_leaves("workspace.list"));
    for method in [
        "host.exec",
        "git.clone",
        "script.run",
        "workspace.dismissAttention",
    ] {
        assert!(!dropped_when_client_leaves(method), "{method}");
    }
}
