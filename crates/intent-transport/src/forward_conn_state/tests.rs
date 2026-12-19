//! Golden and invariant checks for [`super::CONN_STATE_METHODS`].

use std::collections::BTreeSet;
use std::fmt::Write as _;

use super::*;
use crate::catalog::tests::client_callable_universe;
use crate::replica_gate::{
    call_decision_with_forwarding, method_decision_with_forwarding, ReplicaDecision,
};

const GOLDEN_REL: &str = "tests/goldens/replica_conn_state.txt";
const REGENERATE: &str = "INTENTD_UPDATE_GOLDENS=1 cargo test -p intent-transport --lib forward_conn_state::tests::conn_state_golden_is_current";

fn render_golden() -> String {
    let mut out = String::from(
        "# Golden list of every RPC method whose handler reads or mutates per-connection\n\
         # state (client.hello, bound client_id, reverse_guard, desktop connection, app\n\
         # sessions, pairing credential, presence, subscriptions, or stream pumps) and its\n\
         # forwarding treatment on a replica. Generated from\n\
         # crates/intent-transport/src/forward_conn_state.rs; do not hand-edit. Regenerate:\n",
    );
    let _ = writeln!(out, "#   {REGENERATE}");
    for entry in CONN_STATE_METHODS {
        let states: Vec<&str> = entry.state.iter().map(|s| s.as_str()).collect();
        let _ = writeln!(
            out,
            "{} state={} treatment={}",
            entry.method,
            states.join(","),
            entry.treatment.as_str()
        );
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

#[test]
fn conn_state_golden_is_current() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(GOLDEN_REL);
    let expected = render_golden();
    if std::env::var("INTENTD_UPDATE_GOLDENS").is_ok_and(|v| v == "1") {
        std::fs::write(&path, &expected).expect("write the replica conn-state golden");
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
        "Per-connection state forwarding golden drift. Update CONN_STATE_METHODS in \
         forward_conn_state.rs and ensure forward_conn_state_parity covers every row, \
         then regenerate:\n",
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

#[test]
fn conn_state_table_is_sorted_cataloged_and_consistent_with_replica_gate() {
    let universe = client_callable_universe();
    for pair in CONN_STATE_METHODS.windows(2) {
        assert!(
            pair[0].method < pair[1].method,
            "CONN_STATE_METHODS must be strictly sorted at {}",
            pair[1].method
        );
    }
    for entry in CONN_STATE_METHODS {
        assert!(
            universe.contains(entry.method),
            "CONN_STATE_METHODS entry {} is not in client_callable_universe",
            entry.method
        );
        assert!(
            !entry.state.is_empty(),
            "CONN_STATE_METHODS entry {} must declare at least one ConnState",
            entry.method
        );
        assert!(
            !entry.note.trim().is_empty(),
            "CONN_STATE_METHODS entry {} needs a non-blank note",
            entry.method
        );
        assert_eq!(lookup(entry.method), Some(entry));

        let is_channel_twin = matches!(entry.method, "agent.subscribe" | "agent.unsubscribe");
        let decision = if is_channel_twin {
            call_decision_with_forwarding(entry.method, &serde_json::Map::new(), true, true)
        } else {
            method_decision_with_forwarding(entry.method, true)
        };
        match entry.treatment {
            ForwardTreatment::Local => {
                assert!(
                    matches!(
                        decision,
                        ReplicaDecision::Local | ReplicaDecision::LocalUnscoped
                    ),
                    "{}: Local treatment requires replica_gate Local or LocalUnscoped (got {decision:?})",
                    entry.method
                );
            }
            ForwardTreatment::CarriedHello
            | ForwardTreatment::CarriedDesktop
            | ForwardTreatment::TrackedSessions
            | ForwardTreatment::DedicatedAppSession
            | ForwardTreatment::DedicatedChannel
            | ForwardTreatment::DedicatedStream
            | ForwardTreatment::Unbridged => {
                assert_eq!(
                    decision,
                    ReplicaDecision::Forward,
                    "{}: forwarded treatment {:?} requires replica_gate Forward (got {decision:?})",
                    entry.method,
                    entry.treatment
                );
            }
        }
    }
}
