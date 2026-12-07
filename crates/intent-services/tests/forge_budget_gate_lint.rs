//! Source lint: the process-local forge gates the shared `forge_budget` row
//! replaced stay deleted (jobs slice 3a2, design "Shared forge budget").
//!
//! The background sweeps used to pause on an in-memory `RateLimitGate`
//! (one per process, ordered with the PR monitors' annotation by a
//! process-local reconcile lock) and to admit discovery reads from an
//! in-memory request `Budget`. With a second process on the tenant, each
//! process kept its own pause and its own budget, so one process kept
//! calling a forge another had found rate limited. The pause, the probe and
//! the token bucket now live on the `forge_budget` row
//! (`intent-store/src/forge_budget_repo.rs`, policy in
//! `intent-services/src/forge_budget.rs`). This lint fails when a non-test
//! file under `crates/intent-services/src/` names one of the deleted items
//! again (as an identifier; comments and literals do not count). Test code
//! is exempt: whole test files and `#[cfg(test)]` items as
//! `source_lint::test_code_files` classifies them.

use intentd_test_support::source_lint::{test_code_files, tokenize, workspace_root};

const SRC_PREFIX: &str = "crates/intent-services/src/";

/// The deleted identifiers, and what replaced each.
const DELETED: &[(&str, &str)] = &[
    (
        "RateLimitGate",
        "the pause and the probe on the forge_budget row (Store::pause_forge_budget, claim_forge_probe)",
    ),
    (
        "sweep_rate_limit",
        "Services::sweeps_rate_limited / sweep_rate_limit_paused_until read the forge_budget row",
    ),
    (
        "paused_remaining",
        "Services::sweep_rate_limit_remaining reads the forge_budget row",
    ),
    (
        "exhaust_budget",
        "Services::exhaust_forge_budget spends the shared bucket",
    ),
];

/// The discovery request budget's type, deleted from `pr_discovery.rs`
/// (other modules may use the word for their own items).
const DISCOVERY_FILE: &str = "pr_discovery.rs";
const DISCOVERY_DELETED: &[&str] = &["Budget", "Lease", "ATTEMPTS", "RECORD_RESERVATION"];

#[test]
fn deleted_forge_gates_stay_deleted() {
    let root = workspace_root();
    let mut violations = Vec::new();
    let mut scanned = 0;
    for file in test_code_files(&root) {
        let Some(rel) = file.rel.strip_prefix(SRC_PREFIX) else {
            continue;
        };
        if file.whole || rel.starts_with("test_support/") {
            continue;
        }
        scanned += 1;
        let text = file.text();
        for token in tokenize(&text.chars) {
            if !token.is_ident() || text.in_test(token.start) {
                continue;
            }
            if let Some((_, instead)) = DELETED.iter().find(|(name, _)| token.is(name)) {
                violations.push(format!(
                    "{SRC_PREFIX}{rel}:{}: `{}` is deleted; {instead}",
                    token.line, token.text
                ));
            }
            if rel == DISCOVERY_FILE && DISCOVERY_DELETED.iter().any(|name| token.is(name)) {
                violations.push(format!(
                    "{SRC_PREFIX}{rel}:{}: `{}` was the in-memory discovery budget; background \
                     reads take from the shared forge budget (Services::take_sweep_budget)",
                    token.line, token.text
                ));
            }
        }
    }
    assert!(scanned > 100, "the lint scanned {scanned} files");
    assert!(
        violations.is_empty(),
        "deleted forge gates are back:\n{}",
        violations.join("\n")
    );
}
