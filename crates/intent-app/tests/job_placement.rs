//! Every job kind must explicitly choose its [`JobPlacement`] (`Any` or
//! `RuntimeHost`). Adding a new `JobHandler` without classifying it here
//! fails these tests.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use intent_app::tenant::{shared_jobs, Admission};
use intent_services::jobs::{JobHandler, JobPlacement};
use intent_services::retention::{EventRetentionJob, IdempotencyReapJob, TenantSweepTiming};

struct Open;

impl Admission for Open {
    fn allowed(&self) -> bool {
        true
    }
}

/// Every production job kind and its required placement.
const EXPECTED_PLACEMENTS: &[(&str, JobPlacement)] = &[
    ("store.event-retention", JobPlacement::Any),
    ("store.idempotency-reap", JobPlacement::Any),
    ("store.attachment-idempotency-sweep", JobPlacement::Any),
    ("identity.primary-refresh", JobPlacement::Any),
    ("usage.token-scan", JobPlacement::Any),
    ("workspace.auto-archive", JobPlacement::Any),
    ("workspace.auto-retire", JobPlacement::Any),
    ("jobs.reconcile-keyed", JobPlacement::Any),
    ("pr.refresh", JobPlacement::Any),
    ("hook", JobPlacement::Any),
    ("hook.wake-outbox", JobPlacement::Any),
    ("git.root-maintenance", JobPlacement::RuntimeHost),
    ("git.tracked-changes-sweep", JobPlacement::RuntimeHost),
    ("git.auto-commit", JobPlacement::RuntimeHost),
    ("pr.monitor", JobPlacement::RuntimeHost),
    ("event-subscription.catch-up", JobPlacement::RuntimeHost),
    ("completion.child", JobPlacement::RuntimeHost),
    ("completion.group", JobPlacement::RuntimeHost),
    ("agent.resume", JobPlacement::RuntimeHost),
    // Reads the account API and the store only; runs on the tenant's
    // owner process, never a runtime host.
    ("cloud.membership.reconcile", JobPlacement::Any),
    // Cloud tenant object storage maintenance (A7 §6, step O8).
    ("storage.workspace-delete", JobPlacement::Any),
    ("storage.orphan-sweep", JobPlacement::Any),
];

/// Every production `JobHandler` struct name across all crates' `src/`.
const EXPECTED_HANDLER_TYPES: &[&str] = &[
    "AgentResumeJob",
    "AttachmentIdempotencySweepJob",
    "AutoArchiveJob",
    "AutoCommitJob",
    "AutoRetireJob",
    "CloudMembershipReconcileJob",
    "CompletionChildJob",
    "CompletionGroupJob",
    "EventRetentionJob",
    "EventSubscriptionCatchUpJob",
    "GitRootMaintenanceJob",
    "HookRunJob",
    "HookWakeOutboxJob",
    "IdempotencyReapJob",
    "ObjectOrphanSweepJob",
    "PrMonitorPollJob",
    "PrRefreshJob",
    "PrimaryIdentityRefreshJob",
    "ReconcileKeyedJobsJob",
    "TokenUsageScanJob",
    "TrackedChangesSweepJob",
    "WorkspaceObjectDeleteJob",
];

#[test]
fn every_registered_job_handler_has_explicit_placement() {
    let timing = TenantSweepTiming::default();
    let mut handlers: Vec<Arc<dyn JobHandler>> = vec![
        Arc::new(EventRetentionJob::new(timing)),
        Arc::new(IdempotencyReapJob::new(timing)),
    ];
    handlers.extend(shared_jobs(&Open, &timing));

    let actual: BTreeMap<String, JobPlacement> = handlers
        .iter()
        .map(|h| {
            let spec = h.spec();
            (spec.kind, spec.placement)
        })
        .collect();
    let expected: BTreeMap<String, JobPlacement> = EXPECTED_PLACEMENTS
        .iter()
        .map(|(k, p)| ((*k).to_owned(), *p))
        .collect();

    assert_eq!(
        actual, expected,
        "registered job kinds and their JobPlacement must match EXPECTED_PLACEMENTS \
         (classify any new kind as Any or RuntimeHost)"
    );
}

fn production_text(text: &str) -> &str {
    text.find("#[cfg(test)]\nmod tests")
        .map_or(text, |at| &text[..at])
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name == "tests") {
                continue;
            }
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if name != "tests.rs"
                && name != "keyed_tests.rs"
                && name != "test_block.rs"
                && name != "cancel_harness.rs"
            {
                out.push(path);
            }
        }
    }
}

#[test]
fn every_production_job_handler_is_accounted_for() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crates directory");
    let mut files = Vec::new();
    for krate in std::fs::read_dir(crates).expect("read crates").flatten() {
        rust_files(&krate.path().join("src"), &mut files);
    }
    let mut found = Vec::new();
    for file in &files {
        let full = std::fs::read_to_string(file).expect("read a source file");
        for line in production_text(&full).lines() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed
                .strip_prefix("impl JobHandler for ")
                .or_else(|| trimmed.strip_prefix("impl crate::jobs::JobHandler for "))
            {
                let ty = rest.split_whitespace().next().unwrap_or("");
                found.push(ty.to_owned());
            }
        }
    }
    found.sort();
    let mut expected: Vec<String> = EXPECTED_HANDLER_TYPES
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    expected.sort();
    assert_eq!(
        found, expected,
        "every production JobHandler must be listed in EXPECTED_HANDLER_TYPES and \
         EXPECTED_PLACEMENTS (choose Any or RuntimeHost)"
    );
}
