//! PR monitors run only as the keyed `pr.monitor` job (one row per monitored
//! PR, on the job runner of both daemons, `intent_services::pr_monitor_job`).
//! The centralized monitor loop, its boot rehydration, its in-memory kick and
//! catch-up state, its process-local poll lanes and its per-monitor
//! `pr-monitor-poll` lease must not come back in any crate's sources: a second
//! polling path would run outside the job's lease and write guard, on its own
//! cadence, and spend forge calls the job's due time does not count.

use std::path::{Path, PathBuf};

const RETIRED: &[&str] = &[
    "spawn_pr_monitor_loop",
    "rehydrate_pr_monitors",
    "pr_monitor_kick",
    "pr_monitor_catch_up",
    "review_monitor_poll_lane",
    "legacy_pr_monitor_poll_lane",
    "review_monitor_controls",
    "PR_MONITOR_POLL_SCOPE",
    "\"pr-monitor-poll\"",
    "take_monitor_poll_lease",
    "acquire_monitor_poll_lease",
    "effective_pr_monitor_interval_secs",
    "plan_quota_cadence",
    "pr_monitor_fetches_per_tick",
    "QuotaWindow",
    "QuotaCadence",
    "LoggedCadence",
    "pr_monitor_logged_interval",
    "note_pr_monitor_cadence",
    "note_pr_monitor_deferral",
    "pr_monitor_quota_window",
    "DueCandidate",
    "select_due_pr_monitors",
];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn the_pr_monitor_loop_and_its_in_memory_scheduling_stay_gone() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crates directory");
    let mut files = Vec::new();
    for krate in std::fs::read_dir(crates).expect("read crates").flatten() {
        rust_files(&krate.path().join("src"), &mut files);
    }
    assert!(files.len() > 100, "found the crates' sources");
    let mut found = Vec::new();
    for file in &files {
        let text = std::fs::read_to_string(file).expect("read a source file");
        for retired in RETIRED {
            if text.contains(retired) {
                found.push(format!("{}: {retired}", file.display()));
            }
        }
    }
    assert!(
        found.is_empty(),
        "PR monitors run as the `pr.monitor` job \
         (intent_services::pr_monitor_job::PrMonitorPollJob); remove the loop path:\n{}",
        found.join("\n")
    );
}
