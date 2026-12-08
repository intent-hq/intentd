//! Background hooks run only as jobs (the keyed `hook` kind on the job runner
//! of both daemons, `intent_svc_runtime::hook_jobs`). The per-hook scheduler
//! tasks, their control channel and the boot rehydrate step must not come
//! back in any crate's sources: a second scheduling path would run outside
//! the job's lease and write guard, on every replica's start, and a cancel
//! on another process could not stop it.

use std::path::{Path, PathBuf};

const RETIRED: &[&str] = &[
    "rehydrate_hooks",
    "spawn_hook_task_with_initial_delay",
    "HookControl",
    "resumed_next_run",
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
fn the_hook_scheduler_tasks_and_rehydrate_stay_gone() {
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
        "background hooks run as `hook` jobs (intent_svc_runtime::hook_jobs::HookRunJob); \
         remove the task path:\n{}",
        found.join("\n")
    );
}
