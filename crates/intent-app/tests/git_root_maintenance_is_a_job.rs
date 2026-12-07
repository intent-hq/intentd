//! Local git-root maintenance (submodule auto-detect, prune, commit-SHA
//! backfill) runs only as the `git.root-maintenance` job, on the job runner
//! of both daemons. No other production source may call it, and the PR
//! refresh sweep's old maintenance switch and tick counter must not come
//! back: a second path would run the disk work outside the job's lease and
//! on whichever process runs the forge sweep.

use std::path::{Path, PathBuf};

/// The PR refresh sweep's retired maintenance plumbing.
const RETIRED: &[&str] = &[
    "local_maintenance: bool",
    "refresh_all_workspace_prs(tick",
    "refresh_all_workspace_prs_owned(tick",
];

/// The maintenance entry point, callable only from its job's module.
const MAINTENANCE: &str = "maintain_workspace_git_roots(";
const MAINTENANCE_HOME: &str = "git_root_maintenance.rs";

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            // Test modules may drive the maintenance directly.
            if path.file_name().is_some_and(|name| name == "tests") {
                continue;
            }
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs")
            && !path.file_name().is_some_and(|name| name == "tests.rs")
        {
            out.push(path);
        }
    }
}

#[test]
fn git_root_maintenance_runs_only_as_its_job() {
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
        let home = file
            .file_name()
            .is_some_and(|name| name == MAINTENANCE_HOME);
        if !home && text.contains(MAINTENANCE) {
            found.push(format!("{}: {MAINTENANCE}", file.display()));
        }
    }
    assert!(
        found.is_empty(),
        "local git-root maintenance runs as the `git.root-maintenance` job \
         (intent_services::git_root_maintenance::GitRootMaintenanceJob); \
         remove the other path:\n{}",
        found.join("\n")
    );
}
