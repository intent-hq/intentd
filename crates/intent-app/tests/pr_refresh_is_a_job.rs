//! The background PR refresh runs only as the keyed `pr.refresh` job (one row
//! per workspace, on the job runner of both daemons,
//! `intent_services::pr_refresh_job`). The 60 s sweep loop, its in-memory
//! per-process admission and its `pr-refresh` lease must not come back in
//! any crate's sources: a second refresh path would run outside the job's
//! lease and write guard, on its own cadence, and spend forge calls the
//! job's due time does not count.

use std::path::{Path, PathBuf};

const RETIRED: &[&str] = &[
    "spawn_pr_refresh_loop",
    "refresh_all_workspace_prs",
    "admit_automatic_pr_refresh",
    "age_automatic_pr_refresh",
    "automatic_pr_refresh::",
    "PR_REFRESH_SCOPE",
    "\"pr-refresh\"",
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
fn the_pr_refresh_loop_and_its_admission_stay_gone() {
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
        "the background PR refresh runs as the `pr.refresh` job \
         (intent_services::pr_refresh_job::PrRefreshJob); remove the loop path:\n{}",
        found.join("\n")
    );
}
