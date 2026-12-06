//! The token-usage scan runs only as a job (`usage.token-scan`, on the job
//! runner of both daemons). Its old loop, `spawn_token_usage_scan_loop`, and
//! the loop's own lease scope, `"token-usage-scan"`, must not come back in
//! any crate's sources: a second scan path would sweep twice and skip the
//! job's lease and write guard.

use std::path::{Path, PathBuf};

const RETIRED: &[&str] = &[
    "spawn_token_usage_scan_loop",
    "\"token-usage-scan\"",
    "TOKEN_USAGE_SCAN_SCOPE",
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
fn the_token_usage_scan_loop_and_its_lease_stay_gone() {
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
        "the token-usage scan runs as the `usage.token-scan` job \
         (intent_services::token_usage_scan); remove the loop path:\n{}",
        found.join("\n")
    );
}
