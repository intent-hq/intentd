//! The auto-retire sweep (the automatic purge) runs only as a job
//! (`workspace.auto-retire`, on the job runner of both daemons). Its old
//! loop, `spawn_auto_retire_loop`, must not come back in any crate's
//! sources: a second sweep path would run outside the job's lease and write
//! guard, and on every replica's start.

use std::path::{Path, PathBuf};

const RETIRED: &[&str] = &["spawn_auto_retire_loop", "auto_retire_loop"];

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
fn the_auto_retire_loop_stays_gone() {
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
        "the auto-retire sweep runs as the `workspace.auto-retire` job \
         (intent_services::auto_retire::AutoRetireJob); remove the loop path:\n{}",
        found.join("\n")
    );
}
