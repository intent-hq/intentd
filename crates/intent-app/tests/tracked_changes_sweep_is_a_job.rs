//! Stale tracked-change sweeping runs only as the `git.tracked-changes-sweep`
//! job on the job runner of both daemons. No other production source may call
//! it or reintroduce `spawn_tracked_changes_sweep_loop`: a second path would
//! run the disk work outside the job's lease and on processes that do not host
//! worktrees.

use std::path::{Path, PathBuf};

/// The retired tracked-changes sweep loop.
const RETIRED: &[&str] = &["spawn_tracked_changes_sweep_loop"];

/// The sweep entry points, each callable only from its home file (and from
/// test modules).
const HOMED: &[(&str, &str)] = &[
    ("prune_stale_tracked_changes(", "tracked_changes_sweep.rs"),
    ("sweep_stale_tracked_changes(", "tracked_changes_sweep.rs"),
];

/// A file's production text: an inline `#[cfg(test)] mod tests` block (by
/// convention the file's tail) is cut off.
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
            // Test modules may drive the sweep directly.
            if path.file_name().is_some_and(|name| name == "tests") {
                continue;
            }
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs")
            && path.file_name().is_none_or(|name| name != "tests.rs")
        {
            out.push(path);
        }
    }
}

#[test]
fn tracked_changes_sweep_runs_only_as_its_job() {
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
        let full = std::fs::read_to_string(file).expect("read a source file");
        let text = production_text(&full);
        for retired in RETIRED {
            if text.contains(retired) {
                found.push(format!("{}: {retired}", file.display()));
            }
        }
        let name = file.file_name().and_then(|n| n.to_str()).unwrap_or("");
        for (call, home) in HOMED {
            if name == *home {
                continue;
            }
            let calls = text.matches(call).count();
            let defined = usize::from(text.contains(&format!("fn {call}")));
            if calls > defined {
                found.push(format!("{}: {call}", file.display()));
            }
        }
    }
    assert!(
        found.is_empty(),
        "stale tracked-change sweeping runs as the `git.tracked-changes-sweep` job \
         (intent_services::tracked_changes_sweep::TrackedChangesSweepJob); \
         remove the other path:\n{}",
        found.join("\n")
    );
}
