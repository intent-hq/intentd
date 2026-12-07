//! The primary identity refresh at startup runs only as a one-shot job
//! (`identity.primary-refresh`, on the job runner of both daemons). Its old
//! startup call, `refresh_primary_identity_at_startup`, must not come back
//! in any crate's sources: a second boot path would refresh outside the
//! job's retries and dead-row diagnostics.

use std::path::{Path, PathBuf};

const RETIRED: &[&str] = &["refresh_primary_identity_at_startup"];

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
fn the_startup_identity_refresh_call_stays_gone() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crates directory");
    let mut files = Vec::new();
    for krate in std::fs::read_dir(crates).expect("read crates").flatten() {
        rust_files(&krate.path().join("src"), &mut files);
        rust_files(&krate.path().join("tests"), &mut files);
    }
    assert!(files.len() > 100, "found the crates' sources");
    let this = Path::new(file!())
        .file_name()
        .expect("this file's name")
        .to_owned();
    let mut found = Vec::new();
    for file in &files {
        if file.file_name() == Some(this.as_os_str()) {
            continue;
        }
        let text = std::fs::read_to_string(file).expect("read a source file");
        for retired in RETIRED {
            if text.contains(retired) {
                found.push(format!("{}: {retired}", file.display()));
            }
        }
    }
    assert!(
        found.is_empty(),
        "the startup identity refresh runs as the `identity.primary-refresh` job \
         (intent_services::primary_identity_refresh); remove the startup path:\n{}",
        found.join("\n")
    );
}
