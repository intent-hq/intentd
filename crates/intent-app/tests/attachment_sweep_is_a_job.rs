//! The retention sweep of expired attachment idempotency keys runs only as
//! a job (`store.attachment-idempotency-sweep`, on the job runner of both
//! daemons) and lazily inside a keyed placement or `begin`. The old boot
//! sweep (the `attachment_retention` handle of `tenant::Background`, joined
//! by `settle_startup_attachment_retention`) must not come back: it swept
//! on every start, outside the job's lease and write guard.

use std::path::{Path, PathBuf};

/// Text only the retired boot sweep had.
const RETIRED: &[&str] = &[
    "settle_startup_attachment_retention",
    "attachment_retention:",
    ".attachment_retention",
];

/// The services sweep at the live cutoff (no argument): only the job calls
/// it (the method is `pub(crate)`, so this guards intent-services itself).
const SWEEP_CALL: &str = ".sweep_expired_attachment_idempotency_keys()";
const SWEEP_JOB: &str = "attachment_idempotency_sweep.rs";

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
fn the_attachment_boot_sweep_stays_gone() {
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
        if text.contains(SWEEP_CALL) && !file.ends_with(SWEEP_JOB) {
            found.push(format!("{}: {SWEEP_CALL}", file.display()));
        }
    }
    assert!(
        found.is_empty(),
        "the attachment idempotency sweep runs as the \
         `store.attachment-idempotency-sweep` job \
         (intent_services::attachment_idempotency_sweep); remove the boot path:\n{}",
        found.join("\n")
    );
}
