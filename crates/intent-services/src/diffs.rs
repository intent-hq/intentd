//! `services::diffs` — internal diff computation + storage (§17.3, §9.11).
//!
//! BE-internal: there are **no** `diffs.*` wire methods (diffs surface to the FE
//! via file-tracking reads + change events). [`compute_and_store`] runs one
//! pathspec-narrowed `intent-git` traversal that yields the per-file summary
//! **and** its hunks together, persists the hunks as the `diffs.hunks_json`
//! index, and returns the additions/deletions + blob SHAs the attribution writer
//! records on `tracked_changes`. Per §3.2 this depends only on `intent-store` and
//! `intent-git`; it never imports a sibling service module (e.g. `file_tracking`).

use std::path::Path;

use intent_core::{Result, WorkspaceId};
use intent_git::diff::{diff_index_to_workdir_with_hunks, DiffHunk, DiffLineKind};
use intent_store::{NewDiff, Store};
use serde_json::{json, Value};

/// The per-file stats the diff compute yields, consumed by the attribution
/// writer (§17.4) to populate `tracked_changes`. Content stays lazy via the blob
/// SHAs rather than being inlined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DiffSummary {
    pub additions: i64,
    pub deletions: i64,
    pub old_blob_sha: Option<String>,
    pub new_blob_sha: Option<String>,
    pub is_binary: bool,
}

/// Compute the index→workdir diff for `rel_path`, persist its hunks into the
/// `diffs` table (keyed by `(workspace, file, staged)`), and return the summary.
/// Returns `Ok(None)` when the path has no pending change in the worktree.
///
/// Cost: a **single** pathspec-narrowed traversal — the summary and hunks come
/// from one walk pruned to `rel_path`, not two full-tree scans.
///
/// Full file content is **not** inlined (`old_content`/`new_content` stay NULL);
/// content is recoverable lazily via the blob SHAs in the returned summary.
pub(crate) async fn compute_and_store(
    store: &Store,
    worktree_path: &Path,
    workspace_id: &WorkspaceId,
    rel_path: &str,
    staged: bool,
) -> Result<Option<DiffSummary>> {
    let worktree = worktree_path.to_path_buf();
    let target_path = rel_path.to_string();
    let entry = tokio::task::spawn_blocking(move || {
        let entries = diff_index_to_workdir_with_hunks(&worktree, Some(&[target_path.as_str()]))?;
        // The pathspec prunes the walk but can match more than the exact path;
        // keep the strict equality match.
        Ok::<_, intent_core::Error>(entries.into_iter().find(|e| e.file.path == target_path))
    })
    .await
    .map_err(|e| {
        intent_core::Error::Internal(format!("diffs.compute_and_store task failed: {e}"))
    })??;
    let Some(entry) = entry else {
        return Ok(None);
    };
    let fd = entry.file;

    let hunks_json = if fd.is_binary {
        "[]".to_string()
    } else {
        serialize_hunks(&entry.hunks)
    };

    store
        .upsert_diff(&NewDiff {
            workspace_id: workspace_id.clone(),
            file_path: rel_path.to_string(),
            staged,
            old_content: None,
            new_content: None,
            hunks_json,
        })
        .await?;

    Ok(Some(DiffSummary {
        additions: i64::try_from(fd.additions).expect("value fits in i64"),
        deletions: i64::try_from(fd.deletions).expect("value fits in i64"),
        old_blob_sha: fd.old_blob,
        new_blob_sha: fd.new_blob,
        is_binary: fd.is_binary,
    }))
}

/// Serialize git hunks into the TS `DiffHunk[]` wire shape (`oldStart`/`oldLines`
/// /`newStart`/`newLines` + camelCase line records with `add|remove|context`),
/// matching `extract-change-hunks.ts` consumers.
fn serialize_hunks(hunks: &[DiffHunk]) -> String {
    let arr: Vec<Value> = hunks.iter().map(hunk_to_value).collect();
    serde_json::to_string(&arr).unwrap_or_else(|_| "[]".to_string())
}

fn hunk_to_value(h: &DiffHunk) -> Value {
    let lines: Vec<Value> = h
        .lines
        .iter()
        .map(|l| {
            json!({
                "type": line_kind_word(l.kind),
                "content": l.content,
                "oldLineNumber": l.old_lineno,
                "newLineNumber": l.new_lineno,
            })
        })
        .collect();
    json!({
        "oldStart": h.old_start,
        "oldLines": h.old_lines,
        "newStart": h.new_start,
        "newLines": h.new_lines,
        "lines": lines,
    })
}

fn line_kind_word(kind: DiffLineKind) -> &'static str {
    match kind {
        DiffLineKind::Addition => "add",
        DiffLineKind::Deletion => "remove",
        DiffLineKind::Context => "context",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn compute_and_store_offloads_git_diff_and_persists_summary() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let repo = git2::Repository::init(dir).unwrap();
        let mut cfg = repo.config().unwrap();
        cfg.set_str("user.name", "Test").unwrap();
        cfg.set_str("user.email", "test@example.com").unwrap();
        let sig = repo.signature().unwrap();

        std::fs::write(dir.join("a.txt"), "one\ntwo\n").unwrap();
        {
            let mut index = repo.index().unwrap();
            index.add_path(Path::new("a.txt")).unwrap();
            index.write().unwrap();
            let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
            repo.commit(Some("HEAD"), &sig, &sig, "seed", &tree, &[])
                .unwrap();
        }
        std::fs::write(dir.join("a.txt"), "one\nTWO\nthree\n").unwrap();
        std::fs::write(dir.join("bin.dat"), [0u8, 1, 2, 255]).unwrap();

        let store = Store::open_in_memory().await.unwrap();
        let ws = WorkspaceId::from("ws-diffs-offload");
        store
            .insert_workspace(&intent_core::Workspace {
                id: ws.clone(),
                title: "Diffs".to_string(),
                worktree_path: Some(dir.to_string_lossy().into_owned()),
                branch: "main".to_string(),
                status: intent_core::WorkspaceStatus::Active,
                created_at: "2026-01-01T00:00:00Z".to_string(),
                updated_at: "2026-01-01T00:00:00Z".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();

        let summary = compute_and_store(&store, dir, &ws, "a.txt", false)
            .await
            .unwrap()
            .expect("modified file produces summary");
        assert_eq!(summary.additions, 2);
        assert_eq!(summary.deletions, 1);
        assert!(!summary.is_binary);
        assert!(summary.old_blob_sha.is_some());

        let bin = compute_and_store(&store, dir, &ws, "bin.dat", false)
            .await
            .unwrap()
            .expect("binary file produces summary");
        assert_eq!(bin.additions, 0);
        assert_eq!(bin.deletions, 0);

        let clean = compute_and_store(&store, dir, &ws, "missing.txt", false)
            .await
            .unwrap();
        assert!(clean.is_none());

        let rows = store.list_diffs(&ws).await.unwrap();
        assert_eq!(rows.len(), 2);
        let a_row = rows.iter().find(|r| r.file_path == "a.txt").unwrap();
        assert_ne!(a_row.hunks_json, "[]");
        let bin_row = rows.iter().find(|r| r.file_path == "bin.dat").unwrap();
        assert_eq!(bin_row.hunks_json, "[]");
    }
}
