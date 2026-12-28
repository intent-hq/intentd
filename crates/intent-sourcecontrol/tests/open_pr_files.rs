//! Real HTTP regressions for the bounded open-PR files listing behind the
//! snapshot's overlapping-PR report (cloudlands-fe#5331 was ejected from the
//! merge queue behind #5332, which edited the same files).
#[path = "support/qwen.rs"]
mod qwen;

use std::time::Duration;

use intent_sourcecontrol::open_pr_files_cache::{FAILURE_MAX_AGE, MAX_AGE};
use intent_sourcecontrol::{Error, RepoRef, SourceControl};
use qwen::MockQwen;
use serde_json::{json, Value};

/// Dead local proxy for this test binary: see
/// [`intentd_test_support::block_test_egress`].
#[ctor::ctor(unsafe)]
fn block_test_egress() {
    intentd_test_support::block_test_egress();
}

// The listing cache is process-wide, keyed by authorization scope and repo.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const QUERY: &str = "ListOpenPrFiles";

async fn advance(by: Duration) {
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}

fn node_with_queue(
    number: u64,
    base: &str,
    changed: u64,
    files: &[&str],
    in_queue: Option<bool>,
    position: Option<u64>,
) -> Value {
    let mut obj = json!({
        "number": number,
        "title": format!("PR {number}"),
        "url": format!("https://github.com/o/r/pull/{number}"),
        "baseRefName": base,
        "changedFiles": changed,
        "files": {"nodes": files.iter().map(|path| json!({"path": path})).collect::<Vec<_>>()},
    });
    if let Some(queued) = in_queue {
        obj["isInMergeQueue"] = json!(queued);
        obj["mergeQueueEntry"] = match position {
            Some(pos) => json!({"position": pos}),
            None => Value::Null,
        };
    }
    obj
}

fn node(number: u64, base: &str, changed: u64, files: &[&str]) -> Value {
    node_with_queue(number, base, changed, files, Some(false), None)
}

fn listing(total: u64, nodes: &[Value]) -> Value {
    json!({"totalCount": total, "nodes": nodes})
}

#[tokio::test]
async fn maps_open_prs_with_their_files_and_completeness() {
    let _serial = SERIAL.lock().await;
    let mock = MockQwen::start(10978).await;
    let many: Vec<String> = (0..100).map(|i| format!("f{i}.rs")).collect();
    let many: Vec<&str> = many.iter().map(String::as_str).collect();
    mock.edit(|s| {
        s.open_prs = listing(
            4,
            &[
                node_with_queue(7, "main", 2, &["src/a.rs", "src/b.rs"], Some(true), Some(1)),
                node_with_queue(8, "release", 150, &many, Some(false), None),
                node_with_queue(9, "main", 1, &["src/c.rs"], Some(true), None),
                node_with_queue(10, "main", 1, &["src/d.rs"], Some(false), Some(2)),
            ],
        );
    });
    let read = mock
        .sc
        .open_pr_files(&RepoRef::new("maps", "r"))
        .await
        .unwrap()
        .expect("GitHub lists open PR files");
    assert!(read.complete, "every open PR was listed");
    assert_eq!(read.prs.len(), 4);
    let seven = &read.prs[0];
    assert_eq!(seven.number, 7);
    assert_eq!(seven.title, "PR 7");
    assert_eq!(seven.url, "https://github.com/o/r/pull/7");
    assert_eq!(seven.base_branch, "main");
    assert_eq!(seven.files, ["src/a.rs", "src/b.rs"]);
    assert!(seven.files_complete);
    assert_eq!(seven.is_in_merge_queue, Some(true));
    assert_eq!(seven.merge_queue_position, Some(1));
    let eight = &read.prs[1];
    assert_eq!(eight.files.len(), 100);
    assert!(!eight.files_complete, "150 changed files, 100 read");
    assert_eq!(eight.is_in_merge_queue, Some(false));
    assert_eq!(eight.merge_queue_position, None);
    let nine = &read.prs[2];
    assert_eq!(nine.is_in_merge_queue, Some(true));
    assert_eq!(nine.merge_queue_position, None);
    let ten = &read.prs[3];
    assert_eq!(ten.is_in_merge_queue, Some(false));
    assert_eq!(ten.merge_queue_position, None);

    // Only the first page of open PRs is read, including merge-queue fields.
    assert_eq!(mock.calls("pullRequests(states:OPEN,first:100,"), 1);
    assert_eq!(mock.calls("isInMergeQueue mergeQueueEntry { position }"), 1);
    assert_eq!(mock.calls("files(first:100)"), 1);
}

#[tokio::test]
async fn retries_without_merge_queue_fields_on_older_schema() {
    let _serial = SERIAL.lock().await;
    let mock = MockQwen::start(10978).await;
    mock.edit(|s| {
        s.reject_open_pr_merge_queue = true;
        s.open_prs = listing(1, &[node_with_queue(7, "main", 1, &["a"], None, None)]);
    });
    let read = mock
        .sc
        .open_pr_files(&RepoRef::new("legacy-ghes", "r"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.prs.len(), 1);
    assert_eq!(read.prs[0].number, 7);
    assert_eq!(read.prs[0].is_in_merge_queue, None);
    assert_eq!(read.prs[0].merge_queue_position, None);
    assert_eq!(mock.calls(QUERY), 2);
    assert_eq!(mock.calls("isInMergeQueue"), 1);
}

#[tokio::test]
async fn more_open_prs_than_one_page_is_incomplete() {
    let _serial = SERIAL.lock().await;
    let mock = MockQwen::start(10978).await;
    mock.edit(|s| s.open_prs = listing(101, &[node(7, "main", 1, &["a"])]));
    let read = mock
        .sc
        .open_pr_files(&RepoRef::new("paged", "r"))
        .await
        .unwrap()
        .unwrap();
    assert!(!read.complete);
    assert_eq!(read.prs.len(), 1);
}

#[tokio::test]
async fn one_read_per_repo_is_reused_until_it_ages_out() {
    let _serial = SERIAL.lock().await;
    let mock = MockQwen::start(10978).await;
    let repo = RepoRef::new("reuse", "r");
    mock.edit(|s| s.open_prs = listing(1, &[node(7, "main", 1, &["a"])]));
    let first = mock.sc.open_pr_files(&repo).await.unwrap().unwrap();
    mock.edit(|s| s.open_prs = listing(1, &[node(8, "main", 1, &["b"])]));
    advance(MAX_AGE.checked_sub(Duration::from_secs(1)).unwrap()).await;
    let reused = mock.sc.open_pr_files(&repo).await.unwrap().unwrap();
    assert_eq!(reused, first);
    assert_eq!(mock.calls(QUERY), 1);

    // Another repository has its own entry.
    mock.sc
        .open_pr_files(&RepoRef::new("reuse", "other"))
        .await
        .unwrap();
    assert_eq!(mock.calls(QUERY), 2);

    advance(Duration::from_secs(2)).await;
    let fresh = mock.sc.open_pr_files(&repo).await.unwrap().unwrap();
    assert_eq!(fresh.prs[0].number, 8);
    assert_eq!(mock.calls(QUERY), 3);
}

#[tokio::test]
async fn a_failed_read_is_reused_for_a_minute() {
    let _serial = SERIAL.lock().await;
    let mock = MockQwen::start(10978).await;
    let repo = RepoRef::new("failed", "r");
    let failed = mock.sc.open_pr_files(&repo).await;
    assert!(matches!(failed, Err(Error::Api(_))), "{failed:?}");
    mock.edit(|s| s.open_prs = listing(1, &[node(7, "main", 1, &["a"])]));
    // Every reader in the window gets the failure without another query.
    let again = mock.sc.open_pr_files(&repo).await;
    assert!(matches!(again, Err(Error::Api(_))), "{again:?}");
    assert_eq!(mock.calls(QUERY), 1);

    advance(FAILURE_MAX_AGE).await;
    let read = mock.sc.open_pr_files(&repo).await.unwrap().unwrap();
    assert_eq!(read.prs[0].number, 7);
    assert_eq!(mock.calls(QUERY), 2);
}
