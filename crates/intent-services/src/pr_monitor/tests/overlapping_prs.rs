//! Other open PRs that edit this PR's files: `ws.pr.snapshot` lists them and
//! the monitor wakes once per newly overlapping PR. Two sibling PRs edited the
//! same files unnoticed until the merge queue ejected one (cloudlands-fe#5331
//! behind #5332, about 77 minutes to recover).
use std::sync::Arc;

use intent_sourcecontrol::{OpenPrFiles, OpenPrFilesListing};

use super::*;

fn open(number: u64, base: &str, files: &[&str]) -> OpenPrFiles {
    OpenPrFiles {
        number,
        title: format!("PR {number}"),
        url: format!("https://github.com/o/r/pull/{number}"),
        base_branch: base.into(),
        files: files.iter().map(|f| (*f).to_string()).collect(),
        files_complete: true,
        is_in_merge_queue: None,
        merge_queue_position: None,
    }
}

fn open_with_queue(
    number: u64,
    base: &str,
    files: &[&str],
    in_queue: Option<bool>,
    position: Option<u32>,
) -> OpenPrFiles {
    OpenPrFiles {
        is_in_merge_queue: in_queue,
        merge_queue_position: position,
        ..open(number, base, files)
    }
}

/// The listing with this PR (#42 into `main`, editing `src/a.rs` and
/// `src/b.rs`) plus `others`.
fn listing(others: Vec<OpenPrFiles>) -> Arc<OpenPrFilesListing> {
    let mut prs = vec![open(42, "main", &["src/a.rs", "src/b.rs"])];
    prs.extend(others);
    Arc::new(OpenPrFilesListing {
        prs,
        complete: true,
    })
}

fn line(number: u64, shared: usize) -> String {
    let files = if shared == 1 { "file" } else { "files" };
    format!(
        "new overlapping open PR #{number} also edits {shared} {files} this PR edits — rebase onto it, coordinate, or wait before enqueueing"
    )
}

async fn pending(svc: &Services, id: &PrMonitorId) -> Vec<String> {
    svc.store()
        .get_pr_monitor(id)
        .await
        .unwrap()
        .pending_changes
}

async fn flush(svc: &Services, ws: &WorkspaceId, id: &PrMonitorId) -> bool {
    svc.pr_monitor_flush_op(ws, id, false).await.unwrap()["flushed"] == json!(true)
}

#[tokio::test]
async fn a_new_overlapping_pr_wakes_once() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![])));
    let id = register(&svc, &ws, &owner).await.monitor_id;

    // Another PR's push does not bump this PR's `updatedAt`.
    forge.edit_quiet(|s| {
        s.open_prs = Some(listing(vec![
            open(7, "main", &["src/b.rs", "docs/x.md"]),
            open(8, "release", &["src/a.rs"]),
            open(9, "main", &["src/c.rs"]),
        ]));
    });
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, vec![line(7, 1)]);
    assert!(flush(&svc, &ws, &id).await);
    let text = owner_messages(&svc, &owner).await;
    assert!(text.contains(&line(7, 1)), "{text}");
    assert!(
        text.contains("overlapping open PRs: #7 (1 file)"),
        "the checklist names the overlap: {text}"
    );

    // Still overlapping, or overlapping more: not news.
    forge.edit_quiet(|s| {
        s.open_prs = Some(listing(vec![open(7, "main", &["src/a.rs", "src/b.rs"])]));
    });
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, Vec::<String>::new());

    // An overlap that ends (the other PR merged) is quiet too.
    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![])));
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, Vec::<String>::new());
    assert!(!flush(&svc, &ws, &id).await);
}

#[tokio::test]
async fn an_unreadable_listing_keeps_the_last_known_overlaps() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![open(7, "main", &["src/a.rs"])])));
    let id = register(&svc, &ws, &owner).await.monitor_id;

    forge.edit_quiet(|s| s.fail_open_prs = true);
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, Vec::<String>::new());

    // Readable again: #7 was known all along, only #8 is new.
    forge.edit_quiet(|s| {
        s.fail_open_prs = false;
        s.open_prs = Some(listing(vec![
            open(7, "main", &["src/a.rs"]),
            open(8, "main", &["src/a.rs", "src/b.rs"]),
        ]));
    });
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, vec![line(8, 2)]);
    assert!(flush(&svc, &ws, &id).await);
}

#[tokio::test]
async fn overlaps_first_known_after_registration_are_adopted_silently() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    // Unsupported at registration: nothing known to compare against.
    let id = register(&svc, &ws, &owner).await.monitor_id;

    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![open(7, "main", &["src/a.rs"])])));
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, Vec::<String>::new());

    forge.edit_quiet(|s| {
        s.open_prs = Some(listing(vec![
            open(7, "main", &["src/a.rs"]),
            open(8, "main", &["src/b.rs"]),
        ]));
    });
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, vec![line(8, 1)]);
    assert!(flush(&svc, &ws, &id).await);
}

#[tokio::test]
async fn many_new_overlaps_are_capped_in_the_wake() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![])));
    let id = register(&svc, &ws, &owner).await.monitor_id;

    forge.edit_quiet(|s| {
        s.open_prs = Some(listing(
            (1..=5)
                .map(|n| {
                    open(
                        n,
                        "main",
                        if n == 5 {
                            &["src/a.rs", "src/b.rs"]
                        } else {
                            &["src/a.rs"]
                        },
                    )
                })
                .collect(),
        ));
    });
    svc.poll_pr_monitors().await;
    assert_eq!(
        pending(&svc, &id).await,
        vec![
            line(5, 2),
            line(1, 1),
            line(2, 1),
            "+2 more new overlapping open PRs".to_string(),
        ]
    );
    assert!(flush(&svc, &ws, &id).await);
}

/// The listing holds one page of open PRs; a known overlap that falls off a
/// cut page is not known to have ended, so its return is not news.
#[tokio::test]
async fn an_overlap_past_a_cut_page_is_not_reported_again() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![open(7, "main", &["src/a.rs"])])));
    let id = register(&svc, &ws, &owner).await.monitor_id;

    let mut cut = (*listing(vec![])).clone();
    cut.complete = false;
    forge.edit_quiet(|s| s.open_prs = Some(Arc::new(cut)));
    // An unrelated wake moves the emit baseline past the cut read.
    forge.edit(|s| s.approvals.push("reviewer".into()));
    svc.poll_pr_monitors().await;
    assert!(flush(&svc, &ws, &id).await);

    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![open(7, "main", &["src/a.rs"])])));
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, Vec::<String>::new());
}

/// Every monitored PR in a repository shares one listing read per sweep,
/// so a failing listing is not re-queried once per monitor.
#[tokio::test]
async fn a_failing_listing_is_read_once_per_sweep() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    forge.edit_quiet(|s| s.fail_open_prs = true);
    register(&svc, &ws, &owner).await;
    let (ws2, owner2) = sibling_workspace(&svc, "agent-overlap-sibling").await;
    svc.pr_monitor_register(&ws2, &owner2, "o", "r", 42)
        .await
        .unwrap();
    let (reads, listings) = (forge.fetches(), forge.sub_fetches("open_pr_files"));
    svc.poll_pr_monitors().await;
    assert_eq!(
        forge.fetches() - reads,
        1,
        "sibling monitors share one PR fetch"
    );
    assert_eq!(forge.sub_fetches("open_pr_files") - listings, 1);
}

#[intent_test_macros::daemon_test]
async fn snapshot_lists_overlapping_open_prs() {
    use intent_core::WorkspaceApi;
    let (_db, _root, svc, forge, ws, _owner) = setup().await;
    forge.edit_quiet(|s| {
        s.open_prs = Some(listing(vec![
            open(7, "main", &["src/b.rs", "docs/x.md"]),
            open(8, "release", &["src/a.rs"]),
        ]));
    });
    let snap = svc
        .pr_state(ws.clone(), 42, Some("o/r".into()))
        .await
        .expect("snapshot");
    assert_eq!(
        snap["overlappingPrs"],
        json!({
            "prs": [{
                "number": 7,
                "title": "PR 7",
                "url": "https://github.com/o/r/pull/7",
                "sharedFileCount": 1,
                "files": ["src/b.rs"],
            }],
            "total": 1,
            "complete": true,
        })
    );

    // Queued (with and without position), unqueued, and unknown overlapping PRs.
    forge.edit_quiet(|s| {
        s.open_prs = Some(listing(vec![
            open_with_queue(7, "main", &["src/a.rs", "src/b.rs"], Some(true), Some(1)),
            open_with_queue(8, "main", &["src/b.rs"], Some(true), None),
            open_with_queue(9, "main", &["src/b.rs"], Some(false), None),
        ]));
    });
    let snap = svc
        .pr_state(ws.clone(), 42, Some("o/r".into()))
        .await
        .expect("snapshot with queue state");
    assert_eq!(
        snap["overlappingPrs"],
        json!({
            "prs": [
                {
                    "number": 7,
                    "title": "PR 7",
                    "url": "https://github.com/o/r/pull/7",
                    "sharedFileCount": 2,
                    "files": ["src/a.rs", "src/b.rs"],
                    "isInMergeQueue": true,
                    "mergeQueuePosition": 1,
                },
                {
                    "number": 8,
                    "title": "PR 8",
                    "url": "https://github.com/o/r/pull/8",
                    "sharedFileCount": 1,
                    "files": ["src/b.rs"],
                    "isInMergeQueue": true,
                },
                {
                    "number": 9,
                    "title": "PR 9",
                    "url": "https://github.com/o/r/pull/9",
                    "sharedFileCount": 1,
                    "files": ["src/b.rs"],
                    "isInMergeQueue": false,
                },
            ],
            "total": 3,
            "complete": true,
        })
    );

    // No overlap: an empty, known answer.
    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![open(9, "main", &["src/c.rs"])])));
    let snap = svc
        .pr_state(ws.clone(), 42, Some("o/r".into()))
        .await
        .unwrap();
    assert_eq!(
        snap["overlappingPrs"],
        json!({"prs": [], "total": 0, "complete": true})
    );

    // Unreadable or unsupported: the key is absent, never null.
    forge.edit_quiet(|s| s.fail_open_prs = true);
    let snap = svc
        .pr_state(ws.clone(), 42, Some("o/r".into()))
        .await
        .unwrap();
    assert!(snap.get("overlappingPrs").is_none(), "{snap}");
    forge.edit_quiet(|s| {
        s.fail_open_prs = false;
        s.open_prs = None;
    });
    let snap = svc.pr_state(ws, 42, Some("o/r".into())).await.unwrap();
    assert!(snap.get("overlappingPrs").is_none(), "{snap}");
}

#[tokio::test]
async fn queued_overlapping_prs_surface_in_wake_lines_and_checklist() {
    let (_db, _root, svc, forge, ws, owner) = setup().await;
    forge.edit_quiet(|s| s.open_prs = Some(listing(vec![])));
    let id = register(&svc, &ws, &owner).await.monitor_id;

    // Newly overlapping PRs: queued with position, queued without position, and unqueued.
    forge.edit_quiet(|s| {
        s.open_prs = Some(listing(vec![
            open_with_queue(4759, "main", &["src/a.rs", "src/b.rs"], Some(true), Some(1)),
            open_with_queue(4760, "main", &["src/a.rs"], Some(true), None),
            open_with_queue(4761, "main", &["src/b.rs"], Some(false), None),
        ]));
    });
    svc.poll_pr_monitors().await;
    assert_eq!(
        pending(&svc, &id).await,
        vec![
            "new overlapping open PR #4759 (in merge queue at position 1) also edits 2 files this PR edits — rebase onto it, coordinate, or wait before enqueueing".to_string(),
            "new overlapping open PR #4760 (in merge queue) also edits 1 file this PR edits — rebase onto it, coordinate, or wait before enqueueing".to_string(),
            line(4761, 1),
        ]
    );
    assert!(flush(&svc, &ws, &id).await);
    let text = owner_messages(&svc, &owner).await;
    assert!(
        text.contains(
            "overlapping open PRs: #4759 (2 files, in merge queue at position 1), #4760 (1 file, in merge queue), #4761 (1 file)"
        ),
        "checklist did not render queue states: {text}"
    );

    // Queue movement on an existing overlap is silent on its own, while the
    // checklist carries the refreshed queue state on the next real wake.
    forge.edit_quiet(|s| {
        s.open_prs = Some(listing(vec![
            open_with_queue(4759, "main", &["src/a.rs", "src/b.rs"], Some(false), None),
            open_with_queue(4761, "main", &["src/b.rs"], Some(true), Some(2)),
        ]));
    });
    svc.poll_pr_monitors().await;
    assert_eq!(pending(&svc, &id).await, Vec::<String>::new());

    forge.edit(|s| s.approvals.push("reviewer".into()));
    svc.poll_pr_monitors().await;
    assert!(flush(&svc, &ws, &id).await);
    let text = owner_messages(&svc, &owner).await;
    assert!(
        text.contains(
            "overlapping open PRs: #4759 (2 files), #4761 (1 file, in merge queue at position 2)"
        ),
        "refreshed checklist missing updated queue state: {text}"
    );
}
