//! Other open PRs into the same base that edit files this PR edits (PROTOCOL
//! §5.7 `overlappingPrs`). Two sibling PRs edited the same files unnoticed
//! until the merge queue ejected one (cloudlands-fe#5331 behind #5332); the
//! report makes that visible while a rebase is still cheap. Forge data only:
//! one bounded listing per repository, shared through
//! [`intent_sourcecontrol::open_pr_files_cache`].

use intent_sourcecontrol::{OpenPrFilesListing, RepoRef, SourceControl};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Overlapping PRs returned, most shared files first.
pub(crate) const MAX_PRS: usize = 10;
/// Shared files listed per overlapping PR.
pub(crate) const MAX_FILES: usize = 10;
/// Characters kept of an overlapping PR's title.
pub(crate) const MAX_TITLE_CHARS: usize = 200;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OverlappingPr {
    pub number: u64,
    pub title: String,
    pub url: String,
    pub shared_file_count: usize,
    /// The first [`MAX_FILES`] shared paths, sorted.
    pub files: Vec<String>,
    /// Whether the host reports the PR queued in its merge queue.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_in_merge_queue: Option<bool>,
    /// 1-based place in the merge queue while queued.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merge_queue_position: Option<u32>,
}

/// One overlapping PR as the monitor persists it: enough to tell a newly
/// overlapping PR apart and render its merge-queue status, bounded by the
/// listing's page size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OverlapMark {
    pub number: u64,
    pub shared_files: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_in_merge_queue: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_queue_position: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Overlaps {
    /// The first [`MAX_PRS`] overlapping PRs.
    pub prs: Vec<OverlappingPr>,
    /// Every overlapping PR found.
    pub total: usize,
    /// False when a PR page or a file list was truncated, so an overlap may
    /// be missing.
    pub complete: bool,
    /// Every overlapping PR, in report order.
    #[serde(skip)]
    pub marks: Vec<OverlapMark>,
    /// PRs this read lists with their observed merge-queue state; at most one
    /// listing page.
    #[serde(skip)]
    pub listed: BTreeMap<u64, (Option<bool>, Option<u32>)>,
    /// Listed PRs shown with every changed file, so their overlap state is
    /// known.
    #[serde(skip)]
    pub settled: BTreeSet<u64>,
    /// Every open PR is listed, so an unlisted PR is no longer open.
    #[serde(skip)]
    pub listing_complete: bool,
    /// This PR's own file list is complete.
    #[serde(skip)]
    pub own_complete: bool,
}

fn queue_state(pr: &intent_sourcecontrol::OpenPrFiles) -> (Option<bool>, Option<u32>) {
    let position = if pr.is_in_merge_queue == Some(true) {
        pr.merge_queue_position.filter(|&p| p > 0)
    } else {
        None
    };
    (pr.is_in_merge_queue, position)
}

fn cut_title(title: &str) -> String {
    if title.chars().count() <= MAX_TITLE_CHARS {
        return title.to_string();
    }
    let mut cut: String = title.chars().take(MAX_TITLE_CHARS - 1).collect();
    cut.push('…');
    cut
}

/// The open PRs into `base` other than `number` that share a file with it.
/// `None` when `number` is not in the listing (not open, or past its page),
/// since its own files are then unknown.
pub(crate) fn compute(listing: &OpenPrFilesListing, number: u64, base: &str) -> Option<Overlaps> {
    let own = listing.prs.iter().find(|pr| pr.number == number)?;
    let own_files: BTreeSet<&str> = own.files.iter().map(String::as_str).collect();
    let mut complete = listing.complete && own.files_complete;
    let mut found: Vec<(Vec<&str>, &intent_sourcecontrol::OpenPrFiles)> = Vec::new();
    for pr in &listing.prs {
        if pr.number == number || pr.base_branch != base {
            continue;
        }
        complete &= pr.files_complete;
        let shared: BTreeSet<&str> = pr
            .files
            .iter()
            .map(String::as_str)
            .filter(|f| own_files.contains(f))
            .collect();
        if !shared.is_empty() {
            found.push((shared.into_iter().collect(), pr));
        }
    }
    found.sort_by(|(a, pa), (b, pb)| b.len().cmp(&a.len()).then(pa.number.cmp(&pb.number)));
    let marks = found
        .iter()
        .map(|(shared, pr)| {
            let (is_in_merge_queue, merge_queue_position) = queue_state(pr);
            OverlapMark {
                number: pr.number,
                shared_files: shared.len(),
                is_in_merge_queue,
                merge_queue_position,
            }
        })
        .collect();
    let prs = found
        .iter()
        .take(MAX_PRS)
        .map(|(shared, pr)| {
            let (is_in_merge_queue, merge_queue_position) = queue_state(pr);
            OverlappingPr {
                number: pr.number,
                title: cut_title(&pr.title),
                url: pr.url.clone(),
                shared_file_count: shared.len(),
                files: shared
                    .iter()
                    .take(MAX_FILES)
                    .map(|f| (*f).to_string())
                    .collect(),
                is_in_merge_queue,
                merge_queue_position,
            }
        })
        .collect();
    Some(Overlaps {
        prs,
        total: found.len(),
        complete,
        marks,
        listed: listing
            .prs
            .iter()
            .map(|pr| (pr.number, queue_state(pr)))
            .collect(),
        settled: listing
            .prs
            .iter()
            .filter(|pr| pr.files_complete)
            .map(|pr| pr.number)
            .collect(),
        listing_complete: listing.complete,
        own_complete: own.files_complete,
    })
}

/// The monitor's overlap set after this read: its overlaps, plus every
/// previous one the read cannot rule out — a PR past the listing page or
/// with a cut file list. Without the carry, an overlap that drops off the
/// page and comes back would be reported as new.
pub(crate) fn carry(previous: Option<&[OverlapMark]>, overlaps: &Overlaps) -> Vec<OverlapMark> {
    let mut marks = overlaps.marks.clone();
    for mark in previous.unwrap_or_default() {
        // Absence from a complete listing proves the PR closed, whatever
        // else the read could not see.
        let listed_queue = overlaps.listed.get(&mark.number).copied();
        let unknown = if listed_queue.is_some() {
            !overlaps.own_complete || !overlaps.settled.contains(&mark.number)
        } else {
            !overlaps.listing_complete
        };
        if unknown && !marks.iter().any(|m| m.number == mark.number) {
            let (is_in_merge_queue, merge_queue_position) = listed_queue.unwrap_or((None, None));
            marks.push(OverlapMark {
                number: mark.number,
                shared_files: mark.shared_files,
                is_in_merge_queue,
                merge_queue_position,
            });
        }
    }
    marks.sort_by(|a, b| {
        b.shared_files
            .cmp(&a.shared_files)
            .then(a.number.cmp(&b.number))
    });
    marks
}

/// The repository's open-PR files listing. Informational, so every failure,
/// quota exhaustion included, degrades to `None` (unknown) rather than
/// failing the snapshot or poll that asked; so does a host without one.
pub(crate) async fn listing(
    sc: &dyn SourceControl,
    repo: &RepoRef,
) -> Option<std::sync::Arc<OpenPrFilesListing>> {
    sc.open_pr_files(repo).await.unwrap_or_else(|error| {
        tracing::warn!(%error, repo = %format!("{}/{}", repo.owner, repo.name), "open PR files unreadable; overlaps unknown");
        None
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use intent_sourcecontrol::OpenPrFiles;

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

    fn listing(prs: Vec<OpenPrFiles>) -> OpenPrFilesListing {
        OpenPrFilesListing {
            prs,
            complete: true,
        }
    }

    #[test]
    fn lists_open_prs_into_the_same_base_that_share_files() {
        let mut queued = open(7, "main", &["b", "x"]);
        queued.is_in_merge_queue = Some(true);
        queued.merge_queue_position = Some(1);
        let read = compute(
            &listing(vec![
                open(42, "main", &["a", "b", "c"]),
                queued,
                open(8, "release", &["a"]),
                open(9, "main", &["y"]),
            ]),
            42,
            "main",
        )
        .unwrap();
        assert_eq!(
            read.prs,
            [OverlappingPr {
                number: 7,
                title: "PR 7".into(),
                url: "https://github.com/o/r/pull/7".into(),
                shared_file_count: 1,
                files: vec!["b".into()],
                is_in_merge_queue: Some(true),
                merge_queue_position: Some(1),
            }]
        );
        assert_eq!((read.total, read.complete), (1, true));
        assert_eq!(
            read.marks,
            [OverlapMark {
                number: 7,
                shared_files: 1,
                is_in_merge_queue: Some(true),
                merge_queue_position: Some(1),
            }]
        );
    }

    #[test]
    fn merge_queue_fields_serialize_and_guard_position() {
        let mut queued = open(7, "main", &["a"]);
        queued.is_in_merge_queue = Some(true);
        queued.merge_queue_position = Some(2);
        let mut queued_no_pos = open(8, "main", &["a"]);
        queued_no_pos.is_in_merge_queue = Some(true);
        queued_no_pos.merge_queue_position = Some(0);
        let mut unqueued = open(9, "main", &["a"]);
        unqueued.is_in_merge_queue = Some(false);
        unqueued.merge_queue_position = Some(1);
        let unknown = open(10, "main", &["a"]);

        let read = compute(
            &listing(vec![
                open(42, "main", &["a"]),
                queued,
                queued_no_pos,
                unqueued,
                unknown,
            ]),
            42,
            "main",
        )
        .unwrap();
        let json = serde_json::to_value(&read).unwrap();
        assert_eq!(json["prs"][0]["isInMergeQueue"], true);
        assert_eq!(json["prs"][0]["mergeQueuePosition"], 2);
        assert_eq!(json["prs"][1]["isInMergeQueue"], true);
        assert!(json["prs"][1].get("mergeQueuePosition").is_none());
        assert_eq!(json["prs"][2]["isInMergeQueue"], false);
        assert!(json["prs"][2].get("mergeQueuePosition").is_none());
        assert!(json["prs"][3].get("isInMergeQueue").is_none());
        assert!(json["prs"][3].get("mergeQueuePosition").is_none());
    }

    #[test]
    fn ranks_by_shared_files_then_number_and_caps_prs_and_files() {
        let own: Vec<String> = (0..30).map(|i| format!("f{i:02}")).collect();
        let own: Vec<&str> = own.iter().map(String::as_str).collect();
        let mut prs = vec![open(42, "main", &own)];
        // PR 100 + n shares n + 1 files; 99 ties with 111 on 12 files.
        prs.extend(
            (0..12_usize).map(|n| open(100 + u64::try_from(n).unwrap(), "main", &own[..=n])),
        );
        prs.push(open(99, "main", &own[..12]));
        let read = compute(&listing(prs), 42, "main").unwrap();
        assert_eq!(read.total, 13);
        assert_eq!(read.marks.len(), 13);
        let numbers: Vec<u64> = read.prs.iter().map(|p| p.number).collect();
        assert_eq!(numbers, [99, 111, 110, 109, 108, 107, 106, 105, 104, 103]);
        let top = &read.prs[0];
        assert_eq!(top.shared_file_count, 12);
        assert_eq!(top.files.len(), MAX_FILES);
        assert_eq!(top.files[0], "f00");
        assert_eq!(
            read.marks[12],
            OverlapMark {
                number: 100,
                shared_files: 1,
                is_in_merge_queue: None,
                merge_queue_position: None,
            }
        );
    }

    #[test]
    fn truncated_reads_are_incomplete() {
        let base = || vec![open(42, "main", &["a"]), open(7, "main", &["a"])];
        let mut paged = listing(base());
        paged.complete = false;
        assert!(!compute(&paged, 42, "main").unwrap().complete);

        let mut own_cut = listing(base());
        own_cut.prs[0].files_complete = false;
        assert!(!compute(&own_cut, 42, "main").unwrap().complete);

        let mut other_cut = listing(base());
        other_cut.prs[1].files_complete = false;
        assert!(!compute(&other_cut, 42, "main").unwrap().complete);

        // A truncated PR into another base cannot hide an overlap.
        let mut elsewhere = listing(base());
        elsewhere.prs.push(OpenPrFiles {
            files_complete: false,
            ..open(8, "release", &[])
        });
        assert!(compute(&elsewhere, 42, "main").unwrap().complete);
    }

    #[test]
    fn carry_keeps_only_overlaps_the_read_cannot_rule_out() {
        let mark = |number| OverlapMark {
            number,
            shared_files: 1,
            is_in_merge_queue: Some(true),
            merge_queue_position: Some(1),
        };
        let previous = [mark(7), mark(8), mark(9)];
        // #7 is past a cut page, #8 is listed in full without overlap, and
        // #9 is listed with a cut file list.
        let mut cut = listing(vec![
            open(42, "main", &["a"]),
            open(8, "main", &["b"]),
            OpenPrFiles {
                files_complete: false,
                is_in_merge_queue: Some(true),
                merge_queue_position: Some(3),
                ..open(9, "main", &["c"])
            },
            open(10, "main", &["a"]),
        ]);
        cut.complete = false;
        let read = compute(&cut, 42, "main").unwrap();
        let numbers = |marks: Vec<OverlapMark>| marks.iter().map(|m| m.number).collect::<Vec<_>>();
        let carried = carry(Some(&previous), &read);
        assert_eq!(numbers(carried.clone()), [7, 9, 10]);
        // #7 fell off a cut page: its stale queue status is cleared.
        assert_eq!(
            (
                carried[0].is_in_merge_queue,
                carried[0].merge_queue_position
            ),
            (None, None)
        );
        // #9 is still listed (with cut files): its queue state refreshes.
        assert_eq!(
            (
                carried[1].is_in_merge_queue,
                carried[1].merge_queue_position
            ),
            (Some(true), Some(3))
        );

        // A complete page proves #7 is no longer open.
        cut.complete = true;
        let read = compute(&cut, 42, "main").unwrap();
        assert_eq!(numbers(carry(Some(&previous), &read)), [9, 10]);

        // With this PR's own files cut, no listed PR can be ruled out, but
        // the complete page still proves #7 closed.
        cut.prs[0].files_complete = false;
        let read = compute(&cut, 42, "main").unwrap();
        assert_eq!(numbers(carry(Some(&previous), &read)), [8, 9, 10]);
        cut.complete = false;
        let read = compute(&cut, 42, "main").unwrap();
        assert_eq!(numbers(carry(Some(&previous), &read)), [7, 8, 9, 10]);
        assert_eq!(numbers(carry(None, &read)), [10]);
    }

    #[test]
    fn unknown_when_this_pr_is_not_listed() {
        assert_eq!(
            compute(&listing(vec![open(7, "main", &["a"])]), 42, "main"),
            None
        );
    }

    #[test]
    fn long_titles_are_cut_on_a_character_boundary() {
        let mut other = open(7, "main", &["a"]);
        other.title = "é".repeat(300);
        let read = compute(&listing(vec![open(42, "main", &["a"]), other]), 42, "main").unwrap();
        let title = &read.prs[0].title;
        assert_eq!(title.chars().count(), MAX_TITLE_CHARS);
        assert!(title.ends_with('…'));
    }
}
