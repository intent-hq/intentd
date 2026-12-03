//! Other open PRs into the same base that edit files this PR edits (PROTOCOL
//! §5.7 `overlappingPrs`). Two sibling PRs edited the same files unnoticed
//! until the merge queue ejected one (cloudlands-fe#5331 behind #5332); the
//! report makes that visible while a rebase is still cheap. Forge data only:
//! one bounded listing per repository, shared through
//! [`intent_sourcecontrol::open_pr_files_cache`].

use intent_sourcecontrol::{OpenPrFilesListing, RepoRef, SourceControl};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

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
}

/// One overlapping PR as the monitor persists it: enough to tell a newly
/// overlapping PR apart, bounded by the listing's page size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OverlapMark {
    pub number: u64,
    pub shared_files: usize,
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
        .map(|(shared, pr)| OverlapMark {
            number: pr.number,
            shared_files: shared.len(),
        })
        .collect();
    let prs = found
        .iter()
        .take(MAX_PRS)
        .map(|(shared, pr)| OverlappingPr {
            number: pr.number,
            title: cut_title(&pr.title),
            url: pr.url.clone(),
            shared_file_count: shared.len(),
            files: shared
                .iter()
                .take(MAX_FILES)
                .map(|f| (*f).to_string())
                .collect(),
        })
        .collect();
    Some(Overlaps {
        prs,
        total: found.len(),
        complete,
        marks,
    })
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

/// [`compute`] over [`listing`].
pub(crate) async fn read(
    sc: &dyn SourceControl,
    repo: &RepoRef,
    number: u64,
    base: &str,
) -> Option<Overlaps> {
    compute(&*listing(sc, repo).await?, number, base)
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
        let read = compute(
            &listing(vec![
                open(42, "main", &["a", "b", "c"]),
                open(7, "main", &["b", "x"]),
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
            }]
        );
        assert_eq!((read.total, read.complete), (1, true));
        assert_eq!(
            read.marks,
            [OverlapMark {
                number: 7,
                shared_files: 1
            }]
        );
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
                shared_files: 1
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
