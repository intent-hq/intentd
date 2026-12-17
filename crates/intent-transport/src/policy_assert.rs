//! Pure `const` predicates for compile-time RPC policy-table verification.
//!
//! Used inside `const _: () = { ... };` blocks across `catalog`, `retired_gate`,
//! `plain_folder_gate`, `request_role`, `replica_gate`, and `replica_resource` so
//! `cargo check -p intent-transport` immediately rejects any missing, duplicate,
//! unsorted, or stale RPC classification.

use core::cmp::Ordering;

/// Lexicographic byte comparison identical to `str::cmp`.
#[must_use]
pub(crate) const fn cmp_str(a: &str, b: &str) -> Ordering {
    let a = a.as_bytes();
    let b = b.as_bytes();
    let min_len = if a.len() < b.len() { a.len() } else { b.len() };
    let mut i = 0;
    while i < min_len {
        if a[i] < b[i] {
            return Ordering::Less;
        }
        if a[i] > b[i] {
            return Ordering::Greater;
        }
        i += 1;
    }
    if a.len() < b.len() {
        Ordering::Less
    } else if a.len() > b.len() {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

/// Exact string equality in `const` contexts.
#[must_use]
pub(crate) const fn str_eq(a: &str, b: &str) -> bool {
    matches!(cmp_str(a, b), Ordering::Equal)
}

/// Whether `s` is empty or contains only ASCII whitespace.
#[must_use]
pub(crate) const fn str_is_blank(s: &str) -> bool {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if !bytes[i].is_ascii_whitespace() {
            return false;
        }
        i += 1;
    }
    true
}

/// Whether `s` starts with `prefix`.
#[must_use]
pub(crate) const fn str_starts_with(s: &str, prefix: &str) -> bool {
    let s = s.as_bytes();
    let p = prefix.as_bytes();
    if s.len() < p.len() {
        return false;
    }
    let mut i = 0;
    while i < p.len() {
        if s[i] != p[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// Whether `s` ends with `suffix`.
#[must_use]
pub(crate) const fn str_ends_with(s: &str, suffix: &str) -> bool {
    let s = s.as_bytes();
    let p = suffix.as_bytes();
    if s.len() < p.len() {
        return false;
    }
    let offset = s.len() - p.len();
    let mut i = 0;
    while i < p.len() {
        if s[offset + i] != p[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// Binary search for `target` in a strictly sorted `&[&str]`.
#[must_use]
pub(crate) const fn contains_sorted(sorted: &[&str], target: &str) -> bool {
    let mut lo = 0;
    let mut hi = sorted.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match cmp_str(sorted[mid], target) {
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
            Ordering::Equal => return true,
        }
    }
    false
}

/// Binary search for `target` in a strictly sorted `&[(&str, T)]`.
#[must_use]
pub(crate) const fn find_sorted_pair<T>(sorted: &[(&str, T)], target: &str) -> Option<usize> {
    let mut lo = 0;
    let mut hi = sorted.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match cmp_str(sorted[mid].0, target) {
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
            Ordering::Equal => return Some(mid),
        }
    }
    None
}

/// Binary search for `target` in a strictly sorted `&[(&str, T, U)]`.
#[must_use]
pub(crate) const fn find_sorted_triple<T, U>(
    sorted: &[(&str, T, U)],
    target: &str,
) -> Option<usize> {
    let mut lo = 0;
    let mut hi = sorted.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match cmp_str(sorted[mid].0, target) {
            Ordering::Less => lo = mid + 1,
            Ordering::Greater => hi = mid,
            Ordering::Equal => return Some(mid),
        }
    }
    None
}

/// Whether `items` is strictly ascending (sorted with no duplicates).
#[must_use]
pub(crate) const fn is_strictly_sorted(items: &[&str]) -> bool {
    let mut i = 1;
    while i < items.len() {
        if !matches!(cmp_str(items[i - 1], items[i]), Ordering::Less) {
            return false;
        }
        i += 1;
    }
    true
}

/// Whether `items` is strictly ascending by its first tuple field.
#[must_use]
pub(crate) const fn is_strictly_sorted_pairs<T>(items: &[(&str, T)]) -> bool {
    let mut i = 1;
    while i < items.len() {
        if !matches!(cmp_str(items[i - 1].0, items[i].0), Ordering::Less) {
            return false;
        }
        i += 1;
    }
    true
}

/// Whether `items` is strictly ascending by its first tuple field.
#[must_use]
pub(crate) const fn is_strictly_sorted_triples<T, U>(items: &[(&str, T, U)]) -> bool {
    let mut i = 1;
    while i < items.len() {
        if !matches!(cmp_str(items[i - 1].0, items[i].0), Ordering::Less) {
            return false;
        }
        i += 1;
    }
    true
}

/// Whether every `(method, note)` pair has a non-blank note.
#[must_use]
pub(crate) const fn all_notes_non_blank(items: &[(&str, &str)]) -> bool {
    let mut i = 0;
    while i < items.len() {
        if str_is_blank(items[i].1) {
            return false;
        }
        i += 1;
    }
    true
}

/// Whether every `(method, _, note)` triple has a non-blank note.
#[must_use]
pub(crate) const fn all_triple_notes_non_blank<T>(items: &[(&str, T, &str)]) -> bool {
    let mut i = 0;
    while i < items.len() {
        if str_is_blank(items[i].2) {
            return false;
        }
        i += 1;
    }
    true
}

/// Whether two strictly sorted slices share no element.
#[must_use]
pub(crate) const fn are_disjoint_sorted(a: &[&str], b: &[&str]) -> bool {
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match cmp_str(a[i], b[j]) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => return false,
        }
    }
    true
}

/// Whether every element of strictly sorted `subset` appears in strictly sorted `superset`.
#[must_use]
pub(crate) const fn is_subset_sorted(subset: &[&str], superset: &[&str]) -> bool {
    let (mut i, mut j) = (0, 0);
    while i < subset.len() {
        while j < superset.len() && matches!(cmp_str(superset[j], subset[i]), Ordering::Less) {
            j += 1;
        }
        if j == superset.len() || !str_eq(superset[j], subset[i]) {
            return false;
        }
        i += 1;
        j += 1;
    }
    true
}

/// Whether every element of `items` appears in at least one of the three sorted slices.
#[must_use]
pub(crate) const fn is_subset_of_three_sorted(
    items: &[&str],
    first: &[&str],
    second: &[&str],
    third: &[&str],
) -> bool {
    let mut idx = 0;
    while idx < items.len() {
        let method = items[idx];
        if !contains_sorted(first, method)
            && !contains_sorted(second, method)
            && !contains_sorted(third, method)
        {
            return false;
        }
        idx += 1;
    }
    true
}

/// Whether a strictly sorted pair slice shares no key with a strictly sorted `&[&str]`.
#[must_use]
pub(crate) const fn pairs_disjoint_from_sorted<T>(pairs: &[(&str, T)], other: &[&str]) -> bool {
    let (mut i, mut j) = (0, 0);
    while i < pairs.len() && j < other.len() {
        match cmp_str(pairs[i].0, other[j]) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => return false,
        }
    }
    true
}

/// Whether two strictly sorted pair slices share no key.
#[must_use]
pub(crate) const fn pairs_disjoint_sorted<T, U>(a: &[(&str, T)], b: &[(&str, U)]) -> bool {
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match cmp_str(a[i].0, b[j].0) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => return false,
        }
    }
    true
}

/// Whether every key in strictly sorted `pairs` appears in strictly sorted `superset`.
#[must_use]
pub(crate) const fn all_pairs_in_sorted<T>(pairs: &[(&str, T)], superset: &[&str]) -> bool {
    let (mut i, mut j) = (0, 0);
    while i < pairs.len() {
        while j < superset.len() && matches!(cmp_str(superset[j], pairs[i].0), Ordering::Less) {
            j += 1;
        }
        if j == superset.len() || !str_eq(superset[j], pairs[i].0) {
            return false;
        }
        i += 1;
        j += 1;
    }
    true
}

/// Whether `pairs` has the exact same keys as `expected` in identical order.
#[must_use]
pub(crate) const fn pairs_match_sorted<T>(pairs: &[(&str, T)], expected: &[&str]) -> bool {
    if pairs.len() != expected.len() {
        return false;
    }
    let mut i = 0;
    while i < pairs.len() {
        if !str_eq(pairs[i].0, expected[i]) {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cmp_str_matches_std_on_method_name_edge_cases() {
        let pairs = [
            ("file-tracking.stage", "file.delete"),
            ("pr.refresh", "prMonitor.list"),
            ("prMonitor.list", "primitive.addCli"),
            ("agent.get", "agent.getModels"),
            ("agent.getQueue", "agent.importableSessions.list"),
            ("a.b", "a.b"),
            ("", "a"),
        ];
        for (a, b) in pairs {
            assert_eq!(cmp_str(a, b), a.cmp(b), "{a:?} vs {b:?}");
            assert_eq!(cmp_str(b, a), b.cmp(a), "{b:?} vs {a:?}");
        }
    }

    #[test]
    fn strictly_sorted_rejects_duplicates_and_swaps_and_accepts_empty() {
        assert!(is_strictly_sorted(&[]));
        assert!(is_strictly_sorted(&["a.one"]));
        assert!(is_strictly_sorted(&["a.one", "a.two", "b.one"]));
        assert!(!is_strictly_sorted(&["a.one", "a.one"]));
        assert!(!is_strictly_sorted(&["a.two", "a.one"]));
        assert!(!is_strictly_sorted(&[
            "agent.getModels",
            "agent.importableSessions.list",
            "agent.getQueue",
        ]));

        assert!(is_strictly_sorted_pairs::<u8>(&[]));
        assert!(is_strictly_sorted_pairs(&[("a.one", 1), ("b.two", 2)]));
        assert!(!is_strictly_sorted_pairs(&[("a.one", 1), ("a.one", 2)]));
        assert!(!is_strictly_sorted_pairs(&[("b.two", 1), ("a.one", 2)]));

        assert!(is_strictly_sorted_triples::<u8, &str>(&[]));
        assert!(is_strictly_sorted_triples(&[
            ("a.one", 1, "x"),
            ("b.two", 2, "y"),
        ]));
        assert!(!is_strictly_sorted_triples(&[
            ("b.two", 1, "x"),
            ("a.one", 2, "y"),
        ]));
    }

    #[test]
    fn subset_disjoint_and_partition_reject_missing_stale_and_overlapping_entries() {
        let universe = &["a.one", "b.two", "c.three", "d.four"];
        assert!(is_subset_sorted(&[], universe));
        assert!(is_subset_sorted(&["a.one", "d.four"], universe));
        assert!(!is_subset_sorted(&["a.one", "z.stale"], universe));
        assert!(!is_subset_sorted(&["a.one", "a.one"], universe));

        assert!(are_disjoint_sorted(
            &["a.one", "c.three"],
            &["b.two", "d.four"]
        ));
        assert!(are_disjoint_sorted(&[], universe));
        assert!(!are_disjoint_sorted(
            &["a.one", "c.three"],
            &["c.three", "d.four"]
        ));

        assert!(is_subset_of_three_sorted(
            universe,
            &["a.one"],
            &["b.two", "d.four"],
            &["c.three"],
        ));
        assert!(!is_subset_of_three_sorted(
            universe,
            &["a.one"],
            &["b.two"],
            &["c.three"],
        ));

        let pairs = &[("a.one", 1), ("c.three", 2)];
        assert!(all_pairs_in_sorted(pairs, universe));
        assert!(!all_pairs_in_sorted(
            &[("a.one", 1), ("z.stale", 2)],
            universe
        ));
        assert!(pairs_disjoint_from_sorted(pairs, &["b.two", "d.four"]));
        assert!(!pairs_disjoint_from_sorted(pairs, &["b.two", "c.three"]));
        assert!(pairs_disjoint_sorted(
            pairs,
            &[("b.two", "x"), ("d.four", "y")]
        ));
        assert!(!pairs_disjoint_sorted(pairs, &[("c.three", "x")]));

        assert!(pairs_match_sorted(
            &[("a.one", 1), ("b.two", 2)],
            &["a.one", "b.two"],
        ));
        assert!(!pairs_match_sorted(&[("a.one", 1)], &["a.one", "b.two"]));
        assert!(!pairs_match_sorted(
            &[("a.one", 1), ("c.three", 2)],
            &["a.one", "b.two"],
        ));
    }

    #[test]
    fn notes_and_prefix_suffix_checks() {
        assert!(all_notes_non_blank(&[("a.one", "ok")]));
        assert!(!all_notes_non_blank(&[("a.one", "   \t\n")]));
        assert!(all_triple_notes_non_blank(&[("a.one", 1, "ok")]));
        assert!(!all_triple_notes_non_blank(&[("a.one", 1, "")]));
        assert!(str_starts_with("app.session.open", "app.session."));
        assert!(!str_starts_with("app.get", "app.session."));
        assert!(str_ends_with("chat.subscribe", ".subscribe"));
        assert!(!str_ends_with("chat.unsubscribe", ".subscribe"));
        assert_eq!(
            find_sorted_pair(&[("a.one", 10), ("b.two", 20)], "b.two"),
            Some(1)
        );
        assert_eq!(
            find_sorted_pair(&[("a.one", 10), ("b.two", 20)], "c.three"),
            None
        );
        assert_eq!(
            find_sorted_triple(&[("a.one", 10, "x"), ("b.two", 20, "y")], "a.one"),
            Some(0)
        );
        assert!(contains_sorted(&["a.one", "b.two", "c.three"], "b.two"));
        assert!(!contains_sorted(&["a.one", "b.two", "c.three"], "d.four"));
    }
}
