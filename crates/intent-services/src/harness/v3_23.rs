//! Harness 3.23: 3.22 with a PR Reviewer that ends its review with a GitHub
//! verdict: it approves a PR with no high-confidence issues, requests changes
//! for a 🔴 issue, and comments otherwise. Every other surface is 3.22's.

use super::{Doctrine, HarnessEntry};

static DOCTRINE: Doctrine = Doctrine {
    instructions: super::v3_22::ENTRY.doctrine.instructions,
    specialists: crate::specialists::EMBEDDED_BUNDLED_V3_23,
};

pub(crate) static ENTRY: HarnessEntry = HarnessEntry {
    version: "3.23",
    harness: super::v3_22::ENTRY.harness,
    doctrine: &DOCTRINE,
    context: super::v3_22::ENTRY.context,
    default_features: intent_core::settings_file::AgentFeaturesSettings::default,
    feature_labels: super::v1::FEATURE_LABELS,
};

#[cfg(test)]
mod tests {
    use crate::specialists::{SpecialistsService, EMBEDDED_BUNDLED_V3_23};

    fn reviewer(version: &str) -> &'static str {
        super::super::resolve_entry(version)
            .doctrine
            .specialists
            .iter()
            .find_map(|(id, content)| (*id == "pr-reviewer").then_some(*content))
            .expect("pr-reviewer specialist")
    }

    #[test]
    fn v3_23_is_3_22_with_a_new_pr_reviewer() {
        let current = super::super::resolve_entry("3.23");
        let prior = super::super::resolve_entry("3.22");
        assert_eq!(current.version, "3.23");
        assert!(std::ptr::addr_eq(current.harness, prior.harness));
        assert!(std::ptr::eq(current.context, prior.context));
        assert!(std::ptr::eq(
            current.doctrine.instructions,
            prior.doctrine.instructions
        ));
        assert_eq!((current.default_features)(), (prior.default_features)());
        assert_eq!(current.feature_labels, prior.feature_labels);
        assert!(intent_core::prompt_breakdown::harness_records_prompt_breakdown("3.23"));

        let ids = |bundle: &[(&'static str, &'static str)]| -> Vec<&'static str> {
            bundle.iter().map(|(id, _)| *id).collect()
        };
        assert_eq!(
            ids(current.doctrine.specialists),
            ids(prior.doctrine.specialists)
        );
        for ((id, now), (_, before)) in current
            .doctrine
            .specialists
            .iter()
            .zip(prior.doctrine.specialists)
        {
            if *id != "pr-reviewer" {
                assert_eq!(now, before, "{id} is unchanged in 3.23");
            }
        }
    }

    #[test]
    fn v3_23_pr_reviewer_submits_a_github_verdict() {
        let (now, before) = (reviewer("3.23"), reviewer("3.22"));
        assert!(!before.contains("gh pr review"));
        for verdict in ["--approve", "--request-changes", "--comment"] {
            assert!(now.contains(verdict), "{verdict}");
        }
        assert!(now.contains("never merge"));

        let (meta_now, _) = crate::specialists::parse_frontmatter(now);
        let (meta_before, _) = crate::specialists::parse_frontmatter(before);
        assert_eq!(meta_now, meta_before);
    }

    #[test]
    fn v3_23_plain_folder_reviewer_has_no_github_verdict() {
        let dir = tempfile::tempdir().unwrap();
        let svc = SpecialistsService::new(
            Some(dir.path().to_path_buf()),
            Some(dir.path().join("bundle")),
            intent_core::CatalogScope::HostLocal,
        )
        .with_embedded(EMBEDDED_BUNDLED_V3_23);
        let (git, _, _) = svc.resolve_prompt_injection("pr-reviewer", None).unwrap();
        let (plain, name, _) = svc
            .resolve_prompt_injection_in("pr-reviewer", None, true)
            .unwrap();
        let (git, plain) = (git.unwrap(), plain.unwrap());
        assert!(git.contains("# GitHub Review"));
        assert_eq!(name, "Reviewer");
        for gone in ["GitHub", "gh pr review", "approve the PR", "pull request"] {
            assert!(!plain.contains(gone), "{gone} in:\n{plain}");
        }
        assert!(plain.contains("# Comment Guidelines"));
        assert!(plain.contains("If no issues found, write \"✅ Approved\" with no task notes."));
    }
}
