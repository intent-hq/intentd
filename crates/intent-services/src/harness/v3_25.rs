//! Harness 3.25: a delegated or background agent's prompt leaves out the
//! guidance only a lead agent needs: the user-chat formatting and link
//! sections, the workspace title and status message, and the Overview block in
//! the user's rules. Lead agents keep 3.24's prompt, and sessions stamped 3.24
//! and older keep theirs.

use super::{Doctrine, HarnessEntry};

static DOCTRINE: Doctrine = Doctrine {
    instructions: &crate::instructions::V3_25,
    specialists: super::v3_24::ENTRY.doctrine.specialists,
};

pub(crate) static ENTRY: HarnessEntry = HarnessEntry {
    version: "3.25",
    harness: super::v3_24::ENTRY.harness,
    doctrine: &DOCTRINE,
    context: super::v3_24::ENTRY.context,
    default_features: intent_core::settings_file::AgentFeaturesSettings::default,
    feature_labels: super::v1::FEATURE_LABELS,
};

#[cfg(test)]
mod tests {
    use crate::instructions::{get_instruction_with_common_in, V3_22, V3_25};

    #[test]
    fn v3_25_trims_only_delegated_prompts() {
        let current = super::super::resolve_entry("3.25");
        let prior = super::super::resolve_entry("3.24");
        assert_eq!(current.version, "3.25");
        assert!(std::ptr::addr_eq(current.harness, prior.harness));
        assert!(std::ptr::eq(current.context, prior.context));
        assert_eq!(current.doctrine.specialists, prior.doctrine.specialists);
        assert_eq!((current.default_features)(), (prior.default_features)());
        assert_eq!(current.feature_labels, prior.feature_labels);
        assert!(intent_core::prompt_breakdown::harness_records_prompt_breakdown("3.25"));

        let features = (current.default_features)();
        let prompt = |set, delegated| {
            get_instruction_with_common_in(set, "interactive", &features, false, delegated)
        };
        assert_eq!(prompt(&V3_25, false), prompt(&V3_22, false));
        assert_eq!(prompt(&V3_22, true), prompt(&V3_22, false));
        let worker = prompt(&V3_25, true);
        let omitted = V3_25
            .delegated
            .expect("delegated doctrine")
            .omitted_sections;
        for heading in omitted {
            let heading = format!("## {heading}\n");
            assert!(prompt(&V3_25, false).contains(&heading), "{heading}");
            assert!(!worker.contains(&heading), "{heading}");
        }
        for kept in [
            "## Delegating Tasks",
            "## GitHub & Git Operations",
            "## Raising Attention",
            "## Working for another agent",
            "# Space",
            "## Creating Tasks",
            "## Agent Collaboration",
        ] {
            assert!(worker.contains(kept), "{kept}");
        }
    }
}
