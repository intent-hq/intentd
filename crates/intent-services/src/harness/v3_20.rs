//! Harness 3.20: 3.19 with one common-layer addition. `## Link other agents`
//! teaches agents to link other agents by name
//! (`[Agent Name](intent://local/<workspaceId>/agent/<agentId>)` or the
//! returned `markdownLink`) instead of writing bare agent IDs. Sessions
//! stamped 3.19 and older keep the previous `common.md`.

use super::{Doctrine, HarnessEntry};

static DOCTRINE: Doctrine = Doctrine {
    instructions: &crate::instructions::V3_20,
    specialists: super::v3_19::ENTRY.doctrine.specialists,
};

pub(crate) static ENTRY: HarnessEntry = HarnessEntry {
    version: "3.20",
    harness: super::v3_19::ENTRY.harness,
    doctrine: &DOCTRINE,
    context: super::v3_19::ENTRY.context,
    default_features: intent_core::settings_file::AgentFeaturesSettings::default,
    feature_labels: super::v1::FEATURE_LABELS,
};

#[cfg(test)]
mod tests {
    use intent_core::settings_file::AgentFeaturesSettings;

    use crate::instructions::{get_instruction_with_common_in, V3_13, V3_20};

    #[test]
    fn v3_20_is_3_19_with_link_other_agents_guidance() {
        let current = super::super::resolve_entry("3.20");
        let prior = super::super::resolve_entry("3.19");
        assert_eq!(current.version, "3.20");
        assert!(std::ptr::addr_eq(current.harness, prior.harness));
        assert!(std::ptr::eq(current.context, prior.context));
        assert_eq!(current.doctrine.specialists, prior.doctrine.specialists);
        assert_eq!((current.default_features)(), (prior.default_features)());
        assert_eq!(current.feature_labels, prior.feature_labels);
        assert!(intent_core::prompt_breakdown::harness_records_prompt_breakdown("3.20"));
        assert_eq!(V3_20.workspace, V3_13.workspace);
        assert_eq!(V3_20.chat, V3_13.chat);

        assert!(!V3_13.common.contains("## Link other agents"));
        assert!(V3_20.common.contains("## Link other agents"));
        assert!(V3_20
            .common
            .contains("[Agent Name](intent://local/<workspaceId>/agent/<agentId>)"));
        assert!(V3_20.common.contains("`markdownLink`"));

        let split = |body: &'static str, marker: &str| {
            let start = body.find(marker).expect("start marker");
            let end = body.find("## Show media\n").expect("next section");
            (&body[..start], &body[end..])
        };
        assert_eq!(
            split(V3_20.common, "## Link other agents\n"),
            split(V3_13.common, "## Show media\n")
        );

        let defaults = AgentFeaturesSettings::default();
        let plain = get_instruction_with_common_in(&V3_20, "interactive", &defaults, true, false);
        assert!(!plain.contains("## Link other workspaces"));
        assert!(plain.contains("## Link other agents"));
    }
}
