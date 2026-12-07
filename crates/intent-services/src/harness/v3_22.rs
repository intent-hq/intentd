//! Harness 3.22: 3.21 with one common-layer sentence under "Delegating
//! Tasks": pass `isolated: true` when parallel sub-agents would collide,
//! instead of making worktrees by hand (methods/nodes.md "Isolated
//! sub-agents"). The refusal and per-task details live in `ws.help("agent")`.
//! Sessions stamped 3.21 and older keep the previous `common.md`.

use super::{Doctrine, HarnessEntry};

static DOCTRINE: Doctrine = Doctrine {
    instructions: &crate::instructions::V3_22,
    specialists: super::v3_21::ENTRY.doctrine.specialists,
};

pub(crate) static ENTRY: HarnessEntry = HarnessEntry {
    version: "3.22",
    harness: super::v3_21::ENTRY.harness,
    doctrine: &DOCTRINE,
    context: super::v3_21::ENTRY.context,
    default_features: intent_core::settings_file::AgentFeaturesSettings::default,
    feature_labels: super::v1::FEATURE_LABELS,
};

#[cfg(test)]
mod tests {
    use crate::instructions::{V3_20, V3_22};

    #[test]
    fn v3_22_is_3_21_with_isolated_sub_agent_guidance() {
        let current = super::super::resolve_entry("3.22");
        let prior = super::super::resolve_entry("3.21");
        assert_eq!(current.version, "3.22");
        assert!(std::ptr::addr_eq(current.harness, prior.harness));
        assert!(std::ptr::eq(current.context, prior.context));
        assert_eq!(current.doctrine.specialists, prior.doctrine.specialists);
        assert_eq!((current.default_features)(), (prior.default_features)());
        assert_eq!(current.feature_labels, prior.feature_labels);
        assert!(intent_core::prompt_breakdown::harness_records_prompt_breakdown("3.22"));
        assert_eq!(V3_22.workspace, V3_20.workspace);
        assert_eq!(V3_22.chat, V3_20.chat);

        let sentence = "Sub-agents share your checkout: when parallel ones would collide on \
                        files, builds or ports, pass `isolated: true` instead of making \
                        worktrees.\n\n";
        assert!(!V3_20.common.contains("`isolated: true`"));
        let start = V3_22.common.find(sentence).expect("isolation sentence");
        assert!(
            V3_22.common[start + sentence.len()..].starts_with("Keep delegated tasks visible"),
            "the sentence closes the delegation guidance"
        );
        let end = start + sentence.len();
        let without = format!("{}{}", &V3_22.common[..start], &V3_22.common[end..]);
        assert_eq!(without, V3_20.common);
    }
}
