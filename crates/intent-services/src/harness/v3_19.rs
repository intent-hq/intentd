//! Harness 3.19: 3.18 with a Developer specialist for which tasks are
//! optional. Without tasks it marks finished work with
//! `ws.workspace.setStatusMessage(message, { done: true })`, the declared
//! `Workspace.workDone` flag. Every other surface is 3.18's.

use super::{Doctrine, HarnessEntry};

static DOCTRINE: Doctrine = Doctrine {
    instructions: super::v3_18::ENTRY.doctrine.instructions,
    specialists: crate::specialists::EMBEDDED_BUNDLED_V3_19,
};

pub(crate) static ENTRY: HarnessEntry = HarnessEntry {
    version: "3.19",
    harness: super::v3_18::ENTRY.harness,
    doctrine: &DOCTRINE,
    context: super::v3_18::ENTRY.context,
    default_features: intent_core::settings_file::AgentFeaturesSettings::default,
    feature_labels: super::v1::FEATURE_LABELS,
};

#[cfg(test)]
mod tests {
    fn developer(version: &str) -> &'static str {
        super::super::resolve_entry(version)
            .doctrine
            .specialists
            .iter()
            .find_map(|(id, content)| (*id == "developer").then_some(*content))
            .expect("developer specialist")
    }

    #[test]
    fn v3_19_is_3_18_with_a_new_developer() {
        let current = super::super::resolve_entry("3.19");
        let prior = super::super::resolve_entry("3.18");
        assert_eq!(current.version, "3.19");
        assert!(std::ptr::addr_eq(current.harness, prior.harness));
        assert!(std::ptr::eq(current.context, prior.context));
        assert!(std::ptr::eq(
            current.doctrine.instructions,
            prior.doctrine.instructions
        ));
        assert_eq!((current.default_features)(), (prior.default_features)());
        assert_eq!(current.feature_labels, prior.feature_labels);
        assert!(intent_core::prompt_breakdown::harness_records_prompt_breakdown("3.19"));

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
            if *id != "developer" {
                assert_eq!(now, before, "{id} is unchanged in 3.19");
            }
        }
    }

    #[test]
    fn v3_19_developer_makes_tasks_optional() {
        let (now, before) = (developer("3.19"), developer("3.18"));
        let old_rule = "Write each unit of work in the spec as a `@@@task` block before you \
                        start it, also when you do the work yourself.";
        assert!(before.contains(old_rule));
        assert!(!now.contains(old_rule));
        assert!(now.contains("Tasks are optional."));
        assert!(now.contains("ws.task.updateNoteStatus"));
        assert!(now.contains("ws.workspace.setStatusMessage(message, { done: true })"));
        assert!(now.contains("ws.agent.reportBlocker"));

        let (meta_now, _) = crate::specialists::parse_frontmatter(now);
        let (meta_before, _) = crate::specialists::parse_frontmatter(before);
        assert_eq!(meta_now, meta_before);
    }
}
