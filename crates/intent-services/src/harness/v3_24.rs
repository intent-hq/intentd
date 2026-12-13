//! Harness 3.24 lists the Assistant's workspace label helpers in the capability map.

use super::{ContextSurfaces, HarnessEntry};

static CONTEXT: ContextSurfaces = ContextSurfaces {
    workspace_api: &intent_acp::WORKSPACE_API_DOCS_V3_24,
    ..*super::v3_23::ENTRY.context
};

pub(crate) static ENTRY: HarnessEntry = HarnessEntry {
    version: "3.24",
    harness: super::v3_23::ENTRY.harness,
    doctrine: super::v3_23::ENTRY.doctrine,
    context: &CONTEXT,
    default_features: intent_core::settings_file::AgentFeaturesSettings::default,
    feature_labels: super::v1::FEATURE_LABELS,
};

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn v3_24_uses_the_assistant_label_map() {
        use crate::session_surface_goldens::{fixture, workspace_api_surfaces_for};
        let current = super::super::resolve_entry("3.24");
        let prior = super::super::resolve_entry("3.23");
        assert_eq!(current.version, "3.24");
        assert!(std::ptr::addr_eq(current.harness, prior.harness));
        assert!(std::ptr::eq(current.doctrine, prior.doctrine));
        let (_db, _dir, services, session) = fixture().await;
        for provider in intent_providers::config::ACP_PROVIDERS {
            let surfaces =
                |version| workspace_api_surfaces_for(&services, &session, version, provider);
            let (tool, prompt) = surfaces(current.version);
            let (old_tool, old_prompt) = surfaces(prior.version);
            for name in ["workspaces.listLabels", "workspaces.setLabel"] {
                assert!(!old_tool.contains(name) && !old_prompt.contains(name));
                assert_eq!(tool.contains(name), !provider.truncates_tool_descriptions);
                assert_eq!(prompt.contains(name), provider.truncates_tool_descriptions);
            }
        }
        assert_eq!((current.default_features)(), (prior.default_features)());
        assert_eq!(current.feature_labels, prior.feature_labels);
        assert!(intent_core::prompt_breakdown::harness_records_prompt_breakdown("3.24"));
    }
}
