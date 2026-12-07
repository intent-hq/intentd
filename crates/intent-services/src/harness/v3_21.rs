//! Harness 3.21: 3.20 with a corrected `ws.help("note")` line. The spec note
//! can be renamed (its id stays `spec`), so `ws.note.updateMetadata` no
//! longer says the spec title is always `Spec`. Every other surface stays
//! 3.20's; sessions stamped 3.20 and older keep the old help text.

use super::{ContextSurfaces, HarnessEntry};

static CONTEXT: ContextSurfaces = ContextSurfaces {
    workspace_api: &intent_acp::WORKSPACE_API_DOCS_V3_21,
    repo_rules: super::v3_20::ENTRY.context.repo_rules,
    repo_rules_reads_executor: super::v3_20::ENTRY.context.repo_rules_reads_executor,
    skills_block: super::v3_20::ENTRY.context.skills_block,
    hidden_skills: super::v3_20::ENTRY.context.hidden_skills,
    placement_help: super::v3_20::ENTRY.context.placement_help,
    placement_reference: super::v3_20::ENTRY.context.placement_reference,
};

pub(crate) static ENTRY: HarnessEntry = HarnessEntry {
    version: "3.21",
    harness: super::v3_20::ENTRY.harness,
    doctrine: super::v3_20::ENTRY.doctrine,
    context: &CONTEXT,
    default_features: intent_core::settings_file::AgentFeaturesSettings::default,
    feature_labels: super::v1::FEATURE_LABELS,
};

#[cfg(test)]
mod tests {
    const OLD_LINE: &str = "  ws.note.updateMetadata(id, { title?, tags? }) → { ... }  // Safest way to change only title/tags; content is untouched. The spec note title is always `Spec` and cannot be changed.";

    /// Pin what 3.21 keeps from 3.20: everything but the `ws.help` text.
    /// `session_surface_goldens::v3_21_workspace_api_surfaces_match_3_20`
    /// pins the unchanged tool description and system-prompt reference.
    #[test]
    fn v3_21_is_3_20_with_renamable_spec_help() {
        let current = super::super::resolve_entry("3.21");
        let prior = super::super::resolve_entry("3.20");
        assert_eq!(current.version, "3.21");
        assert!(std::ptr::addr_eq(current.harness, prior.harness));
        assert!(std::ptr::eq(current.doctrine, prior.doctrine));
        assert_eq!((current.default_features)(), (prior.default_features)());
        assert_eq!(current.feature_labels, prior.feature_labels);
        assert!(intent_core::prompt_breakdown::harness_records_prompt_breakdown("3.21"));
        let (now, before) = (current.context, prior.context);
        assert_eq!(now.repo_rules as usize, before.repo_rules as usize);
        assert_eq!(
            now.repo_rules_reads_executor,
            before.repo_rules_reads_executor
        );
        assert_eq!(now.skills_block as usize, before.skills_block as usize);
        assert_eq!(now.hidden_skills as usize, before.hidden_skills as usize);
        assert_eq!(now.placement_help as usize, before.placement_help as usize);
        assert_eq!(
            now.placement_reference as usize,
            before.placement_reference as usize
        );
        assert_eq!(
            now.workspace_api.prompt_section("REF"),
            before.workspace_api.prompt_section("REF")
        );

        let help = format!("Notes:\n{OLD_LINE}\n  ws.note.delete(id) → {{ ... }}");
        assert_eq!(before.workspace_api.help(help.clone()), help);
        let new = now.workspace_api.help(help.clone());
        assert!(!new.contains("always `Spec`"), "{new}");
        assert!(
            new.contains("Renaming the spec (id `spec`) changes only its title"),
            "{new}"
        );
        assert!(new.starts_with("Notes:\n  ws.note.updateMetadata(id, { title?, tags? })"));
        assert!(new.ends_with("\n  ws.note.delete(id) → { ... }"));
    }
}
