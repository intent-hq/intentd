//! Harness-versioned rendering of the `workspace_api` text surfaces: the
//! description `tools/list` serves and the reference the system prompt
//! carries. A session's stamped harness version picks one
//! [`WorkspaceApiDocs`]; every version before 3.10 uses
//! [`WORKSPACE_API_DOCS_V1`], so their bytes never change.

use intent_core::settings_file::AgentFeaturesSettings;

use super::tools::{self, SpecialistModelOptions, WORKSPACE_API_SYSTEM_PROMPT_HEADING};

/// One bridge's captured spawn state, the input every docs version renders
/// from.
// Independent spawn-time captures, as on `WorkspaceMcpServer`.
#[expect(clippy::struct_excessive_bools)]
pub struct WorkspaceApiDocsInputs<'a> {
    pub is_chief: bool,
    /// The bridge's effective `[agentFeatures]` (sub-agent gates folded in).
    pub features: &'a AgentFeaturesSettings,
    pub model_options: &'a [SpecialistModelOptions],
    pub is_sub_agent: bool,
    pub plain_folder: bool,
    pub remote_placement_help: Option<&'a str>,
    /// The provider truncates long tool descriptions.
    pub truncating_provider: bool,
    /// Capability-gated bindings this bridge installs (`namespace.method`
    /// paths, installed only when a capability is present) that the static
    /// docs leave out. Harness 3.10 lists them in its capability map; earlier
    /// versions ignore them. No binding uses this yet.
    pub capability_methods: &'a [&'a str],
}

/// One harness version's `workspace_api` text surfaces.
pub trait WorkspaceApiDocs: Send + Sync {
    /// The `workspace_api` description `tools/list` serves.
    fn tool_description(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> String;
    /// The reference the system prompt carries, or `None` when the tool
    /// description carries everything.
    fn prompt_reference(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> Option<String>;
    /// The system-prompt section around a [`Self::prompt_reference`].
    fn prompt_section(&self, reference: &str) -> String;
    /// A `ws.help` reply as this version serves it, from the shared text.
    fn help(&self, text: String) -> String {
        text
    }
}

/// The surfaces of harness 1.0 through 3.9.
pub struct WorkspaceApiDocsV1;

/// Harness 1.0 through 3.9.
pub static WORKSPACE_API_DOCS_V1: WorkspaceApiDocsV1 = WorkspaceApiDocsV1;

impl WorkspaceApiDocsV1 {
    /// Shape a rendering for the bridge: placement text (never in a plain
    /// folder, whose remote agents could not start from a commit) and the
    /// plain-folder cut.
    fn shape(inputs: &WorkspaceApiDocsInputs<'_>, description: String) -> String {
        let description = match inputs
            .remote_placement_help
            .filter(|_| !inputs.plain_folder)
        {
            Some(help) => tools::inject_remote_placement_help(&description, help),
            None => description,
        };
        if inputs.plain_folder {
            tools::plain_folder_description(&description)
        } else {
            description
        }
    }

    /// The full description, as a non-truncating provider reads it.
    pub(crate) fn full(inputs: &WorkspaceApiDocsInputs<'_>) -> String {
        let description = tools::workspace_api_description_with_model_options(
            inputs.is_chief,
            inputs.features,
            inputs.model_options,
            inputs.is_sub_agent,
        );
        Self::shape(inputs, description.into_owned())
    }

    /// The condensed reference: every method's signature and first sentence.
    pub(crate) fn condensed(inputs: &WorkspaceApiDocsInputs<'_>) -> String {
        Self::shape(
            inputs,
            tools::condensed_workspace_api_description_for_bridge(
                inputs.is_chief,
                inputs.features,
                inputs.model_options,
                inputs.is_sub_agent,
            ),
        )
    }
}

impl WorkspaceApiDocs for WorkspaceApiDocsV1 {
    fn tool_description(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> String {
        if inputs.truncating_provider {
            let compact = tools::compact_workspace_api_description(
                inputs.is_chief,
                inputs.features,
                inputs.is_sub_agent,
            );
            if inputs.plain_folder {
                tools::plain_folder_description(&compact)
            } else {
                compact
            }
        } else {
            Self::full(inputs)
        }
    }

    fn prompt_reference(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> Option<String> {
        inputs.truncating_provider.then(|| Self::condensed(inputs))
    }

    fn prompt_section(&self, reference: &str) -> String {
        format!(
            "{WORKSPACE_API_SYSTEM_PROMPT_HEADING}\n\nThe `workspace_api` (ws.*) API reference: every method's signature with \
             a one-line summary. The MCP tool description you see is a compact index of the \
             same surface; call ws.help(\"<namespace>\") for one namespace's full docs.\n\n{reference}"
        )
    }
}

/// Harness 3.10: the compact reference (capability map, routing table, hot
/// set; see [`super::compact_reference`]). It goes in the tool description,
/// or in the system prompt for a provider that truncates tool descriptions.
pub struct WorkspaceApiDocsV3_10;

/// Harness 3.10.
pub static WORKSPACE_API_DOCS_V3_10: WorkspaceApiDocsV3_10 = WorkspaceApiDocsV3_10;

impl WorkspaceApiDocs for WorkspaceApiDocsV3_10 {
    fn tool_description(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> String {
        super::compact_reference::tool_description(inputs)
    }

    fn prompt_reference(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> Option<String> {
        super::compact_reference::prompt_reference(inputs)
    }

    fn prompt_section(&self, reference: &str) -> String {
        format!(
            "{WORKSPACE_API_SYSTEM_PROMPT_HEADING}\n\nThe `workspace_api` tool runs JavaScript against \
             this reference.\n\n{reference}"
        )
    }

    fn help(&self, text: String) -> String {
        super::compact_reference::help(text)
    }
}

/// Harness 3.21: 3.10's surfaces, with a `ws.help("note")` that no longer
/// says the spec title cannot change.
pub struct WorkspaceApiDocsV3_21;

/// Harness 3.21.
pub static WORKSPACE_API_DOCS_V3_21: WorkspaceApiDocsV3_21 = WorkspaceApiDocsV3_21;

/// The frozen `ws.note.updateMetadata` sentence 3.21 replaces.
const FIXED_SPEC_TITLE: &str = " The spec note title is always `Spec` and cannot be changed.";
const RENAMABLE_SPEC_TITLE: &str =
    " Renaming the spec (id `spec`) changes only its title; it stays the root note.";

impl WorkspaceApiDocs for WorkspaceApiDocsV3_21 {
    fn tool_description(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> String {
        WORKSPACE_API_DOCS_V3_10.tool_description(inputs)
    }

    fn prompt_reference(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> Option<String> {
        WORKSPACE_API_DOCS_V3_10.prompt_reference(inputs)
    }

    fn prompt_section(&self, reference: &str) -> String {
        WORKSPACE_API_DOCS_V3_10.prompt_section(reference)
    }

    fn help(&self, text: String) -> String {
        WORKSPACE_API_DOCS_V3_10
            .help(text)
            .replacen(FIXED_SPEC_TITLE, RENAMABLE_SPEC_TITLE, 1)
    }
}

/// Harness 3.24 adds the top-level Assistant's label helpers to its capability map.
pub struct WorkspaceApiDocsV3_24 {
    label_help: &'static str,
}

pub static WORKSPACE_API_DOCS_V3_24: WorkspaceApiDocsV3_24 = WorkspaceApiDocsV3_24 {
    label_help: tools::LABEL_HELP,
};

impl WorkspaceApiDocsV3_24 {
    pub(super) fn reference(
        &self,
        inputs: &WorkspaceApiDocsInputs<'_>,
    ) -> super::compact_reference::CompactReference {
        let extra = if inputs.is_chief && !inputs.is_sub_agent {
            self.label_help
        } else {
            ""
        };
        super::compact_reference::CompactReference::with_methods(inputs, extra)
    }
}

impl WorkspaceApiDocs for WorkspaceApiDocsV3_24 {
    fn tool_description(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> String {
        super::compact_reference::render_tool(inputs.truncating_provider, || self.reference(inputs))
    }

    fn prompt_reference(&self, inputs: &WorkspaceApiDocsInputs<'_>) -> Option<String> {
        inputs
            .truncating_provider
            .then(|| self.reference(inputs).body())
    }

    fn prompt_section(&self, reference: &str) -> String {
        WORKSPACE_API_DOCS_V3_21.prompt_section(reference)
    }

    fn help(&self, text: String) -> String {
        WORKSPACE_API_DOCS_V3_21.help(text)
    }
}

#[cfg(test)]
mod tests {
    /// 3.21's rewrite only works while the frozen text still carries the
    /// sentence it replaces.
    #[test]
    fn frozen_note_help_carries_the_sentence_3_21_replaces() {
        assert!(super::tools::WORKSPACE_API_DESCRIPTION
            .contains(&format!("content is untouched.{}", super::FIXED_SPEC_TITLE)));
    }
}
