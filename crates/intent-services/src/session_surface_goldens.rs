//! Old sessions keep their context surfaces (harness gating M0). For every
//! provider in the registry, a session stamped 3.8 or 3.9 and respawned on
//! this build gets a byte-identical `workspace_api` tool description and
//! system prompt. Each row pins the bytes (length + SHA-256) of five
//! variants joined: top-level, sub-agent, chief, top-level with remote
//! placement text, and a plain folder with placement text (dropped there).
//!
//! Refresh every table here (together with context ceilings and the condensed
//! budget) after an additive bound `ws.*` command or all-version fix with
//! `make update-surface-goldens` (low-level:
//! `INTENTD_UPDATE_GOLDENS=1 make test-select E='test(session_surface_goldens)'`).

use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;

use intent_acp::WorkspaceMcpServer;
use intent_core::settings_file::AgentFeaturesSettings;
use intent_core::{AgentId, AgentSession, WorkspaceApi, WorkspaceId};
use intent_providers::ProviderConfig;
use sha2::{Digest, Sha256};

use crate::session_surfaces::SessionSurfaces;
use crate::test_support::golden_rows::{self, Field};
use crate::test_support::goldens::{seed_agent, setup};
use crate::Services;

/// Harness versions whose surfaces must never change.
const FROZEN_VERSIONS: &[&str] = &["3.8", "3.9"];

/// `(provider, tool description bytes, SHA-256, system prompt bytes, SHA-256)`.
const FROZEN_SURFACES: &[(&str, usize, &str, usize, &str)] = &[
    (
        "auggie",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        128_974,
        "3be56f884e8dc53da498b2102df92fee20ff338d483dc0aa58775d975abe7260",
    ),
    (
        "claude-code",
        9_482,
        "07435148c32b3875b75eed915eea47034e5e6cb3aff07e2a880bb135389ce81f",
        261_761,
        "666fa78b0176adad2a3981c274fdaf391de424337103e717f692476b0c1da6cf",
    ),
    (
        "codex",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        128_974,
        "3be56f884e8dc53da498b2102df92fee20ff338d483dc0aa58775d975abe7260",
    ),
    (
        "cortex",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        128_974,
        "3be56f884e8dc53da498b2102df92fee20ff338d483dc0aa58775d975abe7260",
    ),
    (
        "opencode",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        128_974,
        "3be56f884e8dc53da498b2102df92fee20ff338d483dc0aa58775d975abe7260",
    ),
    (
        "unsloth",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        128_974,
        "3be56f884e8dc53da498b2102df92fee20ff338d483dc0aa58775d975abe7260",
    ),
    (
        "pi",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        128_974,
        "3be56f884e8dc53da498b2102df92fee20ff338d483dc0aa58775d975abe7260",
    ),
    (
        "droid",
        9_482,
        "07435148c32b3875b75eed915eea47034e5e6cb3aff07e2a880bb135389ce81f",
        261_761,
        "666fa78b0176adad2a3981c274fdaf391de424337103e717f692476b0c1da6cf",
    ),
    (
        "grok",
        9_482,
        "07435148c32b3875b75eed915eea47034e5e6cb3aff07e2a880bb135389ce81f",
        261_761,
        "666fa78b0176adad2a3981c274fdaf391de424337103e717f692476b0c1da6cf",
    ),
    (
        "antigravity",
        9_482,
        "07435148c32b3875b75eed915eea47034e5e6cb3aff07e2a880bb135389ce81f",
        263_576,
        "9541877ade004e8a527e4a5a4f7adf00c2a443768bcab125ebf0e9cdd05b57a3",
    ),
    (
        "cursor",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        130_114,
        "2e7868723a5544341290046f8504542d492821902f0ac2bf4b63e011e58eb700",
    ),
    (
        "dsh",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        128_974,
        "3be56f884e8dc53da498b2102df92fee20ff338d483dc0aa58775d975abe7260",
    ),
    (
        "mock",
        501_450,
        "c5c3837837d2f7f4e7f06e7c8292475709864b19c158988a06fbf401cdae0925",
        128_974,
        "3be56f884e8dc53da498b2102df92fee20ff338d483dc0aa58775d975abe7260",
    ),
];

const RULES: &str = "# Repo rules\n\nKeep changes small.\n";
const PLACEMENT: &str = "Remote placement (experimental): fixture machine list.\n";
const SEPARATOR: &str = "\n\u{0}\n";

const SOURCE: &str = "src/session_surface_goldens.rs";
const UPDATE_COMMAND: &str = "make update-surface-goldens";

type Row<'a> = (&'a str, usize, &'a str, usize, &'a str);

fn table_source<'a>(rows: impl IntoIterator<Item = Row<'a>>) -> String {
    golden_rows::rows_source(rows.into_iter().map(|row| {
        vec![
            Field::Str(row.0),
            Field::Count(row.1),
            Field::Str(row.2),
            Field::Count(row.3),
            Field::Str(row.4),
        ]
    }))
}

/// Compares `actual` with `table`, or rewrites `table` under
/// `INTENTD_UPDATE_GOLDENS=1`. On a difference, returns what differs: the
/// ids whose row is missing or changed and the ids of stale rows, or else
/// the row order (the table follows the provider registry) or a duplicate.
fn check_table(
    name: &str,
    table: &[Row<'static>],
    actual: &[(&str, usize, String, usize, String)],
) -> Option<String> {
    let actual: Vec<Row> = actual
        .iter()
        .map(|row| (row.0, row.1, row.2.as_str(), row.3, row.4.as_str()))
        .collect();
    let body = table_source(actual.iter().copied());
    if golden_rows::updating() {
        golden_rows::rewrite_table(SOURCE, name, &body);
        return None;
    }
    if body == table_source(table.iter().copied()) {
        return None;
    }
    let changed: Vec<&str> = actual
        .iter()
        .filter(|row| table.iter().find(|r| r.0 == row.0) != Some(*row))
        .map(|row| row.0)
        .collect();
    let stale: Vec<&str> = table
        .iter()
        .filter(|row| actual.iter().all(|r| r.0 != row.0))
        .map(|row| row.0)
        .collect();
    let what = if changed.is_empty() && stale.is_empty() {
        "rows out of provider order, or duplicated".to_owned()
    } else {
        format!("changed rows {changed:?}, stale rows {stale:?}")
    };
    // The measured table, so a deliberate change can be pasted from a CI
    // log without a local test run.
    Some(format!("{what}; measured {name} table:\n{body}\n"))
}

fn sha256_hex(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// The features of a session created before secret requests turned on by
/// default: its snapshot has no `secretRequests` key, which reads as off.
fn frozen_session_features() -> AgentFeaturesSettings {
    AgentFeaturesSettings {
        secret_requests: false,
        ..AgentFeaturesSettings::default()
    }
}

/// One variant's `(tool description, system prompt)`, built the way a spawn
/// builds them for `session` on `provider`.
pub(crate) async fn variant(
    services: &Services,
    workspace_path: &Path,
    session: &AgentSession,
    provider: &ProviderConfig,
    placement: Option<&str>,
    plain_folder: bool,
) -> (String, String) {
    let is_sub_agent = session.parent_agent_id.is_some();
    let features = frozen_session_features();
    let surfaces = SessionSurfaces::new(session, provider);
    let api: Arc<dyn WorkspaceApi> = Arc::new(services.clone());
    let server = surfaces.configure(
        WorkspaceMcpServer::for_agent_type(api, session.workspace_id.clone(), "interactive")
            .with_agent_features(features.clone())
            .with_sub_agent(is_sub_agent)
            .with_remote_placement_help(placement.map(str::to_owned))
            .with_plain_folder(plain_folder),
    );
    let docs = server.workspace_api_prompt_reference();
    let prompt = crate::rules::assemble_system_prompt(
        services.store(),
        Some(workspace_path),
        "interactive",
        None,
        is_sub_agent,
        false,
        false,
        &features,
        None,
        Some(session),
        docs.as_deref(),
    )
    .await
    .expect("assembled prompt");
    (
        server.workspace_api_tool_description(),
        crate::rules::with_provider_prompt_note(prompt, provider),
    )
}

/// The `workspace_api` tool description and system-prompt reference of
/// every variant for `provider` with the session stamped `version`, joined:
/// `(tool descriptions, references)`. Unlike [`surfaces_for`], it leaves
/// out the rest of the prompt, which other surfaces own.
pub(crate) fn workspace_api_surfaces_for(
    services: &Services,
    base: &AgentSession,
    version: &str,
    provider: &ProviderConfig,
) -> (String, String) {
    let mut top = base.clone();
    top.harness_version = version.to_owned();
    let mut sub = top.clone();
    sub.parent_agent_id = Some(AgentId::from("agent-parent"));
    let mut chief = top.clone();
    chief.workspace_id = WorkspaceId::chief();
    let mut tools = Vec::new();
    let mut references = Vec::new();
    for (session, placement, plain_folder) in [
        (&top, None, false),
        (&sub, None, false),
        (&chief, None, false),
        (&top, Some(PLACEMENT), false),
        (&top, Some(PLACEMENT), true),
    ] {
        let surfaces = SessionSurfaces::new(session, provider);
        let api: Arc<dyn WorkspaceApi> = Arc::new(services.clone());
        let server = surfaces.configure(
            WorkspaceMcpServer::for_agent_type(api, session.workspace_id.clone(), "interactive")
                .with_agent_features(frozen_session_features())
                .with_sub_agent(session.parent_agent_id.is_some())
                .with_remote_placement_help(placement.map(str::to_owned))
                .with_plain_folder(plain_folder),
        );
        tools.push(server.workspace_api_tool_description());
        references.push(server.workspace_api_prompt_reference().unwrap_or_default());
    }
    (tools.join(SEPARATOR), references.join(SEPARATOR))
}

/// `(provider, tool description bytes, SHA-256, reference bytes, SHA-256)`
/// of harness 3.10's `workspace_api` surfaces.
const V3_10_WORKSPACE_API: &[(&str, usize, &str, usize, &str)] = &[
    (
        "auggie",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
    (
        "claude-code",
        4_682,
        "7e0084a973e2675cb00e155af601296de3a1ac373611d5a9b8a7b77146f9a643",
        52_620,
        "28ff75c62cd63e0fb9cc1a8da8a0a3e6232d1088c28a10ccad1215cba543db52",
    ),
    (
        "codex",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
    (
        "cortex",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
    (
        "opencode",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
    (
        "unsloth",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
    (
        "pi",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
    (
        "droid",
        4_682,
        "7e0084a973e2675cb00e155af601296de3a1ac373611d5a9b8a7b77146f9a643",
        52_620,
        "28ff75c62cd63e0fb9cc1a8da8a0a3e6232d1088c28a10ccad1215cba543db52",
    ),
    (
        "grok",
        4_682,
        "7e0084a973e2675cb00e155af601296de3a1ac373611d5a9b8a7b77146f9a643",
        52_620,
        "28ff75c62cd63e0fb9cc1a8da8a0a3e6232d1088c28a10ccad1215cba543db52",
    ),
    (
        "antigravity",
        4_682,
        "7e0084a973e2675cb00e155af601296de3a1ac373611d5a9b8a7b77146f9a643",
        52_620,
        "28ff75c62cd63e0fb9cc1a8da8a0a3e6232d1088c28a10ccad1215cba543db52",
    ),
    (
        "cursor",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
    (
        "dsh",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
    (
        "mock",
        56_390,
        "6ce2b188388b93337380dfbbe017db729031da78c58a5264d88bfefe8a366e11",
        12,
        "f7d22e953339e7f028ddc4032d85b654a7f5318c291240414f24c4ac1bc147d4",
    ),
];

/// Harness 3.10's compact `workspace_api` surfaces, per provider: the whole
/// reference in the tool description, or in the system prompt for a
/// provider that truncates tool descriptions.
#[tokio::test]
async fn v3_10_workspace_api_surfaces() {
    let (_db, _dir, services, session) = fixture().await;
    let mut actual = Vec::new();
    for provider in intent_providers::config::ACP_PROVIDERS {
        let (tool, reference) = workspace_api_surfaces_for(&services, &session, "3.10", provider);
        assert_eq!(
            reference.replace(SEPARATOR, "").is_empty(),
            !provider.truncates_tool_descriptions,
            "{}: the reference lives in exactly one place",
            provider.id
        );
        actual.push((
            provider.id,
            tool.len(),
            sha256_hex(&tool),
            reference.len(),
            sha256_hex(&reference),
        ));
    }
    if let Some(diff) = check_table("V3_10_WORKSPACE_API", V3_10_WORKSPACE_API, &actual) {
        panic!(
            "harness 3.10 workspace_api surfaces differ ({diff}). \
             3.12+ reuses these surfaces, so live sessions carry this text. \
             Wording/behavior changes to existing commands go in a new harness version \
             (`make new-harness-version`); additive bound ws.* commands or all-session \
             fixes refresh all surface goldens and budgets with:\n\
             {UPDATE_COMMAND}"
        );
    }
}

/// Harness 3.21 changes only `ws.help("note")`: its tool description and
/// system-prompt reference are 3.20's bytes for every provider.
#[tokio::test]
async fn v3_21_workspace_api_surfaces_match_3_20() {
    let (_db, _dir, services, session) = fixture().await;
    for provider in intent_providers::config::ACP_PROVIDERS {
        assert_eq!(
            workspace_api_surfaces_for(&services, &session, "3.21", provider),
            workspace_api_surfaces_for(&services, &session, "3.20", provider),
            "{}",
            provider.id
        );
    }
}

/// Every variant's surfaces for `provider` with the session stamped
/// `version`, joined: `(tool descriptions, system prompts)`.
pub(crate) async fn surfaces_for(
    services: &Services,
    workspace_path: &Path,
    base: &AgentSession,
    version: &str,
    provider: &ProviderConfig,
) -> (String, String) {
    let mut top = base.clone();
    top.harness_version = version.to_owned();
    let mut sub = top.clone();
    sub.parent_agent_id = Some(AgentId::from("agent-parent"));
    let mut chief = top.clone();
    chief.workspace_id = WorkspaceId::chief();
    let mut tools = Vec::new();
    let mut prompts = Vec::new();
    for (session, placement, plain_folder) in [
        (&top, None, false),
        (&sub, None, false),
        (&chief, None, false),
        (&top, Some(PLACEMENT), false),
        (&top, Some(PLACEMENT), true),
    ] {
        let (tool, prompt) = variant(
            services,
            workspace_path,
            session,
            provider,
            placement,
            plain_folder,
        )
        .await;
        tools.push(tool);
        prompts.push(prompt);
    }
    // The rule file's source is its absolute path, which differs per run.
    let path = workspace_path.to_string_lossy();
    (
        tools.join(SEPARATOR),
        prompts
            .join(SEPARATOR)
            .replace(path.as_ref(), "<workspace>"),
    )
}

/// A seeded session and a workspace folder holding an `AGENTS.md`.
pub(crate) async fn fixture() -> (
    crate::test_support::goldens::TempDb,
    tempfile::TempDir,
    Services,
    AgentSession,
) {
    let (db, services, ws) = setup().await;
    let id = AgentId::from("agent-surfaces");
    seed_agent(&services, &ws, &id).await;
    let session = services
        .store()
        .get_agent_session_with_transcript(&id)
        .await
        .expect("seeded session");
    let dir = crate::test_support::test_tempdir("session-surfaces-");
    std::fs::write(dir.path().join("AGENTS.md"), RULES).expect("write AGENTS.md");
    (db, dir, services, session)
}

#[tokio::test]
async fn frozen_sessions_keep_tool_description_and_system_prompt() {
    let (_db, dir, services, session) = fixture().await;
    let mut actual = Vec::new();
    for provider in intent_providers::config::ACP_PROVIDERS {
        let mut rows = Vec::new();
        for version in FROZEN_VERSIONS {
            let (tool, prompt) =
                surfaces_for(&services, dir.path(), &session, version, provider).await;
            rows.push((
                tool.len(),
                sha256_hex(&tool),
                prompt.len(),
                sha256_hex(&prompt),
            ));
        }
        assert!(
            rows.windows(2).all(|pair| pair[0] == pair[1]),
            "{}: frozen versions disagree",
            provider.id
        );
        let (tool_len, tool_sha, prompt_len, prompt_sha) = rows.remove(0);
        actual.push((provider.id, tool_len, tool_sha, prompt_len, prompt_sha));
    }
    if let Some(diff) = check_table("FROZEN_SURFACES", FROZEN_SURFACES, &actual) {
        panic!(
            "frozen surfaces differ ({diff}). A new provider adds its row. \
             Wording/behavior changes to existing commands go in a new harness version \
             (`make new-harness-version`); additive bound ws.* commands or all-session \
             fixes refresh all surface goldens and budgets with:\n{UPDATE_COMMAND}"
        );
    }
}

/// The update command rewrites the tables in rustfmt's layout: rebuilding
/// each table from its own rows leaves this file byte-identical. An update
/// run rewrites the file under the compiled tables, so it skips this check.
#[test]
fn tables_regenerate_in_rustfmt_layout() {
    if golden_rows::updating() {
        return;
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(SOURCE);
    let source = std::fs::read_to_string(path).expect("read this file");
    for (name, table) in [
        ("FROZEN_SURFACES", FROZEN_SURFACES),
        ("V3_10_WORKSPACE_API", V3_10_WORKSPACE_API),
    ] {
        let body = table_source(table.iter().copied());
        assert_eq!(
            golden_rows::splice_table(&source, name, &body),
            source,
            "{name}"
        );
    }
}

/// The frozen versions keep the original builders for the surfaces the
/// prompt fixture above does not reach (skills, placement), whose bytes
/// `v1_goldens` and the machine-selection tests pin.
#[test]
fn frozen_sessions_keep_the_original_builders() {
    for version in FROZEN_VERSIONS {
        let context = crate::harness::resolve_entry(version).context;
        assert!(
            std::ptr::eq(context, &raw const crate::harness::CONTEXT_V1),
            "{version}"
        );
    }
    let context = &crate::harness::CONTEXT_V1;
    let skills = [crate::skills::SkillMetadata {
        name: "pdf".into(),
        description: "Read & write <PDF> files.".into(),
        location: "/skills/pdf/SKILL.md".into(),
        resource_directory: Some("/skills/pdf".into()),
        scope: "user".into(),
        allowed_tools: None,
        compatibility: None,
        mcp_servers: Vec::new(),
        origin: crate::skills::SkillOrigin::User,
    }];
    assert_eq!(
        (context.skills_block)(&crate::harness::SkillsBlockInputs {
            skills: &skills,
            environment: &crate::skill_catalog::SkillEnvironment::new(
                "codex",
                None,
                intent_core::CatalogScope::HostLocal,
            ),
        }),
        crate::skills::build_skills_catalog(&skills)
    );
    for renderer in [context.placement_help, context.placement_reference] {
        assert!(std::ptr::fn_addr_eq(
            renderer,
            intent_core::machine_selection::exposed_machines_help
                as intent_core::machine_selection::PlacementHelpRenderer
        ));
    }
    assert!(std::ptr::addr_eq(
        context.workspace_api,
        &raw const intent_acp::WORKSPACE_API_DOCS_V1
    ));
}
