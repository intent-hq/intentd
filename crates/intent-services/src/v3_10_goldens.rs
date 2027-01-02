//! Harness 3.10, 3.12, 3.13, 3.20 and 3.22 doctrine goldens: the composed bundled
//! rules are pinned per agent type and feature/plain-folder variant, the cut
//! sections stay out, and every feature gate and plain-folder rewrite still
//! bites.
//!
//! Refresh every table here after a deliberate change with
//! `INTENTD_UPDATE_GOLDENS=1 make test-select E='test(v3_10_goldens)'`.

use std::fmt::Write as _;
use std::path::Path;

use intent_core::settings_file::AgentFeaturesSettings;
use sha2::{Digest, Sha256};

use crate::instructions::{get_instruction_with_common_in, InstructionSet};
use crate::test_support::golden_rows::{self, Field};

const AGENT_TYPES: &[&str] = &[
    "interactive",
    "workspace",
    "workspace-agent",
    "task-breakdown",
    "chat",
    "code-review",
];

/// `(agent type, bytes, SHA-256)` of the four variants joined: defaults,
/// every gate off, plain folder, plain folder with every gate off.
const GOLDEN: &[(&str, usize, &str)] = &[
    (
        "interactive",
        37_463,
        "792ec424fbd5ae2b54a5c0a0d40d327f5ba600b30f1a355d618897c99a9fd5e7",
    ),
    (
        "workspace",
        37_463,
        "792ec424fbd5ae2b54a5c0a0d40d327f5ba600b30f1a355d618897c99a9fd5e7",
    ),
    (
        "workspace-agent",
        52_219,
        "c7b5304423795047c3ddc8da0b70bb14a323d511247ff7b51ce96dae8489568e",
    ),
    (
        "task-breakdown",
        71_586,
        "09ff31a155355b6d033c3da994e57f490240c5988bc26ee07864d4074159512a",
    ),
    (
        "chat",
        38_959,
        "77cf8da8259d6942950891f8a85f270713a14586249a50cabd1e760c4f8aeb20",
    ),
    (
        "code-review",
        14_393,
        "c530af1e49d099ffd8e067fb97edd8aa2e0f3b114bb68e063ec6a81ab709b45f",
    ),
];

/// 3.13's composed doctrine (3.12's with the explicit-rename Workspace Title
/// rule), in the same layout as [`GOLDEN`]. Change it only through a new
/// harness version once released.
const GOLDEN_V3_13: &[(&str, usize, &str)] = &[
    (
        "interactive",
        41_015,
        "49290df1d56641463455a8dc97418cd34f32bff64f06646c0f9f5b854c561390",
    ),
    (
        "workspace",
        41_015,
        "49290df1d56641463455a8dc97418cd34f32bff64f06646c0f9f5b854c561390",
    ),
    (
        "workspace-agent",
        55_771,
        "0c8b7767efd0ca36c6d76587b7b6185f87edce32ab6c595c12f24a0eaba63fc7",
    ),
    (
        "task-breakdown",
        75_138,
        "6e6658d934f2c6c5649c5a54dd7aee2cc3b653cb89a670384dcfe47d8e482f06",
    ),
    (
        "chat",
        42_511,
        "8bbcddf15801f6400018c3f8e1c7d46546abe517db7077e598d2760a4547e2a4",
    ),
    (
        "code-review",
        14_393,
        "c530af1e49d099ffd8e067fb97edd8aa2e0f3b114bb68e063ec6a81ab709b45f",
    ),
];

/// 3.20's composed doctrine (3.13's with the Link other agents section in
/// `common.md`), in the same layout as [`GOLDEN`]. Change it only through a new
/// harness version once released.
const GOLDEN_V3_20: &[(&str, usize, &str)] = &[
    (
        "interactive",
        42_507,
        "4871fbcaad4da9401f4421be31e8030ee01fc3191543ba9cdb9da467f556059d",
    ),
    (
        "workspace",
        42_507,
        "4871fbcaad4da9401f4421be31e8030ee01fc3191543ba9cdb9da467f556059d",
    ),
    (
        "workspace-agent",
        57_263,
        "094fa2928d642db14e15abe10a93c3581d8e256b0e7fc0c7f089fd5c3efdd284",
    ),
    (
        "task-breakdown",
        76_630,
        "52cdd08e2098b022fe1e522f6fb3f05cc4223569c86928b165205989b4925cb2",
    ),
    (
        "chat",
        44_003,
        "a5409d1a1606c160b43192dcc00544ec44518bfa5d73e7646b78c4f72b24bc07",
    ),
    (
        "code-review",
        14_393,
        "c530af1e49d099ffd8e067fb97edd8aa2e0f3b114bb68e063ec6a81ab709b45f",
    ),
];

/// 3.22's composed doctrine (3.20's with the Isolated sub-agents section in
/// `common.md`), in the same layout as [`GOLDEN`]. Change it only through a new
/// harness version once released.
const GOLDEN_V3_22: &[(&str, usize, &str)] = &[
    (
        "interactive",
        42_725,
        "9c357d041656941ac911da21471e052edd38bd09977848c15f08c15f17a64d0e",
    ),
    (
        "workspace",
        42_725,
        "9c357d041656941ac911da21471e052edd38bd09977848c15f08c15f17a64d0e",
    ),
    (
        "workspace-agent",
        57_481,
        "7db9e462b0bbcfaf4785ee8770b1f709eb6b65172ca460b3be60b57d16c1c8b4",
    ),
    (
        "task-breakdown",
        76_848,
        "6ed281679775d009b4b1ebe68e8ea8996aa1fd71b4e5b42e18c3942b9b941bb3",
    ),
    (
        "chat",
        44_221,
        "89791a8631ff4de06214c2fa6374549722a9299a0f9ff3559ea3e3c230dbd1d1",
    ),
    (
        "code-review",
        14_393,
        "c530af1e49d099ffd8e067fb97edd8aa2e0f3b114bb68e063ec6a81ab709b45f",
    ),
];

const CUT_HEADINGS: &[&str] = &[
    "## Note Editing",
    "## Waiting on External Conditions",
    "## Long-running Processes",
    "### Inline visuals",
];

/// 3.12's composed doctrine (3.10's with a shorter Follow-up Workspaces
/// section and 3.11's released visuals block), in the same layout as
/// [`GOLDEN`]. Released: change it only through a new harness version.
const GOLDEN_V3_12: &[(&str, usize, &str)] = &[
    (
        "interactive",
        40_811,
        "9e3c7cb3d0f01fecd6cfda6f791842efd48f28ead353867b9c9fbc67c58d4260",
    ),
    (
        "workspace",
        40_811,
        "9e3c7cb3d0f01fecd6cfda6f791842efd48f28ead353867b9c9fbc67c58d4260",
    ),
    (
        "workspace-agent",
        55_567,
        "7650b8d22de6e9c70e075ffd0f2a357e33d0853860e08ce7fd1ee68150195de2",
    ),
    (
        "task-breakdown",
        74_934,
        "e7aa8beab006e41daa7abae22e9a79913ad12d148182db3a3681cedebeb1b96d",
    ),
    (
        "chat",
        42_307,
        "13c32eab29d36357301a6ad1ae5c4a714fa1fab60dfcdb77411acc8de339cef6",
    ),
    (
        "code-review",
        14_393,
        "c530af1e49d099ffd8e067fb97edd8aa2e0f3b114bb68e063ec6a81ab709b45f",
    ),
];

fn set() -> &'static InstructionSet {
    crate::harness::resolve_entry("3.10").doctrine.instructions
}

fn gates_off() -> AgentFeaturesSettings {
    AgentFeaturesSettings {
        task_graph: false,
        attention_requests: false,
        background_hooks: false,
        host_exec: false,
        pr_monitor: false,
        scripts: false,
        rich_chat_blocks: false,
        terminal_access: false,
        ..AgentFeaturesSettings::default()
    }
}

fn composed(agent_type: &str) -> String {
    composed_in(set(), agent_type)
}

fn composed_in(set: &'static InstructionSet, agent_type: &str) -> String {
    let defaults = AgentFeaturesSettings::default();
    let off = gates_off();
    [
        (&defaults, false),
        (&off, false),
        (&defaults, true),
        (&off, true),
    ]
    .iter()
    .map(|(features, plain)| {
        get_instruction_with_common_in(set, agent_type, features, *plain, false)
    })
    .collect::<Vec<_>>()
    .join("\n\u{0}\n")
}

fn sha256_hex(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

const SOURCE: &str = "src/v3_10_goldens.rs";
const UPDATE_COMMAND: &str = "INTENTD_UPDATE_GOLDENS=1 make test-select E='test(v3_10_goldens)'";

type Row<'a> = (&'a str, usize, &'a str);

fn table_source<'a>(rows: impl IntoIterator<Item = Row<'a>>) -> String {
    golden_rows::rows_source(
        rows.into_iter()
            .map(|row| vec![Field::Str(row.0), Field::Count(row.1), Field::Str(row.2)]),
    )
}

/// Compares `set`'s composed doctrine per agent type with `table`, or
/// rewrites `table` under `INTENTD_UPDATE_GOLDENS=1`. On a difference,
/// returns the agent types whose row is missing or changed and the stale
/// rows, or else the row order (the table follows [`AGENT_TYPES`]).
fn check_table(name: &str, table: &[Row<'static>], set: &'static InstructionSet) -> Option<String> {
    let actual: Vec<(&str, usize, String)> = AGENT_TYPES
        .iter()
        .map(|agent_type| {
            let text = composed_in(set, agent_type);
            (*agent_type, text.len(), sha256_hex(&text))
        })
        .collect();
    let actual: Vec<Row> = actual
        .iter()
        .map(|row| (row.0, row.1, row.2.as_str()))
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
    Some(if changed.is_empty() && stale.is_empty() {
        "rows out of agent-type order, or duplicated".to_owned()
    } else {
        format!("changed rows {changed:?}, stale rows {stale:?}")
    })
}

#[test]
fn golden_v3_10_composed_doctrine() {
    if let Some(diff) = check_table("GOLDEN", GOLDEN, set()) {
        panic!(
            "harness 3.10 doctrine differs ({diff}). 3.10 never shipped on its own (3.12 \
             releases its surfaces), but eval sessions carry it: gate a change on a new \
             harness version, or for a deliberate fix refresh the rows with:\n{UPDATE_COMMAND}"
        );
    }
}

#[test]
fn v3_10_cuts_sections_and_keeps_the_rest_of_v3_8() {
    let current = set();
    let previous = crate::harness::resolve_entry("3.8").doctrine.instructions;
    for heading in CUT_HEADINGS {
        assert!(previous.common.contains(heading), "{heading} was in 3.8");
        assert!(!current.common.contains(heading), "{heading}");
    }
    for text in [current.common, current.workspace] {
        assert!(!text.contains("ws-block:html"));
        assert!(!text.contains("intentVisual"));
    }
    for retired in [
        "get_note",
        "add_to_note",
        "create_agent",
        "set_workspace_title",
    ] {
        assert!(!current.workspace.contains(retired), "{retired}");
    }
    assert!(current.common.len() * 2 < previous.common.len());
    assert!(current.workspace.len() < previous.workspace.len());
    assert_eq!(current.workspace_agent, previous.workspace_agent);
    assert_eq!(current.task_breakdown, previous.task_breakdown);
    assert_eq!(current.chat, previous.chat);
    assert_eq!(current.assistant, previous.assistant);
    assert!(std::ptr::eq(
        current.plain_folder.expect("plain-folder doctrine"),
        previous.plain_folder.expect("plain-folder doctrine")
    ));
}

/// Nothing in the doctrine varies between spawns (M7): no dates or times.
#[test]
fn v3_10_doctrine_has_no_time_varying_text() {
    for agent_type in AGENT_TYPES {
        let text = composed(agent_type);
        let digits: Vec<&str> = text
            .split(|c: char| !c.is_ascii_digit() && c != '-' && c != ':')
            .filter(|token| {
                let bytes = token.as_bytes();
                bytes.len() >= 8
                    && bytes.iter().filter(|b| b.is_ascii_digit()).count() >= 6
                    && bytes.iter().any(|b| *b == b'-' || *b == b':')
            })
            .collect();
        assert!(digits.is_empty(), "{agent_type}: {digits:?}");
    }
}

#[test]
fn v3_10_feature_gates_still_remove_their_sections() {
    let defaults = AgentFeaturesSettings::default();
    let on = get_instruction_with_common_in(set(), "common", &defaults, false, false);
    let off = get_instruction_with_common_in(set(), "common", &gates_off(), false, false);
    for section in [
        "### Task relations during delegation",
        "## Raising Attention",
        "## Rich Chat Rendering",
    ] {
        assert!(on.contains(section), "{section}");
        assert!(!off.contains(section), "{section}");
    }
    assert!(off.contains("## Delegating Tasks"));
    assert!(off.contains("Keep delegated tasks visible in the note"));
    assert!(off.contains("## Response Organization"));
}

#[test]
fn v3_10_plain_folder_drops_forge_sections_and_rewrites_examples() {
    let defaults = AgentFeaturesSettings::default();
    let plain_folder = set().plain_folder.expect("plain-folder doctrine");
    let git = get_instruction_with_common_in(set(), "interactive", &defaults, false, false);
    let plain = get_instruction_with_common_in(set(), "interactive", &defaults, true, false);
    for heading in [
        "## Follow-up Workspaces",
        "## GitHub & Git Operations",
        "## Link other workspaces",
    ] {
        assert!(git.contains(heading), "{heading}");
        assert!(!plain.contains(heading), "{heading}");
    }
    assert!(plain.contains(plain_folder.note));
    let breakdown =
        get_instruction_with_common_in(set(), "task-breakdown", &defaults, false, false);
    for (from, to) in plain_folder.rewrites {
        assert!(
            git.contains(from) || breakdown.contains(from),
            "rewrite source missing: {from}"
        );
        assert!(!plain.contains(from), "{from}");
        if git.contains(from) {
            assert!(plain.contains(to), "{to}");
        }
    }
}

#[test]
fn golden_v3_12_composed_doctrine() {
    if let Some(diff) = check_table("GOLDEN_V3_12", GOLDEN_V3_12, &crate::instructions::V3_12) {
        panic!(
            "harness 3.12 doctrine differs ({diff}). 3.12 is released, so live sessions \
             carry it: gate the change on a new harness version, or for a deliberate \
             all-session fix refresh the rows with:\n{UPDATE_COMMAND}"
        );
    }
}

#[test]
fn golden_v3_13_composed_doctrine() {
    if let Some(diff) = check_table("GOLDEN_V3_13", GOLDEN_V3_13, &crate::instructions::V3_13) {
        panic!(
            "harness 3.13 doctrine differs ({diff}). Gate the change on a new harness \
             version, or for a deliberate all-session fix refresh the rows with:\n\
             {UPDATE_COMMAND}"
        );
    }
}

#[test]
fn golden_v3_20_composed_doctrine() {
    if let Some(diff) = check_table("GOLDEN_V3_20", GOLDEN_V3_20, &crate::instructions::V3_20) {
        panic!(
            "harness 3.20 doctrine differs ({diff}). Gate the change on a new harness \
             version, or for a deliberate all-session fix refresh the rows with:\n\
             {UPDATE_COMMAND}"
        );
    }
}

#[test]
fn golden_v3_22_composed_doctrine() {
    if let Some(diff) = check_table("GOLDEN_V3_22", GOLDEN_V3_22, &crate::instructions::V3_22) {
        panic!(
            "harness 3.22 doctrine differs ({diff}). Gate the change on a new harness \
             version, or for a deliberate all-session fix refresh the rows with:\n\
             {UPDATE_COMMAND}"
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
        ("GOLDEN", GOLDEN),
        ("GOLDEN_V3_12", GOLDEN_V3_12),
        ("GOLDEN_V3_13", GOLDEN_V3_13),
        ("GOLDEN_V3_20", GOLDEN_V3_20),
        ("GOLDEN_V3_22", GOLDEN_V3_22),
    ] {
        let body = table_source(table.iter().copied());
        assert_eq!(
            golden_rows::splice_table(&source, name, &body),
            source,
            "{name}"
        );
    }
}
