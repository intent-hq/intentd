//! Chain selection for automatic quota failover (PROTOCOL §5.54 Backup
//! failover): same base provider only, saved order, the failed reference and
//! every reference already tried excluded, disabled base skipped.

use std::collections::BTreeMap;

use super::*;

fn profile(base: &str, id: &str, backup: bool) -> ProfileMeta {
    ProfileMeta {
        id: id.to_owned(),
        base_provider: base.to_owned(),
        name: id.to_uppercase(),
        created_at: "2026-10-21T00:00:00.000Z".to_owned(),
        updated_at: "2026-10-21T00:00:00.000Z".to_owned(),
        backup,
    }
}

/// A saved list mixing both bases, backups and non-backups, in saved order.
fn saved() -> Vec<ProfileMeta> {
    vec![
        profile("claude-code", "pwork", false),
        profile("codex", "pcx1", true),
        profile("claude-code", "pb1", true),
        profile("claude-code", "pb2", true),
        profile("codex", "pcx2", true),
    ]
}

fn tried(refs: &[&str]) -> Vec<String> {
    refs.iter().map(|r| (*r).to_owned()).collect()
}

#[test]
fn default_fails_over_to_the_first_backup_of_its_base_in_saved_order() {
    assert_eq!(
        next_backup(
            "claude-code",
            &[],
            &saved(),
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb1")
    );
    assert_eq!(
        next_backup(
            "codex",
            &[],
            &saved(),
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("codex@pcx1")
    );
}

#[test]
fn a_profile_fails_over_to_the_next_untried_backup_skipping_itself() {
    // The failed reference counts as tried even when the chain is empty.
    assert_eq!(
        next_backup(
            "claude-code@pb1",
            &[],
            &saved(),
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb2")
    );
    // A non-backup profile can be the current reference too.
    assert_eq!(
        next_backup(
            "claude-code@pwork",
            &[],
            &saved(),
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb1")
    );
}

#[test]
fn the_chain_walks_saved_order_and_ends_when_every_backup_was_tried() {
    let profiles = saved();
    let mut chain = tried(&["claude-code"]);
    let mut current = "claude-code".to_owned();
    let mut walked = Vec::new();
    while let Some(next) = next_backup(
        &current,
        &chain,
        &profiles,
        crate::provider_enablement::ProviderEnablement::ALL_ON,
    ) {
        chain.push(next.clone());
        walked.push(next.clone());
        current = next;
        assert!(walked.len() <= profiles.len(), "the chain must not loop");
    }
    assert_eq!(walked, tried(&["claude-code@pb1", "claude-code@pb2"]));
}

#[test]
fn an_earlier_backup_already_tried_this_turn_is_never_picked_again() {
    // pb2 failed after pb1 had already failed: nothing is left, even though
    // pb1 precedes pb2 in saved order.
    assert_eq!(
        next_backup(
            "claude-code@pb2",
            &tried(&["claude-code", "claude-code@pb1", "claude-code@pb2"]),
            &saved(),
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
}

#[test]
fn no_backups_or_only_other_base_backups_is_a_no_op() {
    let none = vec![
        profile("claude-code", "pwork", false),
        profile("codex", "pcx1", true),
    ];
    assert_eq!(
        next_backup(
            "claude-code",
            &[],
            &none,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
    assert_eq!(
        next_backup(
            "claude-code",
            &[],
            &[],
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
}

#[test]
fn a_disabled_base_provider_has_no_backup() {
    let enabled = BTreeMap::from([("claude-code".to_owned(), false)]);
    assert_eq!(
        next_backup(
            "claude-code",
            &[],
            &saved(),
            crate::provider_enablement::ProviderEnablement::saved_for_test(&enabled, None)
        ),
        None
    );
    // Disabling another base leaves this one (the default) untouched.
    let enabled = BTreeMap::from([("codex".to_owned(), false)]);
    assert_eq!(
        next_backup(
            "claude-code",
            &[],
            &saved(),
            crate::provider_enablement::ProviderEnablement::saved_for_test(
                &enabled,
                Some("claude-code")
            )
        )
        .as_deref(),
        Some("claude-code@pb1")
    );
}

#[test]
fn providers_without_profiles_and_malformed_references_never_fail_over() {
    assert_eq!(
        next_backup(
            "auggie",
            &[],
            &saved(),
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
    assert_eq!(
        next_backup(
            "mock@pb1",
            &[],
            &saved(),
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
}

#[test]
fn notice_text_names_both_configurations_by_label() {
    assert_eq!(
        failover_notice_text("claude-code", "claude-code@pb1", &saved()),
        "claude-code ran out of quota. Switched to the backup claude-code (PB1)."
    );
}

#[test]
fn the_swallowed_attempt_marker_is_prefix_anchored() {
    let marked = intent_core::Error::Internal(format!("{PROMPT_QUOTA_FAILOVER_PREFIX} 429"));
    assert!(is_quota_failover_error(&marked));
    let mentioned = intent_core::Error::Internal(format!("boom: {PROMPT_QUOTA_FAILOVER_PREFIX}"));
    assert!(!is_quota_failover_error(&mentioned));
}

#[test]
fn the_failure_belongs_to_the_configuration_that_ran() {
    assert_eq!(
        failed_attempt_selection(Some("claude-code"), Some("claude-code")).as_deref(),
        Some("claude-code")
    );
    assert_eq!(
        failed_attempt_selection(Some("claude-code@pb1"), Some("claude-code@pb1")).as_deref(),
        Some("claude-code@pb1")
    );
    // The user switched (to a profile, or between profiles) mid-attempt.
    assert_eq!(
        failed_attempt_selection(Some("claude-code@pb1"), Some("claude-code")),
        None
    );
    assert_eq!(
        failed_attempt_selection(Some("claude-code"), Some("claude-code@pb1")),
        None
    );
    // Unattributable failures never fail over.
    assert_eq!(failed_attempt_selection(Some("claude-code"), None), None);
    assert_eq!(failed_attempt_selection(None, Some("claude-code")), None);
}

fn hop(from: &str, to: &str) -> serde_json::Value {
    serde_json::json!({ "type": "provider_failover", "fromProvider": from, "toProvider": to })
}

#[test]
fn a_single_failover_hop_announces_the_switch() {
    let notices = [hop("claude-code", "claude-code@pb1")];
    assert!(failover_chain_announces(
        &notices,
        "claude-code",
        "claude-code@pb1"
    ));
    assert!(!failover_chain_announces(
        &notices,
        "claude-code",
        "claude-code@pb2"
    ));
    assert!(!failover_chain_announces(
        &notices,
        "claude-code@pb2",
        "claude-code@pb1"
    ));
}

#[test]
fn a_multi_hop_chain_in_one_turn_announces_the_whole_switch() {
    // Committed on Default; pb1's session setup also ran out; pb2 succeeded.
    let notices = [
        hop("claude-code@pb1", "claude-code@pb2"),
        hop("claude-code", "claude-code@pb1"),
    ];
    assert!(failover_chain_announces(
        &notices,
        "claude-code",
        "claude-code@pb2"
    ));
    // The last hop alone is also a valid (shorter) announcement.
    assert!(failover_chain_announces(
        &notices,
        "claude-code@pb1",
        "claude-code@pb2"
    ));
}

#[test]
fn any_other_identity_row_breaks_the_chain() {
    let manual = serde_json::json!({
        "type": "model_changed", "fromProvider": "claude-code@pb1", "toProvider": "claude-code@pwork",
    });
    let notices = [
        hop("claude-code@pwork", "claude-code@pb2"),
        manual,
        hop("claude-code", "claude-code@pb1"),
    ];
    assert!(!failover_chain_announces(
        &notices,
        "claude-code",
        "claude-code@pb2"
    ));
    // A gap between hops (the chain does not connect) is not an announcement.
    let gap = [
        hop("claude-code@pb3", "claude-code@pb2"),
        hop("claude-code", "claude-code@pb1"),
    ];
    assert!(!failover_chain_announces(
        &gap,
        "claude-code",
        "claude-code@pb2"
    ));
    assert!(!failover_chain_announces(
        &[],
        "claude-code",
        "claude-code@pb1"
    ));
}

fn message(role: &str, content: serde_json::Value) -> intent_core::AgentMessage {
    intent_core::AgentMessage {
        id: uuid::Uuid::new_v4().to_string(),
        agent_id: intent_core::AgentId::from("agent-cut-short"),
        seq: 0,
        role: role.to_owned(),
        content,
        metadata: None,
        app_message_id: None,
        author: None,
        created_at: "2026-10-21T00:00:00.000Z".to_owned(),
    }
}

fn tool_use(call_id: &str, name: &str, command: &str, status: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "tool_use", "id": format!("m-{call_id}"), "name": name,
        "input": { "command": command }, "toolCallId": call_id,
        "metadata": { "toolKind": "execute", "status": status },
    })
}

/// Every tool call of the cut-short turn is listed — with an output, a
/// completed call that printed nothing, and one only started — even though
/// the ordinary history sanitizer would drop the last two (review
/// intentd#2581).
#[test]
fn the_cut_short_turn_lists_every_tool_call() {
    let current = [
        message(
            "user",
            serde_json::json!([{ "type": "text", "text": "migrate the db" }]),
        ),
        message(
            "assistant",
            serde_json::json!([
                { "type": "text", "text": "Starting." },
                tool_use("c1", "Bash", "pg_dump prod", "completed"),
                { "type": "tool_result", "id": "m-r1", "tool_use_id": "c1", "output": "dumped", "is_error": false },
                tool_use("c2", "Bash", "rm -rf build-cache", "completed"),
                tool_use("c3", "Edit", "schema.sql", "in_progress"),
            ]),
        ),
    ];
    let out = crate::history_xml::format_cut_short_turn(&[], &current, 200_000, 2_000);
    assert!(out.contains("<text>migrate the db</text>"), "{out}");
    assert!(out.contains("<text>Starting.</text>"), "{out}");
    for (name, command, status, result) in [
        (
            "Bash",
            "pg_dump prod",
            "completed",
            "<result>dumped</result>",
        ),
        (
            "Bash",
            "rm -rf build-cache",
            "completed",
            "<result>(no output)</result>",
        ),
        (
            "Edit",
            "schema.sql",
            "started",
            "<result>(no result recorded; it may have run)</result>",
        ),
    ] {
        assert!(out.contains(command), "{command}: {out}");
        assert!(
            out.contains(&format!("name=\"{name}\" status=\"{status}\"")),
            "{command}: {out}"
        );
        assert!(out.contains(result), "{command}: {out}");
    }
}

/// An oversized cut-short turn is never dropped: older history goes first,
/// then the partial work is compacted behind an explicit marker, while the
/// user request stays whole and every tool call stays listed with its
/// argument summary (review intentd#2581).
#[test]
fn an_oversized_cut_short_turn_keeps_the_request_and_every_tool_call() {
    let budget = 20_000;
    let prior = [
        message(
            "user",
            serde_json::json!([{ "type": "text", "text": "OLD QUESTION" }]),
        ),
        message(
            "assistant",
            serde_json::json!([{ "type": "text", "text": "OLD ANSWER ".repeat(500) }]),
        ),
    ];
    let request = format!("REQUEST-START {} REQUEST-END", "r".repeat(12_000));
    let current = [
        message(
            "user",
            serde_json::json!([{ "type": "text", "text": request }]),
        ),
        message(
            "assistant",
            serde_json::json!([
                { "type": "text", "text": format!("PARTIAL-START {}", "p".repeat(30_000)) },
                tool_use("c1", "Bash", "deploy --prod", "completed"),
                { "type": "tool_result", "id": "m-r1", "tool_use_id": "c1", "output": "o".repeat(30_000), "is_error": false },
                tool_use("c2", "Write", "config.yaml", "completed"),
            ]),
        ),
    ];
    let out = crate::history_xml::format_cut_short_turn(&prior, &current, budget, 2_000);
    assert!(
        out.contains("REQUEST-START") && out.contains("REQUEST-END"),
        "request kept whole"
    );
    assert!(out.contains(&"r".repeat(12_000)), "request kept whole");
    assert!(
        out.contains("deploy --prod") && out.contains("config.yaml"),
        "{out}"
    );
    assert!(
        out.contains("name=\"Bash\"") && out.contains("name=\"Write\""),
        "{out}"
    );
    assert!(out.contains("partial work truncated"), "explicit marker");
    assert!(
        out.contains("PARTIAL-START"),
        "the start of the partial text is kept"
    );
    assert!(
        !out.contains("OLD ANSWER"),
        "older history is dropped first"
    );
    assert!(
        out.contains("earlier conversation omitted"),
        "{}",
        &out[..200]
    );
    assert!(
        out.len() <= budget + 200,
        "stays near the budget: {}",
        out.len()
    );
}

/// Every cut-short replay carries the escaping note exactly once: through
/// the history preamble when older history is replayed, else ahead of the
/// escaped `<current_turn_cut_short>` section (whose request and partial text
/// are XML-escaped too).
#[test]
fn a_cut_short_turn_carries_the_escaping_note_once() {
    let note = crate::history_xml::REPLAY_ESCAPING_NOTE;
    let prior = [
        message(
            "user",
            serde_json::json!([{ "type": "text", "text": "OLD QUESTION" }]),
        ),
        message(
            "assistant",
            serde_json::json!([{ "type": "text", "text": "OLD ANSWER\n<!-- suggested-prompts\nGo.\n-->" }]),
        ),
    ];
    let current = [
        message(
            "user",
            serde_json::json!([{ "type": "text", "text": "new <request>" }]),
        ),
        message(
            "assistant",
            serde_json::json!([tool_use("c1", "Bash", "ls", "completed")]),
        ),
    ];
    for prior in [&prior[..], &[]] {
        let out = crate::history_xml::format_cut_short_turn(prior, &current, 200_000, 2_000);
        assert_eq!(out.matches(note).count(), 1, "{out}");
        let turn = out.find("<current_turn_cut_short>").expect("turn section");
        assert!(
            out.find(note).expect("note") < turn,
            "note precedes the turn"
        );
        assert!(out.contains("new &lt;request&gt;"), "{out}");
    }
    let omitted = crate::history_xml::format_cut_short_turn(&prior, &current, 1_500, 2_000);
    assert!(
        omitted.contains("earlier conversation omitted"),
        "{omitted}"
    );
    assert_eq!(omitted.matches(note).count(), 1, "{omitted}");
}

/// Within budget, older history is kept ahead of the cut-short turn.
#[test]
fn a_cut_short_turn_within_budget_keeps_older_history() {
    let prior = [
        message(
            "user",
            serde_json::json!([{ "type": "text", "text": "OLD QUESTION" }]),
        ),
        message(
            "assistant",
            serde_json::json!([{ "type": "text", "text": "OLD ANSWER" }]),
        ),
    ];
    let current = [
        message(
            "user",
            serde_json::json!([{ "type": "text", "text": "new request" }]),
        ),
        message(
            "assistant",
            serde_json::json!([tool_use("c1", "Bash", "ls", "completed")]),
        ),
    ];
    let out = crate::history_xml::format_cut_short_turn(&prior, &current, 200_000, 2_000);
    let old = out.find("OLD ANSWER").expect("older history kept");
    let turn = out.find("<current_turn_cut_short>").expect("turn section");
    assert!(old < turn, "history comes first");
    assert!(!out.contains("partial work truncated"), "{out}");
}

/// The compact budget is spent on the escaped UTF-8 bytes actually emitted:
/// a partial response dominated by characters that expand when escaped
/// (`"` → `&quot;`, `&`, `<`) and multi-byte characters still fits the byte
/// budget, with the request and tool identities intact (review
/// intentd#2581).
#[test]
fn an_escape_heavy_partial_response_stays_within_the_byte_budget() {
    let budget = 20_000;
    let current = [
        message(
            "user",
            serde_json::json!([{ "type": "text", "text": "quote everything" }]),
        ),
        message(
            "assistant",
            serde_json::json!([
                { "type": "text", "text": format!("ESCAPES {}", "\"&<é—".repeat(40_000)) },
                tool_use("c1", "Bash", "echo \"done\" && exit", "completed"),
                tool_use("c2", "Write", "notes.md", "in_progress"),
            ]),
        ),
    ];
    let out = crate::history_xml::format_cut_short_turn(&[], &current, budget, 2_000);
    assert!(
        out.len() <= budget,
        "escaped output {} bytes > budget {budget}",
        out.len()
    );
    assert!(
        out.contains("<text>quote everything</text>"),
        "request intact"
    );
    assert!(
        out.contains("name=\"Bash\"") && out.contains("name=\"Write\""),
        "tool identities"
    );
    assert!(out.contains("tool_call_id=\"c1\"") && out.contains("tool_call_id=\"c2\""));
    assert!(out.contains("partial work truncated"), "explicit marker");
    assert!(
        out.contains("ESCAPES"),
        "the start of the partial text is kept"
    );
}

#[test]
fn the_rotation_includes_home_after_the_backups_and_wraps_around() {
    let profiles = saved();
    // Away on pb1 with home Default: pb2, then home.
    assert_eq!(
        next_candidate(
            "claude-code@pb1",
            Some("claude-code"),
            &[],
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb2")
    );
    assert_eq!(
        next_candidate(
            "claude-code@pb2",
            Some("claude-code"),
            &tried(&["claude-code@pb1"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code"),
        "home comes after the last backup"
    );
    // On home (a timed return rejected): wrap to the first backup.
    assert_eq!(
        next_candidate(
            "claude-code",
            Some("claude-code"),
            &[],
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb1")
    );
    // Away on pb2 with home pwork (not a backup): home, then wrap to pb1.
    assert_eq!(
        next_candidate(
            "claude-code@pb2",
            Some("claude-code@pwork"),
            &[],
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pwork")
    );
    assert_eq!(
        next_candidate(
            "claude-code@pb2",
            Some("claude-code@pwork"),
            &tried(&["claude-code@pwork"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb1"),
        "wraps around to backups before the current one"
    );
}

#[test]
fn the_rotation_with_home_is_bounded_per_message() {
    let profiles = saved();
    let mut chain = tried(&["claude-code@pb2"]);
    let mut current = "claude-code@pb2".to_owned();
    let mut walked = Vec::new();
    while let Some(next) = next_candidate(
        &current,
        Some("claude-code"),
        &chain,
        &profiles,
        crate::provider_enablement::ProviderEnablement::ALL_ON,
    ) {
        chain.push(next.clone());
        walked.push(next.clone());
        current = next;
        assert!(walked.len() <= 3, "the rotation must not loop: {walked:?}");
    }
    assert_eq!(walked, tried(&["claude-code", "claude-code@pb1"]));
}

#[test]
fn a_removed_profile_home_or_another_base_home_is_skipped() {
    let profiles = saved();
    assert_eq!(
        next_candidate(
            "claude-code@pb2",
            Some("claude-code@pgone"),
            &tried(&["claude-code@pb1"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
    assert_eq!(
        next_candidate(
            "claude-code@pb2",
            Some("codex"),
            &tried(&["claude-code@pb1"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
}

#[test]
fn home_is_the_only_candidate_when_no_backups_are_flagged() {
    let unflagged = vec![
        profile("claude-code", "pb1", false),
        profile("claude-code", "pwork", false),
    ];
    assert_eq!(
        next_candidate(
            "claude-code@pb1",
            Some("claude-code"),
            &[],
            &unflagged,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code"),
        "away: home is still a candidate"
    );
    assert_eq!(
        next_candidate(
            "claude-code",
            Some("claude-code"),
            &[],
            &unflagged,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None,
        "at home with no backups: terminal as today"
    );
    assert_eq!(
        next_candidate(
            "claude-code",
            None,
            &[],
            &unflagged,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
}

#[test]
fn the_rotation_prefers_candidates_the_shared_cache_does_not_mark() {
    let profiles = saved();
    // pb1 is marked out of quota by another conversation: pb2 first.
    assert_eq!(
        next_candidate_avoiding(
            "claude-code",
            None,
            &[],
            &tried(&["claude-code@pb1"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb2")
    );
    // Away on pb1, both backups marked: home is the first unmarked one.
    assert_eq!(
        next_candidate_avoiding(
            "claude-code@pb1",
            Some("claude-code"),
            &[],
            &tried(&["claude-code@pb2"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code")
    );
}

#[test]
fn every_candidate_marked_still_walks_the_rotation_in_order() {
    let profiles = saved();
    let marked = tried(&["claude-code", "claude-code@pb1", "claude-code@pb2"]);
    assert_eq!(
        next_candidate_avoiding(
            "claude-code",
            None,
            &[],
            &marked,
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb1"),
        "a mark is advisory: the first untried candidate is still tried"
    );
    assert_eq!(
        next_candidate_avoiding(
            "claude-code@pb1",
            None,
            &tried(&["claude-code", "claude-code@pb1"]),
            &marked,
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb2")
    );
    assert_eq!(
        next_candidate_avoiding(
            "claude-code@pb2",
            None,
            &tried(&["claude-code", "claude-code@pb1", "claude-code@pb2"]),
            &marked,
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None,
        "each candidate still at most once per turn"
    );
}

#[test]
fn a_mark_on_another_base_never_matters() {
    assert_eq!(
        next_candidate_avoiding(
            "claude-code",
            None,
            &[],
            &tried(&["codex@pcx1", "codex"]),
            &saved(),
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb1")
    );
}

#[test]
fn the_first_unmarked_candidate_skips_marked_ones_and_never_falls_back() {
    let profiles = saved();
    assert_eq!(
        first_unmarked_candidate(
            "claude-code",
            None,
            &tried(&["claude-code", "claude-code@pb1"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code@pb2")
    );
    // Away on pb1 (marked) with home Default unmarked: pb2 is marked too,
    // so home.
    assert_eq!(
        first_unmarked_candidate(
            "claude-code@pb1",
            Some("claude-code"),
            &tried(&["claude-code@pb1", "claude-code@pb2"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        )
        .as_deref(),
        Some("claude-code")
    );
    // Everything marked: nothing, so the turn tries its current one.
    assert_eq!(
        first_unmarked_candidate(
            "claude-code",
            None,
            &tried(&["claude-code", "claude-code@pb1", "claude-code@pb2"]),
            &profiles,
            crate::provider_enablement::ProviderEnablement::ALL_ON
        ),
        None
    );
    // A disabled base has no candidate at all.
    let enabled = BTreeMap::from([("claude-code".to_owned(), false)]);
    assert_eq!(
        first_unmarked_candidate(
            "claude-code",
            None,
            &[],
            &profiles,
            crate::provider_enablement::ProviderEnablement::saved_for_test(&enabled, None)
        ),
        None
    );
}

/// intent-hq/intent#8383: the backup could not start for a reason that has
/// nothing to do with its account (here the machine could not fetch the
/// agent's code). The text names that cause and never asks for a sign-in.
#[test]
fn a_backup_start_failure_that_is_not_an_account_problem_names_its_cause() {
    let reason = "transport closed: node-agent-not-running: node-checkout-failed: fetch the \
                  agent's base commit from head: internal error: node-git-failed: fatal: \
                  internal error: git-remote-intent: head refused the session \
                  (node-git-unavailable)";
    let text = remote_backup_failed_text("claude-code", "claude-code@pb1", "Mac", reason, &saved());
    assert!(text.starts_with(REMOTE_FAILOVER_UNAVAILABLE), "{text}");
    for needle in [
        "claude-code ran out of quota on Mac",
        "the backup claude-code (PB1) couldn't start there",
        "node-checkout-failed",
        "Mac couldn't fetch the agent's code from this backend",
        "not a sign-in problem",
        "Retry the message",
    ] {
        assert!(text.contains(needle), "{needle:?} missing from {text:?}");
    }
    assert!(!text.contains("Sign in"), "{text}");
    // The failed message is already requeued: resubmitting it would run it twice.
    assert!(!text.contains("Send your message again"), "{text}");
}

#[test]
fn each_non_account_start_failure_names_its_own_cause() {
    for (reason, cause) in [
        (
            "node-capacity: 2 agents already run",
            "Mac has no room for another agent",
        ),
        ("node-shutting-down: stopping", "Mac is shutting down"),
        (
            "internal error: node-stop-timeout: the machine has not acknowledged this agent's earlier stop",
            "Mac took too long to stop the previous provider process",
        ),
        (
            "transport closed: node-link-closed",
            "the connection to Mac was lost",
        ),
        ("node-link-unavailable", "the connection to Mac was lost"),
    ] {
        let text =
            remote_backup_failed_text("claude-code", "claude-code@pb1", "Mac", reason, &saved());
        assert!(text.contains(cause), "{cause:?} missing from {text:?}");
        assert!(!text.contains("Sign in"), "{text}");
        if reason.contains("node-stop-timeout") {
            assert!(
                !text.contains("the connection to Mac was lost"),
                "stop-ack timeout must not blame lost connection: {text}"
            );
        }
    }
}

/// Each provider start failure that is not a sign-in problem gets its own
/// cause and advice, and never asks for a sign-in.
#[test]
fn each_provider_start_failure_names_its_own_cause() {
    for (reason, needles) in [
        (
            "transport closed: node-agent-not-running: the provider did not start \
             (node-agent-start-failed: request `initialize` timed out)",
            &[
                "request `initialize` timed out",
                "the backup claude-code (PB1) started on Mac, but its provider did not respond in \
                 time, which is not a sign-in problem",
                "Retry the message",
            ][..],
        ),
        (
            "profile-not-remote-compatible: claude-code@pb1 sets CLAUDE_CONFIG_DIR",
            &[
                "claude-code (PB1) can't run on other machines: it isn't marked for remote \
                 machines, or it uses an account folder on this backend",
                "Turn on Use on remote machines",
            ][..],
        ),
        (
            "node-agent-not-running: the provider exited with status 1",
            &[
                "the provider stopped on Mac before it was ready",
                "Retry the message; if it stops again, check that claude-code (PB1) is signed \
                 in on Mac",
            ][..],
        ),
    ] {
        let text =
            remote_backup_failed_text("claude-code", "claude-code@pb1", "Mac", reason, &saved());
        assert!(text.starts_with(REMOTE_FAILOVER_UNAVAILABLE), "{text}");
        for needle in needles {
            assert!(text.contains(needle), "{needle:?} missing from {text:?}");
        }
        assert!(!text.contains("Sign in"), "{text}");
    }
}

/// The agent's recorded `placementError` completes a reason that lacks it
/// (an older machine sends only "the agent has exited"), so the cause is
/// sorted on it; a reason that already carries it is left as is.
#[test]
fn the_placement_error_detail_completes_the_start_failure_reason() {
    use intent_core::remote_launch::PlacementError;
    let timeout = PlacementError::new("node-agent-start-failed", "request `initialize` timed out");
    let reason = with_placement_error(
        "node-agent-not-running: the agent has exited",
        Some(&timeout),
    );
    assert_eq!(
        reason,
        "node-agent-not-running: the agent has exited \
         (node-agent-start-failed: request `initialize` timed out)"
    );
    let text =
        remote_backup_failed_text("claude-code", "claude-code@pb1", "Mac", &reason, &saved());
    assert!(text.contains("did not respond in time"), "{text}");
    assert!(!text.contains("Sign in"), "{text}");

    let full = "node-agent-not-running: the provider did not start \
                (node-agent-start-failed: request `initialize` timed out)";
    assert_eq!(with_placement_error(full, Some(&timeout)), full);
    assert_eq!(with_placement_error("boom", None), "boom");

    // An error recorded for an earlier start never rewords a reason that
    // carries its own detail.
    let exited = "node-agent-not-running: the provider exited with status 1";
    assert_eq!(with_placement_error(exited, Some(&timeout)), exited);
    let text = remote_backup_failed_text("claude-code", "claude-code@pb1", "Mac", exited, &saved());
    assert!(
        text.contains("stopped on Mac before it was ready"),
        "{text}"
    );
    assert!(!text.contains("did not respond in time"), "{text}");
}

/// Account and provider start failures (and failures without a code) keep
/// the sign-in advice.
#[test]
fn an_account_start_failure_still_suggests_signing_in() {
    for reason in [
        "node-agent-start-failed: Claude Code is not signed in",
        "node-agent-not-running: the provider did not start \
         (node-agent-start-failed: Authentication required)",
        "node-provider-unavailable: claude-code is not installed",
        "node-profile-unavailable: the account folder ~/.claude-backup does not exist",
        "the account folder ~/.claude-backup does not exist on this machine",
        // A sign-in step that timed out is still a sign-in problem.
        "node-agent-not-running: the provider did not start \
         (node-agent-start-failed: request `authenticate` timed out)",
        "node-agent-start-failed: OAuth login timed out",
        // A bare exit with no recorded detail says nothing more.
        "transport closed: node-agent-not-running: the agent has exited",
    ] {
        let text =
            remote_backup_failed_text("claude-code", "claude-code@pb1", "Mac", reason, &saved());
        assert!(
            text.contains("Sign in to claude-code (PB1) on Mac"),
            "{text}"
        );
    }
}

fn row(role: &str, content: serde_json::Value) -> intent_core::AgentMessage {
    intent_core::AgentMessage {
        id: format!("m-{role}"),
        agent_id: AgentId::from("agent-1"),
        seq: 0,
        role: role.to_owned(),
        content,
        metadata: None,
        app_message_id: None,
        author: None,
        created_at: "2026-11-23T00:00:00Z".to_owned(),
    }
}

fn text(role: &str, text: &str) -> intent_core::AgentMessage {
    row(role, json!([{ "type": "text", "text": text }]))
}

/// A failed attempt counts as work unless every row it left after the
/// user's message is a short provider limit notice (or empty).
#[test]
fn only_a_quota_notice_is_not_work() {
    let notice = "You've hit your weekly limit \u{b7} resets Nov 25";
    let user = text("user", "do it");
    let did_work = |rows: &[intent_core::AgentMessage]| attempt_did_work(rows).unwrap();
    assert!(!did_work(std::slice::from_ref(&user)), "no output");
    assert!(!did_work(&[user.clone(), text("assistant", notice)]));
    assert!(
        !did_work(&[
            text("assistant", "earlier work"),
            user.clone(),
            text("assistant", notice)
        ]),
        "rows before the user message are not this attempt's"
    );
    let many_hops: Vec<_> = std::iter::once(user.clone())
        .chain((0..20).flat_map(|_| [text("assistant", notice), text("system", "switched")]))
        .collect();
    assert!(
        !did_work(&many_hops),
        "each hop's notice is read on its own"
    );
    assert!(did_work(&[
        user.clone(),
        text("assistant", "Turning it on now.")
    ]));
    assert!(
        did_work(&[
            user.clone(),
            text("assistant", &format!("{} {notice}", "x".repeat(400)))
        ]),
        "a long reply that mentions a limit is work"
    );
    assert!(
        did_work(&[
            user.clone(),
            row(
                "assistant",
                json!([{ "type": "tool_use", "id": "t1", "name": "Bash", "input": {} }])
            ),
            text("assistant", notice),
        ]),
        "a tool call is work"
    );
    assert!(
        did_work(&[
            user,
            row("assistant", json!([{ "type": "thinking", "text": "hmm" }]))
        ]),
        "reasoning is work"
    );
    assert_eq!(
        attempt_did_work(&[text("assistant", notice)]),
        None,
        "the attempt's start is not in view"
    );
}
