//! The request role's inventory of the state a `Services` holds (stateless
//! replicas stage C, `intent_core::request_scope`). Every `Services` field,
//! and every field of the event bus it hands events to, is classified:
//!
//! - `Local`: process-local state, wrapped in [`ProcessLocal`] with the
//!   field's name as its gate, so every access inside a request-write scope
//!   hits the tripwire (`request_scope::owner_local`);
//! - `Accepted`: process-local state a request-safe method may still reach,
//!   wrapped with `ProcessLocal::accepted` and listed in
//!   `ACCEPTED_OWNER_LOCAL` with what stage D needs instead;
//! - `CrossProcess`: a local lock in front of an ordering the store keeps
//!   across processes (the reason says which);
//! - `PerProcess`: per process on purpose; it never orders another
//!   process's writes;
//! - `Instrumented`: a part of the event bus whose entry points call the
//!   tripwire under the named gate;
//! - `Handle`, `Wired`, `TestSeam`: configuration, a component wired in by
//!   the composition root, or a test-only seam: not state a request writes.
//! - `Part`: state with its own inventory below.
//!
//! The golden test fails when a field is added, removed or reordered
//! without an entry, and when a field's kind disagrees with its type or its
//! constructor, so a new process-local map cannot slip in unseen.
//!
//! What it does not cover (stage D's boundary): the feature crates'
//! state behind `ports` / `features` (`intent-svc-*`), the `AgentManager`'s
//! own maps, and inner handles a part took out of a `ProcessLocal` at
//! construction (`AgentManager.workers`, the orchestrator's RPC limiter, the
//! tenant watch's worktree presence), which later accesses reach without a
//! `Deref`. None is reachable from today's request-safe methods.
//! `tenant_registry::request_role_inventory` in `intent-store` does the same
//! for the Postgres store's tenant state.

use intent_core::request_scope::ACCEPTED_OWNER_LOCAL;

/// How one field relates to request writes.
#[derive(Debug, Clone, Copy)]
enum Kind {
    /// Configuration, an override or an id: not state.
    Handle,
    /// A test-only park, probe or override.
    TestSeam,
    /// A component the composition root wires in (the reason).
    Wired(&'static str),
    /// A gate other processes see (the reason).
    CrossProcess(&'static str),
    /// Per process on purpose (the reason).
    PerProcess(&'static str),
    /// `ProcessLocal::new("<field>", ..)`: every access is a tripwire hit.
    Local,
    /// `ProcessLocal::accepted(<gate>, ..)`, `<gate>` in `ACCEPTED_OWNER_LOCAL`.
    Accepted(&'static str),
    /// Its entry points call the tripwire under this gate.
    Instrumented(&'static str),
    /// A part with its own inventory (the type).
    Part(&'static str),
}
use Kind::{
    Accepted, CrossProcess, Handle, Instrumented, Local, Part, PerProcess, TestSeam, Wired,
};

const SERVICES: &[(&str, Kind)] = &[
    ("store", Handle),
    ("assets_root", Handle),
    ("chief_cwd_root", Handle),
    (
        "upload_staging_budget",
        PerProcess(
            "per-process ephemeral upload staging byte budget for this pod's scratch volume (A7 §2.4, §6)",
        ),
    ),
    ("event_subscriptions", Local),
    ("event_bus", Part("EventBus")),
    ("agent_workers", Local),
    ("agent_steer", Local),
    ("agent_queues", Local),
    ("queue_versions_shown", Local),
    ("queue_submission_order", Local),
    ("draining_queue_entries", Local),
    ("draining_shutdown", Local),
    ("parked_recovery_sends", Local),
    ("agent_queue_persist_gate", Local),
    ("delivery_guards", Local),
    ("agent_queue_publish_gate", Local),
    ("browser_client_pin_gate", CrossProcess("orders this process's replies only; the pin and its delta commit together and the tab move reads the stored pin in its own transaction (Store::reassign_claimed_browser_tabs_to_pin)")),
    ("desktop", Local),
    ("browser_tab_gate", Local),
    ("agent_retirement_gates", Local),
    ("hold_release_timers", Local),
    ("pending_question_mutation_locks", CrossProcess("orders this process's writes only; each reads and writes the session metadata with its agent:updated in one store transaction (edit_agent_metadata_announced)")),
    ("pending_marker_mutation_park", TestSeam),
    ("session_stats_cache", Local),
    ("models_catalog", Local),
    ("auggie_bin", Handle),
    ("branches_ls_remote_base", Handle),
    ("one_shot_npx", Handle),
    ("auto_commit_timeout_ms", Handle),
    ("auto_commit_cooldown_ms", Handle),
    ("auto_commit_cooldowns", Local),
    ("repository_backfills", Local),
    ("worktree_presence", Local),
    ("workspace_setup_states", Local),
    ("client_remote_transport", Local),
    ("home_setups", Local),
    ("attached_attachment_invalidations", Local),
    ("archive_script_gates", Local),
    ("agent_subscriptions", Local),
    ("group_persist_lane", Local),
    ("delivery_tasks", Local),
    ("store_tasks", Local),
    ("settings_tasks", Local),
    ("primary_auth_admitted", Handle),
    ("terminal_tasks", Local),
    ("turn_start_tasks", Local),
    ("pending_delete_tasks", Local),
    ("host_exec_runtime", Local),
    ("provider_preparation", Local),
    ("startup_completion_recovery", Local),
    ("startup_completion_gate_held", Local),
    ("startup_resume_gate_held", Local),
    ("agent_failure_streaks", Local),
    ("pending_terminal_error", Local),
    ("failure_wake_dedup", Local),
    (
        "workspace_list_gate",
        PerProcess("caps this process's concurrent list reads on its own read pool; it orders no write"),
    ),
    ("interim_skipped_idles", Local),
    ("stale_report_interim_skips", Local),
    ("advisory_pending_interim_skips", Local),
    ("completion_deliveries_in_flight", Local),
    ("advisory_wake_periods", Local),
    ("secret_vault", Local),
    ("agent_manager", Local),
    ("source_control", Wired("a forge client; its state is the forge's")),
    ("linear_engine", Wired("a Linear client; its state is Linear's")),
    ("sentry_engine", Wired("a Sentry client; its state is Sentry's")),
    ("sentry_api_base_url", Handle),
    ("voice_engine", Wired("a transcription client")),
    ("autocomplete_upstream", Handle),
    ("workspace_vocabulary", Local),
    ("whisper_models", Local),
    ("worktree_locks", Local),
    ("checkout_lifecycle", Local),
    ("workspaces_root", Handle),
    ("base_refresh_timeout", Handle),
    ("warm_in_flight", Local),
    ("search_cancels", Local),
    ("agent_activity", Local),
    ("pty", Local),
    ("script_output_config", Handle),
    ("script_too_fast_ms", Handle),
    ("pulls", Local),
    ("pull_transfers", Local),
    ("script_parks", TestSeam),
    ("completion_classify_park", TestSeam),
    ("hook_wake_park", TestSeam),
    ("hook_eval_park", TestSeam),
    ("browser_pin_park", TestSeam),
    ("write_step_park", TestSeam),
    ("completion_claim_park", TestSeam),
    ("completion_flip_take_park", TestSeam),
    ("attention_write_park", TestSeam),
    ("unread_settle_entry_park", TestSeam),
    ("fold_hit_park", TestSeam),
    ("wake_archived_park", TestSeam),
    ("task_update_projection_park", TestSeam),
    ("archive_fence", Local),
    ("archive_tail_park", TestSeam),
    ("archive_predrop_park", TestSeam),
    ("queue_mutation_gate_park", TestSeam),
    ("secrets", Local),
    ("settings_registry", Local),
    ("settings_revision", Local),
    ("settings_revision_gate", Local),
    ("settings_secret_gates", Local),
    ("provider_profiles", Local),
    ("apps", Local),
    ("profile_activation", Local),
    ("specialists_user_tier", Handle),
    ("specialists_bundled_dir", Handle),
    ("mcp_hub", Local),
    ("mcp_events", Local),
    ("mcp_elicitations", Local),
    ("context_engine", Local),
    ("live_turns", Local),
    ("context_usages", Local),
    ("turn_bookkeeping", Local),
    ("usage_activity_stamped", Local),
    ("last_turn_silent_tails", Local),
    ("truncation_redrives", Local),
    ("quota_failover_chains", Local),
    ("quota_failover_replays", Local),
    ("pending_remote_failovers", Local),
    ("remote_model_switches", Local),
    ("provider_return_announcements", Local),
    ("provider_quota_cache", Local),
    ("pending_truncation_redrive", Local),
    ("background_job_reminders", Local),
    ("test_busy", TestSeam),
    ("deferred_attention", Local),
    ("attention_mutation_gates", CrossProcess("orders this process's raises and clears only; each clear appends its agent:updated in its store transaction and a surfacing appends its own only while its request is still the stored one (Store::surface_attention_request)")),
    ("line_attribution_debouncers", Local),
    ("last_activity_debouncers", Local),
    ("last_activity_debounce_gen", Local),
    ("idle_debouncers", Local),
    ("idle_debounce_gen", Local),
    ("last_display_statuses", Accepted("display_status_cache")),
    ("last_waiting_statuses", Accepted("display_status_cache")),
    ("scripts_running_state", Accepted("display_status_cache")),
    ("reverse_dispatch", Wired("the transport's reverse-dispatch handle")),
    ("server_control", Wired("the transport's listener control")),
    ("agent_rpc", Wired("the Assistant's RPC surface")),
    ("rpc_proposals", Local),
    ("backend_reports", Local),
    ("invite_links", Wired("the transport's invite link builder")),
    ("token_usage_watermarks", Local),
    ("github_auth_flow", Local),
    ("provider_auth_flow", Local),
    ("collaboration_auth", Local),
    ("github_login_base_uri", Handle),
    ("gitlab_auth", Local),
    ("gitlab_secret_store", Local),
    ("isolated_scratch_dir", TestSeam),
    ("gitlab_credential_gate", Local),
    ("repository_connection_directory", Local),
    ("daemon_boot_id", PerProcess("names this server incarnation")),
    ("repository_wire_owner", Wired("the owning Services allocation")),
    ("repository_review_capacity", Local),
    ("repository_resource_capacity", Local),
    ("repository_child_git_capacity", Local),
    ("repository_checkout_capacity", Local),
    ("repository_selection_capacity", Local),
    ("repository_lifecycle_registry", Local),
    ("principal_identity_refreshed_at", Local),
    ("identity_transition", Local),
    ("identity_rekey_generation", Local),
    ("principal_revocations", Local),
    ("media_ticket_authority", Wired("tenant-scoped HMAC signing keys for /media/<ticket>, derived from the tenant keyring on cloud and process-random on desktop")),
    ("push_relay", Local),
    ("executor_revocations", Local),
    ("machine_routes", Wired("the executor link's dial routes")),
    ("link_traffic", Local),
    ("executor_liveness", Wired("the executor link's liveness view")),
    ("human_instruction_authority", Local),
    ("discussion_control_gates", Local),
    ("invite_create_commit_pause", TestSeam),
    ("member_removal_commit_pause", TestSeam),
    ("invite_join_commit_pause", TestSeam),
    ("invite_join_admission_pause", TestSeam),
    ("member_removal_publication_pause", TestSeam),
    ("queue_drain_commit_pause", TestSeam),
    ("instruction_admitted_pause", TestSeam),
    ("presence", Local),
    ("github_api_base_uri", Handle),
    ("gitlab_api_base_uri", Handle),
    ("disk_usage", Local),
    ("storage_guard", Local),
    ("agent_list_cache", Local),
    ("turn_attachments", Local),
    ("periodic_commit_hold", TestSeam),
    ("git_diffs_inflight", Local),
    ("git_diffs_slow_warns", Local),
    ("git_diffs_walk_probe", TestSeam),
    ("git_status_cache", Local),
    ("git_status_scan_probe", TestSeam),
    ("ac_status_inflight", Local),
    ("hooks_max_per_agent", Handle),
    ("node_mode", Handle),
    ("run_mode", Handle),
    ("tenant_kind", Handle),
    ("orchestrator_head_execution", Handle),
    ("egress_allowlist", Handle),
    ("cloud_authority", Wired("the server's cloud token verifier and revocation set, shared by its tenants")),
    ("allow_test_clone_urls", TestSeam),
    ("replica", PerProcess("this process's view of its replica role: the lease holder its own watcher read and its own counters; it orders no write")),
    ("runtime_host", Handle),
    ("hook_eval_timeout", Handle),
    ("hook_clock_skew", TestSeam),
    ("hook_store_retry_base", Handle),
    ("hook_store_fault", TestSeam),
    ("suspend_tracker", Wired("the host's suspend tracker")),
    ("pr_monitor_feed", Local),
    ("job_wake", Local),
    ("pr_cache", Local),
    ("pr_discovery", Local),
    ("created_pr_retries", Local),
    ("issue_cache", Local),
    ("pr_cache_max_age_seconds", Handle),
    ("pr_read_park", TestSeam),
    ("pr_monitor_poll_seconds", Handle),
    ("pr_monitor_hourly_request_budget", Handle),
    ("pr_monitor_quota_share_percent", Handle),
    ("pr_monitor_debounce_seconds", Handle),
    ("pr_monitors_max_per_agent", Handle),
    ("pr_monitor_registration", Local),
    ("review_monitor_authorities", Local),
    ("review_monitor_deliveries", Local),
    ("test_review_monitoring_recipient", TestSeam),
    ("test_review_monitor_write_ready", TestSeam),
    ("test_pr_monitor_flush_lease_timeout", TestSeam),
    ("pr_monitor_fetch_timeout", Handle),
    ("pr_refresh_fetch_timeout", Handle),
    ("forge_pause_seen", Local),
    ("pending_workspace_deletes", Local),
    ("workspace_mutations", CrossProcess("orders this process's operations only; on a shared store the deletion also holds the workspace's WORKSPACE_DELETION_SCOPE lease, which every other process's create or message checks in its own write")),
    ("in_flight_workspace_ids", Local),
    ("node_restart_drain_parked", Local),
    ("interrupted_list_park", TestSeam),
    ("interrupted_resume_park", TestSeam),
    ("workspace_delete_test_gate", TestSeam),
    ("pending_delete_test_gate", TestSeam),
    ("pending_agent_deletes", Local),
    ("execution_invalidation", Local),
    ("execution_readiness", Local),
    ("attachment_uploads", Local),
    ("attachment_idempotency_inflight", Local),
    ("idempotency_inflight", CrossProcess("queues this process's same-key callers only; the store reservation (reserve_idempotency_key: reserve_idempotent, complete_idempotent) orders every process and replays the stored result")),
    (
        "ports",
        Wired("feature ports the composition root registers; each feature crate owns its state"),
    ),
    (
        "features",
        Wired("feature objects the composition root registers, frozen once the service is shared; each feature crate owns its state"),
    ),
];

const EVENT_BUS: &[(&str, Kind)] = &[
    ("store", Handle),
    ("tx", Instrumented("event_fanout")),
    ("writer_tx", Instrumented("event_writer")),
    (
        "writer",
        PerProcess("the writer task's handle, joined at shutdown"),
    ),
    (
        "attribution_names",
        PerProcess("a TTL cache of principal display names; a stale name only labels an event"),
    ),
    (
        "task_event_baselines",
        CrossProcess("the store's tenant state: the baseline is the shared task_projection row (commit_task_projection CAS)"),
    ),
    ("home_tap", Instrumented("event_fanout")),
    ("projection_commit_park", TestSeam),
];

/// The sources whose entry points call the tripwire for `Instrumented` parts.
const INSTRUMENTED_SOURCES: &[&str] = &[
    include_str!("events/bus.rs"),
    include_str!("events/bus/fabric.rs"),
];

/// `(name, type)` of every field of `pub struct <struct_name>` in `source`,
/// in order. Doc comments, comments and attributes are skipped; a type may
/// span lines.
fn fields(source: &str, struct_name: &str) -> Vec<(String, String)> {
    let start = format!("pub struct {struct_name} {{");
    let body = source
        .split_once(&start)
        .unwrap_or_else(|| panic!("no `{start}`"))
        .1;
    let body = body.split_once("\n}").expect("struct end").0;
    let code: String = body
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with("//") && !line.starts_with('#'))
        .map(|line| line.split_once(" //").map_or(line, |(code, _)| code))
        .collect::<Vec<_>>()
        .join(" ");
    let mut decls = Vec::new();
    let (mut depth, mut current) = (0_i32, String::new());
    for c in code.chars() {
        // The `>` of a `->` (in `dyn Fn() -> T`) closes nothing.
        let arrow = c == '>' && current.ends_with('-');
        match c {
            '<' | '(' | '[' => depth += 1,
            '>' | ')' | ']' if !arrow => depth -= 1,
            ',' if depth == 0 => {
                decls.push(std::mem::take(&mut current));
                continue;
            }
            _ => {}
        }
        current.push(c);
    }
    assert!(
        current.trim().is_empty(),
        "{struct_name}: trailing {current:?}"
    );
    decls
        .iter()
        .map(|decl| {
            let decl = decl.trim();
            // Any visibility: `pub`, `pub(crate)`, `pub(super)`, `pub(in ..)`.
            let rest = match decl.strip_prefix("pub") {
                Some(rest) if rest.starts_with('(') => {
                    rest.split_once(')').map_or(rest, |(_, after)| after)
                }
                Some(rest) if rest.starts_with(' ') => rest,
                _ => decl,
            };
            let (name, ty) = rest
                .split_once(':')
                .unwrap_or_else(|| panic!("{struct_name}: cannot read a field from {decl:?}"));
            let name = name.trim();
            assert!(
                !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
                "{struct_name}: cannot read a field from {decl:?}"
            );
            (
                name.to_owned(),
                ty.split_whitespace().collect::<Vec<_>>().join(" "),
            )
        })
        .collect()
}

/// The `Self { .. }` literal of the one `Services` constructor.
fn constructor(source: &str) -> &str {
    let start = source
        .find("let services = Self {")
        .expect("the Services constructor literal");
    let len = source[start..]
        .find("\n        };\n")
        .expect("the constructor literal's end");
    &source[start..start + len]
}

fn check(struct_name: &str, source: &str, inventory: &[(&str, Kind)]) {
    let declared = fields(source, struct_name);
    let names: Vec<&str> = declared.iter().map(|(name, _)| name.as_str()).collect();
    let listed: Vec<&str> = inventory.iter().map(|(name, _)| *name).collect();
    assert_eq!(
        names, listed,
        "classify every {struct_name} field in request_role_inventory.rs: Local (wrap it in \
         ProcessLocal), Accepted, CrossProcess, PerProcess, or not state (Handle, Wired, \
         TestSeam)"
    );
    for ((name, ty), (_, kind)) in declared.iter().zip(inventory) {
        let wrapped = ty.starts_with("ProcessLocal<");
        match kind {
            Local | Accepted(_) => assert!(
                wrapped,
                "{struct_name}.{name} is {kind:?}, so its type must be ProcessLocal<..>, not {ty}"
            ),
            _ => assert!(
                !wrapped,
                "{struct_name}.{name} is ProcessLocal, so classify it Local or Accepted"
            ),
        }
        match kind {
            Wired(why) | CrossProcess(why) | PerProcess(why) | Part(why) => {
                assert!(!why.is_empty(), "{struct_name}.{name}: say why");
            }
            Accepted(gate) => assert!(
                ACCEPTED_OWNER_LOCAL
                    .iter()
                    .any(|(listed, _)| listed == gate),
                "{struct_name}.{name}: {gate} is not in ACCEPTED_OWNER_LOCAL"
            ),
            Instrumented(gate) => {
                let calls = [
                    format!("request_scope::owner_local(\"{gate}\")"),
                    format!("request_scope::accepted_owner_local(\"{gate}\")"),
                ];
                assert!(
                    INSTRUMENTED_SOURCES
                        .iter()
                        .any(|src| calls.iter().any(|call| src.contains(call.as_str()))),
                    "{struct_name}.{name}: no tripwire call for {gate}"
                );
            }
            Handle | TestSeam | Local => {}
        }
    }
}

#[test]
fn every_services_field_is_classified_for_the_request_role() {
    let lib = include_str!("lib.rs");
    check("Services", lib, SERVICES);
    check("EventBus", include_str!("events/bus.rs"), EVENT_BUS);

    // Each wrapped field is made with its gate in the one constructor:
    // `Local` under its own name, `Accepted` under its listed gate.
    let literal: String = constructor(lib)
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    for (name, kind) in SERVICES {
        let made = match kind {
            Local => format!("{name}:ProcessLocal::new(\"{name}\","),
            Accepted(gate) => format!("{name}:ProcessLocal::accepted(\"{gate}\","),
            _ => continue,
        };
        assert!(
            literal.contains(&made),
            "Services.{name}: the constructor must make it with `{made} ..)`"
        );
    }
    // Nothing else makes process-local state under another name: a builder
    // swaps a value with `ProcessLocal::renew`, which keeps the gate.
    let made =
        lib.matches("ProcessLocal::new(").count() + lib.matches("ProcessLocal::accepted(").count();
    let wrapped = SERVICES
        .iter()
        .filter(|(_, kind)| matches!(kind, Local | Accepted(_)))
        .count();
    assert_eq!(
        made, wrapped,
        "lib.rs makes ProcessLocal state outside the constructor; use ProcessLocal::renew"
    );
}

#[test]
fn the_field_reader_handles_attributes_and_wrapped_types() {
    let source = "\
pub struct Sample {
    /// Docs.
    pub(crate) a: Arc<Mutex<HashMap<String, (u8, u16)>>>,
    #[cfg(test)]
    b:
        Option<(&'static str, Arc<Park>)>, // trailing
    #[expect(clippy::option_option)] // why
    pub c: Option<Option<PathBuf>>,
    d: Option<Arc<dyn Fn(u8) -> Result<(), String> + Send>>,
}
";
    assert_eq!(
        fields(source, "Sample"),
        vec![
            (
                "a".to_owned(),
                "Arc<Mutex<HashMap<String, (u8, u16)>>>".to_owned()
            ),
            (
                "b".to_owned(),
                "Option<(&'static str, Arc<Park>)>".to_owned()
            ),
            ("c".to_owned(), "Option<Option<PathBuf>>".to_owned()),
            (
                "d".to_owned(),
                "Option<Arc<dyn Fn(u8) -> Result<(), String> + Send>>".to_owned()
            ),
        ]
    );
}

#[test]
#[should_panic(expected = "classify every Sample field")]
fn a_new_field_fails_until_classified() {
    let source =
        "pub struct Sample {\n    a: u8,\n    queues: Arc<Mutex<HashMap<String, u8>>>,\n}\n";
    check("Sample", source, &[("a", Handle)]);
}

#[test]
#[should_panic(expected = "must be ProcessLocal")]
fn a_local_field_must_be_wrapped() {
    let source = "pub struct Sample {\n    queues: Arc<Mutex<HashMap<String, u8>>>,\n}\n";
    check("Sample", source, &[("queues", Local)]);
}

#[test]
#[should_panic(expected = "classify it Local or Accepted")]
fn a_wrapped_field_must_be_classified_process_local() {
    let source = "pub struct Sample {\n    queues: ProcessLocal<Arc<Mutex<u8>>>,\n}\n";
    check("Sample", source, &[("queues", Handle)]);
}
