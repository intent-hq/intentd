//! Source lint: every hub-repository and mirror-worktree entry point (A3d
//! design §12) is listed in [`ENTRY_POINTS`] with the `RepositoryHost` port
//! method(s) it routes through (or an explicit reason when a site does not fit
//! the port cleanly).
//!
//! The lint enforces at **function granularity** using the shared token reader
//! (`intentd_test_support::source_lint::tokenize`, ignoring comments, strings,
//! and test code) and fails on:
//! 1. Any unlisted file or unlisted function outside `intent-git` /
//!    `repository_host.rs` / `plugins/ops.rs` (A3e) that calls a hub/mirror
//!    primitive directly or calls a `RepositoryHost` port method.
//! 2. A direct hub/mirror primitive call inside a `Route::Port` function
//!    (bypassing the port).
//! 3. A stale entry in [`ENTRY_POINTS`] whose file or function no longer
//!    exists, or an unsorted table.
//! 4. A `Route::Port` entry whose function body stops calling any of its
//!    listed port methods.
//!
//! Limit: a call hidden behind a helper in another file is observed where the
//! helper lives.

use std::ops::Range;

use intentd_test_support::source_lint::{
    matching_close, test_code_files, tokenize, workspace_root, TestCodeText, Token,
};

/// Direct hub-repository / mirror-worktree primitives that must only be called
/// from `crates/intent-services/src/repository_host.rs` (or a `Route::Reason`
/// fallback/bridge in [`ENTRY_POINTS`]).
const HUB_PRIMITIVES: &[&str] = &[
    "delete_workspace_refs",
    "ensure_cached_repo",
    "ensure_cached_repo_with_egress",
    "ensure_cached_repo_with_options",
    "ensure_cached_repo_with_progress",
    "provision_cow_checkout",
    "provision_direct_checkout_with_progress",
    "provision_standalone_direct_checkout",
    "provision_worktree",
    "push_refspec",
    "remove_index_lock",
    "service_command",
    "upload_pack_command",
];

/// Port-level calls through `RepositoryHost` (or `Inbound` forwarding to it)
/// whose callers must be catalogued in [`ENTRY_POINTS`].
const PORT_CALLS: &[&str] = &[
    "create_home_push_sink",
    "delete_workspace_refs",
    "ensure_cached_repo",
    "ensure_cached_repo_with_egress",
    "ensure_cloud_repository",
    "follow_mirror",
    "forge_fetch",
    "forge_fetch_with_egress",
    "forge_has_refs",
    "forge_upload_pack_command",
    "forge_upload_pack_session",
    "holds_local_mirror",
    "import_cloud_bundle",
    "open_forge_upload_pack_session",
    "open_receive_pack_session",
    "open_upload_pack_session",
    "provision_cow_checkout",
    "provision_direct_checkout",
    "provision_standalone_direct_checkout",
    "provision_worktree",
    "push_refspec_to_forge",
    "push_to_forge",
    "read_git_config",
    "receive_pack_command",
    "receive_pack_session",
    "remove_lock_file",
    "upload_pack_command",
    "upload_pack_session",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum HitKind {
    Primitive,
    Port,
}

#[derive(Clone, Copy)]
struct Hit {
    kind: HitKind,
    symbol: &'static str,
    offset: usize,
}

enum Route {
    /// Function body must call every listed `RepositoryHost` / `Inbound`
    /// port method (and must not call direct `HUB_PRIMITIVES` directly).
    Port(&'static [&'static str]),
    /// Site that does not fit the port cleanly (fallback, bridge default, or
    /// deferred to a later step such as R7b/R11), with the reason.
    Reason(&'static str),
}

struct EntryPoint {
    file: &'static str,
    function: &'static str,
    route: Route,
}

const LIB: &str = "crates/intent-services/src/lib.rs";
const NODE_GIT: &str = "crates/intent-node-connections/src/git.rs";
const NODE_INBOUND: &str = "crates/intent-node-connections/src/inbound.rs";
const LINK_CHECKOUT: &str = "crates/intent-node-connections/src/link/checkout.rs";
const REMOTE_INBOUND: &str = "crates/intent-svc-remote/src/inbound.rs";
const TRANSFER_IMPORT: &str = "crates/intent-svc-transfer/src/transfer_import.rs";

/// Golden table of every §12 hub and mirror entry point, sorted by
/// `(file, function)`.
const ENTRY_POINTS: &[EntryPoint] = &[
    // §12 #2 / #3 / #4 / #5 / #11 — node-connections git sessions
    EntryPoint {
        file: NODE_GIT,
        function: "create_home_push_sink",
        route: Route::Port(&["create_home_push_sink"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "forge",
        route: Route::Reason(
            "routes forge refresh and ref checks through Inbound::forge_fetch / forge_has_refs -> RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "forge_checkout",
        route: Route::Port(&["remote_url"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "forge_refresh",
        route: Route::Reason(
            "standalone connector fallback when Inbound is absent; production calls route through Inbound::forge_fetch",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "forge_upload_pack_command",
        route: Route::Reason(
            "forwards to Inbound::forge_upload_pack_command -> RepositoryHost; local fallback when Inbound is absent",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "git_storage",
        route: Route::Port(&["git_storage"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "home_repository",
        route: Route::Reason(
            "resolves the home checkout or submodule path; pack execution and ref writes go through RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "module_of",
        route: Route::Reason(
            "resolves a local submodule worktree from gitlinks; cloud submodule routing is R7a/R11",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "new_sink",
        route: Route::Reason(
            "standalone connector fallback when Inbound is absent; production calls route through create_home_push_sink",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "open_forge_upload_pack_session",
        route: Route::Reason(
            "forwards to Inbound::open_forge_upload_pack_session -> RepositoryHost; local fallback when Inbound is absent",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "open_receive_pack_session",
        route: Route::Reason(
            "forwards to Inbound::open_receive_pack_session -> RepositoryHost; local fallback when Inbound is absent",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "open_upload_pack_session",
        route: Route::Reason(
            "forwards to Inbound::open_upload_pack_session -> RepositoryHost; local fallback when Inbound is absent",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "receive_pack_command",
        route: Route::Reason(
            "forwards to Inbound::receive_pack_command -> RepositoryHost; local fallback when Inbound is absent",
        ),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "received",
        route: Route::Port(&["git_storage", "follow_mirror"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "repository",
        route: Route::Port(&["create_home_push_sink"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "stopped_home_repository",
        route: Route::Port(&["create_home_push_sink"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "upload_pack_command",
        route: Route::Reason(
            "forwards to Inbound::upload_pack_command -> RepositoryHost; local fallback when Inbound is absent",
        ),
    },
    // §12 bridge trait defaults in intent-node-connections
    EntryPoint {
        file: NODE_INBOUND,
        function: "create_home_push_sink",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "follow_mirror",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "forge_fetch",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "forge_has_refs",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "forge_upload_pack_command",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "open_forge_upload_pack_session",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "open_receive_pack_session",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "open_upload_pack_session",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "receive_pack_command",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: NODE_INBOUND,
        function: "upload_pack_command",
        route: Route::Reason(
            "NodeInbound bridge default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    // §12 #4 / #5 — home head pinning & mirror follow
    EntryPoint {
        file: LINK_CHECKOUT,
        function: "pin_home_head",
        route: Route::Reason("uses &dyn GitStorage supplied by RepositoryHost::git_storage"),
    },
    EntryPoint {
        file: LINK_CHECKOUT,
        function: "settle_home_push_with_mirror",
        route: Route::Reason(
            "uses &dyn GitStorage and the follow_mirror callback supplied by RepositoryHost",
        ),
    },
    // §12 #2 — node-link pack session dispatcher & NodeGitAccess defaults
    EntryPoint {
        file: "crates/intent-node-link/src/git_session.rs",
        function: "forge_upload_pack_command",
        route: Route::Reason(
            "NodeGitAccess default for standalone link tests; HeadGitAccess forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: "crates/intent-node-link/src/git_session.rs",
        function: "open_forge_upload_pack_session",
        route: Route::Reason(
            "NodeGitAccess default wrapping forge_upload_pack_command; HeadGitAccess streams via RepositoryHost",
        ),
    },
    EntryPoint {
        file: "crates/intent-node-link/src/git_session.rs",
        function: "open_receive_pack_session",
        route: Route::Reason(
            "NodeGitAccess default wrapping receive_pack_command; HeadGitAccess streams via RepositoryHost",
        ),
    },
    EntryPoint {
        file: "crates/intent-node-link/src/git_session.rs",
        function: "open_upload_pack_session",
        route: Route::Reason(
            "NodeGitAccess default wrapping upload_pack_command; HeadGitAccess streams via RepositoryHost",
        ),
    },
    EntryPoint {
        file: "crates/intent-node-link/src/git_session.rs",
        function: "receive_pack_command",
        route: Route::Reason(
            "NodeGitAccess default for standalone link tests; HeadGitAccess forwards to RepositoryHost",
        ),
    },
    EntryPoint {
        file: "crates/intent-node-link/src/git_session.rs",
        function: "run_service",
        route: Route::Port(&[
            "open_forge_upload_pack_session",
            "open_receive_pack_session",
            "open_upload_pack_session",
        ]),
    },
    EntryPoint {
        file: "crates/intent-node-link/src/git_session.rs",
        function: "upload_pack_command",
        route: Route::Reason(
            "NodeGitAccess default for standalone link tests; HeadGitAccess forwards to RepositoryHost",
        ),
    },
    // §12 #1 — standalone CoW / direct checkout provisioning
    EntryPoint {
        file: "crates/intent-services/src/checkout_ownership.rs",
        function: "provision_independent_standalone_checkout",
        route: Route::Port(&[
            "provision_cow_checkout",
            "provision_standalone_direct_checkout",
        ]),
    },
    // §12 #9 — git metadata watcher
    EntryPoint {
        file: "crates/intent-services/src/events/git_metadata_watcher.rs",
        function: "start",
        route: Route::Reason(
            "server callers gate via WorkspaceApi::watches_checkout_here -> RepositoryHost::holds_local_mirror",
        ),
    },
    // §12 #9 — git-root maintenance
    EntryPoint {
        file: "crates/intent-services/src/git_root_maintenance.rs",
        function: "maintain_git_roots",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: "crates/intent-services/src/git_root_maintenance.rs",
        function: "maintain_workspace_git_roots",
        route: Route::Port(&["holds_local_mirror"]),
    },
    // §12 #9 — git status cache
    EntryPoint {
        file: "crates/intent-services/src/git_status_cache.rs",
        function: "get",
        route: Route::Reason(
            "caches local working-tree scans; homed workspaces route git.status to the home",
        ),
    },
    // §12 #6 / #8 — home routing & attachment short-circuit
    EntryPoint {
        file: "crates/intent-services/src/home_routing.rs",
        function: "keep_home_placement",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: "crates/intent-services/src/home_routing.rs",
        function: "orchestrator_holds_attachment_for_call",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: "crates/intent-services/src/home_routing.rs",
        function: "route_to_home",
        route: Route::Port(&["holds_local_mirror"]),
    },
    // §12 #7 — accept-changes.*
    EntryPoint {
        file: LIB,
        function: "ac_advance_trunk",
        route: Route::Port(&["push_refspec_to_forge"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_commit",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_create_pr",
        route: Route::Reason("uses forge REST API (SourceControl::create_pr), no hub clone"),
    },
    EntryPoint {
        file: LIB,
        function: "ac_emit_after_mutation",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_execute",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_get_status",
        route: Route::Port(&["holds_local_mirror", "remote_url"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_merge",
        route: Route::Port(&["holds_local_mirror", "push_refspec_to_forge", "remote_url"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_merge_pr",
        route: Route::Reason("uses forge REST API, no local git"),
    },
    EntryPoint {
        file: LIB,
        function: "ac_prepare",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_push",
        route: Route::Port(&[
            "holds_local_mirror",
            "push_refspec_to_forge",
            "push_to_forge",
            "remote_url",
        ]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_rebase_onto_trunk",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_reset_to_trunk",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_undo_commit",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_undo_push",
        route: Route::Port(&["holds_local_mirror", "push_refspec_to_forge", "remote_url"]),
    },
    // §12 #1 — workspace create (cloud repo registration or local hub clone + worktree/CoW/direct)
    EntryPoint {
        file: LIB,
        function: "create_workspace",
        route: Route::Port(&[
            "ensure_cached_repo_with_egress",
            "ensure_cloud_repository",
            "holds_local_mirror",
            "provision_cow_checkout",
            "provision_direct_checkout",
            "provision_worktree",
        ]),
    },
    // §12 #10 — workspace delete (ref deletion by prefix)
    EntryPoint {
        file: LIB,
        function: "delete_workspace_with_claim",
        route: Route::Port(&["delete_workspace_refs"]),
    },
    // §12 #6 — hub operations
    EntryPoint {
        file: LIB,
        function: "git_get_config",
        route: Route::Port(&["read_git_config"]),
    },
    EntryPoint {
        file: LIB,
        function: "git_get_remote_url",
        route: Route::Port(&["holds_local_mirror", "remote_url"]),
    },
    EntryPoint {
        file: LIB,
        function: "git_push",
        route: Route::Port(&[
            "holds_local_mirror",
            "push_refspec_to_forge",
            "push_to_forge",
            "remote_url",
        ]),
    },
    EntryPoint {
        file: LIB,
        function: "git_remove_lock_file",
        route: Route::Port(&["remove_lock_file"]),
    },
    // §12 #1 — opportunistic cache warm
    EntryPoint {
        file: LIB,
        function: "repo_warm_cache",
        route: Route::Port(&["ensure_cached_repo_with_egress"]),
    },
    // §12 #9 — watcher gate on Services
    EntryPoint {
        file: LIB,
        function: "watches_checkout_here",
        route: Route::Port(&["holds_local_mirror"]),
    },
    // §12 #1 — native checkout cache warm
    EntryPoint {
        file: "crates/intent-services/src/repository_admission/native_checkout.rs",
        function: "warm",
        route: Route::Port(&["holds_local_mirror"]),
    },
    // §12 #1 — GitLab native checkout (deferred to R11 per design §14 #6)
    EntryPoint {
        file: "crates/intent-services/src/repository_admission/native_checkout/create.rs",
        function: "provision",
        route: Route::Reason(
            "GitLab native checkout with wire credentials; deferred to R11 per A3d design §14 #6",
        ),
    },
    // §12 #10 — retire & revive
    EntryPoint {
        file: "crates/intent-services/src/retire.rs",
        function: "provision_standalone_revive",
        route: Route::Port(&["provision_direct_checkout", "remote_url"]),
    },
    EntryPoint {
        file: "crates/intent-services/src/retire.rs",
        function: "reclone_evicted_revive_cache",
        route: Route::Port(&["ensure_cached_repo_with_egress"]),
    },
    EntryPoint {
        file: "crates/intent-services/src/retire.rs",
        function: "revive_retired_checkout",
        route: Route::Port(&["holds_local_mirror", "provision_worktree"]),
    },
    // §12 #4 — GitStorage users & NodeInbound bridge in intent-svc-remote
    EntryPoint {
        file: "crates/intent-svc-remote/src/homes.rs",
        function: "home_restore",
        route: Route::Reason(
            "reads/writes refs through crate::git_storage -> RepositoryHost::git_storage",
        ),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "create_home_push_sink",
        route: Route::Port(&["create_home_push_sink"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "follow_mirror",
        route: Route::Port(&["follow_mirror"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "forge_fetch",
        route: Route::Port(&["forge_fetch_with_egress"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "forge_has_refs",
        route: Route::Port(&["forge_has_refs"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "forge_upload_pack_command",
        route: Route::Port(&["forge_upload_pack_session"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "git_storage",
        route: Route::Port(&["git_storage"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "open_forge_upload_pack_session",
        route: Route::Port(&["open_forge_upload_pack_session"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "open_receive_pack_session",
        route: Route::Port(&["open_receive_pack_session"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "open_upload_pack_session",
        route: Route::Port(&["open_upload_pack_session"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "receive_pack_command",
        route: Route::Port(&["receive_pack_session"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "remote_url",
        route: Route::Port(&["remote_url"]),
    },
    EntryPoint {
        file: REMOTE_INBOUND,
        function: "upload_pack_command",
        route: Route::Port(&["upload_pack_session"]),
    },
    EntryPoint {
        file: "crates/intent-svc-remote/src/launch.rs",
        function: "forge_fetch_launch",
        route: Route::Port(&["remote_url"]),
    },
    EntryPoint {
        file: "crates/intent-svc-remote/src/launch.rs",
        function: "forge_launch",
        route: Route::Port(&["remote_url"]),
    },
    EntryPoint {
        file: "crates/intent-svc-remote/src/launch.rs",
        function: "write_module_base_ref",
        route: Route::Reason(
            "reads/writes refs through crate::git_storage -> RepositoryHost::git_storage",
        ),
    },
    EntryPoint {
        file: "crates/intent-svc-remote/src/lib.rs",
        function: "git_storage",
        route: Route::Port(&["git_storage"]),
    },
    // §12 #1 — workspace transfer import directly into the repository service
    EntryPoint {
        file: TRANSFER_IMPORT,
        function: "materialize_imported_git",
        route: Route::Port(&["holds_local_mirror", "import_cloud_bundle"]),
    },
    EntryPoint {
        file: TRANSFER_IMPORT,
        function: "rollback_imported_git",
        route: Route::Port(&["delete_workspace_refs"]),
    },
    EntryPoint {
        file: TRANSFER_IMPORT,
        function: "workspace_import_commit_body",
        route: Route::Port(&["holds_local_mirror"]),
    },
    // §12 #9 — server watcher gate
    EntryPoint {
        file: "crates/intentd-server/src/tenant_watch.rs",
        function: "get_workspace",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: "crates/intentd-server/src/tenant_watch.rs",
        function: "list_workspaces",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: "crates/intentd-server/src/tenant_watch.rs",
        function: "watches_checkout_here",
        route: Route::Port(&["holds_local_mirror"]),
    },
];

/// Locate the token index range `(body_start_tok..=body_end_tok)` and char
/// range `(body_start_char..=body_end_char)` of every non-test `fn <name>`
/// definition in `tokens`.
fn fn_spans(
    tokens: &[Token],
    text: &TestCodeText,
    name: &str,
) -> Vec<(Range<usize>, Range<usize>)> {
    let mut spans = Vec::new();
    let mut i = 0;
    while i + 2 < tokens.len() {
        if tokens[i].is("fn")
            && tokens[i + 1].is(name)
            && !text.in_test(tokens[i].start)
            && (tokens[i + 2].is("(") || tokens[i + 2].is("<"))
        {
            // Advance past parameter list and return type to the opening `{`
            // (stopping at `;` for trait declarations without a body).
            let mut j = i + 2;
            while j < tokens.len() {
                if tokens[j].is(";") {
                    break;
                }
                if tokens[j].is("{") {
                    if let Some(close) = matching_close(tokens, j) {
                        spans.push((j..close + 1, tokens[j].start..tokens[close].end));
                        i = close;
                    }
                    break;
                }
                j += 1;
            }
        }
        i += 1;
    }
    spans
}

/// Find hub/mirror primitive calls or `RepositoryHost` port calls in non-test
/// code of `src`, with their char offset and classification.
fn hub_hits_in(tokens: &[Token], text: &TestCodeText) -> Vec<Hit> {
    let mut hits = Vec::new();

    for (idx, pair) in tokens.windows(2).enumerate() {
        let [a, b] = pair else { continue };
        if text.in_test(a.start) || !b.is("(") {
            continue;
        }
        let preceded_by_dot = idx > 0 && tokens[idx - 1].is(".");
        if preceded_by_dot {
            if let Some(&port) = PORT_CALLS.iter().find(|p| a.is(p)) {
                hits.push(Hit {
                    kind: HitKind::Port,
                    symbol: port,
                    offset: a.start,
                });
            }
        } else if let Some(&prim) = HUB_PRIMITIVES.iter().find(|p| a.is(p)) {
            // Skip `fn <prim>(` definitions themselves.
            let is_fn_def = idx > 0 && tokens[idx - 1].is("fn");
            if !is_fn_def {
                hits.push(Hit {
                    kind: HitKind::Primitive,
                    symbol: prim,
                    offset: a.start,
                });
            }
        }
    }

    // Qualified `push::push(` (avoids matching `Vec::push`), `forge::refresh(`,
    // `forge::seed_from_origin(`, `forge::has_refs(`, and `Repository::init_bare(`.
    for w in tokens.windows(4) {
        let [a, b, c, d] = w else { continue };
        if text.in_test(a.start) || !b.is("::") || !d.is("(") {
            continue;
        }
        let sym = if a.is("push") && c.is("push") {
            Some("push::push")
        } else if a.is("forge") && c.is("refresh") {
            Some("forge::refresh")
        } else if a.is("forge") && c.is("seed_from_origin") {
            Some("forge::seed_from_origin")
        } else if a.is("forge") && c.is("has_refs") {
            Some("forge::has_refs")
        } else if a.is("Repository") && c.is("init_bare") {
            Some("Repository::init_bare")
        } else {
            None
        };
        if let Some(symbol) = sym {
            hits.push(Hit {
                kind: HitKind::Primitive,
                symbol,
                offset: a.start,
            });
        }
    }

    hits
}

fn verify_file(rel: &str, src: &str, whole: bool, entries: &[&EntryPoint]) -> Vec<String> {
    if whole {
        return Vec::new();
    }
    let text = TestCodeText::new(src, false);
    let tokens = tokenize(&text.chars);
    let hits = hub_hits_in(&tokens, &text);
    let mut problems = Vec::new();

    // Resolve each listed entry point's token & char spans and verify its route.
    let mut listed_spans: Vec<(&EntryPoint, Range<usize>)> = Vec::new();
    for entry in entries {
        let spans = fn_spans(&tokens, &text, entry.function);
        if spans.is_empty() {
            problems.push(format!("{rel}: no fn {}", entry.function));
            continue;
        }
        match entry.route {
            Route::Port(methods) => {
                if methods.is_empty() {
                    problems.push(format!(
                        "{rel}: fn {} has empty Route::Port",
                        entry.function
                    ));
                }
                for method in methods {
                    let called = spans.iter().any(|(tok_range, _)| {
                        tokens[tok_range.clone()].windows(3).any(|w| {
                            let [dot, ident, paren] = w else {
                                return false;
                            };
                            dot.is(".")
                                && ident.is(method)
                                && paren.is("(")
                                && !text.in_test(ident.start)
                        })
                    });
                    if !called {
                        problems.push(format!(
                            "{rel}: fn {} no longer calls RepositoryHost method `{method}`",
                            entry.function
                        ));
                    }
                }
            }
            Route::Reason(why) => {
                if why.trim().is_empty() {
                    problems.push(format!(
                        "{rel}: fn {} needs a non-empty reason",
                        entry.function
                    ));
                }
            }
        }
        for (_, char_range) in spans {
            listed_spans.push((entry, char_range));
        }
    }

    // Every hit in this file must fall inside a listed entry point's body, and
    // direct hub primitives are forbidden inside Route::Port functions.
    for hit in hits {
        let owner = listed_spans
            .iter()
            .find(|(_, range)| range.contains(&hit.offset))
            .map(|(entry, _)| *entry);
        match owner {
            None => {
                let line = src[..hit.offset].bytes().filter(|&b| b == b'\n').count() + 1;
                problems.push(format!(
                    "{rel}:{line}: unlisted hub/mirror operation `{}` — route through \
                     RepositoryHost and add its function to ENTRY_POINTS",
                    hit.symbol
                ));
            }
            Some(entry)
                if hit.kind == HitKind::Primitive && matches!(entry.route, Route::Port(_)) =>
            {
                let line = src[..hit.offset].bytes().filter(|&b| b == b'\n').count() + 1;
                problems.push(format!(
                    "{rel}:{line}: fn {} is Route::Port but calls hub primitive `{}` directly",
                    entry.function, hit.symbol
                ));
            }
            Some(_) => {}
        }
    }

    problems
}

fn is_excluded(rel: &str) -> bool {
    rel.starts_with("crates/intent-git/")
        || rel.contains("/test_support")
        || rel.starts_with("crates/intentd-test-support/")
        || rel.starts_with("crates/intentd/src/executor/")
        // The central repository service itself (A3d-R6).
        || rel.starts_with("crates/intentd-repos/")
        // The local implementation of RepositoryHost itself.
        || rel == "crates/intent-services/src/repository_host.rs"
        // The cloud RepositoryHost implementation calling intentd-repos (A3d-R7a).
        || rel == "crates/intentd-server/src/repos.rs"
        // Plugin installs are A3e, not A3d.
        || rel == "crates/intent-services/src/plugins/ops.rs"
}

#[test]
fn every_hub_entry_point_is_listed_and_routes_through_repository_host() {
    let root = workspace_root();
    let mut problems = Vec::new();
    let mut seen_files = std::collections::HashSet::new();

    for file in test_code_files(&root) {
        if is_excluded(&file.rel) {
            continue;
        }
        seen_files.insert(file.rel.clone());
        let entries: Vec<&EntryPoint> =
            ENTRY_POINTS.iter().filter(|e| e.file == file.rel).collect();
        problems.extend(verify_file(&file.rel, &file.src, file.whole, &entries));
    }

    // Catch ENTRY_POINTS rows naming a missing/deleted file.
    for entry in ENTRY_POINTS {
        if !seen_files.contains(entry.file) {
            problems.push(format!("{}: listed file not found", entry.file));
        }
    }

    // ENTRY_POINTS must stay sorted by (file, function).
    let keys: Vec<(&str, &str)> = ENTRY_POINTS.iter().map(|e| (e.file, e.function)).collect();
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    assert_eq!(
        sorted, keys,
        "ENTRY_POINTS must be sorted by (file, function)"
    );

    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn detector_fails_on_planted_unlisted_hub_site() {
    let cases = [
        "fn f() { intent_git::worktree::provision_worktree(a, b); }",
        "fn f() { intent_git::push::push(w, \"origin\", b, false, None); }",
        "fn f() { intent_git::push::push_refspec(w, \"origin\", \"HEAD\", b, false, None); }",
        "fn f() { intent_git::node_git::delete_workspace_refs(r, id); }",
        "fn f() { intent_git::worktree::remove_index_lock(w); }",
        "fn f() { intent_git::node_git::service_command(s, r, rem); }",
        "fn f() { forge::refresh(r, u, None); }",
        "fn f() { git2::Repository::init_bare(p); }",
        "fn f() { svc.repository_host().push_to_forge(w, r, b, false, None); }",
    ];
    for src in cases {
        let problems = verify_file("crates/example/src/planted.rs", src, false, &[]);
        assert!(!problems.is_empty(), "expected violation for: {src}");
    }

    // Normal Vec::push and test-only code are not hub sites.
    assert!(verify_file(
        "crates/example/src/clean.rs",
        "fn f(v: &mut Vec<u8>) { v.push(1); } #[cfg(test)] mod t { fn g() { intent_git::worktree::provision_worktree(a, b); } }",
        false,
        &[],
    )
    .is_empty());
}

#[test]
fn detector_catches_unlisted_fn_inside_a_listed_file_and_comment_spoofing() {
    let listed = EntryPoint {
        file: "crates/example/src/lib.rs",
        function: "git_remove_lock_file",
        route: Route::Port(&["remove_lock_file"]),
    };

    // Unlisted sibling function calling a hub primitive in a listed file MUST fail.
    let sibling_bypass = r#"
        fn git_remove_lock_file() { self.repository_host().remove_lock_file(w); }
        fn sneaky_helper() { intent_git::push::push_refspec(w, "origin", "HEAD", b, false, None); }
    "#;
    let problems = verify_file(
        "crates/example/src/lib.rs",
        sibling_bypass,
        false,
        &[&listed],
    );
    assert!(
        problems.iter().any(|p| p.contains("push_refspec")),
        "expected unlisted sibling violation, got: {problems:?}"
    );

    // Comment spoofing `.remove_lock_file(` MUST fail.
    let spoofed = "fn git_remove_lock_file() { /* .remove_lock_file( */ }";
    let problems = verify_file("crates/example/src/lib.rs", spoofed, false, &[&listed]);
    assert!(
        problems.iter().any(|p| p.contains("no longer calls")),
        "expected comment-spoofed port check to fail, got: {problems:?}"
    );

    // Direct primitive call inside a Route::Port function MUST fail even if it also calls the port.
    let direct_and_port = "fn git_remove_lock_file() { self.repository_host().remove_lock_file(w); intent_git::worktree::remove_index_lock(w); }";
    let problems = verify_file(
        "crates/example/src/lib.rs",
        direct_and_port,
        false,
        &[&listed],
    );
    assert!(
        problems.iter().any(|p| p.contains("calls hub primitive")),
        "expected direct primitive inside Route::Port to fail, got: {problems:?}"
    );
}

#[test]
fn no_r7b_deferrals_remain_in_entry_points() {
    let deferred: Vec<String> = ENTRY_POINTS
        .iter()
        .filter_map(|e| match e.route {
            Route::Reason(why) if why.contains("R7b") => {
                Some(format!("{}::{} ({why})", e.file, e.function))
            }
            _ => None,
        })
        .collect();
    assert!(
        deferred.is_empty(),
        "every §12 entry must be routed for cloud (no R7b deferrals remaining): {deferred:?}"
    );
}
