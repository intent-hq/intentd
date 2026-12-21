//! Source lint: every hub-repository and mirror-worktree entry point (A3d
//! design §12) is listed in [`ENTRY_POINTS`] with the `RepositoryHost` port
//! method(s) it routes through (or an explicit reason when a site does not fit
//! the port cleanly).
//!
//! The lint fails on:
//! 1. An unlisted file outside `intent-git` / `repository_host.rs` /
//!    `plugins/ops.rs` (A3e) that calls a hub/mirror primitive directly or
//!    touches `RepositoryHost`.
//! 2. A stale entry in [`ENTRY_POINTS`] whose file or function no longer
//!    exists, or an unsorted table.
//! 3. A `Route::Port` entry whose function body stops calling any of its
//!    listed port methods.
//!
//! Limit: a call hidden behind a helper in another file is observed where the
//! helper lives.

use intentd_test_support::source_lint::{test_code_files, tokenize, workspace_root, TestCodeText};

/// Direct hub-repository / mirror-worktree primitives that must only be called
/// from [`crates/intent-services/src/repository_host.rs`] (or listed with a
/// reason in [`ENTRY_POINTS`]).
const HUB_PRIMITIVES: &[&str] = &[
    "delete_workspace_refs",
    "ensure_cached_repo",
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
    "follow_mirror",
    "forge_fetch",
    "forge_upload_pack_command",
    "forge_upload_pack_session",
    "holds_local_mirror",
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

enum Route {
    /// Function body must call every listed `RepositoryHost` / `Inbound`
    /// port method.
    Port(&'static [&'static str]),
    /// Site that does not fit the port cleanly (fallback, test-only, or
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
const LINK_CHECKOUT: &str = "crates/intent-node-connections/src/link/checkout.rs";

/// Golden table of every §12 hub and mirror entry point, sorted by
/// `(file, function)`.
const ENTRY_POINTS: &[EntryPoint] = &[
    // §12 #2 / #3 / #4 / #5 / #11 — node-connections git sessions & inbound bridge
    EntryPoint {
        file: NODE_GIT,
        function: "create_home_push_sink",
        route: Route::Port(&["create_home_push_sink"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "forge",
        route: Route::Port(&["forge_fetch"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "forge_checkout",
        route: Route::Port(&["remote_url"]),
    },
    EntryPoint {
        file: NODE_GIT,
        function: "forge_upload_pack_command",
        route: Route::Port(&["forge_upload_pack_command"]),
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
        function: "receive_pack_command",
        route: Route::Port(&["receive_pack_command"]),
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
        route: Route::Port(&["upload_pack_command"]),
    },
    // §12 bridge trait in intent-node-connections
    EntryPoint {
        file: "crates/intent-node-connections/src/inbound.rs",
        function: "create_home_push_sink",
        route: Route::Reason(
            "Inbound bridge trait default for standalone connector tests; intent-svc-remote forwards to RepositoryHost",
        ),
    },
    // §12 #4 / #5 — home head pinning & mirror follow
    EntryPoint {
        file: LINK_CHECKOUT,
        function: "pin_home_head",
        route: Route::Reason(
            "uses &dyn GitStorage supplied by RepositoryHost::git_storage",
        ),
    },
    EntryPoint {
        file: LINK_CHECKOUT,
        function: "settle_home_push_with_mirror",
        route: Route::Reason(
            "uses &dyn GitStorage and the follow_mirror callback supplied by RepositoryHost",
        ),
    },
    // §12 #2 — node-link pack session dispatcher
    EntryPoint {
        file: "crates/intent-node-link/src/git_session.rs",
        function: "run_service",
        route: Route::Port(&[
            "forge_upload_pack_command",
            "receive_pack_command",
            "upload_pack_command",
        ]),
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
    // §12 #9 — git metadata watcher & status cache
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
        function: "orchestrator_holds_attachment_for_call",
        route: Route::Port(&["holds_local_mirror"]),
    },
    EntryPoint {
        file: "crates/intent-services/src/home_routing.rs",
        function: "route_to_home",
        route: Route::Reason(
            "hub ops (git.push, git.getConfig, git.getRemoteUrl, git.removeLockFile) return Ok(None) to run on RepositoryHost",
        ),
    },
    // §12 #7 — accept-changes.*
    EntryPoint {
        file: LIB,
        function: "ac_commit",
        route: Route::Reason(
            "local checkout mutation; moves to home calls for cloud tenants in R7b",
        ),
    },
    EntryPoint {
        file: LIB,
        function: "ac_create_pr",
        route: Route::Reason("uses forge REST API (SourceControl::create_pr), no hub clone"),
    },
    EntryPoint {
        file: LIB,
        function: "ac_get_status",
        route: Route::Reason(
            "reads local mirror status; moves to GitHub API / home in R7b",
        ),
    },
    EntryPoint {
        file: LIB,
        function: "ac_merge",
        route: Route::Reason(
            "local checkout mutation; moves to home calls for cloud tenants in R7b",
        ),
    },
    EntryPoint {
        file: LIB,
        function: "ac_merge_pr",
        route: Route::Reason("uses forge REST API, no local git"),
    },
    EntryPoint {
        file: LIB,
        function: "ac_push",
        route: Route::Port(&["remote_url", "push_to_forge"]),
    },
    EntryPoint {
        file: LIB,
        function: "ac_rebase_onto_trunk",
        route: Route::Reason(
            "local checkout mutation; moves to home calls for cloud tenants in R7b",
        ),
    },
    EntryPoint {
        file: LIB,
        function: "ac_reset_to_trunk",
        route: Route::Reason(
            "local checkout mutation; moves to home calls for cloud tenants in R7b",
        ),
    },
    EntryPoint {
        file: LIB,
        function: "ac_undo_commit",
        route: Route::Reason(
            "local checkout mutation; moves to home calls for cloud tenants in R7b",
        ),
    },
    EntryPoint {
        file: LIB,
        function: "ac_undo_push",
        route: Route::Port(&["push_refspec_to_forge"]),
    },
    // §12 #1 — workspace create (hub clone + worktree/CoW/direct)
    EntryPoint {
        file: LIB,
        function: "create_workspace",
        route: Route::Port(&[
            "ensure_cached_repo",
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
        route: Route::Port(&["remote_url"]),
    },
    EntryPoint {
        file: LIB,
        function: "git_push",
        route: Route::Port(&["push_to_forge", "remote_url"]),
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
        route: Route::Port(&["ensure_cached_repo"]),
    },
    // §12 #9 — watcher gate on Services
    EntryPoint {
        file: LIB,
        function: "watches_checkout_here",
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
        route: Route::Port(&["provision_direct_checkout"]),
    },
    EntryPoint {
        file: "crates/intent-services/src/retire.rs",
        function: "reclone_evicted_revive_cache",
        route: Route::Port(&["ensure_cached_repo"]),
    },
    EntryPoint {
        file: "crates/intent-services/src/retire.rs",
        function: "revive_retired_checkout",
        route: Route::Port(&["provision_worktree"]),
    },
    // §12 #4 — GitStorage users in intent-svc-remote
    EntryPoint {
        file: "crates/intent-svc-remote/src/homes.rs",
        function: "home_restore",
        route: Route::Reason("reads/writes refs through crate::git_storage -> RepositoryHost::git_storage"),
    },
    EntryPoint {
        file: "crates/intent-svc-remote/src/inbound.rs",
        function: "git_storage",
        route: Route::Port(&["git_storage"]),
    },
    EntryPoint {
        file: "crates/intent-svc-remote/src/launch.rs",
        function: "write_module_base_ref",
        route: Route::Reason("reads/writes refs through crate::git_storage -> RepositoryHost::git_storage"),
    },
    EntryPoint {
        file: "crates/intent-svc-remote/src/lib.rs",
        function: "git_storage",
        route: Route::Port(&["git_storage"]),
    },
    // §12 #9 — server watcher gate
    EntryPoint {
        file: "crates/intentd-server/src/tenant_watch.rs",
        function: "watches_checkout_here",
        route: Route::Port(&["holds_local_mirror"]),
    },
];

/// Extract the body of `fn <name>` from `src`, from its signature to its
/// matching closing brace.
fn fn_body<'a>(src: &'a str, name: &str) -> Option<&'a str> {
    let start = src
        .find(&format!("fn {name}("))
        .or_else(|| src.find(&format!("fn {name}<")))?;
    let open = start + src[start..].find('{')?;
    let mut depth = 0usize;
    for (offset, ch) in src[open..].char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&src[start..=open + offset]);
                }
            }
            _ => {}
        }
    }
    None
}

/// Find hub/mirror primitive calls or `RepositoryHost` port calls in non-test
/// code of `src`.
fn hub_hits(src: &str, whole: bool) -> Vec<&'static str> {
    if whole {
        return Vec::new();
    }
    let text = TestCodeText::new(src, false);
    let tokens = tokenize(&text.chars);
    let mut hits: Vec<&'static str> = Vec::new();

    for pair in tokens.windows(2) {
        let [a, b] = pair else { continue };
        if text.in_test(a.start) {
            continue;
        }
        if b.is("(") {
            if let Some(&prim) = HUB_PRIMITIVES.iter().find(|p| a.is(p)) {
                if !hits.contains(&prim) {
                    hits.push(prim);
                }
            }
            if let Some(&port) = PORT_CALLS.iter().find(|p| a.is(p)) {
                if !hits.contains(&port) {
                    hits.push(port);
                }
            }
        }
    }

    // Qualified `intent_git::push::push(` (avoid matching `Vec::push`).
    for w in tokens.windows(4) {
        let [a, b, c, d] = w else { continue };
        if text.in_test(a.start) {
            continue;
        }
        if a.is("push") && b.is("::") && c.is("push") && d.is("(") && !hits.contains(&"push::push")
        {
            hits.push("push::push");
        }
    }

    // `Repository::init_bare(` (home-push sink creation).
    for w in tokens.windows(4) {
        let [a, b, c, d] = w else { continue };
        if text.in_test(a.start) {
            continue;
        }
        if a.is("Repository")
            && b.is("::")
            && c.is("init_bare")
            && d.is("(")
            && !hits.contains(&"Repository::init_bare")
        {
            hits.push("Repository::init_bare");
        }
    }

    hits.sort_unstable();
    hits
}

fn verify_entry_point(src: &str, entry: &EntryPoint) -> Result<(), String> {
    let body = fn_body(src, entry.function)
        .ok_or_else(|| format!("{}: no fn {}", entry.file, entry.function))?;
    match entry.route {
        Route::Port(methods) => {
            if methods.is_empty() {
                return Err(format!(
                    "{}: fn {} has empty Route::Port",
                    entry.file, entry.function
                ));
            }
            for method in methods {
                let needle = format!(".{method}(");
                if !body.contains(&needle) {
                    return Err(format!(
                        "{}: fn {} no longer calls RepositoryHost method `{method}`",
                        entry.file, entry.function
                    ));
                }
            }
            Ok(())
        }
        Route::Reason(why) => {
            if why.trim().is_empty() {
                Err(format!(
                    "{}: fn {} needs a non-empty reason",
                    entry.file, entry.function
                ))
            } else {
                Ok(())
            }
        }
    }
}

fn is_excluded(rel: &str) -> bool {
    rel.starts_with("crates/intent-git/")
        || rel.contains("/test_support")
        || rel.starts_with("crates/intentd-test-support/")
        || rel.starts_with("crates/intentd/src/executor/")
        // The local implementation of RepositoryHost itself.
        || rel == "crates/intent-services/src/repository_host.rs"
        // Plugin installs are A3e, not A3d.
        || rel == "crates/intent-services/src/plugins/ops.rs"
}

#[test]
fn every_hub_entry_point_is_listed_and_routes_through_repository_host() {
    let root = workspace_root();
    let mut problems = Vec::new();

    // 1. Every file with hub/mirror primitives or RepositoryHost calls must be listed.
    for file in test_code_files(&root) {
        if is_excluded(&file.rel) {
            continue;
        }
        let hits = hub_hits(&file.src, file.whole);
        if !hits.is_empty() && !ENTRY_POINTS.iter().any(|e| e.file == file.rel) {
            problems.push(format!(
                "{} touches hub/mirror operations ({}) and is not in ENTRY_POINTS: \
                 route it through RepositoryHost and add it to the golden",
                file.rel,
                hits.join(", ")
            ));
        }
    }

    // 2. Every listed entry point must exist and still call its port method(s).
    for entry in ENTRY_POINTS {
        match std::fs::read_to_string(root.join(entry.file)) {
            Ok(src) => {
                if let Err(err) = verify_entry_point(&src, entry) {
                    problems.push(err);
                }
            }
            Err(err) => problems.push(format!("read {}: {err}", entry.file)),
        }
    }

    // 3. ENTRY_POINTS must stay sorted by (file, function).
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
    assert!(!hub_hits(
        "fn f() { intent_git::worktree::provision_worktree(a, b); }",
        false
    )
    .is_empty());
    assert!(!hub_hits(
        "fn f() { intent_git::push::push(w, \"origin\", b, false, None); }",
        false
    )
    .is_empty());
    assert!(!hub_hits(
        "fn f() { intent_git::node_git::delete_workspace_refs(r, id); }",
        false
    )
    .is_empty());
    assert!(!hub_hits(
        "fn f() { intent_git::worktree::remove_index_lock(w); }",
        false
    )
    .is_empty());
    assert!(!hub_hits(
        "fn f() { intent_git::node_git::service_command(s, r, rem); }",
        false
    )
    .is_empty());
    assert!(!hub_hits("fn f() { git2::Repository::init_bare(p); }", false).is_empty());
    assert!(!hub_hits(
        "fn f() { svc.repository_host().push_to_forge(w, r, b, false, None); }",
        false
    )
    .is_empty());

    // Normal Vec::push is not a hub site.
    assert!(hub_hits("fn f(v: &mut Vec<u8>) { v.push(1); }", false).is_empty());

    // Test-only code is ignored.
    assert!(hub_hits(
        "#[cfg(test)] mod t { fn f() { intent_git::worktree::provision_worktree(a, b); } }",
        false
    )
    .is_empty());
}

#[test]
fn port_check_fails_when_listed_site_stops_calling_port() {
    let entry = EntryPoint {
        file: "crates/example/src/lib.rs",
        function: "git_remove_lock_file",
        route: Route::Port(&["remove_lock_file"]),
    };
    let routed = "fn git_remove_lock_file() { self.repository_host().remove_lock_file(w); }";
    let bypassed = "fn git_remove_lock_file() { intent_git::worktree::remove_index_lock(w); }";
    assert!(verify_entry_point(routed, &entry).is_ok());
    assert!(verify_entry_point(bypassed, &entry).is_err());
}
