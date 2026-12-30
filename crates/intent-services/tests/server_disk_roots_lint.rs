//! Source lint: every production file that references a server disk root
//! (A7 design §7.1) is listed in [`SITES`] with its cloud storage class
//! ([`CloudClass`]):
//!
//! - [`CloudClass::Object`] — bytes move to S3 with Postgres pointers (O6/O7)
//! - [`CloudClass::Postgres`] — small metadata moves to Postgres rows (O2/O3)
//! - [`CloudClass::Scratch`] — ephemeral data under `<tenant>/scratch/`, wiped
//!   on tenant open and deleted on close
//! - [`CloudClass::NotOnServer`] — never runs on `intentd-server` for cloud
//!   tenants, enforced by one or more checked [`Gate`]s
//! - [`CloudClass::Process`] — process-level or desktop/local-only helper, not
//!   durable tenant data on `intentd-server`
//! - [`CloudClass::Repos`] — repository / worktree root handled by A3d
//!   (`RepositoryHost` / `intentd-repos`)
//!
//! The lint fails on an unlisted file, on a listed file that no longer
//! references a disk root, and on any listed [`Gate`] that no longer holds.

use std::path::Path;

use intentd_test_support::source_lint::{test_code_files, tokenize, workspace_root, TestCodeText};

/// What keeps a `NotOnServer` gate: a function whose body checks a required
/// token, or a fixed text snippet that must exist in a file.
enum Gate {
    Fn(&'static str, &'static str, &'static str),
    Text(&'static str, &'static str),
}

/// Cloud storage class of a production disk-root site (A7 design §7.1).
enum CloudClass {
    /// Bytes move to S3 (with Postgres pointers); carries the object kind.
    Object(&'static str),
    /// Moves to Postgres rows in the tenant database; carries the table name.
    Postgres(&'static str),
    /// Ephemeral data under `<tenant>/scratch/`, wiped at open and deleted on close.
    Scratch,
    /// Never runs on `intentd-server` for cloud tenants, enforced by `gates`.
    NotOnServer(&'static [Gate]),
    /// Process-level or desktop/local-only helper (not durable tenant data on
    /// `intentd-server`).
    Process(&'static str),
    /// Repository / worktree root handled by A3d (`RepositoryHost` / `intentd-repos`).
    Repos(&'static str),
}

const SERVE: &str = "crates/intentd-server/src/serve.rs";
const CATALOG: &str = "crates/intent-transport/src/catalog.rs";

const ORCHESTRATOR_MODE: Gate = Gate::Text(SERVE, ".with_orchestrator_mode(true)");
const NO_LOCAL_PROVIDER_SPAWN: Gate = Gate::Text(
    "crates/intent-services/src/agent_manager.rs",
    "if !self.services.may_spawn_provider_locally()",
);
const SKILLS_HOST_CATALOG_GATE: Gate = Gate::Text(
    "crates/intent-services/src/skills.rs",
    "if !scope.is_isolated()",
);
const SKILLS_BUNDLED_ROOT_ISOLATION_GATE: Gate = Gate::Fn(
    "crates/intent-services/src/skills.rs",
    "resolve_bundled_root",
    "CatalogScope::TenantIsolated { bundled_skills }",
);
const SKILLS_WATCHER_HOST_CATALOG_GATE: Gate = Gate::Text(
    "crates/intent-services/src/events/skills_watcher.rs",
    "if catalog.is_isolated()",
);
const PLUGINS_HOST_CATALOG_GATE: Gate = Gate::Text(
    "crates/intent-services/src/plugins.rs",
    "user.filter(|_| !policy.is_isolated())",
);
const MCP_SERVERS_HOST_CATALOG_GATE: Gate = Gate::Text(
    "crates/intent-services/src/mcp_servers.rs",
    "PluginPaths::for_catalog(policy)",
);
const REGISTRY_HOST_CATALOG_GATE: Gate = Gate::Text(
    "crates/intent-services/src/events/registry.rs",
    "let catalog = services.catalog_scope();",
);
const SECRET_SOURCE_HOST_CREDS_GATE: Gate = Gate::Fn(
    "crates/intent-services/src/lib.rs",
    "secret_source",
    "self.host_isolation_policy().allow_host_credentials",
);
const GH_SYNC_HOST_CREDS_GATE: Gate = Gate::Text(
    "crates/intent-services/src/lib.rs",
    "&& self.host_isolation_policy().allow_host_credentials;",
);
const GH_LOGOUT_HOST_CREDS_GATE: Gate = Gate::Text(
    "crates/intent-services/src/direct_secret_ops.rs",
    "self.host_isolation_policy().allow_host_credentials",
);
const SPECIALISTS_DIR_ISOLATION_GATE: Gate = Gate::Fn(
    "crates/intent-services/src/specialists.rs",
    "user_tier_for_catalog",
    "if catalog.is_isolated()",
);
const SPECIALISTS_NEW_ISOLATION_GATE: Gate = Gate::Fn(
    "crates/intent-services/src/specialists.rs",
    "new",
    "user_tier_for_catalog(user_dir, &catalog)",
);
const SPECIALISTS_REPLACEMENT_ISOLATION_GATE: Gate = Gate::Fn(
    "crates/intent-services/src/specialists.rs",
    "with_base_replacement",
    "user_tier_for_catalog(user_dir, &catalog)",
);
const SPECIALISTS_CLAUDE_ISOLATION_GATE: Gate = Gate::Fn(
    "crates/intent-services/src/specialists.rs",
    "claude_catalog_with_diagnostics",
    "if self.catalog.is_isolated()",
);
const SPECIALISTS_WATCHER_ISOLATION_GATE: Gate = Gate::Text(
    "crates/intent-services/src/events/specialists_watcher.rs",
    "user_store.is_some() || catalog.is_isolated()",
);
const SPECIALISTS_USER_DIR_ISOLATION_GATE: Gate = Gate::Fn(
    "crates/intent-services/src/lib.rs",
    "specialists_user_dir",
    "if self.host_catalog_policy().is_isolated()",
);
const WORKSPACE_JSON_ORCHESTRATOR_GATE: Gate = Gate::Text(
    "crates/intent-services/src/lib.rs",
    "&& !services.orchestrator_mode()",
);
const APP_FS_READ: Gate = Gate::Text(CATALOG, "(\"app.fs.read\", CloudRefusal::HeadExecution)");
const APP_FS_WRITE: Gate = Gate::Text(CATALOG, "(\"app.fs.write\", CloudRefusal::HeadExecution)");
const APP_FS_DELETE: Gate = Gate::Text(CATALOG, "(\"app.fs.delete\", CloudRefusal::HeadExecution)");
const APP_FS_LIST: Gate = Gate::Text(CATALOG, "(\"app.fs.list\", CloudRefusal::HeadExecution)");
const APP_FS_MKDIR: Gate = Gate::Text(CATALOG, "(\"app.fs.mkdir\", CloudRefusal::HeadExecution)");
const APP_FS_STAT: Gate = Gate::Text(CATALOG, "(\"app.fs.stat\", CloudRefusal::HeadExecution)");
const CLAUDE_AUTH_START: Gate = Gate::Fn(
    "crates/intent-services/src/claude_auth_flow.rs",
    "provider_auth_flow_start_impl",
    "self.refuse_in_orchestrator_mode(",
);
const HOST_FIND_BINARY: Gate = Gate::Text(
    CATALOG,
    "(\"host.findBinary\", CloudRefusal::HeadExecution)",
);
const HOST_LIST_DIR: Gate = Gate::Text(
    CATALOG,
    "(\"host.listDirectory\", CloudRefusal::HeadExecution)",
);
const HOST_CREATE_DIR: Gate = Gate::Text(
    CATALOG,
    "(\"host.createDirectory\", CloudRefusal::HeadExecution)",
);

/// The golden list of every production file that references a server disk root
/// (A7 design §1, §7.1), sorted by path.
const SITES: &[(&str, CloudClass)] = &[
    (
        "crates/intent-app/src/agents.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN, ORCHESTRATOR_MODE]),
    ),
    (
        "crates/intent-app/src/tenant.rs",
        CloudClass::Process(
            "tenant runtime startup wiring under tenant_dir; writes no durable tenant data",
        ),
    ),
    (
        "crates/intent-context/src/discovery.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN]),
    ),
    (
        "crates/intent-core/src/agent_configs.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN]),
    ),
    (
        "crates/intent-core/src/agent_logs.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN]),
    ),
    (
        "crates/intent-core/src/agent_tmp.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN]),
    ),
    (
        "crates/intent-core/src/chief_cwd.rs",
        CloudClass::Object("attachments"),
    ),
    (
        "crates/intent-core/src/config.rs",
        CloudClass::Process("process-level socket, pid, lock, and data_dir path helpers"),
    ),
    (
        "crates/intent-core/src/lib.rs",
        CloudClass::Process("re-exports chief_cwd_root and agent_*_root helpers"),
    ),
    (
        "crates/intent-core/src/path_utils.rs",
        CloudClass::Process("tilde and home_dir path normalization utility"),
    ),
    (
        "crates/intent-core/src/secrets.rs",
        CloudClass::Postgres("tenant_secret"),
    ),
    (
        "crates/intent-git/src/node_git.rs",
        CloudClass::Process("process-wide git receive hooks installed once per process"),
    ),
    (
        "crates/intent-git/src/repo_cache.rs",
        CloudClass::Repos("A3d: bare repository cache replaced by intentd-repos for cloud tenants"),
    ),
    (
        "crates/intent-object-store/src/fs.rs",
        CloudClass::Process(
            "local filesystem ObjectStore backend for single-host self-hosted orchestrators, dev, \
             CI, and RWX volumes; cloud tenants use S3ObjectStore only",
        ),
    ),
    (
        "crates/intent-providers/src/args.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN]),
    ),
    (
        "crates/intent-providers/src/discover.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN, HOST_FIND_BINARY]),
    ),
    (
        "crates/intent-pty/src/host/id_lease.rs",
        CloudClass::Process("per-owner PTY id floor under tenant_dir; ephemeral process state"),
    ),
    (
        "crates/intent-services/src/agent_manager.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN]),
    ),
    (
        "crates/intent-services/src/agent_ops.rs",
        CloudClass::Repos("A3d: workspace and chief cwd root resolution for agent launches"),
    ),
    (
        "crates/intent-services/src/agent_session.rs",
        CloudClass::Object("note-assets"),
    ),
    (
        "crates/intent-services/src/app_ops.rs",
        CloudClass::Object("apps"),
    ),
    (
        "crates/intent-services/src/app_ops/paths.rs",
        CloudClass::NotOnServer(&[
            APP_FS_READ,
            APP_FS_WRITE,
            APP_FS_DELETE,
            APP_FS_LIST,
            APP_FS_MKDIR,
            APP_FS_STAT,
        ]),
    ),
    (
        "crates/intent-services/src/attachment_upload.rs",
        CloudClass::Scratch,
    ),
    (
        "crates/intent-services/src/bundled_cli.rs",
        CloudClass::NotOnServer(&[ORCHESTRATOR_MODE, NO_LOCAL_PROVIDER_SPAWN, CLAUDE_AUTH_START]),
    ),
    (
        "crates/intent-services/src/checkout_ownership.rs",
        CloudClass::Repos("A3d: workspace checkout root ownership"),
    ),
    (
        "crates/intent-services/src/checkout_transfer.rs",
        CloudClass::Scratch,
    ),
    (
        "crates/intent-services/src/events/skills_watcher.rs",
        CloudClass::NotOnServer(&[
            ORCHESTRATOR_MODE,
            SKILLS_WATCHER_HOST_CATALOG_GATE,
            REGISTRY_HOST_CATALOG_GATE,
        ]),
    ),
    (
        "crates/intent-services/src/feature_api.rs",
        CloudClass::Process("accessor bridge exposing configured roots to feature crates"),
    ),
    (
        "crates/intent-services/src/file_ops.rs",
        CloudClass::Object("attachments"),
    ),
    (
        "crates/intent-services/src/home_routing.rs",
        CloudClass::Object("attachments"),
    ),
    (
        "crates/intent-services/src/image_dimensions.rs",
        CloudClass::Object("note-assets"),
    ),
    (
        "crates/intent-services/src/lib.rs",
        CloudClass::Object("note-assets"),
    ),
    (
        "crates/intent-services/src/orchestrator_create.rs",
        CloudClass::Repos("A3d: orchestrator workspace creation under RepositoryHost"),
    ),
    (
        "crates/intent-services/src/provider_profiles.rs",
        CloudClass::Postgres("provider_profile"),
    ),
    (
        "crates/intent-services/src/repository_admission/native_checkout.rs",
        CloudClass::Repos("A3d: native checkout admission gated for cloud tenants"),
    ),
    (
        "crates/intent-services/src/retire.rs",
        CloudClass::Repos("A3d: retired checkout revival gated by require_head_execution"),
    ),
    (
        "crates/intent-services/src/skills.rs",
        CloudClass::NotOnServer(&[
            ORCHESTRATOR_MODE,
            SKILLS_HOST_CATALOG_GATE,
            SKILLS_BUNDLED_ROOT_ISOLATION_GATE,
        ]),
    ),
    (
        "crates/intent-services/src/specialists.rs",
        CloudClass::Postgres("specialist_definition"),
    ),
    (
        "crates/intent-services/src/storage_guard.rs",
        CloudClass::Process("storage usage reporting across configured roots"),
    ),
    (
        "crates/intent-services/src/storage_ports.rs",
        CloudClass::Object("attachments,note-assets,apps,script-output"),
    ),
    (
        "crates/intent-svc-remote/src/local_runner.rs",
        CloudClass::NotOnServer(&[NO_LOCAL_PROVIDER_SPAWN]),
    ),
    (
        "crates/intent-svc-runtime/src/script_output_store.rs",
        CloudClass::Object("script-output"),
    ),
    (
        "crates/intent-svc-transfer/src/transfer.rs",
        CloudClass::Object("note-assets"),
    ),
    (
        "crates/intent-svc-transfer/src/transfer_export.rs",
        CloudClass::Scratch,
    ),
    (
        "crates/intent-svc-transfer/src/transfer_import.rs",
        CloudClass::Scratch,
    ),
    (
        "crates/intent-svc-transfer/src/transfer_materialize.rs",
        CloudClass::Object("note-assets"),
    ),
    (
        "crates/intent-transport/src/host_ops.rs",
        CloudClass::NotOnServer(&[HOST_LIST_DIR, HOST_CREATE_DIR]),
    ),
    (
        "crates/intent-transport/src/tls.rs",
        CloudClass::Process("process-level WSS TLS cert/key under process data_dir"),
    ),
    ("crates/intentd-server/src/lib.rs", CloudClass::Scratch),
    (
        "crates/intentd-server/src/listen.rs",
        CloudClass::Process("process-level UDS/WSS listener socket and cert files"),
    ),
    (
        "crates/intentd-server/src/main.rs",
        CloudClass::Process(
            "process-level startup wiring for self-hosted orchestrator local FsObjectStore default \
             and in-process RepoEngine cache; cloud tenants use S3 and intentd-repos only",
        ),
    ),
    (
        "crates/intentd-server/src/repos.rs",
        CloudClass::Repos(
            "shared ReposTransport and in-process RepoEngine pack cache for self-hosted \
             orchestrators; cloud tenants use intentd-repos",
        ),
    ),
    ("crates/intentd-server/src/serve.rs", CloudClass::Scratch),
];

/// The body of `fn name` in `src`: from its signature to its matching closing
/// brace.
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

fn check_gate(root: &Path, gate: &Gate) -> Result<(), String> {
    let read =
        |rel: &str| std::fs::read_to_string(root.join(rel)).map_err(|e| format!("read {rel}: {e}"));
    match gate {
        Gate::Fn(file, name, expected) => {
            let src = read(file)?;
            let body = fn_body(&src, name).ok_or_else(|| format!("{file}: no fn {name}"))?;
            if body.contains(expected) {
                Ok(())
            } else {
                Err(format!("{file}: fn {name} no longer checks `{expected}`"))
            }
        }
        Gate::Text(file, text) => {
            if read(file)?.contains(text) {
                Ok(())
            } else {
                Err(format!("{file}: the gate `{text}` is gone"))
            }
        }
    }
}

/// Whether non-test code in `src` references a server disk root (A7 §7.1):
/// `data_dir.join(`, `tenant_dir(`, `with_*_root(` / `with_*_dir(`,
/// `assets_root`, `workspaces_root`, `chief_cwd_root`,
/// `script_output_config.data_dir`, `apps_root(`, `agent_*_root(`,
/// `default_user_dir(`, or `home_dir(`.
fn touches_disk_root(src: &str, whole: bool) -> bool {
    if whole {
        return false;
    }
    let text = TestCodeText::new(src, false);
    let tokens = tokenize(&text.chars);

    let single_ident = tokens.iter().any(|t| {
        matches!(
            t.text.as_str(),
            "assets_root"
                | "workspaces_root"
                | "chief_cwd_root"
                | "feature_assets_root"
                | "feature_workspaces_root"
                | "feature_scratch_root"
                | "default_workspaces_root"
                | "default_apps_root"
        ) && !text.in_test(t.start)
    });
    if single_ident {
        return true;
    }

    let call_ident = tokens.windows(2).any(|w| {
        let [a, b] = w else {
            return false;
        };
        if !b.is("(") || text.in_test(a.start) {
            return false;
        }
        let name = a.text.as_str();
        matches!(
            name,
            "tenant_dir" | "apps_root" | "default_user_dir" | "home_dir"
        ) || (name.starts_with("with_") && (name.ends_with("_root") || name.ends_with("_dir")))
            || (name.starts_with("agent_") && name.ends_with("_root"))
    });
    if call_ident {
        return true;
    }

    let script_output_data_dir = tokens.windows(3).any(|w| {
        let [a, b, c] = w else {
            return false;
        };
        a.is("script_output_config") && b.is(".") && c.is("data_dir") && !text.in_test(a.start)
    });
    if script_output_data_dir {
        return true;
    }

    tokens.windows(4).any(|w| {
        let [a, b, c, d] = w else {
            return false;
        };
        a.is("data_dir") && b.is(".") && c.is("join") && d.is("(") && !text.in_test(a.start)
    })
}

fn is_excluded(rel: &str) -> bool {
    // Desktop-only binaries, test support, isolated repo service, and store migrations.
    rel.starts_with("crates/intentd/")
        || rel.starts_with("crates/intentd-sitter/")
        || rel.starts_with("crates/intentd-test-support/")
        || rel.starts_with("crates/intent-repo-engine/")
        || rel.contains("/test_support")
}

fn audit_sites(root: &Path, found: &[String], sites: &[(&str, CloudClass)]) -> Vec<String> {
    let mut problems = Vec::new();
    for rel in found {
        if !sites.iter().any(|(listed, _)| listed == rel) {
            problems.push(format!(
                "{rel} references a disk root and is not in SITES: classify its cloud storage \
                 route (Object, Postgres, Scratch, NotOnServer, Process, or Repos) and list it"
            ));
        }
    }
    for (listed, class) in sites {
        if !found.iter().any(|rel| rel == listed) {
            problems.push(format!(
                "{listed} is in SITES but no longer references a disk root: remove it"
            ));
        }
        match class {
            CloudClass::Object(kind) => {
                assert!(!kind.trim().is_empty(), "{listed}: name the object kind");
            }
            CloudClass::Postgres(table) => {
                assert!(
                    !table.trim().is_empty(),
                    "{listed}: name the Postgres table"
                );
            }
            CloudClass::Scratch => {}
            CloudClass::NotOnServer(gates) => {
                assert!(
                    !gates.is_empty(),
                    "{listed}: NotOnServer must list at least one checked gate"
                );
                for gate in *gates {
                    if let Err(why) = check_gate(root, gate) {
                        problems.push(format!("{listed}: {why}"));
                    }
                }
            }
            CloudClass::Process(why) | CloudClass::Repos(why) => {
                assert!(!why.trim().is_empty(), "{listed}: give the reason");
            }
        }
    }
    problems
}

#[test]
fn every_server_disk_root_site_is_classified() {
    let root = workspace_root();
    let found: Vec<String> = test_code_files(&root)
        .into_iter()
        .filter(|file| !is_excluded(&file.rel) && touches_disk_root(&file.src, file.whole))
        .map(|file| file.rel)
        .collect();
    let problems = audit_sites(&root, &found, SITES);
    let mut sorted: Vec<&str> = SITES.iter().map(|(rel, _)| *rel).collect();
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        SITES.iter().map(|(rel, _)| *rel).collect::<Vec<_>>(),
        "SITES must be sorted"
    );
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn orchestrator_host_isolation_gates_hold() {
    let root = workspace_root();
    let gates: &[(&str, &Gate)] = &[
        ("serve.rs orchestrator mode", &ORCHESTRATOR_MODE),
        ("skills.rs host-catalog gate", &SKILLS_HOST_CATALOG_GATE),
        (
            "skills.rs bundled-skills isolation gate",
            &SKILLS_BUNDLED_ROOT_ISOLATION_GATE,
        ),
        (
            "skills_watcher.rs host-catalog gate",
            &SKILLS_WATCHER_HOST_CATALOG_GATE,
        ),
        ("plugins.rs host-catalog gate", &PLUGINS_HOST_CATALOG_GATE),
        (
            "mcp_servers.rs host-catalog gate",
            &MCP_SERVERS_HOST_CATALOG_GATE,
        ),
        (
            "events/registry.rs host-catalog wiring",
            &REGISTRY_HOST_CATALOG_GATE,
        ),
        (
            "tenant_watch.rs HeadCheckouts forwards host_catalog_policy",
            &Gate::Fn(
                "crates/intentd-server/src/tenant_watch.rs",
                "host_catalog_policy",
                "WorkspaceApi::host_catalog_policy(&self.services)",
            ),
        ),
        (
            "tenant_watch.rs HeadCheckouts forwards catalog_scope",
            &Gate::Fn(
                "crates/intentd-server/src/tenant_watch.rs",
                "catalog_scope",
                "WorkspaceApi::catalog_scope(&self.services)",
            ),
        ),
        (
            "lib.rs secret_source host-credentials gate",
            &SECRET_SOURCE_HOST_CREDS_GATE,
        ),
        (
            "lib.rs github.connect gh_sync gate",
            &GH_SYNC_HOST_CREDS_GATE,
        ),
        (
            "direct_secret_ops.rs github.disconnect gh_sync gate",
            &GH_LOGOUT_HOST_CREDS_GATE,
        ),
        (
            "specialists.rs user_tier_for_catalog suppresses UserTier::Dir",
            &SPECIALISTS_DIR_ISOLATION_GATE,
        ),
        (
            "specialists.rs SpecialistsService::new uses user_tier_for_catalog",
            &SPECIALISTS_NEW_ISOLATION_GATE,
        ),
        (
            "specialists.rs SpecialistsService::with_base_replacement uses user_tier_for_catalog",
            &SPECIALISTS_REPLACEMENT_ISOLATION_GATE,
        ),
        (
            "specialists.rs claude_catalog_with_diagnostics host-catalog gate",
            &SPECIALISTS_CLAUDE_ISOLATION_GATE,
        ),
        (
            "specialists_watcher.rs host-catalog gate",
            &SPECIALISTS_WATCHER_ISOLATION_GATE,
        ),
        (
            "lib.rs specialists_user_dir host-catalog gate",
            &SPECIALISTS_USER_DIR_ISOLATION_GATE,
        ),
        (
            "lib.rs workspace.json skip guard for all orchestrators",
            &WORKSPACE_JSON_ORCHESTRATOR_GATE,
        ),
    ];
    let problems: Vec<String> = gates
        .iter()
        .filter_map(|(label, gate)| {
            check_gate(&root, gate)
                .err()
                .map(|e| format!("{label}: {e}"))
        })
        .collect();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn detector_and_audit_reject_unlisted_sites_and_broken_gates() {
    assert!(touches_disk_root(
        "fn f(data_dir: &Path) { let _ = data_dir.join(\"x\"); }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { let _ = tenant_dir(d, t); }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { s.with_assets_root(p); }",
        false
    ));
    assert!(touches_disk_root("fn f() { s.with_apps_dir(p); }", false));
    assert!(touches_disk_root(
        "fn f() { let _ = self.assets_root; }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { let _ = self.workspaces_root; }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { let _ = self.chief_cwd_root; }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { let _ = self.script_output_config.data_dir; }",
        false
    ));
    assert!(touches_disk_root("fn f() { let _ = apps_root(d); }", false));
    assert!(touches_disk_root(
        "fn f() { let _ = agent_logs_root(d); }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { let _ = default_user_dir(); }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { let _ = dirs::home_dir(); }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { let _ = self.feature_assets_root(); }",
        false
    ));
    assert!(touches_disk_root(
        "fn f() { let _ = default_workspaces_root(); }",
        false
    ));

    // Ignored in test files, #[cfg(test)] blocks, comments, and string literals.
    assert!(!touches_disk_root(
        "fn f() { let _ = self.assets_root; }",
        true
    ));
    assert!(!touches_disk_root(
        "#[cfg(test)]\nmod tests {\n    fn f() { let _ = self.assets_root; }\n}\n",
        false
    ));
    assert!(!touches_disk_root(
        "// data_dir.join(\"x\")\nfn f() { let _ = \"assets_root\"; }",
        false
    ));

    // Planted unlisted site must fail audit_sites.
    let root = workspace_root();
    let problems = audit_sites(
        &root,
        &["crates/intent-services/src/planted_unlisted.rs".to_string()],
        &[],
    );
    assert_eq!(problems.len(), 1);
    assert!(
        problems[0].contains("planted_unlisted.rs") && problems[0].contains("not in SITES"),
        "{problems:?}"
    );

    // Broken gates (both Text and Fn) must fail check_gate.
    let broken_text = Gate::Text(
        "crates/intent-services/src/lib.rs",
        "NONEXISTENT_GATE_SENTINEL_A7_O4",
    );
    assert!(check_gate(&root, &broken_text).is_err());

    let broken_fn = Gate::Fn(
        "crates/intent-services/src/retire.rs",
        "revive_retired_checkout_if_needed",
        "NONEXISTENT_GATE_SENTINEL_A7_O4",
    );
    assert!(check_gate(&root, &broken_fn).is_err());
}
