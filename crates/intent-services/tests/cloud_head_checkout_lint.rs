//! Source lint: a cloud tenant (`TenantKind::Cloud`, monorepo cloud
//! accounts design §6.8, "head checkouts: Off") makes no repository
//! checkout on the server host. Every file that creates a repository on the
//! daemon's disk (calls one of [`PRIMITIVES`], opens the qualified
//! repository cache with `.cache(`, calls git2 `Repository::init` /
//! `Repository::clone`, or runs `git clone`) is
//! listed in [`SITES`] with what keeps it from doing so for a cloud tenant
//! without a machine or sandbox home. The lint fails on an unlisted file, on
//! a listed one that no longer creates a repository, and on a gate that no
//! longer holds: a named function that stops asking `require_head_execution`
//! / `tenant_kind().is_cloud()`, or a fixed text that is gone.
//!
//! Known remainder ([`Cloud::Hub`]): a workspace *with* a home still has its
//! hub repository and a read-only mirror worktree on the server (monorepo
//! `docs/protocol/methods/nodes.md`, "The home checkout"); `workspace.create`
//! makes them, and the hub operations (`git.push`, `git.getConfig`,
//! `git.getRemoteUrl`, `git.removeLockFile`, pull request create, merge and
//! publish) and `accept-changes.*` run on them. Moving the
//! hub off the server is a separate change. Updating an existing checkout
//! (the mirror following `home/head`) is not a creation site. Behaviour tests:
//! `intent-services/src/tests/cloud_head_checkout.rs`. Limit: a call through
//! a helper in another file is seen only where the helper lives.

use intentd_test_support::source_lint::{test_code_files, tokenize, workspace_root, TestCodeText};

/// Functions that clone, check out or initialize a repository on disk.
const PRIMITIVES: &[&str] = &[
    "clone_exact",
    "clone_exact_with_egress",
    "ensure_cached_repo",
    "ensure_cached_repo_with_egress",
    "ensure_cached_repo_with_options",
    "ensure_cached_repo_with_progress",
    "initialize_repository_blocking",
    "initialize_repository_for_create",
    "perform_clone",
    "provision_cow_checkout",
    "provision_direct_checkout_with_progress",
    "provision_standalone_direct_checkout",
    "provision_worktree",
    "QualifiedRepositoryCache",
    "RepoBuilder",
];

/// What keeps a gate: a function (file from the workspace root, `fn` name)
/// whose body asks the cloud gate, or a fixed text that must be in a file.
enum Gate {
    Fn(&'static str, &'static str),
    Text(&'static str, &'static str),
}

/// How a cloud tenant is kept from creating a listed file's repositories
/// on the server host.
enum Cloud {
    /// Refused for a cloud tenant without a home at these gates.
    Gated(&'static [Gate]),
    /// Gated as [`Cloud::Gated`]; with a home it also makes the hub and
    /// mirror the server keeps (the known remainder in the module doc).
    Hub(&'static [Gate]),
    /// Not an entry point of its own: the helper every gated caller goes
    /// through; the reason.
    Helper(&'static str),
    /// Creates a repository on the server that is not a workspace checkout,
    /// still open for cloud tenants; the reason.
    Open(&'static str),
}

const LIB: &str = "crates/intent-services/src/lib.rs";
const CATALOG: &str = "crates/intent-transport/src/catalog.rs";
const CREATE: Gate = Gate::Text(
    LIB,
    "services.require_head_execution(\"a repository workspace\")",
);
const GIT_CLONE: Gate = Gate::Text(CATALOG, "(\"git.clone\", CloudRefusal::HeadExecution)");
const WARM_REPO_CACHE: Gate = Gate::Text(LIB, "self.require_head_execution(\"repo.warmCache\")");
const INITIALIZE: Gate = Gate::Text(
    CATALOG,
    "\"workspace.initializeRepository\",\n        CloudRefusal::HeadExecution",
);
const REVIVE: Gate = Gate::Text(
    "crates/intent-services/src/retire.rs",
    "self.require_head_execution(\"reviving a retired checkout\")",
);
const IMPORT: Gate = Gate::Fn(
    "crates/intent-svc-transfer/src/transfer_import.rs",
    "materialize_imported_git",
);
const NATIVE_WARM: Gate = Gate::Fn(
    "crates/intent-services/src/repository_admission/native_checkout.rs",
    "warm",
);

// The plugin folder is the server process's own, shared by every tenant:
// isolated tenants (cloud and self-hosted orchestrators) change no plugin, at
// the method gate and in the service.
const PLUGIN_INSTALL: Gate = Gate::Text(LIB, "self.refuse_isolated_plugins(\"plugin.install\")?");
const PLUGIN_UPDATE: Gate = Gate::Text(LIB, "self.refuse_isolated_plugins(\"plugin.update\")?");
const PLUGIN_INSTALL_METHOD: Gate = Gate::Text(
    CATALOG,
    "(\"plugin.install\", CloudRefusal::SharedServerState)",
);
const PLUGIN_UPDATE_METHOD: Gate = Gate::Text(
    CATALOG,
    "(\"plugin.update\", CloudRefusal::SharedServerState)",
);

/// The golden list of files that create a repository on disk.
const SITES: &[(&str, Cloud)] = &[
    (
        "crates/intent-node-connections/src/git.rs",
        Cloud::Open(
            "an empty bare sink in the temp folder takes a deleted workspace's last \
             home push and is removed after it; it holds no checkout",
        ),
    ),
    (
        "crates/intent-node-connections/src/inbound.rs",
        Cloud::Open(
            "Inbound bridge default for the empty bare home-push sink in standalone \
             connector tests; holds no checkout",
        ),
    ),
    (
        "crates/intent-repo-engine/src/engine.rs",
        Cloud::Open(
            "the central repository service engine (`intentd-repos`) runs `git clone --mirror` \
             into a disposable scratch directory inside the isolated repository service pod, \
             never on `intentd-server`",
        ),
    ),
    (
        "crates/intent-repo-engine/src/maintenance.rs",
        Cloud::Open(
            "the central repository service engine (`intentd-repos`) runs compaction and weekly \
             full repacks in a disposable scratch repository inside the isolated repository \
             service pod, never on `intentd-server`",
        ),
    ),
    (
        "crates/intent-services/src/checkout_ownership.rs",
        Cloud::Hub(&[CREATE]),
    ),
    (
        "crates/intent-services/src/clone_ops.rs",
        Cloud::Helper("the network clone `workspace.create` and `git.clone` call"),
    ),
    (
        LIB,
        Cloud::Hub(&[CREATE, GIT_CLONE, WARM_REPO_CACHE, INITIALIZE]),
    ),
    (
        "crates/intent-services/src/plugins/ops.rs",
        Cloud::Gated(&[
            PLUGIN_INSTALL,
            PLUGIN_UPDATE,
            PLUGIN_INSTALL_METHOD,
            PLUGIN_UPDATE_METHOD,
        ]),
    ),
    (
        "crates/intent-services/src/repository_admission/native_checkout.rs",
        Cloud::Gated(&[NATIVE_WARM]),
    ),
    (
        "crates/intent-services/src/repository_admission/native_checkout/create.rs",
        Cloud::Hub(&[CREATE]),
    ),
    (
        "crates/intent-services/src/repository_host.rs",
        Cloud::Helper("local-disk implementation of RepositoryHost; callers enforce cloud gates"),
    ),
    (
        "crates/intent-services/src/retire.rs",
        Cloud::Gated(&[REVIVE]),
    ),
    (
        "crates/intent-services/src/source_control_auth_ops/checkout.rs",
        Cloud::Helper("builds the qualified cache warm and create fill"),
    ),
    (
        "crates/intent-svc-transfer/src/transfer_materialize.rs",
        Cloud::Gated(&[IMPORT]),
    ),
    (
        "crates/intentd-server/src/repos.rs",
        Cloud::Helper(
            "remote RepositoryHost client for intentd-repos; its provision_worktree trait impl \
             always refuses local-disk worktree creation",
        ),
    ),
];

/// The body of `fn name` in `src`: from its signature to its matching
/// closing brace.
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

fn check_gate(root: &std::path::Path, gate: &Gate) -> Result<(), String> {
    let read =
        |rel: &str| std::fs::read_to_string(root.join(rel)).map_err(|e| format!("read {rel}: {e}"));
    match gate {
        Gate::Fn(file, name) => {
            let src = read(file)?;
            let body = fn_body(&src, name).ok_or_else(|| format!("{file}: no fn {name}"))?;
            if body.contains("require_head_execution(")
                || body.contains("tenant_kind().is_cloud()")
                || body.contains("host_isolation_policy().allow_head_execution")
            {
                Ok(())
            } else {
                Err(format!(
                    "{file}: fn {name} no longer asks require_head_execution / \
                     tenant_kind().is_cloud() / host_isolation_policy().allow_head_execution"
                ))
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

/// Whether non-test code of `src` creates a repository: a call to a
/// [`PRIMITIVES`] function (or a path through the cache type), a
/// `.cache(` call opening the qualified repository cache, or a `"clone"`
/// git argument.
fn creates_repositories(src: &str, whole: bool) -> bool {
    if whole {
        return false;
    }
    let text = TestCodeText::new(src, false);
    let tokens = tokenize(&text.chars);
    let primitive = tokens.windows(2).any(|pair| {
        let [a, b] = pair else {
            return false;
        };
        PRIMITIVES.iter().any(|p| a.is(p)) && (b.is("(") || b.is("::")) && !text.in_test(a.start)
    });
    let qualified_cache = tokens.windows(3).any(|w| {
        let [a, b, c] = w else {
            return false;
        };
        a.is(".") && b.is("cache") && c.is("(") && !text.in_test(b.start)
    });
    // git2: `Repository::init(` / `::clone(` and friends.
    let git2 = tokens.windows(3).any(|w| {
        let [a, b, c] = w else {
            return false;
        };
        a.is("Repository")
            && b.is("::")
            && ["init", "init_opts", "init_bare", "clone", "clone_recurse"]
                .iter()
                .any(|f| c.is(f))
            && !text.in_test(a.start)
    });
    if primitive || qualified_cache || git2 {
        return true;
    }
    // Literals are blanked in `text.chars`: find the git argument in the
    // source, by char offset.
    let chars: Vec<char> = src.chars().collect();
    let needle: Vec<char> = "\"clone\"".chars().collect();
    chars
        .windows(needle.len())
        .enumerate()
        .any(|(at, window)| window == needle.as_slice() && !text.in_test(at))
}

fn is_excluded(rel: &str) -> bool {
    // The primitives' own crate, test support, and the machine executor.
    rel.starts_with("crates/intent-git/")
        || rel.contains("/test_support")
        || rel.starts_with("crates/intentd-test-support/")
        || rel.starts_with("crates/intentd/src/executor/")
}

#[test]
fn every_repository_creation_file_is_kept_off_the_server_for_cloud_tenants() {
    let root = workspace_root();
    let found: Vec<String> = test_code_files(&root)
        .into_iter()
        .filter(|file| !is_excluded(&file.rel) && creates_repositories(&file.src, file.whole))
        .map(|file| file.rel)
        .collect();
    let mut problems = Vec::new();
    for rel in &found {
        if !SITES.iter().any(|(listed, _)| listed == rel) {
            problems.push(format!(
                "{rel} creates a repository on disk and is not in SITES: refuse it for a \
                 cloud tenant without a home (Services::require_head_execution) and list it"
            ));
        }
    }
    for (listed, cloud) in SITES {
        if !found.iter().any(|rel| rel == listed) {
            problems.push(format!(
                "{listed} is in SITES but creates no repository: remove it"
            ));
        }
        let gates: &[Gate] = match cloud {
            Cloud::Gated(gates) | Cloud::Hub(gates) => gates,
            Cloud::Helper(why) | Cloud::Open(why) => {
                assert!(!why.trim().is_empty(), "{listed}: give the reason");
                &[]
            }
        };
        for gate in gates {
            if let Err(why) = check_gate(&root, gate) {
                problems.push(format!("{listed}: {why}"));
            }
        }
    }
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
fn the_detector_sees_primitives_and_clone_outside_test_code_only() {
    assert!(creates_repositories(
        "fn a() { intent_git::worktree::provision_worktree(r, w); }",
        false
    ));
    assert!(creates_repositories(
        "fn a() { let c = QualifiedRepositoryCache::new(r); }",
        false
    ));
    assert!(creates_repositories(
        "fn a() { cmd.args([\"clone\", \"--depth\", \"1\"]); }",
        false
    ));
    assert!(creates_repositories(
        "fn a() { let c = connection.cache(&root, url)?; }",
        false
    ));
    assert!(creates_repositories(
        "fn a() { git2::Repository::init(&path)?; }",
        false
    ));
    assert!(creates_repositories(
        "fn a() { git2::build::RepoBuilder::new().clone(url, p)?; }",
        false
    ));
    assert!(creates_repositories(
        "fn a() { intent_git::clone_exact(url, p)?; }",
        false
    ));
    assert!(!creates_repositories(
        "fn a() { git2::Repository::open(&path)?; }",
        false
    ));
    assert!(!creates_repositories("fn a() { let c = cache(); }", false));
    assert!(!creates_repositories(
        "fn a() { provision_worktree(r, w); }",
        true
    ));
    assert!(!creates_repositories(
        "#[cfg(test)]\nmod tests {\n    fn b() { provision_worktree(r, w); git(&[\"clone\"]); }\n}\n",
        false
    ));
    assert!(!creates_repositories(
        "// provision_worktree( in a comment\nfn a() { let s = \"provision_worktree(\"; }",
        false
    ));
}
