//! Source lint: a cloud tenant (`TenantKind::Cloud`, monorepo cloud
//! accounts design §6.8) runs nothing on the server host, so every file
//! that starts a *workload* (user, agent or model code: a call to the
//! containment helpers `Workload::new(`, `host_exec_workload(` or
//! `pty_launch(`, which `intent-core/tests/workload_spawn_lint.rs` makes
//! every such spawn use) and every background job kind is classified here
//! with what keeps it off the server for a cloud tenant. [`SITES`] and
//! [`JOBS`] are the golden lists. The lint fails on an unlisted workload
//! file or job kind, on a listed one that is gone, and on a gate that no
//! longer holds: a named function that no longer asks
//! `require_head_execution` / `tenant_kind()`, or a fixed text that is gone.
//!
//! Method-level refusals and the every-method classification live in
//! `intent-transport` (`catalog::CLOUD_TENANT_REFUSED_METHODS`, golden
//! `tests/goldens/cloud_tenant_methods.txt`). Limit: a spawn through a
//! builder in another file is seen only where the builder lives.

use intentd_test_support::source_lint::{test_code_files, tokenize, workspace_root, TestCodeText};

/// What keeps a gate: a function (file from the workspace root, `fn`
/// name) whose body asks the head-execution gate, or a fixed text that
/// must be in a file.
enum Gate {
    Fn(&'static str, &'static str),
    Text(&'static str, &'static str),
}

/// How a cloud tenant is kept from running a listed file's workloads on the
/// server host.
enum Cloud {
    /// Refused for a cloud tenant at these gates.
    Gated(&'static [Gate]),
    /// Never runs in `intentd-server` for any tenant; the gate that holds
    /// that (the server runs every tenant as an orchestrator, or refuses
    /// stdio MCP servers).
    NeverOnServer(&'static [Gate]),
    /// Not a spawn site of its own: the helper or host every gated caller
    /// spawns through; the reason.
    Helper(&'static str),
    /// Runs on a machine (the `intentd` binary's executor), never on the
    /// server.
    Machine,
}

const SERVER: &str = "crates/intentd-server/src/serve.rs";
const RUNTIME: &str = "crates/intent-svc-runtime/src/runtime.rs";
const ORCHESTRATOR: Gate = Gate::Text(SERVER, ".with_orchestrator_mode(true)");
const STDIO_MCP: Gate = Gate::Text(SERVER, "services.mcp_hub().refuse_stdio();");
const TERMINAL: Gate = Gate::Fn(RUNTIME, "terminal_create");
const SETUP: Gate = Gate::Fn(RUNTIME, "run_setup_script");
const ARCHIVE: Gate = Gate::Fn(RUNTIME, "run_archive_script");
const SCRIPT: Gate = Gate::Fn(
    "crates/intent-svc-runtime/src/script_ops/home_runs.rs",
    "resolve_target",
);
const EXEC: Gate = Gate::Fn("crates/intent-services/src/host_exec.rs", "prepare");
const EXEC_STREAM: Gate = Gate::Fn(
    "crates/intent-services/src/host_exec_stream.rs",
    "start_stream",
);
const APP_EXEC: Gate = Gate::Text(
    "crates/intent-transport/src/catalog.rs",
    "(\"app.exec.run\", CloudRefusal::HeadExecution)",
);

/// The golden list of workload spawn files, by workspace-relative path.
const SITES: &[(&str, Cloud)] = &[
    (
        "crates/intent-acp/src/spawn.rs",
        Cloud::NeverOnServer(&[ORCHESTRATOR]),
    ),
    (
        "crates/intent-core/src/workload.rs",
        Cloud::Helper("the containment helper itself"),
    ),
    (
        "crates/intent-pty/src/host.rs",
        Cloud::Helper("the PTY host terminals, scripts and exec streams spawn through"),
    ),
    (
        "crates/intent-services/src/acp_adapter.rs",
        Cloud::NeverOnServer(&[ORCHESTRATOR]),
    ),
    (
        "crates/intent-services/src/app_ops/exec.rs",
        Cloud::Gated(&[APP_EXEC]),
    ),
    (
        "crates/intent-services/src/enhance_ops.rs",
        Cloud::NeverOnServer(&[ORCHESTRATOR]),
    ),
    (
        "crates/intent-services/src/host_exec.rs",
        Cloud::Gated(&[EXEC]),
    ),
    (
        "crates/intent-services/src/host_exec_stream.rs",
        Cloud::Gated(&[EXEC_STREAM]),
    ),
    (
        "crates/intent-services/src/mcp_servers.rs",
        Cloud::NeverOnServer(&[STDIO_MCP]),
    ),
    (
        "crates/intent-services/src/unsloth_server.rs",
        Cloud::NeverOnServer(&[ORCHESTRATOR]),
    ),
    (
        "crates/intent-svc-runtime/src/archive_runner.rs",
        Cloud::Gated(&[ARCHIVE]),
    ),
    (
        "crates/intent-svc-runtime/src/repo_cache_upkeep.rs",
        Cloud::NeverOnServer(&[Gate::Fn(
            "crates/intent-svc-runtime/src/repo_cache_upkeep.rs",
            "repo_cache_upkeep_allowed",
        )]),
    ),
    (
        "crates/intent-svc-runtime/src/runtime.rs",
        Cloud::Gated(&[SETUP]),
    ),
    (
        "crates/intent-svc-runtime/src/script_ops.rs",
        Cloud::Gated(&[SCRIPT]),
    ),
    (
        "crates/intent-svc-runtime/src/terminal_ops.rs",
        Cloud::Gated(&[TERMINAL, ORCHESTRATOR]),
    ),
    ("crates/intentd/src/executor/scripts.rs", Cloud::Machine),
    ("crates/intentd/src/executor/setup.rs", Cloud::Machine),
    ("crates/intentd/src/executor/terminals.rs", Cloud::Machine),
];

/// The golden list of background job kinds (`*_JOB_KIND`), with why each
/// runs no workload on the server host for a cloud tenant.
const JOBS: &[(&str, &str)] = &[
    (
        "agent.resume",
        "resumes agents, which on the server run only on machines (orchestrator)",
    ),
    (
        "completion.child",
        "store bookkeeping of a delegated agent's completion",
    ),
    (
        "completion.group",
        "store bookkeeping of a delegation group's completion",
    ),
    (
        "hook",
        "runs the hook's JS in-process; its host.exec goes through the gated host.exec",
    ),
    (
        "pr.monitor",
        "reads pull request state from the forge API and the hub repository",
    ),
    (
        "pr.refresh",
        "reads pull request state from the forge API and the hub repository",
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
                || body.contains("orchestrator_mode()")
            {
                Ok(())
            } else {
                Err(format!(
                    "{file}: fn {name} no longer asks require_head_execution / tenant_kind()"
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

/// Whether non-test code of `src` calls a workload containment helper.
fn starts_workloads(src: &str, whole: bool) -> bool {
    if whole {
        return false;
    }
    let text = TestCodeText::new(src, false);
    let tokens = tokenize(&text.chars);
    tokens.windows(4).any(|window| {
        let [a, b, c, d] = window else {
            return false;
        };
        let helper = (a.is("Workload") && b.is("::") && c.is("new") && d.is("("))
            || ((a.is("host_exec_workload") || a.is("pty_launch")) && b.is("("));
        helper && !text.in_test(a.start)
    })
}

fn is_test_support(rel: &str) -> bool {
    rel.contains("/test_support") || rel.starts_with("crates/intentd-test-support/")
}

#[test]
fn every_workload_spawn_file_is_kept_off_the_server_for_cloud_tenants() {
    let root = workspace_root();
    let found: Vec<String> = test_code_files(&root)
        .into_iter()
        .filter(|file| !is_test_support(&file.rel) && starts_workloads(&file.src, file.whole))
        .map(|file| file.rel)
        .collect();
    let mut problems = Vec::new();
    for rel in &found {
        if !SITES.iter().any(|(listed, _)| listed == rel) {
            problems.push(format!(
                "{rel} starts a workload and is not in SITES: refuse it for a cloud tenant \
                 where it would run on the server (Services::require_head_execution) and list it"
            ));
        }
    }
    for (listed, cloud) in SITES {
        if !found.iter().any(|rel| rel == listed) {
            problems.push(format!(
                "{listed} is in SITES but starts no workload: remove it"
            ));
        }
        let gates: &[Gate] = match cloud {
            Cloud::Gated(gates) | Cloud::NeverOnServer(gates) => gates,
            Cloud::Helper(why) => {
                assert!(!why.trim().is_empty(), "{listed}: give the reason");
                &[]
            }
            Cloud::Machine => {
                assert!(
                    listed.starts_with("crates/intentd/"),
                    "{listed}: only the intentd binary runs on machines"
                );
                &[]
            }
        };
        for gate in gates {
            if let Err(why) = check_gate(&root, gate) {
                problems.push(format!("{listed}: {why}"));
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn every_job_kind_is_classified_for_cloud_tenants() {
    let root = workspace_root();
    let mut found = Vec::new();
    for file in test_code_files(&root) {
        if file.whole || is_test_support(&file.rel) {
            continue;
        }
        for line in file.src.lines() {
            let line = line.trim();
            let Some(rest) = line.strip_prefix("pub const ") else {
                continue;
            };
            let Some((name, value)) = rest.split_once(": &str = \"") else {
                continue;
            };
            if !name.ends_with("_JOB_KIND") {
                continue;
            }
            if let Some(kind) = value.strip_suffix("\";") {
                found.push(kind.to_owned());
            }
        }
    }
    found.sort();
    found.dedup();
    let listed: Vec<String> = JOBS.iter().map(|(kind, _)| (*kind).to_owned()).collect();
    assert_eq!(
        found, listed,
        "a job kind was added or removed: classify what it runs on the server host for a \
         cloud tenant in JOBS (sorted)"
    );
    for (kind, why) in JOBS {
        assert!(!why.trim().is_empty(), "{kind}: give the reason");
    }
}

#[test]
fn fn_body_ends_at_the_matching_brace() {
    let src = "fn a(x: u8) {\n    if x { b() }\n}\nfn c() {}\n";
    assert_eq!(
        fn_body(src, "a"),
        Some("fn a(x: u8) {\n    if x { b() }\n}")
    );
    assert_eq!(fn_body(src, "z"), None);
}

#[test]
fn the_detector_sees_helpers_outside_test_code_only() {
    let src = "fn a() {\n    let w = Workload::new(k, \"x\");\n}\n";
    assert!(starts_workloads(src, false));
    assert!(!starts_workloads(src, true));
    let test_only =
        "#[cfg(test)]\nmod tests {\n    fn b() { let w = Workload::new(k, \"x\"); }\n}\n";
    assert!(!starts_workloads(test_only, false));
    assert!(starts_workloads("fn c() { pty_launch(spec); }", false));
}
