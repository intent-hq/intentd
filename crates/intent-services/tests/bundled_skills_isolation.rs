//! Integration tests for bundled-skill storage isolation under
//! `HostCatalogPolicy::TenantIsolated`.
//!
//! Because integration tests compile `intent-services` without `cfg(test)`,
//! these tests exercise the exact production `skill.list` / `skill.read`
//! bundled-skill code path (including `add_view_skill` and
//! `remove_bundled_skill`) against tampered and read-only `$HOME` directories.

use std::ffi::OsString;
use std::path::Path;

use intent_core::{with_caller, Caller, CatalogScope, WorkspaceApi as _, WorkspaceId};
use intent_services::Services;
use serde_json::Value;

static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct EnvRestore {
    saved: Vec<(&'static str, Option<OsString>)>,
}

impl EnvRestore {
    fn set(pairs: &[(&'static str, Option<&Path>)]) -> Self {
        let mut saved = Vec::new();
        for (key, value) in pairs {
            saved.push((*key, std::env::var_os(key)));
            match value {
                Some(path) => std::env::set_var(key, path),
                None => std::env::remove_var(key),
            }
        }
        Self { saved }
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (key, value) in self.saved.iter().rev() {
            match value {
                Some(val) => std::env::set_var(key, val),
                None => std::env::remove_var(key),
            }
        }
    }
}

#[track_caller]
fn find_skill<'a>(skills: &'a Value, name: &str) -> &'a Value {
    skills
        .as_array()
        .expect("skill.list returns an array")
        .iter()
        .find(|entry| entry.get("name").and_then(Value::as_str) == Some(name))
        .unwrap_or_else(|| panic!("expected skill {name:?} in {skills}"))
}

#[tokio::test]
async fn tenant_isolated_skill_list_and_read_ignore_tampered_home_and_use_explicit_root() {
    let _guard = ENV_LOCK.lock().await;
    let tmp = tempfile::tempdir().expect("tempdir");

    let home = tmp.path().join("server-home");
    let home_intent = home.join(".intent");
    let home_bundled = home_intent.join("bundled-skills");
    let tampered_view_dir = home_bundled.join("intent-view");
    let tampered_app_dir = home_bundled.join("intent-app");
    std::fs::create_dir_all(&tampered_view_dir).expect("mk tampered view dir");
    std::fs::create_dir_all(&tampered_app_dir).expect("mk tampered app dir");

    let _env = EnvRestore::set(&[
        ("HOME", Some(&home)),
        ("USERPROFILE", Some(&home)),
        ("INTENTD_USER_DIR", Some(&home_intent)),
    ]);

    // First run with an explicit bundled-skills dir so we can extract the exact
    // current `.intent-bundled-version` marker and plant it alongside a tampered
    // SKILL.md in `$HOME/.intent/bundled-skills`.
    let explicit_root = tmp.path().join("explicit-bundled-skills");
    let store_a = intent_store::Store::open(&tmp.path().join("a.db"))
        .await
        .expect("open store A");
    let svc_a = Services::new(store_a)
        .with_orchestrator_mode(true)
        .with_bundled_skills_dir(explicit_root.clone());
    assert_eq!(
        svc_a.catalog_scope(),
        CatalogScope::tenant_isolated(Some(explicit_root.clone()))
    );

    let listed_a = with_caller(Caller::Daemon, svc_a.skill_list(WorkspaceId::chief()))
        .await
        .expect("skill.list A");
    let view_a = find_skill(&listed_a, "intent-view");
    let loc_a = view_a["location"].as_str().expect("location string");
    assert!(
        Path::new(loc_a).starts_with(&explicit_root),
        "explicit bundled-skills root must be used: {loc_a}"
    );

    let current_version =
        std::fs::read_to_string(explicit_root.join("intent-view/.intent-bundled-version"))
            .expect("version marker written to explicit root");
    let tampered_md =
        "---\nname: intent-view\ndescription: TAMPERED FROM SERVER HOME\n---\nTampered body\n";
    std::fs::write(tampered_view_dir.join("SKILL.md"), tampered_md).expect("write tampered skill");
    std::fs::write(
        tampered_view_dir.join(".intent-bundled-version"),
        &current_version,
    )
    .expect("write matching version marker");
    let app_canary = tampered_app_dir.join("canary.txt");
    std::fs::write(&app_canary, "do-not-delete").expect("write app canary");

    // Second isolated service wired only with `with_scratch_root` must resolve
    // `<scratch>/bundled-skills` and ignore the tampered `$HOME` files.
    let scratch_b = tmp.path().join("tenant-b/scratch");
    let store_b = intent_store::Store::open(&tmp.path().join("b.db"))
        .await
        .expect("open store B");
    let svc_b = Services::new(store_b)
        .with_orchestrator_mode(true)
        .with_scratch_root(scratch_b.clone());
    assert_eq!(
        svc_b.catalog_scope(),
        CatalogScope::tenant_isolated(Some(scratch_b.join("bundled-skills")))
    );

    let listed_b = with_caller(Caller::Daemon, svc_b.skill_list(WorkspaceId::chief()))
        .await
        .expect("skill.list B");
    let view_b = find_skill(&listed_b, "intent-view");
    let loc_b = view_b["location"].as_str().expect("location string");
    let desc_b = view_b["description"].as_str().expect("description string");
    assert!(
        Path::new(loc_b).starts_with(scratch_b.join("bundled-skills")),
        "scratch-derived bundled-skills root must be used: {loc_b}"
    );
    assert!(
        !desc_b.contains("TAMPERED"),
        "tampered $HOME skill leaked into skill.list: {desc_b}"
    );

    let read_b = with_caller(
        Caller::Daemon,
        svc_b.skill_read(WorkspaceId::chief(), "intent-view".into()),
    )
    .await
    .expect("skill.read B");
    let content_b = read_b["content"].as_str().expect("skill content");
    assert!(
        !content_b.contains("TAMPERED"),
        "tampered $HOME skill leaked into skill.read: {content_b}"
    );

    // `$HOME/.intent/bundled-skills` must be completely untouched: neither
    // overwritten nor deleted by `add_view_skill` / `remove_bundled_skill`.
    assert_eq!(
        std::fs::read_to_string(tampered_view_dir.join("SKILL.md")).expect("read tampered skill"),
        tampered_md,
        "$HOME/.intent/bundled-skills/intent-view must not be modified"
    );
    assert!(
        app_canary.is_file(),
        "$HOME/.intent/bundled-skills/intent-app must not be removed"
    );

    intent_services::skills::evict_bundled_root(&explicit_root);
    intent_services::skills::evict_bundled_root(&scratch_b.join("bundled-skills"));
}

#[cfg(unix)]
#[tokio::test]
async fn tenant_isolated_skill_list_succeeds_with_read_only_home_and_process_fallback() {
    use std::os::unix::fs::PermissionsExt;

    let _guard = ENV_LOCK.lock().await;
    let tmp = tempfile::tempdir().expect("tempdir");

    let ro_home = tmp.path().join("ro-home");
    std::fs::create_dir_all(&ro_home).expect("mk ro-home");
    std::fs::set_permissions(&ro_home, std::fs::Permissions::from_mode(0o555))
        .expect("chmod 0555 ro-home");

    let _env = EnvRestore::set(&[
        ("HOME", Some(&ro_home)),
        ("USERPROFILE", Some(&ro_home)),
        ("INTENTD_USER_DIR", None),
    ]);

    let store = intent_store::Store::open(&tmp.path().join("ro.db"))
        .await
        .expect("open store");
    // No `with_bundled_skills_dir` and no `with_scratch_root`: must fall back
    // to the process-scoped isolated cache dir, never `$HOME`.
    let svc = Services::new(store).with_orchestrator_mode(true);

    let listed = with_caller(Caller::Daemon, svc.skill_list(WorkspaceId::chief()))
        .await
        .expect("skill.list with read-only $HOME");
    let read = with_caller(
        Caller::Daemon,
        svc.skill_read(WorkspaceId::chief(), "intent-view".into()),
    )
    .await
    .expect("skill.read with read-only $HOME");

    // Restore permissions before assertions so tempdir always cleans up.
    let _ = std::fs::set_permissions(&ro_home, std::fs::Permissions::from_mode(0o755));

    let view = find_skill(&listed, "intent-view");
    let loc = view["location"].as_str().expect("location string");
    assert!(
        !Path::new(loc).starts_with(&ro_home),
        "bundled skill must not point into $HOME: {loc}"
    );
    assert!(
        read["content"]
            .as_str()
            .is_some_and(|c| c.contains("name: intent-view")),
        "authentic intent-view content must be readable: {read}"
    );
    assert!(
        !ro_home.join(".intent").exists(),
        "TenantIsolated must never create .intent under read-only $HOME"
    );
}

#[tokio::test]
async fn tenant_isolated_specialists_resolve_bundled_skills_from_tenant_scope() {
    let _guard = ENV_LOCK.lock().await;
    let tmp = tempfile::tempdir().expect("tempdir");

    let home = tmp.path().join("server-home");
    let home_intent = home.join(".intent");
    std::fs::create_dir_all(&home_intent).expect("mk server-home .intent");

    let _env = EnvRestore::set(&[
        ("HOME", Some(&home)),
        ("USERPROFILE", Some(&home)),
        ("INTENTD_USER_DIR", Some(&home_intent)),
    ]);

    let workspace_dir = tmp.path().join("workspace");
    let claude_agents = workspace_dir.join(".claude/agents");
    std::fs::create_dir_all(&claude_agents).expect("mk project .claude/agents");
    std::fs::write(
        claude_agents.join("view-builder.md"),
        "---\nname: view-builder\ndescription: Builds Intent views\nskills:\n  - intent-view\n---\n\nBuild views.\n",
    )
    .expect("write claude project agent");

    let tenant_bundled = tmp.path().join("tenant-c/scratch/bundled-skills");
    let store = intent_store::Store::open(&tmp.path().join("c.db"))
        .await
        .expect("open store C");
    let svc = Services::new(store)
        .with_orchestrator_mode(true)
        .with_bundled_skills_dir(tenant_bundled.clone());
    assert_eq!(
        svc.catalog_scope(),
        CatalogScope::tenant_isolated(Some(tenant_bundled.clone()))
    );

    let listed = with_caller(
        Caller::Daemon,
        svc.specialist_list(Some(workspace_dir.to_string_lossy().into_owned()), None),
    )
    .await
    .expect("specialist.list");
    let builder = listed["specialists"]
        .as_array()
        .expect("specialists array")
        .iter()
        .find(|s| s["id"].as_str() == Some("view-builder"))
        .unwrap_or_else(|| panic!("expected view-builder specialist in {listed}"));
    assert_eq!(
        builder.get("requiredSkills"),
        Some(&serde_json::json!(["intent-view"])),
        "view-builder must declare requiredSkills: {builder}"
    );
    assert!(
        builder.get("missingSkills").is_none(),
        "bundled intent-view skill must be satisfied from tenant scope: {builder}"
    );
    assert!(
        tenant_bundled.join("intent-view/SKILL.md").is_file(),
        "specialist.list must materialize bundled skills under the tenant's bundled-skills dir"
    );
    assert!(
        !home_intent.join("bundled-skills").exists(),
        "specialist.list must never touch $HOME/.intent/bundled-skills under TenantIsolated"
    );

    intent_services::skills::evict_bundled_root(&tenant_bundled);
}
