//! Cloud-tenant method classes (monorepo cloud accounts design §6.8): every
//! client-callable method is frozen in `tests/goldens/cloud_tenant_methods.txt`
//! with what a cloud tenant does with it, so a new method cannot reach a
//! cloud tenant without a reviewed classification.

use super::tests::client_callable_universe;
use super::{
    canonical_method, cloud_tenant_refusal, CloudRefusal, CLOUD_TENANT_REFUSED_METHODS,
    CLOUD_TENANT_REFUSED_PATHS, METHOD_ALIASES,
};
use std::collections::{BTreeSet, HashSet};
use std::fmt::Write as _;

const GOLDEN_REL: &str = "tests/goldens/cloud_tenant_methods.txt";
const REGENERATE: &str = "INTENTD_UPDATE_GOLDENS=1 cargo test -p intent-transport --lib catalog::cloud_tenant_tests::cloud_tenant_classes_match_golden";

/// Methods a cloud tenant serves that may still run on the server host
/// when the workspace has no machine home, and are refused there by
/// `Services::require_head_execution` (not by the method gate): the
/// golden marks them `head-gated`.
const HEAD_GATED: &[&str] = &[
    "host.exec",
    "host.execStream",
    "script.restart",
    "script.run",
    "script.start",
    "terminal.create",
];

fn render_golden() -> String {
    let mut out = String::from(
        "# Golden classification of every client-callable method for a cloud tenant\n\
         # (TenantKind::Cloud; monorepo cloud accounts design §6.8), one per line:\n\
         #   <method> served       served as on any tenant\n\
         #   <method> head-gated   served; refused (cloud-managed) only where it would\n\
         #                         run on the server host instead of a machine home\n\
         #   <method> refused:<class>  refused (-32003, data.code \"cloud-managed\")\n\
         # Generated from crates/intent-transport/src/catalog.rs\n\
         # CLOUD_TENANT_REFUSED_METHODS; do not hand-edit. A new method lands as\n\
         # `served`: before regenerating, decide whether it runs a process, reads\n\
         # or writes host paths, mints a credential or manages membership. Regenerate:\n",
    );
    let _ = writeln!(out, "#   {REGENERATE}");
    for method in client_callable_universe() {
        let class = match cloud_tenant_refusal(&method) {
            Some(refusal) => format!("refused:{}", refusal.as_str()),
            None if HEAD_GATED.contains(&method.as_str()) => "head-gated".to_owned(),
            None => "served".to_owned(),
        };
        let _ = writeln!(out, "{method} {class}");
    }
    out
}

fn golden_entries(text: &str) -> BTreeSet<String> {
    text.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_string)
        .collect()
}

#[test]
fn cloud_tenant_classes_match_golden() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(GOLDEN_REL);
    let expected = render_golden();
    if std::env::var("INTENTD_UPDATE_GOLDENS").is_ok_and(|v| v == "1") {
        std::fs::write(&path, &expected).expect("write cloud-tenant golden");
        return;
    }
    let actual = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| {
            panic!(
                "cannot read {}: {e}. Generate it with:\n  {REGENERATE}",
                path.display()
            )
        })
        .replace("\r\n", "\n");
    if actual == expected {
        return;
    }
    let want = golden_entries(&expected);
    let have = golden_entries(&actual);
    let mut msg = String::from(
        "Cloud-tenant classification drift: a client-callable method is new, gone, or changed class.\n\
         Decide whether a cloud tenant may run it (does it start a process or read or write host paths on the server, \
         mint a credential, or manage membership?). Refuse it with a CLOUD_TENANT_REFUSED_METHODS entry, \
         gate its local fallback with Services::require_head_execution (and list it in HEAD_GATED), \
         or keep it served; then regenerate the golden.\n",
    );
    for m in want.difference(&have) {
        let _ = writeln!(msg, "  now: {m}");
    }
    for m in have.difference(&want) {
        let _ = writeln!(msg, "  was: {m}");
    }
    if want == have {
        msg.push_str("  (same entries; the golden is not in canonical form)\n");
    }
    let _ = write!(msg, "Regenerate with:\n  {REGENERATE}");
    panic!("{msg}");
}

#[test]
fn cloud_tenant_refused_methods_are_sorted_unique_and_cataloged() {
    let listed: Vec<&str> = CLOUD_TENANT_REFUSED_METHODS
        .iter()
        .map(|(m, _)| *m)
        .collect();
    let mut sorted = listed.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(
        listed, sorted,
        "CLOUD_TENANT_REFUSED_METHODS must be sorted and unique"
    );
    let universe = client_callable_universe();
    let aliases: HashSet<&str> = METHOD_ALIASES.iter().map(|(a, _)| *a).collect();
    for method in listed {
        assert!(!aliases.contains(method), "{method} is an alias");
        assert!(universe.contains(method), "{method} is not cataloged");
    }
    for method in HEAD_GATED {
        assert!(universe.contains(*method), "{method} is not cataloged");
        assert!(
            cloud_tenant_refusal(method).is_none(),
            "{method} is head-gated in the services, not refused outright"
        );
    }
}

/// The refused list is the design's list (§6.8): a change here is a
/// contract change for cloud tenants.
#[test]
fn cloud_tenant_refusals_are_the_designed_list() {
    use CloudRefusal::{Credential, HeadExecution, Membership, SharedServerState};
    let want: &[(&str, CloudRefusal)] = &[
        ("app.exec.run", HeadExecution),
        ("app.fs.delete", HeadExecution),
        ("app.fs.list", HeadExecution),
        ("app.fs.mkdir", HeadExecution),
        ("app.fs.read", HeadExecution),
        ("app.fs.stat", HeadExecution),
        ("app.fs.write", HeadExecution),
        ("app.session.grantPath", HeadExecution),
        ("executor.invite.create", Credential),
        ("executor.mint", Credential),
        ("git.clone", HeadExecution),
        ("host.checkAuggie", HeadExecution),
        ("host.checkGh", HeadExecution),
        ("host.checkGit", HeadExecution),
        ("host.checkNode", HeadExecution),
        ("host.createDirectory", HeadExecution),
        ("host.directoryStatus", HeadExecution),
        ("host.env", HeadExecution),
        ("host.findApp", HeadExecution),
        ("host.findBinary", HeadExecution),
        ("host.invite.create", Membership),
        ("host.invite.list", Membership),
        ("host.invite.revoke", Membership),
        ("host.invite.searchAccounts", Membership),
        ("host.listDirectory", HeadExecution),
        ("host.listInstalledEditors", HeadExecution),
        ("host.members.remove", Membership),
        ("host.openInEditor", HeadExecution),
        ("host.prepareProviderAdapters", HeadExecution),
        ("host.toolAvailability", HeadExecution),
        ("invite.accept", Membership),
        ("invite.challenge", Membership),
        ("invite.inspect", Membership),
        ("invite.prove", Membership),
        ("pairing.getInfo", Credential),
        ("pairing.getSelfInfo", Credential),
        ("plugin.install", SharedServerState),
        ("plugin.toggle", SharedServerState),
        ("plugin.uninstall", SharedServerState),
        ("plugin.update", SharedServerState),
        ("principal.revokeSelf", Membership),
        ("repo.list", HeadExecution),
        ("repo.remove", HeadExecution),
        ("repo.warmCache", HeadExecution),
        ("server.pairingInfo", Credential),
        ("server.rotateToken", Credential),
        ("workspace.findRepositories", HeadExecution),
        ("workspace.initializeRepository", HeadExecution),
        ("workspace.invite.create", Membership),
        ("workspace.invite.list", Membership),
        ("workspace.invite.revoke", Membership),
    ];
    assert_eq!(CLOUD_TENANT_REFUSED_METHODS, want);
}

/// Workspace membership among the tenant's members stays (§6.8 "Kept"), as
/// do reads of who is in the host and the caller's own role.
#[test]
fn cloud_tenants_keep_workspace_membership_and_member_reads() {
    for method in [
        "client.hello",
        "host.members.list",
        "principal.list",
        "principal.me",
        "workspace.members.add",
        "workspace.members.leave",
        "workspace.members.list",
        "workspace.members.remove",
        "workspace.members.setRole",
    ] {
        assert_eq!(cloud_tenant_refusal(method), None, "{method} is kept");
    }
}

#[test]
fn cloud_tenant_refusal_canonicalises_aliases() {
    for (alias, canonical) in METHOD_ALIASES {
        assert_eq!(
            cloud_tenant_refusal(alias),
            cloud_tenant_refusal(canonical),
            "{alias} → {canonical}"
        );
        assert_eq!(canonical_method(alias), *canonical);
    }
}

#[test]
fn cloud_tenant_refused_paths_are_invite_and_tunnel() {
    assert_eq!(
        CLOUD_TENANT_REFUSED_PATHS,
        &[("/invite", 404), ("/tunnel", 403)]
    );
}
