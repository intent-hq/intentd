//! The three server-side binaries embed their build commit with the same
//! `build.rs`. Each package must hold its own copy (`cargo package`, which
//! release-plz runs, refuses a build script outside the package), so this
//! keeps the copies identical: their images report the commit the same way.

use intentd_test_support::source_lint::workspace_root;

#[test]
fn router_and_accounts_build_scripts_match_the_server_one() {
    let root = workspace_root();
    let read = |krate: &str| {
        let path = root.join("crates").join(krate).join("build.rs");
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
    };
    let server = read("intentd-server");
    for krate in ["intentd-router", "intent-accounts", "intentd-repos"] {
        assert!(
            read(krate) == server,
            "crates/{krate}/build.rs differs from crates/intentd-server/build.rs; copy it over"
        );
    }
}
