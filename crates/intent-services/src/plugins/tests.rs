use super::*;
use serde_json::json;

fn write(path: &Path, body: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, body).unwrap();
}

fn manifest(name: &str) -> String {
    json!({ "$schema": PLUGIN_SCHEMA, "name": name }).to_string()
}

fn mcp(servers: &Value) -> String {
    json!({ "$schema": MCP_SCHEMA, "mcpServers": servers }).to_string()
}

fn skill(name: &str) -> String {
    format!("---\nname: {name}\ndescription: Does {name}.\n---\nBody\n")
}

struct Fixture {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    data: PathBuf,
}

fn fixture(name: &str) -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("plugins").join(name);
    write(&root.join(MANIFEST_FILE), &manifest(name));
    let root = intent_core::canonicalize(root).unwrap();
    let data = tmp.path().join("plugin-data").join(name);
    Fixture {
        _tmp: tmp,
        root,
        data,
    }
}

fn load(f: &Fixture) -> LoadedPlugin {
    load_plugin(&f.root, &f.data).expect("plugin loads")
}

#[test]
fn plugin_names_follow_spec_rule() {
    for ok in ["a", "acme-tools", "acme.tools", "a1", &"a".repeat(64)] {
        assert!(is_valid_plugin_name(ok), "{ok}");
    }
    for bad in [
        "",
        "-a",
        "a-",
        ".a",
        "a.",
        "a--b",
        "a..b",
        "Acme",
        "a_b",
        "a b",
        &"a".repeat(65),
    ] {
        assert!(!is_valid_plugin_name(bad), "{bad}");
    }
}

#[test]
fn manifest_violations_reject_the_plugin() {
    let cases = [
        json!([]),
        json!({ "name": "p" }),
        json!({ "$schema": "https://example.com/other.json", "name": "p" }),
        json!({ "$schema": PLUGIN_SCHEMA }),
        json!({ "$schema": PLUGIN_SCHEMA, "name": "P" }),
        json!({ "$schema": PLUGIN_SCHEMA, "name": "p", "version": 1 }),
        json!({ "$schema": PLUGIN_SCHEMA, "name": "p", "keywords": ["a", 2] }),
        json!({ "$schema": PLUGIN_SCHEMA, "name": "p", "author": "me" }),
        json!({ "$schema": PLUGIN_SCHEMA, "name": "p", "author": { "name": "me", "twitter": "x" } }),
    ];
    for case in cases {
        let f = fixture("p");
        write(&f.root.join(MANIFEST_FILE), &case.to_string());
        assert!(load_plugin(&f.root, &f.data).is_err(), "{case}");
    }
    let f = fixture("p");
    std::fs::remove_file(f.root.join(MANIFEST_FILE)).unwrap();
    assert!(load_plugin(&f.root, &f.data).is_err());
}

#[test]
fn unknown_fields_and_bad_extensions_are_reported_not_fatal() {
    let f = fixture("p");
    write(
        &f.root.join(MANIFEST_FILE),
        &json!({
            "$schema": PLUGIN_SCHEMA,
            "name": "p",
            "version": "1.2.0",
            "author": { "name": "Ada" },
            "keywords": ["x"],
            "commands": [],
            "extensions": "nope",
        })
        .to_string(),
    );
    let plugin = load(&f);
    assert_eq!(plugin.manifest.version.as_deref(), Some("1.2.0"));
    assert_eq!(plugin.manifest.author.unwrap().name.as_deref(), Some("Ada"));
    assert_eq!(plugin.diagnostics.len(), 2, "{:?}", plugin.diagnostics);
}

#[test]
fn skills_are_one_level_deep_and_bad_entries_are_skipped() {
    let f = fixture("p");
    write(&f.root.join("skills/alpha/SKILL.md"), &skill("alpha"));
    write(
        &f.root.join("skills/nested/deeper/SKILL.md"),
        &skill("deeper"),
    );
    std::fs::create_dir_all(f.root.join("skills/dir-as-file/SKILL.md")).unwrap();
    let plugin = load(&f);
    let names: Vec<_> = plugin.skills.iter().map(|s| s.directory.as_str()).collect();
    assert_eq!(names, ["alpha"]);
    assert_eq!(plugin.diagnostics.len(), 1, "{:?}", plugin.diagnostics);
}

#[cfg(unix)]
#[test]
fn symlink_escapes_are_isolated_to_their_component() {
    let f = fixture("p");
    let outside = f.root.parent().unwrap().parent().unwrap().join("outside");
    write(&outside.join("SKILL.md"), &skill("evil"));
    write(&f.root.join("skills/good/SKILL.md"), &skill("good"));
    std::os::unix::fs::symlink(&outside, f.root.join("skills/evil")).unwrap();
    write(&outside.join("server"), "#!/bin/sh\n");
    std::os::unix::fs::symlink(outside.join("server"), f.root.join("server")).unwrap();
    write(
        &f.root.join(MCP_FILE),
        &mcp(&json!({
            "escape": { "type": "stdio", "command": "./server" },
            "ok": { "type": "stdio", "command": "node" },
        })),
    );
    let plugin = load(&f);
    assert_eq!(plugin.skills.len(), 1);
    assert_eq!(plugin.skills[0].directory, "good");
    assert_eq!(plugin.mcp_servers.keys().collect::<Vec<_>>(), ["ok"]);

    let g = fixture("q");
    std::os::unix::fs::symlink(&outside, g.root.join("skills")).unwrap();
    let plugin = load(&g);
    assert!(plugin.skills.is_empty());
    assert_eq!(plugin.diagnostics.len(), 1);
}

#[test]
fn invalid_mcp_file_disables_only_mcp() {
    for body in [
        "{".to_string(),
        json!({ "mcpServers": {} }).to_string(),
        json!({ "$schema": MCP_SCHEMA }).to_string(),
        json!({ "$schema": MCP_SCHEMA, "mcpServers": {}, "extra": 1 }).to_string(),
    ] {
        let f = fixture("p");
        write(&f.root.join("skills/alpha/SKILL.md"), &skill("alpha"));
        write(&f.root.join(MCP_FILE), &body);
        let plugin = load(&f);
        assert!(plugin.mcp_servers.is_empty(), "{body}");
        assert_eq!(plugin.skills.len(), 1, "{body}");
        assert_eq!(plugin.diagnostics.len(), 1, "{body}");
    }
}

#[test]
fn stdio_servers_expand_variables_once_in_permitted_fields() {
    let f = fixture("p");
    write(&f.root.join("bin/server"), "#!/bin/sh\n");
    std::fs::create_dir_all(f.root.join("work")).unwrap();
    write(
        &f.root.join(MCP_FILE),
        &mcp(&json!({
            "local": {
                "type": "stdio",
                "command": "./bin/server",
                "args": ["--root=${PLUGIN_ROOT}", "${PLUGIN_DATA}/db", "$${PLUGIN_ROOT}", "${HOME}"],
                "env": { "CACHE": "${PLUGIN_DATA}/cache", "${PLUGIN_ROOT}": "kept" },
                "cwd": "./work",
            },
            "bare": { "type": "stdio", "command": "node", "cwd": "${PLUGIN_DATA}/state" },
        })),
    );
    let plugin = load(&f);
    let root = f.root.to_string_lossy();
    let data = f.data.to_string_lossy();
    let PluginMcpServer::Stdio {
        command,
        args,
        env,
        cwd,
    } = &plugin.mcp_servers["local"]
    else {
        panic!("stdio expected");
    };
    assert_eq!(command, &f.root.join("bin/server").to_string_lossy());
    assert_eq!(
        args,
        &[
            format!("--root={root}"),
            format!("{data}/db"),
            format!("${root}"),
            "${HOME}".to_string(),
        ]
    );
    assert_eq!(env["CACHE"], format!("{data}/cache"));
    assert_eq!(env["${PLUGIN_ROOT}"], "kept");
    assert_eq!(cwd, &f.root.join("work"));
    let PluginMcpServer::Stdio { command, cwd, .. } = &plugin.mcp_servers["bare"] else {
        panic!("stdio expected");
    };
    assert_eq!(command, "node");
    assert_eq!(cwd, &f.data.join("state"));
}

#[test]
fn invalid_server_entries_are_skipped_individually() {
    let f = fixture("p");
    write(
        &f.root.join(MCP_FILE),
        &mcp(&json!({
            "shell": { "type": "stdio", "command": "node server.js" },
            "absolute": { "type": "stdio", "command": "/usr/bin/node" },
            "parent": { "type": "stdio", "command": "../node" },
            "missing": { "type": "stdio", "command": "./nope" },
            "root-env": { "type": "stdio", "command": "node", "env": { "PLUGIN_ROOT": "/x" } },
            "cwd-out": { "type": "stdio", "command": "node", "cwd": "/tmp" },
            "data-escape": { "type": "stdio", "command": "node", "cwd": "${PLUGIN_DATA}/../x" },
            "no-type": { "command": "node" },
            "ws": { "type": "websocket", "url": "wss://x.example" },
            "plain-http": { "type": "streamable-http", "url": "http://example.com/mcp" },
            "userinfo": { "type": "streamable-http", "url": "https://u:p@example.com/mcp" },
            "fragment": { "type": "streamable-http", "url": "https://example.com/mcp#x" },
            "dup-headers": { "type": "sse", "url": "https://example.com", "headers": { "X-A": "1", "x-a": "2" } },
            "remote": { "type": "streamable-http", "url": "https://example.com/mcp", "headers": { "X-Team": "t" } },
            "loopback": { "type": "streamable-http", "url": "http://127.0.0.1:3000/mcp" },
            "loopback6": { "type": "sse", "url": "http://[::1]:3000/sse" },
        })),
    );
    let plugin = load(&f);
    assert_eq!(
        plugin.mcp_servers.keys().collect::<Vec<_>>(),
        ["loopback", "loopback6", "remote"]
    );
    assert_eq!(plugin.diagnostics.len(), 13, "{:#?}", plugin.diagnostics);
}

#[test]
fn installed_plugins_honor_registry_and_directory_names() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = PluginPaths::new(tmp.path());
    write(
        &paths.plugin_dir("alpha").join(MANIFEST_FILE),
        &manifest("alpha"),
    );
    write(
        &paths.plugin_dir("beta").join(MANIFEST_FILE),
        &manifest("beta"),
    );
    write(
        &paths.plugin_dir("renamed").join(MANIFEST_FILE),
        &manifest("gamma"),
    );
    write(&paths.plugin_dir("broken").join(MANIFEST_FILE), "{");
    let mut registry = Registry::default();
    registry.plugins.insert(
        "beta".into(),
        RegistryEntry {
            enabled: false,
            ..RegistryEntry::default()
        },
    );
    paths.write_registry(&registry).unwrap();
    assert_eq!(paths.read_registry(), registry);

    let installed = list_installed(&paths);
    let enabled: Vec<_> = installed
        .iter()
        .filter_map(|p| p.enabled_plugin().map(|p| p.manifest.name.as_str()))
        .collect();
    assert_eq!(enabled, ["alpha"]);
    let rejected: Vec<_> = installed
        .iter()
        .filter_map(|p| match p {
            InstalledPlugin::Rejected { directory, .. } => Some(directory.as_str()),
            InstalledPlugin::Loaded { .. } => None,
        })
        .collect();
    assert_eq!(rejected, ["broken", "renamed"]);
}

#[test]
fn session_names_are_provider_safe() {
    assert_eq!(
        mcp_server_name("acme.tools", "search api"),
        "acme_tools-search_api"
    );
    assert_eq!(skill_name("acme", "review"), "acme:review");
}

#[test]
fn enabled_plugin_skills_join_the_catalog_namespaced() {
    let home = tempfile::tempdir().unwrap();
    let paths = PluginPaths::new(home.path().join(".intent"));
    for name in ["acme", "off"] {
        let root = paths.plugin_dir(name);
        write(&root.join(MANIFEST_FILE), &manifest(name));
        write(&root.join("skills/review/SKILL.md"), &skill("review"));
    }
    let mut registry = Registry::default();
    registry.plugins.insert(
        "off".into(),
        RegistryEntry {
            enabled: false,
            ..RegistryEntry::default()
        },
    );
    paths.write_registry(&registry).unwrap();
    write(
        &home.path().join(".agents/skills/review/SKILL.md"),
        &skill("review"),
    );

    let names: Vec<_> = crate::skills::discover_skills_sync(None, Some(home.path().to_path_buf()))
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(names, ["acme:review", "review"]);
}

#[test]
fn mcp_configs_launch_through_plugin_exec_with_plugin_ids() {
    let f = fixture("acme");
    write(
        &f.root.join(MCP_FILE),
        &mcp(&json!({
            "search": { "type": "stdio", "command": "node", "args": ["s.js"], "env": { "MODE": "x" } },
            "docs": { "type": "streamable-http", "url": "https://docs.example/mcp", "headers": { "X-Team": "t" } },
            "events": { "type": "sse", "url": "https://docs.example/sse" },
        })),
    );
    let plugin = load(&f);
    let launcher_env = BTreeMap::from([("PATH".to_string(), "/opt/intent:/usr/bin".to_string())]);
    let configs: BTreeMap<String, Value> = mcp_configs(&[plugin], "intentd", &launcher_env)
        .into_iter()
        .collect();
    let root = f.root.to_string_lossy().into_owned();
    let data = f.data.to_string_lossy().into_owned();
    assert_eq!(
        configs["plugin:acme/search"],
        json!({
            "id": "plugin:acme/search",
            "name": "acme-search",
            "plugin": "acme",
            "enabled": true,
            "transport": "stdio",
            "command": "intentd",
            "args": ["plugin-exec", "--cwd", root, "--", "node", "s.js"],
            "env": { "MODE": "x", "PATH": "/opt/intent:/usr/bin", "PLUGIN_DATA": data, "PLUGIN_ROOT": root },
        })
    );
    assert_eq!(configs["plugin:acme/docs"]["transport"], "http");
    assert_eq!(
        configs["plugin:acme/docs"]["headers"],
        json!({ "X-Team": "t" })
    );
    assert_eq!(configs["plugin:acme/events"]["transport"], "sse");
    assert!(configs["plugin:acme/events"].get("headers").is_none());
    assert_eq!(mcp_id_plugin("plugin:acme/docs"), Some("acme"));
    assert_eq!(mcp_id_plugin("plugin:broken"), None);
    assert_eq!(mcp_id_plugin("srv-1"), None);
}

/// The plugin folder is the server process's own, shared by every tenant it
/// serves: under [`HostCatalogPolicy::TenantIsolated`] (cloud tenants and
/// self-hosted orchestrators), no plugin skill is loaded from it (and
/// `plugin.list` is empty), while desktop (`HostLocal`) keeps them.
#[test]
fn a_cloud_tenant_gets_no_plugin_skills_from_the_shared_folder() {
    use intent_core::HostCatalogPolicy;
    let home = crate::test_support::test_tempdir("intentd-plugin-tenant-");
    let paths = PluginPaths::new(home.path().join(".intent"));
    let root = paths.plugin_dir("acme");
    write(&root.join(MANIFEST_FILE), &manifest("acme"));
    write(&root.join("skills/review/SKILL.md"), &skill("review"));
    write(
        &home.path().join(".agents/skills/solo/SKILL.md"),
        &skill("solo"),
    );
    let found = crate::skills::discover_skills_sync(None, Some(home.path().to_path_buf()));
    let names = |policy: HostCatalogPolicy| -> Vec<String> {
        crate::skills::for_catalog(policy, found.clone())
            .into_iter()
            .map(|s| s.name)
            .collect()
    };
    assert_eq!(names(HostCatalogPolicy::HostLocal), ["acme:review", "solo"]);
    assert!(
        !names(HostCatalogPolicy::TenantIsolated).contains(&"acme:review".to_string()),
        "{:?}",
        names(HostCatalogPolicy::TenantIsolated)
    );
    // `discover_skills_sync_for_catalog` with `TenantIsolated` skips `$HOME`
    // and plugin scanning altogether.
    let isolated_direct = crate::skills::discover_skills_sync_for_catalog(
        None,
        Some(home.path().to_path_buf()),
        HostCatalogPolicy::TenantIsolated,
        None,
    );
    assert!(isolated_direct.is_empty(), "{isolated_direct:?}");
    // `skill.read` reads from the tenant's list: an isolated tenant cannot open
    // a plugin skill by name.
    let read = |policy: HostCatalogPolicy| {
        crate::skills::read_listed_skill(
            &crate::skills::for_catalog(policy, found.clone()),
            "acme:review",
        )
    };
    assert!(read(HostCatalogPolicy::HostLocal).is_ok());
    assert!(
        matches!(
            read(HostCatalogPolicy::TenantIsolated),
            Err(intent_core::Error::NotFound(_))
        ),
        "{:?}",
        read(HostCatalogPolicy::TenantIsolated)
    );
}

/// Nor any plugin MCP server: an isolated tenant's MCP configs (what the hub
/// starts and agents receive) hold only its own servers.
#[tokio::test]
async fn a_cloud_tenant_gets_no_plugin_mcp_servers_from_the_shared_folder() {
    use intent_core::HostCatalogPolicy;
    let home = crate::test_support::test_tempdir("intentd-plugin-tenant-");
    let paths = PluginPaths::new(home.path().join(".intent"));
    let root = paths.plugin_dir("acme");
    write(&root.join(MANIFEST_FILE), &manifest("acme"));
    write(
        &root.join(MCP_FILE),
        &mcp(&json!({ "docs": { "type": "streamable-http", "url": "https://docs.example/mcp" } })),
    );
    let inner: std::sync::Arc<dyn crate::settings::SecretStore> =
        std::sync::Arc::new(crate::settings::InMemorySecretStore::default());
    let secrets = crate::settings::AsyncSecretStore::new(inner);
    let ids = |configs: serde_json::Map<String, Value>| -> Vec<String> {
        configs.keys().cloned().collect()
    };
    let own = crate::mcp_servers::read_all_configs_from(
        &secrets,
        &[],
        PluginPaths::for_catalog_from(HostCatalogPolicy::HostLocal, Some(paths.clone())),
    )
    .await;
    assert_eq!(ids(own), ["plugin:acme/docs"]);
    let isolated = crate::mcp_servers::read_all_configs_from(
        &secrets,
        &[],
        PluginPaths::for_catalog_from(HostCatalogPolicy::TenantIsolated, Some(paths)),
    )
    .await;
    assert!(isolated.is_empty(), "{isolated:?}");
}

/// An isolated server tenant (cloud or self-hosted orchestrator) reads no skill
/// from the server's disk: not the shared plugin folder, and not the server
/// process's own user tiers (`~/.agents/skills`, `~/.claude/skills`,
/// `~/.intent/skills`, `~/.augment/skills`), which hold the operator's content.
/// Its workspace's project skills stay. Desktop (`HostLocal`) keeps every tier.
#[test]
fn a_cloud_tenant_reads_no_skill_from_the_servers_user_tiers() {
    use intent_core::HostCatalogPolicy;
    let home = crate::test_support::test_tempdir("intentd-user-tier-");
    let workspace = crate::test_support::test_tempdir("intentd-user-tier-ws-");
    let paths = PluginPaths::new(home.path().join(".intent"));
    let root = paths.plugin_dir("acme");
    write(&root.join(MANIFEST_FILE), &manifest("acme"));
    write(&root.join("skills/review/SKILL.md"), &skill("review"));
    for tier in [
        ".agents/skills",
        ".claude/skills",
        ".intent/skills",
        ".augment/skills",
    ] {
        let name = format!(
            "user-{}",
            tier.trim_start_matches('.').replace("/skills", "")
        );
        write(
            &home.path().join(tier).join(&name).join("SKILL.md"),
            &skill(&name),
        );
    }
    write(
        &workspace.path().join(".agents/skills/proj/SKILL.md"),
        &skill("proj"),
    );
    let found = crate::skills::discover_skills_sync(
        Some(workspace.path()),
        Some(home.path().to_path_buf()),
    );
    let names = |policy: HostCatalogPolicy| -> Vec<String> {
        crate::skills::for_catalog(policy, found.clone())
            .into_iter()
            .map(|s| s.name)
            .collect()
    };
    assert_eq!(
        names(HostCatalogPolicy::HostLocal),
        [
            "acme:review",
            "proj",
            "user-agents",
            "user-augment",
            "user-claude",
            "user-intent",
        ]
    );
    assert_eq!(names(HostCatalogPolicy::TenantIsolated), ["proj"]);
    let isolated_direct: Vec<String> = crate::skills::discover_skills_sync_for_catalog(
        Some(workspace.path()),
        Some(home.path().to_path_buf()),
        HostCatalogPolicy::TenantIsolated,
        None,
    )
    .into_iter()
    .map(|s| s.name)
    .collect();
    assert_eq!(isolated_direct, ["proj"]);
}
