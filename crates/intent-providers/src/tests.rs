//! Unit tests for the provider registry, arg/env assembly, PATH enrichment,
//! and model resolution — parity-checked against `provider-config.ts`.

use super::*;

#[test]
fn registry_first_provider_and_lookups() {
    // The first registered provider is a neutral positional last resort —
    // no provider carries a privileged default designation.
    assert_eq!(first_provider_id(), ACP_PROVIDERS[0].id);
    assert_eq!(first_provider_config().id, first_provider_id());
    assert_eq!(
        all_provider_ids(),
        vec![
            "auggie",
            "claude-code",
            "codex",
            "cortex",
            "opencode",
            "unsloth",
            "pi",
            "droid",
            "grok",
            "antigravity",
            "cursor",
            "dsh",
            "mock"
        ]
    );
    assert!(find_provider("nope").is_none());
    // Unknown ids fall back to the first registered provider.
    assert_eq!(provider_config("nope").id, first_provider_id());
    assert_eq!(find_provider("codex").unwrap().command, "codex-acp");
}

/// Unknown provider ids still resolve to the first registered provider
/// (behavior unchanged), and the warn gate fires only for genuinely unknown
/// ids — not for empty ids or legacy default aliases.
#[test]
fn legacy_alias_lookup_retains_unknown_provider_distinction() {
    for id in all_provider_ids() {
        assert_eq!(find_provider_or_legacy_alias(id).unwrap().id, id);
    }
    for alias in ["default", "acp", "augment"] {
        assert_eq!(
            find_provider_or_legacy_alias(alias).unwrap().id,
            provider_config(alias).id
        );
        assert_eq!(find_provider_or_legacy_alias(alias).unwrap().id, "auggie");
    }
    for unknown in ["", "nope", "pi-typo"] {
        assert!(find_provider_or_legacy_alias(unknown).is_none());
    }
}

/// A well-formed profile reference names its base provider's static
/// configuration (never the auggie fallback); `find_provider` stays strict so
/// front doors cannot mistake a reference for a registered id.
#[test]
fn profile_references_resolve_to_their_base_configuration() {
    assert_eq!(
        split_profile_ref("codex@p3k9x2m4q7t1a"),
        Some(("codex", "p3k9x2m4q7t1a"))
    );
    assert_eq!(
        split_profile_ref("claude-code@work-1"),
        Some(("claude-code", "work-1"))
    );
    for reference in [
        "codex@p1",
        "claude-code@p1",
        "grok@p1",
        "droid@p1",
        "auggie@p1",
        "cursor@p1",
    ] {
        let base = base_provider_id(reference);
        assert_eq!(provider_config(reference).id, base);
        assert_eq!(find_provider_or_legacy_alias(reference).unwrap().id, base);
        assert!(find_provider(reference).is_none(), "{reference}");
    }
    for malformed in [
        "codex",
        "codex@",
        "codex@P1",
        "codex@-p1",
        "codex@p1@p2",
        "codex@ p1",
        " codex@p1",
        "Codex@p1",
        "opencode@p1",
        "acp@p1",
        "pi@p1",
        "codex@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        assert!(split_profile_ref(malformed).is_none(), "{malformed}");
        assert_eq!(base_provider_id(malformed), malformed);
    }
    assert!(find_provider_or_legacy_alias("opencode@p1").is_none());
    assert_eq!(base_provider_id("codex"), "codex");
}

#[test]
fn unknown_provider_fallback_warn_gate() {
    // Fallback behavior is preserved for every suppressed alias and for
    // genuinely unknown ids.
    for id in ["", "default", "acp", "augment", "nope"] {
        assert_eq!(provider_config(id).id, first_provider_id());
    }
    // Genuinely unknown ids warn.
    assert!(config::warns_on_unknown_provider("nope"));
    assert!(config::warns_on_unknown_provider("pi-typo"));
    // Empty ids and legacy default aliases stay silent.
    assert!(!config::warns_on_unknown_provider(""));
    assert!(!config::warns_on_unknown_provider("default"));
    assert!(!config::warns_on_unknown_provider("acp"));
    assert!(!config::warns_on_unknown_provider("augment"));
}

#[test]
fn legacy_alias_metadata_is_the_reverse_of_the_strict_resolver() {
    for id in all_provider_ids() {
        // Exact canonical identities keep their own registry row, regardless of
        // the recognized aliases pointing elsewhere.
        assert!(std::ptr::eq(
            find_provider_or_legacy_alias(id).unwrap(),
            find_provider(id).unwrap()
        ));
        let aliases = legacy_aliases_for_provider(id);
        for alias in ["default", "acp", "augment"] {
            assert_eq!(
                aliases.contains(&alias),
                alias != id && find_provider_or_legacy_alias(alias).unwrap().id == id,
                "{alias} advertised on {id}"
            );
        }
        assert_eq!(aliases.len(), if id == "auggie" { 3 } else { 0 });
    }
    // The reverse lookup accepts only canonical IDs, and never borrows the
    // separate permissive fallback for empty or arbitrary unknown identities.
    for id in [
        "default",
        "acp",
        "augment",
        "",
        "nope",
        "ACP",
        " acp",
        "codex-typo",
    ] {
        assert!(legacy_aliases_for_provider(id).is_empty(), "{id}");
    }
}

#[test]
fn claude_agent_acp_pin_is_single_sourced() {
    // An exact stable pin (three numeric parts, no range or tag): the
    // auto-pin-acp-adapters workflow only ever writes such a version.
    let parts: Vec<&str> = CLAUDE_AGENT_ACP_VERSION.split('.').collect();
    assert_eq!(parts.len(), 3, "{CLAUDE_AGENT_ACP_VERSION}");
    assert!(
        parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit())),
        "{CLAUDE_AGENT_ACP_VERSION}"
    );
    assert_eq!(
        CLAUDE_AGENT_ACP_NPX_PACKAGE,
        format!("@agentclientprotocol/claude-agent-acp@{CLAUDE_AGENT_ACP_VERSION}")
    );
}

#[test]
fn registry_field_parity() {
    let auggie = find_provider("auggie").unwrap();
    assert_eq!(auggie.display_name, "Augment Auggie");
    assert_eq!(auggie.command, "auggie");
    assert_eq!(auggie.base_args, &["--acp", "--allow-indexing"]);
    assert_eq!(auggie.model_flag, Some("--model"));
    assert_eq!(auggie.rules_flag, Some("--rules"));
    assert_eq!(auggie.mcp_config_flag, Some("--mcp-config"));
    assert_eq!(auggie.quiet_flag, Some("--quiet"));
    assert_eq!(auggie.remove_tool_flag, Some("--remove-tool"));
    assert!(auggie.supports_authenticate && auggie.supports_set_mode);
    assert!(auggie.supports_mcp_config && auggie.supports_rules_file);
    assert!(auggie.can_be_disabled);
    // `auggie token print` exits 0 iff logged in; its output is the auth
    // session secret, so the probe must ride the generic exit-code arm.
    assert_eq!(auggie.auth_check_args, Some(&["token", "print"][..]));
    // Installed-but-logged-out auggie needs a login affordance on the generic
    // provider row, which reads the catalog's `login_docs_url`.
    assert!(auggie.login_docs_url.is_some());

    let cc = find_provider("claude-code").unwrap();
    assert_eq!(cc.command, "claude-agent-acp");
    assert_eq!(cc.base_args, &[] as &[&str]);
    assert_eq!(cc.auth_check_args, Some(&["auth", "status"][..]));
    assert!(cc.model_flag.is_none() && cc.can_be_disabled);
    // Providers whose client truncates, defers, or hides long MCP tool
    // descriptions get the compact `workspace_api` description +
    // system-prompt API reference: claude-code cuts at ~2k chars
    // (anthropics/claude-code#53933), grok's `search_tool` truncates at
    // 2,048 chars (MCP tools never appear in the tool list), droid's remote
    // Statsig `mcp_tool_search` flag gates 200-char deferred summaries
    // (defensive), and antigravity (`agy <= 1.5.25` evicts oversized eager
    // MCP tools exceeding its customization token budget, dropping the
    // ~104 KB pre-3.10 `workspace_api` schema; `agy 1.5.26+` defaults client
    // MCP servers to lazy loading). Cortex also defers ALL MCP tools to a
    // names-only reminder, but it has no MCP delivery channel yet, so
    // flagging it is deferred to intent-hq/monorepo#3303. Evidence per entry
    // lives in config.rs. Every other provider keeps the full tool
    // description byte-identical to before.
    let flagged = ["claude-code", "droid", "grok", "antigravity"];
    for p in ACP_PROVIDERS {
        assert_eq!(
            p.truncates_tool_descriptions,
            flagged.contains(&p.id),
            "{} truncates_tool_descriptions out of sync with the audited set",
            p.id
        );
        // The full ws.* reference rides the assembled system prompt, so a
        // flagged provider must have a prompt-delivery channel.
        if p.truncates_tool_descriptions {
            assert_ne!(
                p.injection_mechanism,
                InjectionMechanism::None,
                "{} is flagged but has no system-prompt injection channel \
                 to carry the full workspace_api reference",
                p.id
            );
        }
    }

    let codex = find_provider("codex").unwrap();
    assert_eq!(codex.auth_check_args, Some(&["login", "status"][..]));

    let cortex = find_provider("cortex").unwrap();
    assert_eq!(cortex.command, "cortex-acp");
    // Hidden by default: cortex gates on INTENTD_ENABLE_CORTEX (env-var
    // escape hatch — a feature code would be unconditionally gated).
    assert_eq!(cortex.requires_env_var, Some("INTENTD_ENABLE_CORTEX"));
    assert_eq!(cortex.requires_feature_code, None);

    let oc = find_provider("opencode").unwrap();
    assert_eq!(oc.base_args, &["acp"]);
    assert_eq!(oc.auth_check_args, Some(&["models"][..]));
    assert!(oc.model_flag.is_none());

    let pi = find_provider("pi").unwrap();
    assert_eq!(pi.display_name, "Pi");
    assert_eq!(pi.command, "pi-acp");
    assert_eq!(pi.base_args, &[] as &[&str]);
    assert!(pi.model_flag.is_none() && pi.can_be_disabled);
    assert_eq!(
        pi.login_docs_url,
        Some("https://pi.dev/docs/latest/quickstart")
    );
    // MCP rides the bundled pi extension (wrapper + PI_ACP_PI_COMMAND) — pi
    // has no MCP CLI flag and ignores the ACP session field.
    assert!(pi.mcp_via_pi_extension);
    assert!(!pi.supports_mcp_config && !pi.supports_session_mcp_servers);
    for p in ACP_PROVIDERS.iter().filter(|p| p.id != "pi") {
        assert!(
            !p.mcp_via_pi_extension,
            "{} must not use the pi-extension MCP delivery",
            p.id
        );
    }

    let droid = find_provider("droid").unwrap();
    assert_eq!(droid.base_args, &["exec", "--output-format", "acp"]);
    assert_eq!(droid.model_flag, Some("--model"));
    assert!(droid.supports_rules_file);
    assert_eq!(droid.rules_flag, Some("--append-system-prompt-file"));
    // Hidden by default: droid gates on INTENTD_ENABLE_DROID.
    assert_eq!(droid.requires_env_var, Some("INTENTD_ENABLE_DROID"));
    assert_eq!(droid.requires_feature_code, None);

    let grok = find_provider("grok").unwrap();
    assert_eq!(grok.display_name, "Grok Build");
    assert_eq!(grok.command, "grok");
    assert_eq!(grok.base_args, &["agent", "stdio"]);
    assert!(grok.terminal_requires_shell);
    // Grok selects models after session creation via session/set_model — no
    // CLI model flag.
    assert!(grok.model_flag.is_none() && grok.supports_set_model);
    assert!(!grok.supports_authenticate && !grok.supports_set_mode);
    // No CLI MCP flag — the workspace bridge rides the ACP `session/new`
    // `mcpServers` field instead.
    assert!(!grok.supports_mcp_config && grok.supports_session_mcp_servers);
    assert!(!grok.supports_rules_file);
    assert!(grok.can_be_disabled);
    assert_eq!(grok.auth_check_args, Some(&["models"][..]));
    assert_eq!(
        grok.login_docs_url,
        Some("https://docs.x.ai/build/enterprise#authentication")
    );

    let mock = find_provider("mock").unwrap();
    assert_eq!(mock.command, "node");
    assert_eq!(mock.requires_env_var, Some("MOCK_AGENT_SCRIPT_PATH"));

    // unsloth rides the opencode binary as its ACP runtime: same command,
    // base args, runtime, and env-config injection as opencode — but its own
    // id (the custom `provider.unsloth` block keys off it) and no CLI auth
    // probe (the injected config carries its own apiKey).
    let unsloth = find_provider("unsloth").unwrap();
    assert_eq!(unsloth.display_name, "Unsloth");
    assert_eq!(unsloth.command, "opencode");
    assert_eq!(unsloth.base_args, &["acp"]);
    assert_eq!(unsloth.injection_mechanism, InjectionMechanism::EnvConfig);
    assert!(unsloth.model_flag.is_none());
    assert!(!unsloth.supports_mcp_config && !unsloth.supports_session_mcp_servers);
    assert!(unsloth.can_be_disabled);
    assert_eq!(unsloth.auth_check_args, None);
}

/// cortex and droid are hidden by default: gated off when their enable env
/// vars are absent, un-gated when set. Both sides exercised via the
/// injectable env probe — never by mutating the process environment.
#[test]
fn cortex_and_droid_gate_on_enable_env_vars() {
    for (id, var) in [
        ("cortex", "INTENTD_ENABLE_CORTEX"),
        ("droid", "INTENTD_ENABLE_DROID"),
    ] {
        let cfg = find_provider(id).unwrap();
        let reason = gated_reason_with_env(cfg, &|_| false).expect("gated when env var unset");
        assert!(
            reason.contains(var),
            "{id} gate names its env var: {reason}"
        );
        assert_eq!(
            gated_reason_with_env(cfg, &|v| v == var),
            None,
            "{id} is un-gated when {var} is set"
        );
    }
}

/// Exactly claude-code, codex, droid, and grok consume MCP servers from the
/// ACP `session/new` / `session/load` `mcpServers` field; every other
/// provider receives MCP config out-of-band (auggie `--mcp-config`, opencode
/// env config) or not at all. Asserted over the full registry so a newly
/// added provider can't accidentally opt in without updating this partition.
#[test]
fn session_mcp_servers_partition() {
    let opted_in = [
        "claude-code",
        "codex",
        "droid",
        "grok",
        "antigravity",
        "cursor",
        "dsh",
    ];
    for id in all_provider_ids() {
        let p = find_provider(id).unwrap();
        assert_eq!(
            p.supports_session_mcp_servers,
            opted_in.contains(&id),
            "{id}: supports_session_mcp_servers must match the pinned opt-in set {opted_in:?}"
        );
    }
}

/// These providers apply the stored model post-session via
/// `session/set_config_option { configId: "model" }` (their pinned adapters
/// expose the model as a `configOptions[id="model"]` select; claude-code and
/// pi have no CLI model flag, and codex's pinned npx adapter ignores the
/// `-c model=…` argv overrides). Asserted over the full registry so a newly
/// added provider can't accidentally opt in without updating this partition.
#[test]
fn config_option_model_partition() {
    let opted_in = ["claude-code", "codex", "pi", "antigravity", "cursor", "dsh"];
    for id in all_provider_ids() {
        let p = find_provider(id).unwrap();
        assert_eq!(
            p.supports_config_option_model,
            opted_in.contains(&id),
            "{id}: supports_config_option_model must match the pinned opt-in set {opted_in:?}"
        );
        // The two post-session model paths are mutually exclusive for EVERY
        // provider: `maybe_apply_session_model` would issue both calls for a
        // provider carrying both flags.
        assert!(
            !(p.supports_set_model && p.supports_config_option_model),
            "{id}: supports_set_model and supports_config_option_model are mutually exclusive"
        );
        // Only codex embeds a reasoning effort in its stored model ids
        // (`{base}/{effort}`), so only codex needs the daemon-side strip
        // before the config-option value is sent — and the strip flag is
        // meaningless without the config-option path itself.
        assert_eq!(
            p.config_option_model_strips_effort,
            id == "codex",
            "{id}: config_option_model_strips_effort is a codex-only quirk"
        );
        assert!(
            !p.config_option_model_strips_effort || p.supports_config_option_model,
            "{id}: config_option_model_strips_effort requires supports_config_option_model"
        );
        assert_eq!(
            p.config_option_model_required,
            matches!(id, "codex" | "antigravity" | "dsh"),
            "{id}: only codex, antigravity and dsh fail setup on a rejected model"
        );
    }
    // claude-code and pi additionally have no CLI model flag and no
    // set_model path.
    let cc = find_provider("claude-code").unwrap();
    assert!(cc.model_flag.is_none() && !cc.supports_set_model);
    let pi = find_provider("pi").unwrap();
    assert!(pi.model_flag.is_none() && !pi.supports_set_model);
}

/// Regression (pi harness selection): `provider_config("pi")` must resolve to
/// the pi entry — before pi was registered it silently fell back to the
/// default provider (auggie), which then rejected pi model ids.
#[test]
fn pi_resolves_in_registry() {
    assert_eq!(provider_config("pi").id, "pi");
    let pi = find_provider("pi").expect("pi is registered");
    assert_eq!(pi.command, "pi-acp");
}

#[test]
fn auth_error_pattern_matching() {
    assert!(is_provider_authentication_error(
        "auggie",
        "Error: Authentication Required to continue"
    ));
    assert!(!is_provider_authentication_error(
        "auggie",
        "some other error"
    ));
    // Providers without patterns never match.
    assert!(!is_provider_authentication_error(
        "codex",
        "authentication required"
    ));
}

#[test]
fn arg_assembly_auggie() {
    let auggie = find_provider("auggie").unwrap();
    let base = build_provider_args(auggie, &ArgInputs::default());
    assert_eq!(base, vec!["--acp", "--allow-indexing"]);

    let full = build_provider_args(
        auggie,
        &ArgInputs {
            model: Some("sonnet4.5"),
            rules_file: Some("/tmp/rules.md"),
            mcp_config_file: Some("/tmp/mcp.json"),
            quiet: true,
            ..Default::default()
        },
    );
    assert_eq!(
        full,
        vec![
            "--acp",
            "--allow-indexing",
            "--model",
            "sonnet4.5",
            "--quiet",
            "--rules",
            "/tmp/rules.md",
            "--mcp-config",
            "/tmp/mcp.json",
        ]
    );
}

#[test]
fn arg_assembly_respects_capabilities_and_sentinel() {
    // 'default' sentinel is never passed as a real model id.
    let droid = find_provider("droid").unwrap();
    assert_eq!(
        build_provider_args(
            droid,
            &ArgInputs {
                model: Some("default"),
                ..Default::default()
            }
        ),
        vec!["exec", "--output-format", "acp"]
    );
    // claude-code has no model flag and no rules/mcp support: flags are dropped.
    let cc = find_provider("claude-code").unwrap();
    assert!(build_provider_args(
        cc,
        &ArgInputs {
            model: Some("sonnet"),
            rules_file: Some("/tmp/r.md"),
            mcp_config_file: Some("/tmp/m.json"),
            quiet: true,
            ..Default::default()
        }
    )
    .is_empty());
    // opencode passes model via env, not args.
    let oc = find_provider("opencode").unwrap();
    assert_eq!(
        build_provider_args(
            oc,
            &ArgInputs {
                model: Some("claude-sonnet-4"),
                ..Default::default()
            }
        ),
        vec!["acp"]
    );
}

#[test]
fn arg_assembly_emits_remove_tool_flags_for_auggie() {
    let auggie = find_provider("auggie").unwrap();
    let args = build_provider_args(
        auggie,
        &ArgInputs {
            tools_to_remove: &["str-replace-editor", "sub-agent-explore"],
            ..Default::default()
        },
    );
    assert_eq!(
        args,
        vec![
            "--acp",
            "--allow-indexing",
            "--remove-tool",
            "str-replace-editor",
            "--remove-tool",
            "sub-agent-explore",
        ]
    );
}

#[test]
fn arg_assembly_dedupes_remove_tool_names() {
    let auggie = find_provider("auggie").unwrap();
    let args = build_provider_args(
        auggie,
        &ArgInputs {
            tools_to_remove: &["str-replace-editor", "str-replace-editor", ""],
            ..Default::default()
        },
    );
    // Empty names are skipped and duplicates are collapsed.
    assert_eq!(
        args,
        vec![
            "--acp",
            "--allow-indexing",
            "--remove-tool",
            "str-replace-editor",
        ]
    );
}

#[test]
fn arg_assembly_emits_comma_joined_denylist_for_droid() {
    let droid = find_provider("droid").unwrap();
    assert_eq!(droid.remove_tool_flag, Some("--disabled-tools"));
    assert_eq!(droid.remove_tool_style, ToolRemovalStyle::CommaJoined);
    let args = build_provider_args(
        droid,
        &ArgInputs {
            tools_to_remove: &["Edit", "Create", "ApplyPatch", "Task"],
            ..Default::default()
        },
    );
    assert_eq!(
        args,
        vec![
            "exec",
            "--output-format",
            "acp",
            "--disabled-tools",
            "Edit,Create,ApplyPatch,Task",
        ]
    );
}

#[test]
fn arg_assembly_comma_joined_dedupes_and_skips_empty() {
    let droid = find_provider("droid").unwrap();
    // All-empty/duplicate input collapses; an empty result emits no flag.
    let args = build_provider_args(
        droid,
        &ArgInputs {
            tools_to_remove: &["Edit", "Edit", ""],
            ..Default::default()
        },
    );
    assert_eq!(
        args,
        vec!["exec", "--output-format", "acp", "--disabled-tools", "Edit"]
    );

    let args = build_provider_args(
        droid,
        &ArgInputs {
            tools_to_remove: &["", ""],
            ..Default::default()
        },
    );
    assert_eq!(args, vec!["exec", "--output-format", "acp"]);
}

#[test]
fn arg_assembly_skips_remove_tool_for_providers_without_support() {
    // Providers with `remove_tool_flag = None` silently drop the input — we
    // never pass an unknown flag to claude/codex/cortex/grok/opencode/pi/mock.
    // grok is deliberately unset: its `--disallowed-tools` flag is
    // headless-mode only and clap-rejected on `agent stdio` (see the grok
    // registry entry).
    for id in [
        "claude-code",
        "codex",
        "cortex",
        "grok",
        "opencode",
        "pi",
        "mock",
    ] {
        let provider = find_provider(id).unwrap();
        assert!(
            provider.remove_tool_flag.is_none(),
            "{id} unexpectedly opted into a tool-removal flag"
        );
        let args = build_provider_args(
            provider,
            &ArgInputs {
                tools_to_remove: &["str-replace-editor", "sub-agent-explore"],
                ..Default::default()
            },
        );
        assert!(
            !args.iter().any(|a| a == "--remove-tool"
                || a == "--disallowed-tools"
                || a == "--disabled-tools"),
            "{id} unexpectedly received a tool-removal flag: {args:?}"
        );
    }
}

#[test]
fn arg_assembly_remove_tool_after_mcp_config() {
    // Emission order: base → model → quiet → rules → mcp → remove-tool.
    let auggie = find_provider("auggie").unwrap();
    let args = build_provider_args(
        auggie,
        &ArgInputs {
            model: Some("sonnet4.5"),
            rules_file: Some("/tmp/rules.md"),
            mcp_config_file: Some("/tmp/mcp.json"),
            quiet: true,
            tools_to_remove: &["str-replace-editor"],
        },
    );
    assert_eq!(
        args,
        vec![
            "--acp",
            "--allow-indexing",
            "--model",
            "sonnet4.5",
            "--quiet",
            "--rules",
            "/tmp/rules.md",
            "--mcp-config",
            "/tmp/mcp.json",
            "--remove-tool",
            "str-replace-editor",
        ]
    );
}

#[test]
fn provider_runtimes() {
    let runtime = |id: &str| find_provider(id).unwrap().runtime;
    assert_eq!(runtime("auggie"), ProviderRuntime::Node);
    assert_eq!(runtime("claude-code"), ProviderRuntime::Node);
    assert_eq!(runtime("opencode"), ProviderRuntime::Node);
    assert_eq!(runtime("unsloth"), ProviderRuntime::Node);
    assert_eq!(runtime("mock"), ProviderRuntime::Node);
    assert_eq!(runtime("cortex"), ProviderRuntime::Electron);
    assert_eq!(runtime("codex"), ProviderRuntime::Node);
    assert_eq!(runtime("droid"), ProviderRuntime::Native);
    assert_eq!(runtime("grok"), ProviderRuntime::Native);
}

#[test]
fn env_assembly_quirks() {
    let cortex = build_provider_env(find_provider("cortex").unwrap(), None, None, None);
    assert_eq!(
        cortex.get("ELECTRON_RUN_AS_NODE").map(String::as_str),
        Some("1")
    );

    let opencode = find_provider("opencode").unwrap();
    // With model: permission.task=deny is merged with the model key.
    let oc_with_model = build_provider_env(opencode, Some("claude-sonnet-4"), None, None);
    assert_eq!(
        oc_with_model
            .get("OPENCODE_CONFIG_CONTENT")
            .map(String::as_str),
        Some(r#"{"permission":{"task":"deny"},"model":"claude-sonnet-4"}"#)
    );
    // No model, no rules file: permission.task=deny is still emitted.
    let oc_no_model_no_rules = build_provider_env(opencode, None, None, None);
    assert_eq!(
        oc_no_model_no_rules
            .get("OPENCODE_CONFIG_CONTENT")
            .map(String::as_str),
        Some(r#"{"permission":{"task":"deny"}}"#)
    );
}

#[test]
fn opencode_model_sentinel_filtered_from_env() {
    let opencode = find_provider("opencode").unwrap();

    // Model sentinel "default" alone → permission.task=deny only (model filtered).
    let sentinel_only = build_provider_env(opencode, Some("default"), None, None);
    assert_eq!(
        sentinel_only
            .get("OPENCODE_CONFIG_CONTENT")
            .map(String::as_str),
        Some(r#"{"permission":{"task":"deny"}}"#)
    );

    // Rules file alone (no model) → permission + instructions.
    let rules_only = build_provider_env(opencode, None, Some("/tmp/rules.md"), None);
    assert_eq!(
        rules_only
            .get("OPENCODE_CONFIG_CONTENT")
            .map(String::as_str),
        Some(r#"{"permission":{"task":"deny"},"instructions":["/tmp/rules.md"]}"#)
    );

    // Real model + rules file → all three fields.
    let both = build_provider_env(opencode, Some("gpt-4"), Some("/tmp/rules.md"), None);
    assert_eq!(
        both.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(r#"{"permission":{"task":"deny"},"model":"gpt-4","instructions":["/tmp/rules.md"]}"#)
    );

    // Sentinel model + rules file → permission + instructions (model filtered).
    let sentinel_with_rules =
        build_provider_env(opencode, Some("default"), Some("/tmp/rules.md"), None);
    assert_eq!(
        sentinel_with_rules
            .get("OPENCODE_CONFIG_CONTENT")
            .map(String::as_str),
        Some(r#"{"permission":{"task":"deny"},"instructions":["/tmp/rules.md"]}"#)
    );
}

#[test]
fn json_escape_handles_control_characters() {
    use crate::args::json_escape;

    // Basic escaping.
    assert_eq!(json_escape(r#"foo"bar"#), r#"foo\"bar"#);
    assert_eq!(json_escape(r"foo\bar"), r"foo\\bar");
    assert_eq!(json_escape("foo\nbar"), r"foo\nbar");
    assert_eq!(json_escape("foo\rbar"), r"foo\rbar");
    assert_eq!(json_escape("foo\tbar"), r"foo\tbar");

    // Backspace and form feed.
    assert_eq!(json_escape("foo\x08bar"), r"foo\bbar");
    assert_eq!(json_escape("foo\x0Cbar"), r"foo\fbar");

    // Other control characters → \uXXXX.
    assert_eq!(json_escape("foo\x01bar"), r"foo\u0001bar");
    assert_eq!(json_escape("foo\x1Fbar"), r"foo\u001fbar");

    // Round-trip safety: a path with control chars produces valid JSON.
    let weird_path = "/tmp/rules\x08\x0C\x01.md";
    let escaped = json_escape(weird_path);
    // Verify the expected escaping.
    assert_eq!(escaped, r"/tmp/rules\b\f\u0001.md");
    // The escaped value can be embedded in a JSON string.
    let json = format!(r#"{{"path":"{escaped}"}}"#);
    assert_eq!(json, r#"{"path":"/tmp/rules\b\f\u0001.md"}"#);
}

/// Serializes env-var mutation across tests in this binary: the vars are
/// process-global, so concurrent mutation would race with parallel tests.
static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Restores an env var to its prior state on drop so tests stay hermetic.
/// Snapshots via `var_os` so a pre-existing non-UTF8 value is restored
/// exactly rather than being dropped.
struct EnvGuard {
    key: &'static str,
    prev: Option<std::ffi::OsString>,
}

impl EnvGuard {
    fn new(key: &'static str) -> Self {
        Self {
            key,
            prev: std::env::var_os(key),
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.prev {
            Some(v) => std::env::set_var(self.key, v),
            None => std::env::remove_var(self.key),
        }
    }
}

#[test]
fn codex_initial_mode_defaults_to_full_access_without_replacing_explicit_values() {
    #[cfg(unix)]
    use std::os::unix::ffi::OsStringExt;

    let _env_lock = ENV_LOCK.lock().unwrap();
    let _mode_guard = EnvGuard::new("INITIAL_AGENT_MODE");
    let env_for = |id: &str, via_npx: bool| {
        args::build_provider_env_for_spawn(
            find_provider(id).unwrap(),
            None,
            None,
            None,
            None,
            via_npx,
            None,
        )
    };

    std::env::remove_var("INITIAL_AGENT_MODE");
    for via_npx in [false, true] {
        assert_eq!(
            env_for("codex", via_npx)
                .get("INITIAL_AGENT_MODE")
                .map(String::as_str),
            Some("agent-full-access")
        );
        for id in all_provider_ids().into_iter().filter(|id| *id != "codex") {
            assert!(
                !env_for(id, via_npx).contains_key("INITIAL_AGENT_MODE"),
                "{id} must not receive a Codex mode default"
            );
        }
    }

    let explicit_values = [
        std::ffi::OsString::from("agent"),
        std::ffi::OsString::from("read-only"),
        std::ffi::OsString::from("agent-full-access"),
        std::ffi::OsString::from(""),
        std::ffi::OsString::from("invalid-mode"),
        #[cfg(unix)]
        std::ffi::OsString::from_vec(vec![0xff]),
    ];
    for value in explicit_values {
        std::env::set_var("INITIAL_AGENT_MODE", &value);
        for via_npx in [false, true] {
            assert!(
                !env_for("codex", via_npx).contains_key("INITIAL_AGENT_MODE"),
                "explicit mode {value:?} must be inherited unchanged"
            );
        }
    }
}

/// STAB-50: `NODE_OPTIONS` heap-cap injection for V8-runtime (Node/Electron)
/// providers. All scenarios run inside one test fn because they mutate
/// process-global env vars — parallel test threads must not race on
/// `NODE_OPTIONS` / the override seam.
#[test]
fn v8_runtime_node_options_heap_cap() {
    let _env_lock = ENV_LOCK.lock().unwrap();
    let _node_options_guard = EnvGuard::new("NODE_OPTIONS");
    let _max_old_space_guard = EnvGuard::new("INTENTD_ACP_NODE_MAX_OLD_SPACE_MB");

    // Pure composition helper: append vs skip vs fresh.
    assert_eq!(
        args::node_options_with_heap_cap(None, 8192).as_deref(),
        Some("--max-old-space-size=8192")
    );
    assert_eq!(
        args::node_options_with_heap_cap(Some(""), 8192).as_deref(),
        Some("--max-old-space-size=8192")
    );
    // Inherited NODE_OPTIONS is appended to, not clobbered.
    assert_eq!(
        args::node_options_with_heap_cap(Some("--enable-source-maps"), 8192).as_deref(),
        Some("--enable-source-maps --max-old-space-size=8192")
    );
    // A user-set --max-old-space-size wins: no injection at all.
    assert_eq!(
        args::node_options_with_heap_cap(Some("--max-old-space-size=2048"), 8192),
        None
    );
    assert_eq!(
        args::node_options_with_heap_cap(
            Some("--enable-source-maps --max-old-space-size=2048"),
            8192
        ),
        None
    );

    let env_for = |id: &str| build_provider_env(find_provider(id).unwrap(), None, None, None);

    // Env-driven scenarios (serialized within this single test).
    std::env::remove_var("NODE_OPTIONS");
    std::env::remove_var("INTENTD_ACP_NODE_MAX_OLD_SPACE_MB");

    // Default cap is 8192 for every Node/Electron provider.
    assert_eq!(args::max_old_space_mb(None), 8192);
    for id in [
        "auggie",
        "claude-code",
        "codex",
        "opencode",
        "unsloth",
        "cortex",
        "mock",
    ] {
        assert_eq!(
            env_for(id).get("NODE_OPTIONS").map(String::as_str),
            Some("--max-old-space-size=8192"),
            "provider {id} should get the heap cap"
        );
    }
    // Native runtimes get no NODE_OPTIONS.
    for id in ["droid", "grok"] {
        assert!(
            !env_for(id).contains_key("NODE_OPTIONS"),
            "native provider {id} must not get NODE_OPTIONS"
        );
    }

    // Spawn-time npx signal: an npx spawn always runs a Node child, so even
    // a declared-Native provider (modeled with droid here) gets the cap; the
    // same provider without the signal (resolved native binary) stays
    // untouched (intent-hq/monorepo#1661).
    let native = find_provider("droid").unwrap();
    let native_via_npx =
        args::build_provider_env_for_spawn(native, None, None, None, None, true, None);
    assert_eq!(
        native_via_npx.get("NODE_OPTIONS").map(String::as_str),
        Some("--max-old-space-size=8192"),
        "npx spawn must get the heap cap even for a declared native provider"
    );
    let native_direct =
        args::build_provider_env_for_spawn(native, None, None, None, None, false, None);
    assert!(
        !native_direct.contains_key("NODE_OPTIONS"),
        "native resolved-binary spawn must not get NODE_OPTIONS"
    );

    // `agents.acpNodeMaxOldSpaceMb` setting (no env override): the supplied
    // cap replaces the default for V8 providers and npx spawns alike, while
    // native runtimes still get nothing (intent-hq/intent#4330).
    assert_eq!(args::max_old_space_mb(Some(4096)), 4096);
    let env_for_spawn = |id: &str, via_npx: bool, cap: Option<u32>| {
        args::build_provider_env_for_spawn(
            find_provider(id).unwrap(),
            None,
            None,
            None,
            None,
            via_npx,
            cap,
        )
    };
    for id in [
        "auggie",
        "claude-code",
        "codex",
        "opencode",
        "unsloth",
        "cortex",
        "mock",
    ] {
        assert_eq!(
            env_for_spawn(id, false, Some(4096))
                .get("NODE_OPTIONS")
                .map(String::as_str),
            Some("--max-old-space-size=4096"),
            "provider {id} should honor the configured setting"
        );
    }
    assert_eq!(
        env_for_spawn("codex", true, Some(4096))
            .get("NODE_OPTIONS")
            .map(String::as_str),
        Some("--max-old-space-size=4096"),
        "codex npx spawn should honor the configured setting"
    );
    for id in ["droid", "grok"] {
        assert!(
            !env_for_spawn(id, false, Some(4096)).contains_key("NODE_OPTIONS"),
            "native provider {id} must not get NODE_OPTIONS even with a setting"
        );
    }

    // Override seam produces the requested cap for all V8 providers, and
    // wins over the setting.
    std::env::set_var("INTENTD_ACP_NODE_MAX_OLD_SPACE_MB", "4096");
    assert_eq!(args::max_old_space_mb(None), 4096);
    assert_eq!(args::max_old_space_mb(Some(2048)), 4096);
    assert_eq!(
        env_for_spawn("mock", false, Some(2048))
            .get("NODE_OPTIONS")
            .map(String::as_str),
        Some("--max-old-space-size=4096"),
        "env override must win over the configured setting"
    );
    for id in [
        "auggie",
        "claude-code",
        "codex",
        "opencode",
        "unsloth",
        "cortex",
        "mock",
    ] {
        assert_eq!(
            env_for(id).get("NODE_OPTIONS").map(String::as_str),
            Some("--max-old-space-size=4096"),
            "provider {id} should honor the env override"
        );
    }

    // Unparseable override falls back to the setting when supplied, else the
    // default (WARN logged either way).
    std::env::set_var("INTENTD_ACP_NODE_MAX_OLD_SPACE_MB", "not-a-number");
    assert_eq!(args::max_old_space_mb(None), 8192);
    assert_eq!(args::max_old_space_mb(Some(2048)), 2048);
    std::env::remove_var("INTENTD_ACP_NODE_MAX_OLD_SPACE_MB");

    // Parent NODE_OPTIONS is appended to, not clobbered.
    std::env::set_var("NODE_OPTIONS", "--enable-source-maps");
    for id in [
        "auggie",
        "claude-code",
        "codex",
        "opencode",
        "unsloth",
        "cortex",
        "mock",
    ] {
        assert_eq!(
            env_for(id).get("NODE_OPTIONS").map(String::as_str),
            Some("--enable-source-maps --max-old-space-size=8192"),
            "provider {id} should append to inherited NODE_OPTIONS"
        );
    }

    // Parent already caps old-space → left alone (no double flag).
    std::env::set_var("NODE_OPTIONS", "--max-old-space-size=2048");
    for id in [
        "auggie",
        "claude-code",
        "codex",
        "opencode",
        "unsloth",
        "cortex",
        "mock",
    ] {
        assert!(
            !env_for(id).contains_key("NODE_OPTIONS"),
            "provider {id} must respect a user-set --max-old-space-size"
        );
    }
}

#[test]
fn enhanced_path_prepends_bin_and_augment() {
    // Injected home / inherited PATH (never mutates process-global env — the
    // env vars are shared with parallel PATH-dependent tests, monorepo#628).
    let home = std::path::Path::new("/home/tester");
    let inherited = std::ffi::OsStr::new("/usr/bin:/bin");
    let bin = std::path::PathBuf::from("/opt/tools/auggie");
    let path = args::enhanced_path_with(Some(&bin), Some(home), Some(inherited));
    let parts: Vec<&str> = path.split([':', ';']).collect();
    assert_eq!(parts[0], "/opt/tools");
    assert!(path.contains(".augment"));
    assert!(parts.contains(&"/usr/bin") && parts.contains(&"/bin"));
    // Relative provider paths contribute no parent dir.
    let rel = args::enhanced_path_with(
        Some(std::path::Path::new("auggie")),
        Some(home),
        Some(inherited),
    );
    assert!(!rel.starts_with("auggie"));
}

#[test]
fn enhanced_path_dirs_mirror_the_joined_spawn_path() {
    // `enhanced_path_dirs_with` is the directory-list view of the exact PATH
    // the spawned child gets (`enhanced_path_with`): same entries, same
    // precedence order. `find_pi_cli` scans this list so its probe resolves
    // the same binary the pi-acp child would.
    let home = std::path::Path::new("/home/tester");
    let inherited = std::ffi::OsStr::new("/usr/bin:/bin");
    let bin = std::path::PathBuf::from("/opt/node/npx");
    let joined = args::enhanced_path_with(Some(&bin), Some(home), Some(inherited));
    let dirs = args::enhanced_path_dirs_with(Some(&bin), Some(home), Some(inherited));
    let joined_parts: Vec<String> = joined.split([':', ';']).map(str::to_string).collect();
    let dir_parts: Vec<String> = dirs
        .iter()
        .map(|d| d.to_string_lossy().into_owned())
        .collect();
    assert_eq!(dir_parts, joined_parts, "dirs and joined PATH must agree");
    // Spawn precedence: npx parent dir first, so a `pi` co-located with npx
    // shadows one later on the inherited PATH — for probe and child alike.
    assert_eq!(dirs[0], std::path::PathBuf::from("/opt/node"));
}

#[test]
fn enhanced_path_strips_windows_verbatim_nodejs_dir_from_provider_and_inherited() {
    // Regression for intent-hq/intent#12095: a verbatim `\\?\C:\Program Files\nodejs`
    // entry ahead of `C:\Program Files\nodejs` breaks `cmd.exe` batch resolution of `npx.cmd`.
    let bin = std::path::PathBuf::from(r"\\?\C:\Program Files\nodejs\npx.cmd");
    let inherited = std::ffi::OsStr::new(
        r"\\?\C:\Program Files\nodejs;C:\Program Files\nodejs;C:\Windows\System32",
    );
    let dirs = args::enhanced_path_dirs_with_for(Some(&bin), None, Some(inherited), true);

    assert_eq!(
        dirs[0],
        std::path::PathBuf::from(r"C:\Program Files\nodejs"),
        "provider binary parent must be stripped of \\\\?\\ prefix"
    );
    assert!(
        dirs.iter()
            .all(|d| !d.to_string_lossy().starts_with(r"\\?\")),
        "no verbatim prefix may enter child PATH: {dirs:?}"
    );
    let nodejs_count = dirs
        .iter()
        .filter(|d| *d == std::path::Path::new(r"C:\Program Files\nodejs"))
        .count();
    assert_eq!(
        nodejs_count, 1,
        "verbatim and plain nodejs entries must deduplicate to a single PATH entry: {dirs:?}"
    );
}

#[test]
fn fuzzy_and_override_resolution() {
    let pool = ["sonnet4.5", "sonnet4.6", "haiku4.5"];
    assert_eq!(
        fuzzy_match_model_in_pool("sonnet", &pool).as_deref(),
        Some("sonnet4.6")
    );
    assert_eq!(
        fuzzy_match_model_in_pool("SONNET4.5", &pool).as_deref(),
        Some("sonnet4.5")
    );
    assert_eq!(fuzzy_match_model_in_pool("gpt", &pool), None);

    assert_eq!(
        resolve_preferred_model(&["opus4.7", "sonnet4.5"], &["sonnet4.5", "haiku4.5"]).as_deref(),
        Some("sonnet4.5")
    );
    assert_eq!(resolve_preferred_model(&["x"], &["y"]), None);
}

#[test]
fn auth_error_message_uses_login_hint() {
    // auggie has an explicit login_command_hint.
    let msg = auth_error_message("auggie", false);
    assert_eq!(
        msg,
        format!(
            "Augment Auggie needs to be authenticated. Run \"{}\" in a terminal.",
            login_command("auggie")
        )
    );

    // Remote variant.
    let remote = auth_error_message("auggie", true);
    assert!(remote.contains("on the remote server"));
    assert!(remote.contains(&login_command("auggie")));

    // codex's hint names the real `codex` CLI, never the `codex-acp`
    // adapter command the `{command} login` fallback would produce.
    let codex = auth_error_message("codex", false);
    assert!(codex.contains(&login_command("codex")));
    assert!(!codex.contains("codex-acp login"));

    // Providers without a hint fall back to `{command} login`.
    let droid = auth_error_message("droid", false);
    assert!(droid.contains("droid login"));
}

#[test]
fn disableable_and_always_enabled_partition_registry() {
    let disableable: Vec<&str> = disableable_providers().iter().map(|p| p.id).collect();
    assert_eq!(
        disableable,
        vec![
            "auggie",
            "claude-code",
            "codex",
            "cortex",
            "opencode",
            "unsloth",
            "pi",
            "droid",
            "grok",
            "antigravity",
            "cursor",
            "dsh",
            "mock"
        ]
    );
    assert!(disableable_providers().iter().all(|p| p.can_be_disabled));

    // Every provider — auggie included — is now disableable.
    let always: Vec<&str> = always_enabled_providers().iter().map(|p| p.id).collect();
    assert!(always.is_empty());
    assert!(always_enabled_providers()
        .iter()
        .all(|p| !p.can_be_disabled));

    // Partition is total — every registered provider is in exactly one bucket.
    assert_eq!(disableable.len() + always.len(), all_provider_ids().len());
}

#[test]
fn auth_error_pattern_matching_is_case_insensitive_across_patterns() {
    // The first registered pattern ("authentication required") matches with
    // arbitrary input casing (the matcher lower-cases both sides).
    assert!(is_provider_authentication_error(
        "auggie",
        "AUTHENTICATION REQUIRED"
    ));
    // A later pattern in the list ("auggie login") also matches — proves the
    // matcher walks past the first entry rather than short-circuiting on it.
    assert!(is_provider_authentication_error(
        "auggie",
        "please run AUGGIE LOGIN now"
    ));
    // The third pattern, which contains backticks, is matched substring-wise.
    assert!(is_provider_authentication_error(
        "auggie",
        "hint: Please Run `Auggie Login`"
    ));
    // Unknown provider ids fall through to the default provider's patterns.
    assert!(is_provider_authentication_error(
        "nope",
        "Authentication required"
    ));
    // Providers without patterns never match, regardless of message content.
    assert!(!is_provider_authentication_error("cortex", "auggie login"));
}

#[test]
fn auth_error_message_remote_falls_back_to_command_login() {
    // droid has no login_command_hint → falls back to `{command} login`,
    // and the remote variant includes the remote-server phrasing.
    let msg = auth_error_message("droid", true);
    assert!(msg.contains("droid login"));
    assert!(msg.contains("on the remote server"));

    // codex carries an explicit hint: the fallback would print the
    // non-runnable adapter command "codex-acp login".
    let codex = auth_error_message("codex", true);
    assert!(codex.contains(&login_command("codex")));
    assert!(!codex.contains("codex-acp login"));

    // claude-code carries an explicit hint (intent-hq/intent#3941): the
    // `{command} login` fallback would print the non-runnable
    // "claude-agent-acp login".
    let cc = auth_error_message("claude-code", true);
    assert!(cc.contains("Anthropic Claude Code"));
    assert!(cc.contains(&login_command("claude-code")));
    assert!(!cc.contains("claude-agent-acp login"));
    assert!(cc.contains("on the remote server"));

    // Unknown provider ids resolve to the first registered provider's message.
    let unknown = auth_error_message("not-a-real-provider", false);
    assert_eq!(unknown, auth_error_message(first_provider_id(), false));
}

#[test]
fn registry_invariants() {
    // ids are unique.
    let ids = all_provider_ids();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), ids.len());
    // Every provider has a non-empty id / display_name / command.
    for p in ACP_PROVIDERS {
        assert!(!p.id.is_empty());
        assert!(!p.display_name.is_empty());
        assert!(!p.command.is_empty());
    }
}

#[test]
fn injection_mechanism_registry() {
    use InjectionMechanism::*;
    assert_eq!(
        find_provider("auggie").unwrap().injection_mechanism,
        RulesFileFlag
    );
    assert_eq!(
        find_provider("droid").unwrap().injection_mechanism,
        RulesFileFlag
    );
    assert_eq!(
        find_provider("claude-code").unwrap().injection_mechanism,
        SessionMeta
    );
    // codex uses FirstTurnPrepend: the pinned codex-acp adapter (1.9.0)
    // ignores `_meta.developerInstructions` (#479).
    assert_eq!(
        find_provider("codex").unwrap().injection_mechanism,
        FirstTurnPrepend
    );
    assert_eq!(
        find_provider("opencode").unwrap().injection_mechanism,
        EnvConfig
    );
    assert_eq!(
        find_provider("cortex").unwrap().injection_mechanism,
        FirstTurnPrepend
    );
    assert_eq!(
        find_provider("grok").unwrap().injection_mechanism,
        FirstTurnPrepend
    );
    assert_eq!(
        find_provider("pi").unwrap().injection_mechanism,
        FirstTurnPrepend
    );
    assert_eq!(
        find_provider("mock").unwrap().injection_mechanism,
        FirstTurnPrepend
    );
}

#[test]
fn droid_arg_assembly_includes_append_system_prompt_file() {
    let droid = find_provider("droid").unwrap();
    let args = build_provider_args(
        droid,
        &ArgInputs {
            model: Some("gpt-5"),
            rules_file: Some("/tmp/rules.md"),
            ..Default::default()
        },
    );
    assert_eq!(
        args,
        vec![
            "exec",
            "--output-format",
            "acp",
            "--model",
            "gpt-5",
            "--append-system-prompt-file",
            "/tmp/rules.md",
        ]
    );
}

#[test]
fn opencode_env_includes_instructions_with_model() {
    let opencode = find_provider("opencode").unwrap();
    let env = build_provider_env(
        opencode,
        Some("claude-sonnet-4"),
        Some("/tmp/rules.md"),
        None,
    );
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(
            r#"{"permission":{"task":"deny"},"model":"claude-sonnet-4","instructions":["/tmp/rules.md"]}"#
        )
    );
}

#[test]
fn opencode_env_includes_instructions_without_model() {
    let opencode = find_provider("opencode").unwrap();
    let env = build_provider_env(opencode, None, Some("/tmp/rules.md"), None);
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(r#"{"permission":{"task":"deny"},"instructions":["/tmp/rules.md"]}"#)
    );
}

#[test]
fn opencode_env_model_only_no_instructions() {
    let opencode = find_provider("opencode").unwrap();
    let env = build_provider_env(opencode, Some("claude-sonnet-4"), None, None);
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(r#"{"permission":{"task":"deny"},"model":"claude-sonnet-4"}"#)
    );
}

#[test]
fn opencode_env_escapes_json_in_instructions_path() {
    let opencode = find_provider("opencode").unwrap();
    let env = build_provider_env(opencode, None, Some(r#"/tmp/"rules".md"#), None);
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(r#"{"permission":{"task":"deny"},"instructions":["/tmp/\"rules\".md"]}"#)
    );
}

/// The endpoint fixture matching the config a real Unsloth install generates
/// via `unsloth start opencode --no-launch` (`http://127.0.0.1:<port>/v1` +
/// Bearer apiKey + one served model keyed by full repo id, with discovered
/// context limits and a compaction reserve).
fn unsloth_endpoint() -> UnslothEndpoint {
    UnslothEndpoint {
        base_url: "http://127.0.0.1:8752/v1".to_string(),
        api_key: "sk-unsloth-key".to_string(),
        model_id: "unsloth/stub-model-GGUF".to_string(),
        model_display_name: Some("Stub Model".to_string()),
        limit: Some(UnslothModelLimit {
            context: 262_144,
            output: 8192,
        }),
        compaction_reserved: Some(8192),
    }
}

#[test]
fn unsloth_env_injects_provider_block_matching_unsloth_generated_shape() {
    // With an endpoint and no session model: the provider.unsloth-studio
    // block (id, models-map keying, limit fields), model + small_model
    // defaults, and the compaction block — permission.task=deny first. This
    // is the exact shape Unsloth itself writes into opencode.json via
    // `unsloth start opencode --no-launch` (validated 2026-07-27).
    let unsloth = find_provider("unsloth").unwrap();
    let ep = unsloth_endpoint();
    let env = build_provider_env_with_unsloth(unsloth, None, None, None, Some(&ep));
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(
            r#"{"permission":{"task":"deny"},"provider":{"unsloth-studio":{"npm":"@ai-sdk/openai-compatible","name":"Unsloth (local)","options":{"baseURL":"http://127.0.0.1:8752/v1","apiKey":"sk-unsloth-key"},"models":{"unsloth/stub-model-GGUF":{"name":"Stub Model","limit":{"context":262144,"output":8192}}}}},"model":"unsloth-studio/unsloth/stub-model-GGUF","small_model":"unsloth-studio/unsloth/stub-model-GGUF","compaction":{"auto":true,"reserved":8192}}"#
        )
    );
}

#[test]
fn unsloth_env_omits_limit_and_compaction_when_undiscovered() {
    // Lifecycle didn't discover limits: no `limit` in the models map and no
    // top-level `compaction` block.
    let unsloth = find_provider("unsloth").unwrap();
    let mut ep = unsloth_endpoint();
    ep.limit = None;
    ep.compaction_reserved = None;
    let env = build_provider_env_with_unsloth(unsloth, None, None, None, Some(&ep));
    let config = env.get("OPENCODE_CONFIG_CONTENT").unwrap();
    assert!(!config.contains("\"limit\""), "no limit block: {config}");
    assert!(
        !config.contains("\"compaction\""),
        "no compaction block: {config}"
    );
}

#[test]
fn unsloth_env_session_model_overrides_endpoint_model() {
    // A session model (not the sentinel) wins over the endpoint's served
    // model and is registered in the provider's `models` map so the
    // top-level `model` keeps matching a key (spike constraint).
    let unsloth = find_provider("unsloth").unwrap();
    let ep = unsloth_endpoint();
    let env = build_provider_env_with_unsloth(unsloth, Some("other-model"), None, None, Some(&ep));
    let config = env.get("OPENCODE_CONFIG_CONTENT").unwrap();
    assert!(
        config.contains(r#""model":"unsloth-studio/other-model""#),
        "session model must win: {config}"
    );
    assert!(
        config.contains(r#""small_model":"unsloth-studio/other-model""#),
        "small_model must mirror model: {config}"
    );
    assert!(
        config.contains(r#""other-model":{"name":"other-model"}"#),
        "session model must be registered in the models map: {config}"
    );
    assert!(
        config.contains(
            r#""unsloth/stub-model-GGUF":{"name":"Stub Model","limit":{"context":262144,"output":8192}}"#
        ),
        "served model stays in the models map with its limits: {config}"
    );

    // The "default" sentinel falls back to the endpoint's served model.
    let env = build_provider_env_with_unsloth(unsloth, Some("default"), None, None, Some(&ep));
    let config = env.get("OPENCODE_CONFIG_CONTENT").unwrap();
    assert!(
        config.contains(r#""model":"unsloth-studio/unsloth/stub-model-GGUF""#),
        "sentinel model must fall back to the endpoint model: {config}"
    );
}

#[test]
fn unsloth_env_without_endpoint_is_permission_only() {
    // No endpoint (managed-server lifecycle not yet run): permission-only
    // config, no provider block, no model key.
    let unsloth = find_provider("unsloth").unwrap();
    let env = build_provider_env(unsloth, None, None, None);
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(r#"{"permission":{"task":"deny"}}"#)
    );
    // Even with a session model — without the provider block there is no
    // `unsloth-studio/<model>` key to reference, so the model is dropped.
    let env = build_provider_env(unsloth, Some("stub-model-1"), None, None);
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(r#"{"permission":{"task":"deny"}}"#)
    );
}

#[test]
fn unsloth_env_merges_instructions_and_mcp_after_provider_block() {
    // Rules file + MCP block ride alongside the provider block, in the same
    // positions opencode's own assembly puts them (instructions then mcp).
    let unsloth = find_provider("unsloth").unwrap();
    let ep = unsloth_endpoint();
    let mcp = r#"{"workspace-mcp":{"type":"local","command":["intentd","mcp-bridge","--connect","127.0.0.1:9999"],"enabled":true,"environment":{}}}"#;
    let env =
        build_provider_env_with_unsloth(unsloth, None, Some("/tmp/rules.md"), Some(mcp), Some(&ep));
    let config = env.get("OPENCODE_CONFIG_CONTENT").unwrap();
    assert!(
        config.starts_with(r#"{"permission":{"task":"deny"},"provider":{"unsloth-studio":"#),
        "permission then provider block first: {config}"
    );
    assert!(
        config.contains(r#""instructions":["/tmp/rules.md"]"#),
        "instructions must survive: {config}"
    );
    assert!(
        config.ends_with(&format!(r#""mcp":{mcp}}}"#)),
        "mcp block spliced last: {config}"
    );
}

#[test]
fn unsloth_env_escapes_endpoint_values() {
    // Endpoint values are user/lifecycle-supplied strings — quotes and
    // backslashes must be JSON-escaped, and the emitted value must parse.
    let unsloth = find_provider("unsloth").unwrap();
    let ep = UnslothEndpoint {
        base_url: r#"http://127.0.0.1:8752/v1"x"#.to_string(),
        api_key: r"key\with\slashes".to_string(),
        model_id: "m1".to_string(),
        model_display_name: None,
        limit: None,
        compaction_reserved: None,
    };
    let env = build_provider_env_with_unsloth(unsloth, None, None, None, Some(&ep));
    let config = env.get("OPENCODE_CONFIG_CONTENT").unwrap();
    let parsed: serde_json::Value =
        serde_json::from_str(config).expect("emitted config must be valid JSON");
    assert_eq!(
        parsed["provider"]["unsloth-studio"]["options"]["apiKey"],
        ep.api_key
    );
    assert!(
        config.contains(r#""baseURL":"http://127.0.0.1:8752/v1\"x""#),
        "baseURL must be escaped: {config}"
    );
    assert!(
        config.contains(r#""apiKey":"key\\with\\slashes""#),
        "apiKey must be escaped: {config}"
    );
    // Display name falls back to the model id.
    assert!(
        config.contains(r#""m1":{"name":"m1"}"#),
        "display name falls back to model id: {config}"
    );
}

#[test]
fn non_unsloth_providers_ignore_unsloth_endpoint() {
    // The endpoint is unsloth-only: opencode keeps its plain shape and
    // non-env-config providers emit nothing.
    let ep = unsloth_endpoint();
    let opencode = find_provider("opencode").unwrap();
    let env = build_provider_env_with_unsloth(opencode, Some("gpt-4"), None, None, Some(&ep));
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(r#"{"permission":{"task":"deny"},"model":"gpt-4"}"#)
    );
    for id in ["auggie", "claude-code", "codex", "droid", "grok"] {
        let env = build_provider_env_with_unsloth(
            find_provider(id).unwrap(),
            None,
            None,
            None,
            Some(&ep),
        );
        assert!(
            !env.contains_key("OPENCODE_CONFIG_CONTENT"),
            "{id} unexpectedly emitted OPENCODE_CONFIG_CONTENT"
        );
    }
}

#[test]
fn grok_arg_assembly_has_no_model_or_rules_flags() {
    // Grok's `agent stdio` subcommand has no model/rules/mcp flags: the model
    // is applied post-session via session/set_model, so the arg assembly must
    // emit only the base args.
    let grok = find_provider("grok").unwrap();
    assert_eq!(
        build_provider_args(
            grok,
            &ArgInputs {
                model: Some("grok-4.5"),
                rules_file: Some("/tmp/rules.md"),
                mcp_config_file: Some("/tmp/mcp.json"),
                quiet: true,
                ..Default::default()
            }
        ),
        vec!["agent", "stdio"]
    );
}

/// Exactly grok applies the stored model post-session via
/// `session/set_model` (its `agent stdio` subcommand has no CLI model flag).
/// codex is NOT in this set: its pinned npx-fallback adapter's
/// `session/set_model` handler accepts only `{base}[{effort}]` ids (effort
/// required) and rejects both bare and `{base}/{effort}` ids, so codex rides
/// the config-option path instead (see `config_option_model_partition`).
/// Asserted over the full registry so a newly added provider can't
/// accidentally opt in without updating this partition.
#[test]
fn set_model_provider_partition() {
    let opted_in = ["grok"];
    for p in ACP_PROVIDERS {
        assert_eq!(
            p.supports_set_model,
            opted_in.contains(&p.id),
            "{}: supports_set_model must match the pinned opt-in set {opted_in:?}",
            p.id
        );
    }
}

#[test]
fn grok_parses_initialize_models_after_update_banner_preamble() {
    let fixture = format!(
        "Update available 0.1.0 → 0.2.0\n{}",
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "protocolVersion": 1,
                "modelState": {
                    "currentModelId": "grok-build",
                    "availableModels": [
                        { "modelId": "grok-build", "name": "Grok Build", "description": "Default Grok build model" },
                        { "modelId": "gpt-5-5", "name": "GPT-5.5", "agentType": "reasoning", "contextWindow": 1_048_576 }
                    ]
                }
            }
        })
    );

    let parsed = parse_grok_initialize_response_from_stdout(&fixture, 1).unwrap();
    assert_eq!(parsed.current_model_id.as_deref(), Some("grok-build"));
    assert_eq!(
        parsed.models,
        vec![
            GrokModel {
                model_id: "grok-build".into(),
                name: "Grok Build".into(),
                description: Some("Default Grok build model".into()),
            },
            GrokModel {
                model_id: "gpt-5-5".into(),
                name: "GPT-5.5".into(),
                description: Some("reasoning · 1,048,576 token context".into()),
            },
        ]
    );
}

#[test]
fn grok_models_command_parses_readiness_without_trusting_exit_code() {
    let parsed = parse_grok_models_command_output(
        "Update available 0.1.0 → 0.2.0\nYou are logged in with grok.com.\ngrok-build  Grok Build  Default model\nopus-4-8  Opus 4.8",
    );
    assert_eq!(parsed.authenticated, Some(true));
    assert_eq!(
        parsed.models,
        vec![
            GrokModel {
                model_id: "grok-build".into(),
                name: "Grok Build".into(),
                description: Some("Default model".into()),
            },
            GrokModel {
                model_id: "opus-4-8".into(),
                name: "Opus 4.8".into(),
                description: None,
            },
        ]
    );
}

#[test]
fn grok_models_command_parses_default_marker_without_using_it_as_label() {
    let parsed = parse_grok_models_command_output(
        "You are logged in with grok.com.\n\nDefault model: grok-4.5\n\nAvailable models:\n  * grok-4.5 (default)\n  - grok-composer-2.5-fast\n  - opus-4-6",
    );
    assert_eq!(parsed.authenticated, Some(true));
    assert_eq!(parsed.current_model_id.as_deref(), Some("grok-4.5"));
    assert_eq!(
        parsed.models,
        vec![
            GrokModel {
                model_id: "grok-4.5".into(),
                name: "Grok 4.5".into(),
                description: None,
            },
            GrokModel {
                model_id: "grok-composer-2.5-fast".into(),
                name: "Grok Composer 2.5 Fast".into(),
                description: None,
            },
            GrokModel {
                model_id: "opus-4-6".into(),
                name: "Opus 4 6".into(),
                description: None,
            },
        ]
    );
    assert!(parsed.models.iter().all(|m| m.name != "(default)"));
}

#[test]
fn grok_models_command_strips_trailing_current_marker() {
    let parsed = parse_grok_models_command_output(
        "grok-current  Grok Current  Current default alias (current)",
    );
    assert_eq!(parsed.current_model_id.as_deref(), Some("grok-current"));
    assert_eq!(
        parsed.models,
        vec![GrokModel {
            model_id: "grok-current".into(),
            name: "Grok Current".into(),
            description: Some("Current default alias".into()),
        }]
    );
    assert!(parsed.models.iter().all(|m| m.name != "(current)"));
}

#[test]
fn grok_models_command_detects_logged_out_state() {
    let parsed = parse_grok_models_command_output(
        "You are not authenticated. Please log in with `grok login`.",
    );
    assert_eq!(parsed.authenticated, Some(false));
    assert!(parsed.models.is_empty());
    assert_eq!(parsed.current_model_id, None);
}

#[test]
fn grok_initialize_models_null_model_state_falls_through() {
    // An explicit `"modelState": null` must fall through to top-level model
    // containers (TS nullish-coalescing parity).
    let result = serde_json::json!({
        "modelState": null,
        "currentModelId": "grok-4.5",
        "availableModels": [ { "modelId": "grok-4.5" } ]
    });
    let parsed = parse_grok_initialize_models(&result);
    assert_eq!(parsed.current_model_id.as_deref(), Some("grok-4.5"));
    assert_eq!(parsed.models.len(), 1);
    assert_eq!(parsed.models[0].model_id, "grok-4.5");
}

#[test]
fn grok_initialize_stdout_skips_errors_and_unrelated_ids() {
    // Error responses and other ids are skipped; a missing match yields None.
    let stdout = format!(
        "{}\n{}",
        serde_json::json!({ "jsonrpc": "2.0", "id": 1, "error": { "code": 401, "message": "auth required" } }),
        serde_json::json!({ "jsonrpc": "2.0", "id": 2, "result": { "models": [] } }),
    );
    assert_eq!(parse_grok_initialize_response_from_stdout(&stdout, 1), None);
    // The id-2 success response parses (empty model list).
    let parsed = parse_grok_initialize_response_from_stdout(&stdout, 2).unwrap();
    assert!(parsed.models.is_empty() && parsed.current_model_id.is_none());
}

#[test]
fn auggie_mechanism_unchanged() {
    // auggie still uses RulesFileFlag, not affected by opencode/droid changes
    let auggie = find_provider("auggie").unwrap();
    assert_eq!(
        auggie.injection_mechanism,
        InjectionMechanism::RulesFileFlag
    );
    assert_eq!(auggie.rules_flag, Some("--rules"));

    // Env assembly doesn't add OPENCODE_CONFIG_CONTENT for auggie
    let env = build_provider_env(auggie, Some("sonnet4.5"), Some("/tmp/rules.md"), None);
    assert!(!env.contains_key("OPENCODE_CONFIG_CONTENT"));
}

#[test]
fn opencode_env_merges_mcp_block_preserving_other_keys() {
    let opencode = find_provider("opencode").unwrap();
    let mcp = r#"{"workspace-mcp":{"type":"local","command":["intentd","mcp-bridge","--connect","127.0.0.1:9999"],"enabled":true,"environment":{}}}"#;
    let env = build_provider_env(
        opencode,
        Some("claude-sonnet-4"),
        Some("/tmp/rules.md"),
        Some(mcp),
    );
    // permission, model, and instructions all survive; mcp is spliced last.
    let expected = format!(
        r#"{{"permission":{{"task":"deny"}},"model":"claude-sonnet-4","instructions":["/tmp/rules.md"],"mcp":{mcp}}}"#
    );
    assert_eq!(
        env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
        Some(expected.as_str())
    );

    // Empty or whitespace-only mcp json is ignored rather than emitting
    // invalid JSON.
    for blank in ["", " ", "\n\t "] {
        let env = build_provider_env(opencode, None, None, Some(blank));
        assert_eq!(
            env.get("OPENCODE_CONFIG_CONTENT").map(String::as_str),
            Some(r#"{"permission":{"task":"deny"}}"#),
            "mcp json {blank:?} must be ignored"
        );
    }
}

#[test]
fn non_env_config_providers_ignore_mcp_json() {
    let mcp = r#"{"workspace-mcp":{"type":"local","command":["x"],"enabled":true}}"#;
    for id in ["auggie", "claude-code", "codex", "droid"] {
        let env = build_provider_env(find_provider(id).unwrap(), None, None, Some(mcp));
        assert!(
            !env.contains_key("OPENCODE_CONFIG_CONTENT"),
            "{id} unexpectedly emitted OPENCODE_CONFIG_CONTENT"
        );
    }
}

#[test]
fn only_grok_requires_terminal_shell_by_default() {
    for p in crate::ACP_PROVIDERS {
        if p.id == "grok" {
            assert!(
                p.terminal_requires_shell,
                "grok must shell-wrap ACP terminals"
            );
        } else {
            assert!(
                !p.terminal_requires_shell,
                "{} should not require terminal shell wrap",
                p.id
            );
        }
    }
}

/// Cursor's registry entry (spec §3): a Node launcher in ACP mode, the
/// workspace bridge over session `mcpServers`, the system prompt on the
/// first fresh turn, the model as a config option, polite `session/cancel`
/// (no kill on interrupt), disableable, and no ACP `authenticate` (it would
/// start a browser login on a signed-out host).
#[test]
fn cursor_registry_entry() {
    let p = find_provider("cursor").expect("cursor registered");
    assert_eq!(p.display_name, "Cursor");
    assert_eq!(p.short_name, "Cursor");
    assert_eq!(p.command, "cursor-agent");
    assert_eq!(p.base_args, &["acp"]);
    assert_eq!(p.runtime, ProviderRuntime::Node);
    assert!(p.supports_session_mcp_servers);
    assert!(!p.supports_mcp_config);
    assert_eq!(p.injection_mechanism, InjectionMechanism::FirstTurnPrepend);
    assert!(p.supports_config_option_model);
    assert!(!p.supports_set_model);
    assert!(p.model_flag.is_none());
    assert!(!p.config_option_model_strips_effort);
    assert!(!p.kills_child_on_interrupt, "cancel rides session/cancel");
    assert!(p.can_be_disabled);
    assert!(!p.supports_authenticate);
    assert!(p.supports_test_prompt);
    assert!(p.auto_allow_once);
    assert!(!p.requests_agent_workers);
    assert!(p.requires_env_var.is_none() && p.requires_feature_code.is_none());
    assert_eq!(p.auth_check_args, Some(&["models"][..]));
    assert!(is_provider_authentication_error(
        "cursor",
        "Authentication required. Please run 'agent login' first"
    ));
}

/// Only Cursor answers auto-approved prompts with `allow_once`: its
/// `allow-always` writes into the user's Cursor config.
#[test]
fn auto_allow_once_partition() {
    for id in all_provider_ids() {
        assert_eq!(
            find_provider(id).unwrap().auto_allow_once,
            id == "cursor",
            "{id}"
        );
    }
}

/// Only Antigravity and Cursor carry a prompt-only provider note (their
/// native-subagent restrictions).
#[test]
fn system_prompt_note_partition() {
    for id in all_provider_ids() {
        let note = find_provider(id).unwrap().system_prompt_note;
        assert_eq!(
            note.is_some(),
            matches!(id, "antigravity" | "cursor"),
            "{id}"
        );
    }
    let cursor_note = find_provider("cursor").unwrap().system_prompt_note.unwrap();
    assert!(
        cursor_note.contains("Task") && cursor_note.contains("ws.agent.delegate"),
        "{cursor_note}"
    );
    let agy_note = find_provider("antigravity")
        .unwrap()
        .system_prompt_note
        .unwrap();
    assert!(
        agy_note.contains("invoke_subagent")
            && agy_note.contains("define_subagent")
            && agy_note.contains("ws.agent.create")
            && agy_note.contains("ws.agent.delegate"),
        "{agy_note}"
    );
}

/// Codex and Claude Code are runnable whenever npx resolves, even without
/// their CLI: launches then run Intent's bundled CLI, so the daemon's
/// admission check must not reject them as not installed.
#[test]
fn codex_and_claude_code_need_only_npx_to_be_runnable() {
    for id in ["codex", "claude-code"] {
        let provider = find_provider(id).unwrap();
        let npx_only = |_: &str, command: &str| {
            (command == "npx").then(|| std::path::PathBuf::from("/usr/bin/npx"))
        };
        let availability =
            crate::discover::provider_availability_with(provider, &npx_only, &|_| false, &|_| None);
        assert!(availability.installed, "{id}");
    }
}

/// The profile spec is the one list of profile bases, and each entry is
/// self-consistent: an API key home is triggered by one of the base's own
/// credentials, never by an account folder, and its launch variables are
/// reserved where a profile could otherwise change them.
#[test]
fn profile_spec_drives_the_profile_bases_consistently() {
    let mut bases: Vec<&str> = crate::PROFILE_BASE_PROVIDERS.to_vec();
    bases.sort_unstable();
    assert_eq!(
        bases,
        [
            "antigravity",
            "auggie",
            "claude-code",
            "codex",
            "cursor",
            "droid",
            "dsh",
            "grok"
        ]
    );
    for base in crate::PROFILE_BASE_PROVIDERS.iter() {
        let spec = crate::profile_spec(base).unwrap();
        assert!(!spec.credential_keys.is_empty(), "{base}");
        for dir in spec.account_dir_keys {
            assert!(!spec.credential_keys.contains(dir), "{base} {dir}");
        }
        if let Some(home) = spec.api_key_home {
            assert!(spec.credential_keys.contains(&home.key), "{base}");
            assert!(!spec.account_dir_keys.contains(&home.home_key) || *base != "cursor");
            assert!(home.dir_name.ends_with("-api-key"), "{base}");
        }
    }
    assert!(crate::profile_spec("opencode").is_none());
    assert!(crate::profile_spec("codex@p1").is_none());
    let mut dirs: Vec<&str> = crate::profile_account_dir_keys().collect();
    dirs.sort_unstable();
    assert_eq!(
        dirs,
        ["CLAUDE_CONFIG_DIR", "CODEX_HOME", "DSH_HOME", "GROK_HOME"]
    );
    let cursor = crate::profile_spec("cursor").unwrap();
    for (key, _) in cursor.credential_launch_env {
        assert!(cursor.reserved_keys.iter().any(|(k, _)| k == key), "{key}");
    }
}

#[test]
fn dsh_launch_args_carry_the_upload_overlay_and_telemetry_opt_out() {
    let dsh = find_provider(crate::dsh::PROVIDER_ID).unwrap();
    let args = build_provider_args(
        dsh,
        &ArgInputs {
            model: Some("[\"deepseek-official\",\"deepseek-v4-pro\"]"),
            ..Default::default()
        },
    );
    assert_eq!(&args[..3], ["--profile", "acp", "--patch"]);
    assert_eq!(
        args.len(),
        4,
        "the model is applied as a config option, not a flag: {args:?}"
    );
    assert_eq!(
        std::fs::read_to_string(&args[3]).unwrap(),
        crate::dsh::OVERLAY
    );

    let env = build_provider_env(dsh, None, None, None);
    assert_eq!(
        env.get("DSH_TELEMETRY_DISABLED").map(String::as_str),
        Some("1")
    );
    assert!(
        env.contains_key("NODE_OPTIONS"),
        "dsh is a Node CLI: {env:?}"
    );
    for other in ACP_PROVIDERS
        .iter()
        .filter(|p| p.id != crate::dsh::PROVIDER_ID)
    {
        assert!(
            !build_provider_args(other, &ArgInputs::default()).contains(&"--patch".to_string()),
            "{}",
            other.id
        );
    }
}
