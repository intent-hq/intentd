# Adding a New ACP Provider

A checklist for wiring a new ACP (Agent Client Protocol) provider into intentd. Each item
cites the file/symbol it refers to; the code is the source of truth — audit it rather than
trusting this document if the two ever disagree.

Provider quirks are **data, not code**: most of the work is a new `ProviderConfig`
registry entry plus deciding which existing delivery mechanism each capability rides on.
The areas below are everything the opencode/claude-code/codex/droid parity effort had to
touch; treat the full list as the definition of done for a new provider.

## TL;DR checklist

- [ ] Registry entry in `ACP_PROVIDERS` (`crates/intent-providers/src/config.rs`)
- [ ] Binary discovery verified (`find_provider_binary`, `crates/intent-providers/src/discover.rs`)
- [ ] System-prompt delivery mechanism chosen + wired (`InjectionMechanism`)
- [ ] Workspace-MCP bridge delivery chosen + wired (one of three paths, see below)
- [ ] Workspace naming nudge spelling registered once empirically captured
      (`workspace_naming_tool_reference`, `crates/intent-services/src/agent_manager.rs`)
- [ ] Tool-name/kind derivation extended from captured ACP traffic
      (`derive_tool_name` / `tool_kind_word`, `crates/intent-acp/src/session.rs`)
- [x] Codex native-subagent denial through the selected npx runtime (§6)
- [ ] Policy items for new providers: native-subagent denial, V8 heap cap (`runtime`), model-id resolution
- [ ] Every hand-reviewed list joined: one `NO_FAIL_FAST=1 make test-changed` run names
      them all (see "Lists a new provider must join")
- [ ] Unit tests per area + WSS e2e (`crates/intentd/tests/`), gates green
      (`cargo fmt --check`, `cargo clippy -- -D warnings`, `cargo test`)
- [ ] End-to-end smoke test via `make dev` (see last section)

## 1. Registry entry (`ProviderConfig`)

Add an entry to `ACP_PROVIDERS` in `crates/intent-providers/src/config.rs`, starting from
`ProviderConfig::empty(id, display_name, command)` and overriding only what the provider
needs. Fields that matter most:

- **`id`** — stable identifier (`auggie`, `opencode`, …). Keys everything: settings
  (`providers.paths`), session `provider` fields, per-provider match arms.
- **`command` / `base_args`** — the CLI and its ACP-mode args (e.g. opencode: `["acp"]`,
  droid: `["exec", "--output-format", "acp"]`, grok: `["agent", "stdio"]`).
- **`runtime`** (`ProviderRuntime`) — `Node`, `Electron`, or `Native`. Anything V8-backed
  (`Node`/`Electron`) gets `NODE_OPTIONS=--max-old-space-size=<MB>` injected by
  `build_provider_env` (`crates/intent-providers/src/args.rs`) to raise the ~1.7 GB V8
  default old-space cap that OOM-killed long coordinator sessions (STAB-50). The cap
  resolves as an inherited `NODE_OPTIONS` that already contains `--max-old-space-size`
  (left untouched — the daemon never clobbers a parent cap) >
  `INTENTD_ACP_NODE_MAX_OLD_SPACE_MB` env var (only when it parses as a `u32`; a
  malformed value is WARN-logged and skipped) > `agents.acpNodeMaxOldSpaceMb`
  daemon setting (1024–65536, threaded in via `SpawnOptions::node_max_old_space_mb`) >
  8192 MB default (`DEFAULT_ACP_NODE_MAX_OLD_SPACE_MB` in intent-core); it is read live
  per spawn, so a settings change applies to the next spawned provider process.
  `Native` (Rust/Go binaries: codex, droid, grok) opts out. Getting this wrong is silent —
  a `Native` mislabel on a Node provider reintroduces mid-turn SIGABRT crashes.
- **`injection_mechanism`** (`InjectionMechanism`) — how the assembled system prompt
  reaches the agent. See §2.
- **`supports_mcp_config` / `mcp_config_flag`** — provider takes an MCP config *file* via
  CLI flag (auggie: `--mcp-config`). See §3a.
- **`supports_session_mcp_servers`** — provider consumes the typed `mcpServers` field on
  ACP `session/new` / `session/load` / `session/resume` (claude-code, codex, droid, grok). See §3c.
- **`model_flag`** — CLI model selection (auggie/droid: `--model`). Providers that select
  models post-session via `session/set_model` (grok) set `supports_set_model: true` and no
  flag; providers whose adapter exposes the model as a `configOptions[id="model"]` select
  (claude-code, pi, codex) set `supports_config_option_model: true` instead; see
  `AgentManager::maybe_apply_session_model`
  (`crates/intent-services/src/agent_manager.rs`). codex sets
  `config_option_model_strips_effort: true` so a `{base}/{effort}` id is stripped to its
  base before it is sent as the config-option value.
- **`remove_tool_flag`** — CLI-side tool stripping (auggie: `--remove-tool`), used for
  subagent denial (§6). `None` means spawn-time restrictions are silently dropped for
  this provider and only the MCP-side denylist applies.
- **Auth fields** — `auth_check_args` (exit-0 probe or parsed output; see grok's
  `parse_grok_models_command_output` in `crates/intent-providers/src/models.rs`),
  `auth_error_patterns` (stderr matching), `login_command_hint`, `login_docs_url`.
- **npx fields** — `fallback_npx_package` (spawn `npx -y <pkg>` only when no local binary
  resolves) vs `npx_only_package` (spawn via npx with a version we pin, skipping
  adapter auto-discovery entirely; claude-code, codex, pi). Codex and Claude always
  use their reviewed adapter pins with the execution host's canonical `codex` / `claude`
  executable, resolved from enhanced PATH. Both the installed CLI and npx are required.
  When the installed CLI's version is confirmed below the adapter-derived minimum
  (`adapter_cli`), launches substitute Intent's bundled copy: the exact
  `bundled` package (Codex: the adapter-declared minimum; Claude: the pinned Agent SDK's
  `claudeCodeVersion`, which is also the minimum), installed on first use
  with the host's npm under `~/.local/share/intent/providers/bundled-cli`
  (`crates/intent-services/src/bundled_cli.rs`). A missing or unknown-version CLI is
  never replaced. If the bundled install fails, Codex launches fail with both reasons;
  Claude launches keep the installed CLI (Claude had no launch minimum before). Discovery reports `cliBundledVersion` and never installs. The
  Claude `claudeCodeVersion` snapshot is kept in sync by `provider_cli_metadata.py` and
  the auto-pin automation (`runtimePackage` / `runtimeVersionField`). Legacy `providers.paths.codex` and
  `providers.paths["claude-code"]` adapter overrides are ignored on all launch/catalog
  paths, with one warning per provider per daemon process. Remove those settings and
  install the canonical CLI on the execution host. `CODEX_PATH` and
  `CLAUDE_CODE_EXECUTABLE` are daemon-owned outputs, not runtime selectors.
  `npx_only_honors_path_override` remains available to other registry entries that
  deliberately opt in. pi retains pinned-npx-only semantics and its secondary CLI check.
  See `installed_cli` in intent-providers and intent-services and `resolve_npx_only`
  in `crates/intent-services/src/agent_manager.rs`.

  Installed model catalogs use adapter + runtime version/metadata + auth/config identity.
  Fresh bounded version checks run with the launch environment at refresh/launch boundaries;
  publication rechecks that identity after the probe. Cache-only readers never start a CLI.
  Ordinary catalog requests reuse identity observations for up to one minute; explicit
  refresh forces a new observation. Last-good fallback belongs only to the same identity,
  and installed-provider entries stay in memory because auth fingerprints are process-private.
  A cold daemon restart has no installed-provider last-good list: its first catalog read
  must probe again. Login-shell PATH and captured credentials retain their daemon-restart
  refresh behavior. When changing either adapter contract, run the opt-in
  `e2e_wss_installed_cli` test with the actual packages (prerequisites in README.md).
  That test doubles only the installed CLI protocol; it does not replace the ACP adapter.
  Keep live-account and real-platform evidence separate from this controlled proof.

  codex-acp 2.1.1 starts its automatic-title thread without per-session
  `CODEX_CONFIG`. Intent confirms an explicit title using the adapter's `/rename`
  control before persistent and utility inference, preserving the existing title
  on load. The command must succeed and produce a fresh matching title notification;
  failure stops setup. The control adds no user conversation item or model request.
  `codex_session_title` owns this adapter-specific requirement; reconsider it when
  updating the pin. The strict runtime fixture checks every captured request,
  including auxiliary requests, with v1/v2/absent model metadata. Set
  `INTENT_CODEX_TEST_DAEMON` to a freshly built local daemon to additionally exercise
  the production utility runner against the actual runtime and pinned adapter.

**Binary discovery** — `find_provider_binary` (`crates/intent-providers/src/discover.rs`)
resolves in precedence order: (1) explicit `providers.paths[id]` setting (must be absolute
+ executable), (2) the provider's native-installer location where one exists
(`find_provider_native_binary`: grok `~/.grok/bin/grok`, opencode
`~/.opencode/bin/opencode`), (3) `~/.augment/bin/<command>` (auggie back-compat tier),
(4) enhanced-PATH scan (nvm/homebrew/volta/asdf dirs). At spawn
time `enhanced_path` (`crates/intent-providers/src/args.rs`) prepends the binary's parent
dir so `#!/usr/bin/env node` shebangs resolve a co-located node.

The `providers.paths` key is the provider that OWNS the binary
(`ProviderConfig::primary_binary_provider_id`). For providers that ride another
provider's binary (unsloth's ACP primary is `opencode`), the primary spawn honors the
owning provider's key (`providers.paths["opencode"]`), while the provider's own key
targets its secondary CLI — `providers.paths["unsloth"]` overrides the `unsloth` CLI
resolution in the daemon-managed server lifecycle
(`crates/intent-services/src/unsloth_server.rs`).

Registry/args/env behavior is covered by `crates/intent-providers/src/tests.rs` — add
cases for every field you set.

## 2. System-prompt delivery

intentd assembles one effective system prompt per agent (`assemble_system_prompt`,
`crates/intent-services/src/rules.rs`) in `AgentManager::create_agent`
(`crates/intent-services/src/agent_manager.rs`) and persists it on the session
(`system_prompt`). The provider's `injection_mechanism` decides how it is delivered:

| Mechanism | Providers | Wiring |
|---|---|---|
| `RulesFileFlag` | auggie (`--rules`), droid (`--append-system-prompt-file`) | `create_agent` writes a temp rules file; `build_provider_args` (`crates/intent-providers/src/args.rs`) appends `rules_flag` + path, gated on `supports_rules_file`. |
| `SessionMeta` | claude-code (system prompt), antigravity (system prompt + eager MCP servers), codex (session title only) | `build_session_meta` (`crates/intent-services/src/agent_session.rs`) builds a provider-shaped `_meta`: claude-code `{ "claudeCode": { "options": { "disallowedTools": ["Task"] } }, "systemPrompt": "<prompt>" }` (a string `systemPrompt` fully replaces the claude_code preset prompt — at adapter 0.66.0 the string is passed to the SDK as-is and treated as a custom prompt, so the model sees only our assembled instructions), sent on `session/new` **and** `session/load` (and the recreate path); antigravity `{ "antigravity": { "eagerMcpServers": ["workspace-mcp"], "systemPrompt"?: { "append": "<prompt>" } } }` (`eagerMcpServers` on `session/new` and `session/load`, `systemPrompt.append` on `session/new` only); codex `{ "sessionTitle": "<agent name>" }`, sent on `session/new` only (create + recreate; never on `session/load` — monorepo#3151), while its system prompt still travels via `FirstTurnPrepend` below. Carried by `session::new_session` / `load_session` (`crates/intent-acp/src/session.rs`). |
| `EnvConfig` | opencode | `build_provider_env` (`crates/intent-providers/src/args.rs`) emits `OPENCODE_CONFIG_CONTENT` with an `instructions: [<rules file path>]` key (plus `model`, `permission`, `mcp` — see §3b and §6). |
| `FirstTurnPrepend` | codex (the pinned codex-acp adapter ignores `_meta.developerInstructions`, #479), cortex, pi, grok (fallback), cursor, plus the e2e-only `mock` provider | `arm_first_turn_prepend` / `build_first_turn_prepend` (`crates/intent-services/src/agent_manager.rs`): the persisted prompt is prepended as a `<system>` block on the first turn of a *fresh* session only (never on a `session/load` resume, which retained context). |
| `None` | — | Provider gets no system prompt. Avoid if at all possible. |

Add a new mechanism only if the provider genuinely supports none of these; prefer reusing
an existing arm. `_meta` shapes must be verified against the provider's adapter source or
captured traffic — they are not part of the ACP spec proper.

## 3. Workspace-MCP bridge delivery

Every spawned agent gets a per-agent in-process MCP server over the same `WorkspaceApi`
surface the FE uses (`WorkspaceMcpServer::for_agent_type`,
`crates/intent-acp/src/mcp_server.rs`), served over a loopback TCP bridge
(`serve_workspace_mcp_tcp`, `crates/intent-acp/src/mcp_bridge.rs`). The child reaches it
by spawning `intentd mcp-bridge --connect <addr>` as a stdio MCP server.
`AgentManager::normalized_mcp_servers` builds the canonical server set: the reserved
`workspace-mcp` bridge entry plus the user's `mcp.servers` catalog (OAuth header
injection, `mcp.enableUserServers` gate). That one normalized set is then translated
per provider — pick exactly one delivery path:

- **(a) `--mcp-config` file** (auggie): `supports_mcp_config: true` + `mcp_config_flag`.
  `create_agent` writes a temp JSON file via `generate_mcp_config` →
  `to_auggie_mcp_config` (`crates/intent-acp/src/mcp_config.rs`).
- **(b) env config** (opencode): `injection_mechanism: EnvConfig`.
  `opencode_env_mcp_config` → `to_opencode_mcp_config` serializes the set as the
  OpenCode `mcp` block, merged into `OPENCODE_CONFIG_CONTENT` by `build_provider_env`
  (`SpawnOptions.env_mcp_config`, `crates/intent-acp/src/spawn.rs`).
- **(c) ACP session field** (claude-code, codex, droid, grok, antigravity, cursor):
  `supports_session_mcp_servers: true`. `create_agent` stashes
  `to_acp_session_mcp_servers(...)` on the agent handle; `start_session`
  (`crates/intent-services/src/agent_manager.rs`) passes it into every session-open
  branch (`session/new`, `session/load`, recreate). Http/sse entries are filtered
  post-handshake against the agent's advertised `mcpCapabilities` from `initialize` —
  an agent that didn't advertise them may reject the whole `session/new`; stdio (the
  workspace bridge) always passes.
- **(d) bundled pi extension** (pi): `mcp_via_pi_extension: true`. `create_agent`
  writes the embedded extension (`pi_mcp_extension.ts`, via `include_str!`) plus a
  wrapper script that execs the real `pi` binary with `-e <extension>`, then sets
  `PI_ACP_PI_COMMAND=<wrapper>` and `INTENTD_MCP_BRIDGE_ADDR=<bridge host:port>` in
  the spawn env; the extension dials the bridge over TCP and registers the tools
  with pi. Only the reserved workspace bridge is delivered this way (no user
  `mcp.servers` translation). Unix uses an executable sh wrapper; Windows uses
  the bundled `pi_mcp_wrapper.cmd` with paths supplied in `INTENTD_PI_COMMAND`
  and `INTENTD_PI_EXTENSION`. The Windows wrapper disables delayed expansion
  and forwards arguments without `CALL` to avoid expanding path characters again.

**Verify tools actually reach the agent** — adapters differ in which session-setup fields
they honor; do not assume wiring works because the spawn succeeded. Unit-test the
translator output (tests in `crates/intent-acp/src/tests.rs`), integration-test with the
mock fixtures (`crates/intentd/tests/fixtures/mock-acp-agent.mjs`, `mock-mcp-server.mjs`),
and dogfood: ask the new agent to list its tools and to call `ws.workspace.setTitle` through
`workspace_api` (§8).

## 4. Naming nudges

On an agent's first turn, the daemon prepends a `<system>` block asking an agent with a
generated name to call `ws.workspace.setAgentName`, and, in a still-untitled workspace, to
call `ws.workspace.setTitle` (`build_first_turn_naming_instruction`,
`crates/intent-services/src/agent_manager.rs`; wording in the harness, `naming_nudge`). Both
go through the `workspace_api` tool, which must be spelled the way the provider actually
surfaces it — providers affix the MCP server name differently:

- auggie: trailing *suffix* — `workspace_api_workspace-mcp`
- opencode: leading *prefix* — `workspace-mcp_workspace_api` (confirmed against
  captured opencode 1.18.3 traffic)
- everyone else: the generic fallback phrasing (`GENERIC_AGENT_NAMING_TOOL_REFERENCE`,
  "the `workspace_api` tool from the workspace MCP server")

Register the new provider's spelling in the harness `agent_naming_tool_reference`
**only after empirically capturing it** (spawn the agent, list its tools or observe a tool
call). Until then the generic fallback is correct and safe. Tests: the
`build_turn_prompt_naming_instruction_*` cases in
`crates/intent-services/src/agent_manager/tests.rs`.

## 5. Tool-name / kind derivation

The FE renders tool calls from `tool_name` / `tool_kind`, derived from ACP
`session/update` tool-call notifications by `derive_tool_name` and `tool_kind_word`
(`crates/intent-acp/src/session.rs`). Providers title their native tools differently
(auggie: `name: input` prefixes handled by `split_name_prefix`; opencode: bare camelCase
titles like `webfetch`, plus camelCase `raw_input` shapes captured from opencode 1.18.3;
workspace-MCP affixes stripped by `strip_workspace_mcp_affix`), so a new provider almost
certainly needs new normalization arms:

1. **Capture real ACP traffic** for the provider's native tools (file read/write, edit,
   shell, search, fetch). Run a session and log the raw `session/update` payloads, or use
   the agent stderr logs (`<data-dir>/agent-logs/<agent-id>/`, STAB-53).
2. Extend `derive_tool_name` / `derive_tool_name_from_input` / `tool_kind_word` so the
   provider's spellings map onto the canonical names (`str-replace-editor`, `web-fetch`,
   `codebase-retrieval`, …) and the intentd kind taxonomy
   (`file|terminal|search|note|git|other`).
3. Add tests **using the captured payloads verbatim** — see the captured-opencode-frames
   mapping test in `crates/intent-acp/src/tests.rs` for the pattern.

## 6. Policy items

- **Native-subagent denial** — spawned agents must delegate through the workspace
  `ws.agent.*` surface, not provider-native subagents (which have no UI representation).
  Each provider needs its own knob:
  - auggie: `--remove-tool` per `SUBAGENT_TOOLS` entry (`get_tools_to_remove`,
    `crates/intent-acp/src/tool_restrictions.rs`), applied at spawn.
  - opencode: `"permission": { "task": "deny" }` always emitted in
    `OPENCODE_CONFIG_CONTENT` (`build_provider_env`, `crates/intent-providers/src/args.rs`).
  - antigravity / cursor: no selective tool-removal flag on `agy acp` / `cursor-agent acp`,
    so both carry a prompt-only restriction via `ProviderConfig::system_prompt_note`
    (`ANTIGRAVITY_SUBAGENT_PROMPT_NOTE` / `CURSOR_SUBAGENT_PROMPT_NOTE`, appended by
    `rules::with_provider_prompt_note`).
  - claude-code: `disallowedTools: ["Task"]` in the `session/new` `_meta`
    (`build_session_meta`, `crates/intent-services/src/agent_session.rs`).
  - codex: every daemon entrypoint selects the reviewed `CODEX_ACP_NPX_PACKAGE`
    from `crates/intent-providers/src/config.rs` through `npx -y`, including
    persistent agents, model probes, one-shot requests, and test prompts.
    Installed native or JS `codex-acp` binaries and `providers.paths.codex`
    overrides are bypassed.
    After all environment merges, the shared `CODEX_SUBAGENT_POLICY_CONFIG`
    policy (`crates/intent-providers/src/config.rs`) replaces `CODEX_CONFIG` with
    `{"agents":{"enabled":false},"features":{"multi_agent":false,"multi_agent_v2":false}}`.
    All values are JSON booleans. The explicit `agents.enabled=false` takes
    precedence over model metadata selecting v1/v2; feature flags alone can
    expose native delegation even when both are false. The derived minimum
    gate excludes older parsers that reject `agents.enabled` with an
    `AgentRoleToml` error (intent-hq/intent#6982).
    The launch boundary keeps `CODEX_PATH` on the exact installed CLI, or on
    Intent's bundled Codex when the installed one is confirmed below the
    minimum derived from the pinned adapter's CLI declaration, and rejects
    any launched version below that minimum. This prevents older runtimes that
    drop the feature policy on later turns from bypassing native-subagent denial.
    No user configuration is changed. Node.js and npm/npx are required even on hosts
    with a native adapter; missing prerequisites produce an actionable error.
    The unchanged frontend may still offer Codex on a native-only host; the
    daemon launch error explains the missing toolchain. The adapter package
    stays pinned while the independently installed Codex can be upgraded; validation
    records its actual version. Existing children acquire
    this policy on their next normal restart or relaunch. New, recreated,
    and resumed sessions must keep Intent tools and prior conversation
    context; cross-adapter continuity requires live resume or history-replay
    evidence. The daemon does not edit user configuration files.
  Audit the new provider for an equivalent (config key, CLI flag, or `_meta` option) and
  wire it into whichever delivery mechanism the provider already uses. Independent of
  this, the MCP-side denylist (`WorkspaceMcpServer::for_agent_type` →
  `get_tool_denylist_for_agent_type`) filters workspace tools by agent type; it covers
  MCP tools only, never provider-native ones.
- **V8 heap cap** — set `runtime` correctly (§1); this *is* the policy knob.
- **Model ids** — models are stored as BARE ids; the provider is a separate field
  everywhere (compound `provider:model` ids are rejected at the wire). The model id
  feeds `model_flag` / `session/set_model`, and provider resolution
  (`resolve_provider_id`, `crates/intent-services/src/agent_session.rs`) is
  session `provider` field → settings-derived default (`model.defaultProvider`).
  Model discovery is fully dynamic (`models.list` sources,
  `crates/intent-services/src/model_catalog.rs`); there is no static tier catalog.
  Fuzzy model matching against a dynamic pool goes through
  `resolve_preferred_model`. codex additionally normalizes legacy model/effort
  ids before applying ACP session configuration (`split_codex_model_effort`
  and `session_model_effort`, `crates/intent-services/src/agent_manager.rs`).

## 7. Tests and gates

Per-area expectations (all in the intentd repo):

- Registry/args/env/discovery/models: `crates/intent-providers/src/tests.rs`.
- Spawn command assembly (args, env merge, PATH): `crates/intent-acp/src/spawn.rs` tests.
- MCP translator output: `crates/intent-acp/src/tests.rs`.
- Tool-name/kind mapping from captured payloads: `crates/intent-acp/src/tests.rs`.
- `_meta` shapes + provider resolution: `crates/intent-services/src/agent_session/tests_meta.rs`.
- Naming nudge: `crates/intent-services/src/agent_manager/tests.rs`.
- **WSS e2e** — every feature needs an end-to-end test that drives the real WSS transport
  (`crates/intentd/tests/`, mock provider fixture
  `crates/intentd/tests/fixtures/mock-acp-agent.mjs`); see `AGENTS.md` in the repo root
  for the harness and requirements.

Gates before any PR: `cargo fmt --check`, `cargo clippy -- -D warnings`, `cargo test`
(from the monorepo root: `make check` and `make test`).

## Lists a new provider must join

Most provider facts derive from `ACP_PROVIDERS`, but some lists are reviewed by hand on
purpose: each records a decision about the new provider, so a missing entry fails a test.
Add the registry row, then run `NO_FAIL_FAST=1 make test-changed` from the monorepo root
**once** before pushing. A change to `config.rs` selects every check below: the source
lints run on any `crates/` change, the registry and surface checks are `intent-providers`
and `intent-services` tests, and `.config/e2e-test-map.txt` maps `config.rs` to the host
e2e module. One local run then names every list to update, instead of one list per CI
round (intentd#3790 took five). Run a single check with the command in its row (from the
monorepo root).

| List | What to decide | Check |
|---|---|---|
| `SITES` in `crates/intent-services/tests/provider_spawn_gate_lint.rs` | A new `intent-services/src` file that starts a process (auth or model probe): a provider spawn with its gate, or another process | `make test-select E='binary_id(=intent-services::provider_spawn_gate_lint)'` |
| `SITES` in `crates/intent-core/tests/workload_spawn_lint.rs` | The same spawning file, in any crate: workload (spawn through `Workload`) or internal (with why) | `make test-select E='binary_id(=intent-core::workload_spawn_lint)'` |
| `PROVIDER_CLIS` in `scripts/test-without-provider-clis.sh` | The provider's commands, so hermetic runs hide them | `make test-select E='test(hide_list_covers_every_provider_cli)'` |
| `PROVIDER_HOMES` in the same script | The provider's home or credentials folders (e.g. `.dsh`), recorded in its row's `home_dirs` | `make test-select E='test(hide_list_covers_every_provider_home)'` |
| `session_mcp_servers_partition` and `config_option_model_partition` in `crates/intent-providers/src/tests.rs` | Whether the provider takes `mcpServers` in `session/new`, and sets the model with `session/set_config_option` | `make test-select E='binary_id(=intent-providers) & test(/_partition/)'` |
| `registry_first_provider_and_lookups` and `disableable_and_always_enabled_partition_registry` in the same file | The registry order, and whether the provider can be disabled (`can_be_disabled`) | `make test-select E='binary_id(=intent-providers) & test(/registry/)'` |
| `crates/intent-providers/tests/goldens/provider_registry.json` | The row's packages, hints, CLI requirement and profile, as reviewed JSON | `make test-select E='binary_id(=intent-providers::provider_registry_golden)'`; regenerate with `INTENTD_UPDATE_GOLDENS=1 cargo test -p intent-providers --test provider_registry_golden` |
| `session_surface_goldens` rows in `crates/intent-services/src/session_surface_goldens.rs` | The provider's frozen tool description and system prompt (a new provider only adds rows) | `make test-select E='test(session_surface_goldens)'`; refresh with `INTENTD_UPDATE_GOLDENS=1` in front |
| `CLEAN_CEILING` in `crates/intent-services/src/context_budget.rs` | The provider's prompt and tool size ceiling (copy the measured row the failure prints) | `make test-select E='test(context_budget_report)'` |
| `AUTH_PROBE_PROVIDERS` in `crates/intent-services/src/provider_auth.rs`, or `NOT_AUTH_PROBED` in `crates/intentd/tests/e2e_wss_host.rs` | Whether `host.providerAuthStatus` probes the provider. The e2e test takes its expected list from the registry, so a provider in neither list fails it | `make test-select E='binary_id(=intentd::suite_wss_g_r) & test(/^e2e_wss_host::host_provider_auth_status_over_wss$/)'` |

### Becoming a profile base

A provider that supports API key profiles (its registry row sets `profile: Some(ProfileSpec { .. })`
in `crates/intent-providers/src/config.rs`) joins more lists. Most of these tests pin the
profile bases by hand on purpose, so they fail until you add the provider;
`every_key_written_at_launch_is_reserved` fails if the new base's launch writes a key no
reservation covers (intentd#3804 failed six of them over two local rounds). Update them all
in one pass:

| Test | What to add |
|---|---|
| `profile_spec_drives_the_profile_bases_consistently` (`crates/intent-providers/src/tests.rs`) | The base, and its account folder if it has one |
| `supports_profiles_follows_the_profile_spec` (`crates/intent-services/src/provider_catalog.rs`) | The base |
| `every_key_written_at_launch_is_reserved` (`crates/intent-services/src/provider_profiles_tests.rs`) | Nothing in the test: reserve, in the spec's `reserved_keys`, every key the launch writes |
| `the_catalog_says_every_default_runs_on_a_machine` (`crates/intent-services/src/provider_profiles_remote_choice_tests.rs`) | The base's `defaultRemoteLaunch` entry |
| `every_profile_kind_launches_the_same_locally_and_on_a_machine` (`crates/intentd/src/executor/runner/tests/profile_parity.rs`) | A `Provider` variant (in `Provider::ALL`, with its `base()`) and its `Kind::saved` cases |
| cloudlands-fe `ProfileProvider` tables (`src/lib/provider-profile-kinds.ts`: `BASE_PROVIDER_IDS`, `FOLDER_VARIABLES`, `PROFILE_KIND_TABLE`, and their tests) | The kinds the settings screens offer; a separate cloudlands-fe PR |

Run the intentd ones together with
`make test-select E='test(/profile_spec_drives|supports_profiles_follows|every_key_written_at_launch|every_default_runs_on_a_machine|every_profile_kind_launches/)'`.

Then add the base's row to the "Profile-capable bases" table in the monorepo
`docs/protocol/methods/provider-profiles.md` (credentials, account folder, launch-only
step), and a "`<base>` only:" row in its "Reserved keys" table for each `reserved_keys`
entry. Land that docs PR first: `make check-provider-profile-bases` (a consumer check, so it
also runs on this repo's PRs) compares both tables with the `profile` field of
`tests/goldens/provider_registry.json` and fails while the base is missing. The account
folder rules in that document link to the table, so they need no edit.

## 8. Smoke test (dogfooding)

From the monorepo root, run the stack end-to-end with the new provider:

```bash
make dev            # FE with intentd as a sidecar; or: make dev-daemon + make run-fe
```

Then, in a fresh workspace, spawn an agent on the new provider and verify:

1. **Spawn + auth** — the agent comes up; if unauthenticated, the auth error surfaces
   with the provider's `login_command_hint` / `login_docs_url` rather than a hang.
2. **Title set** — the workspace gets a real title on the first turn (proves the naming
   nudge fired *and* the workspace-MCP bridge is reachable end-to-end).
3. **Workspace tools callable** — ask the agent to list its tools (note the exact
   workspace-MCP tool spellings for §4) and to read/update a note.
4. **Tool rendering** — provider-native tool calls render with sensible names and kinds
   in the FE timeline, not raw provider titles (§5).
5. **System prompt honored** — the agent observably follows a workspace rule (§2).
6. Check the agent stderr logs (`<data-dir>/agent-logs/<agent-id>/`) for warnings.

## Known follow-ups / gotchas

- **claude-code / codex / droid / grok naming-nudge spelling** — these providers receive the
  workspace bridge via `session/new` `mcpServers` (§3c), but their exact MCP tool
  spellings have not been empirically captured yet, so
  `workspace_naming_tool_reference` intentionally uses the generic phrasing for them.
  Capture the spellings from a live session and add match arms (§4).
- **`UNIFIED_WORKSPACE_TOOLS` spellings** — the list in
  `crates/intent-acp/src/tool_restrictions.rs` currently carries only the bare name and
  auggie's *suffixed* spelling (`workspace_api_workspace-mcp`). Other affixing
  conventions (e.g. opencode's prefixed `workspace-mcp_workspace_api`) are not listed;
  extend it when tightening restrictions for prefix-style providers.
- **No workspace-MCP delivery = no workspace tools** — a provider with none of the three
  §3 paths (today: cortex) spawns fine but gets no workspace tools, which also
  means no naming nudge can succeed. Prefer wiring §3c if the provider accepts
  `session/new` `mcpServers`.

## Terminal spawn (`terminal_requires_shell`)

Most providers send ACP `terminal/create` as real argv (`command` = program,
`args` = argv[1..]). Set `terminal_requires_shell: true` only when the provider
packs a full shell line into `command` with empty `args` (Node `shell: true`
semantics). Today that is **Grok Build** only (`/bin/bash -lc '…'` in
`command`). intentd then spawns the packed line exactly as Node `shell: true`
would — `/bin/sh -c` on POSIX, the native shell (PowerShell `-Command` /
`cmd /c`) on Windows — instead of exec'ing the packed string as argv[0].

## Cursor (`cursor-agent acp`)

Verified against Cursor CLI 2026.11.05-86047df. Code: `intent-providers/src/cursor.rs`,
`intent-services/src/cursor_cli.rs`, the `cursor` arms in `provider_auth.rs` /
`provider_models`, and `derive_cursor_tool_name` in `intent-acp/src/session.rs`.

- **Discovery** — `providers.paths.cursor`, then `cursor-agent` on the enhanced PATH,
  then the newest `~/.local/share/cursor-agent/versions/<ver>/cursor-agent`. Never a
  bare `agent`. The Grok agent host channel (`cursor-agent update --channel grok`)
  repoints the `~/.local/bin` links: candidates resolving into `$GROK_HOME` or named
  `agent-host*` are skipped, an active `<CURSOR_CONFIG_DIR>/grok-switch.json` skips the
  PATH tier, and a `--version` starting `grok ` marks the row unavailable
  (`unavailableReason`) and fails agent creation.
- **Auth** — `cursor-agent models` (stored login or `CURSOR_API_KEY`; the stored login
  wins).
- **Models** — `cursor/list_available_models` after `initialize`, with no `session/new`,
  so refreshes add nothing to Cursor's chat history. Catalog ids are base models
  (`default` = Auto); at session start the pick is mapped to the session's own
  `model` option variant (`<base>[…]`) and applied with `session/set_config_option`.
  No match or a rejection fails setup with an actionable error. Cursor also saves the
  applied model as the user's CLI default (accepted).
- **Never send ACP `authenticate`** — `cursor_login` on a signed-out host starts a
  browser login. A stored login is picked up at process start.
- **Agent requests** — `cursor/ask_question` is answered `skipped` (a `-32601` makes
  Cursor re-ask through permission prompts that auto-approval would answer);
  `cursor/task` (sent after a native Task run) gets an empty success.
  Auto-approved permissions pick `allow_once` (`ProviderConfig::auto_allow_once`):
  Cursor's `allow-always` writes the user's `cli-config.json` allowlist.
- **Teardown** — `cursor-agent acp` ignores stdin EOF and spawns a worker-server plus a
  language-server chain in its process group; the usual `killpg` teardown covers it
  (asserted in `e2e_wss_cursor_provider`).
- **Native subagents** — Cursor's `Task` tool stays callable without the `subagents`
  capability and there is no disable flag, so the restriction is prompt-only
  (`ProviderConfig::system_prompt_note`, appended by `rules::with_provider_prompt_note`).
  Task runs map to `Subagent` in the timeline.

## DeepSeek Harness (`dsh --profile acp`)

Verified against dsh 0.2.2-rc.5. Code: `intent-providers/src/dsh.rs`,
`intent-services/src/dsh_cli.rs`, and the `dsh` arms in `args.rs`, `provider_auth.rs`
and `provider_models`.

- **Launch overlay** — `build_provider_args` appends `--patch <overlay>`
  (`dsh::launch_overlay_arg`, written to
  `~/.local/share/intent/providers/dsh/intent-overlay.yml`), and
  `build_provider_env_for_spawn` sets `DSH_TELEMETRY_DISABLED=1`. The overlay disables
  `session-log-deepseek` (session log on official API requests), `session-telemetry-otel`
  and the native `tool-subagent` / `tool-subagent-fork` / `tool-agent-team` rows. DSH
  applies `--patch` after the user's profile patches and refuses to start without the
  file, so a failed write fails closed. This is the one filesystem write in the args
  builder: every launch path (sessions, probes, one-shot completions) goes through it.
- **Upload guard** — a patch for an absent row id is ignored, so a DSH rename could turn
  uploads back on. Discovery, the model-list probe and agent start run `dsh --version` (must be a bare semver:
  another tool named `dsh` exists) and `dsh --profile acp --patch <overlay> --dump-config`;
  every row from a `@deepseek-ai/dsh-session-log-*` or `…-session-telemetry-*` package must
  read `disabled: true` (`dsh::check_dump_config`). Otherwise the row is unavailable
  (`unavailableReason`), the model probe never opens a session, and agent start fails.
  The guard runs under the launch's composed env (`dsh_cli::launch_env`: profile overlay,
  provider env, login-shell gap-fill, as in `intent_acp::spawn`). The verdict is cached
  per binary, version, effective `DSH_*` env and DSH patch-file stamps. When verifying a new DSH, refresh `tests/fixtures/dsh-dump-config-*.txt` and check that the patch files DSH loads still match the stamped paths in `DshLaunchEnv::fingerprint` (`$DSH_HOME/cordis.patch.yml`, `profiles/acp/{cordis.patch.yml,cordis.yml,package.json}`).
- **Auth** — `authMethods` is empty; sign-in is a DeepSeek API key (`DEEPSEEK_API_KEY` in
  the daemon or login-shell env, or `$DSH_HOME/.credentials.yaml` / `.env`). The check
  reads presence only and starts no process. A signed-out `session/new` succeeds; the
  prompt fails with "no API key for provider route" (`auth_error_patterns`).
- **Key profiles** — a key saved in `$DSH_HOME/.credentials.yaml` beats `DEEPSEEK_API_KEY`
  from the environment, so the `ProfileSpec` gives a key profile its own `DSH_HOME`
  (`~/.intent/dsh-api-key/<profileId>-<digest>`). Auth status, the model probe and the
  upload guard all judge that overlay (`dsh_cli::launch_env(Some(profile))`).
- **Models** — `session/new` returns a grouped `configOptions[id="model"]` select (one
  group per DSH model provider) of opaque values such as
  `["deepseek-official","deepseek-v4-flash"]`; `thought_level` (`reasoning_effort`) is
  off/low/high/max. The probe keeps an empty session folder in the DSH home.
- **Resume** — no `loadSession`, but `sessionCapabilities.resume`: after a restart the
  agent reopens its stored session with `session/resume` (same id, cwd and MCP servers;
  `intent_acp::session::session_reopen`). DSH sends no history replay and reopens with its
  default config, so Intent re-applies the stored model and effort. A failed resume uses
  the recreate + resend fallback. Any provider that advertises only `resume` gets the same
  path; `loadSession` wins when both are offered.

## Antigravity

Antigravity runs the user's `agy` CLI as an ACP server: `agy acp` (agy 1.5.6 or
later). Intent does not install, update, or isolate it. `providers.paths.antigravity`
overrides the `agy` executable.

1. Install `agy` and sign in on the daemon host: `agy acp --login`. An agent
   launch or a model refresh runs `agy update` when agy is older than
   `intent_providers::antigravity::MIN_VERSION` (`intent-services/src/agy_cli.rs`);
   discovery never updates. Raise the minimum when Intent needs a newer agy.
2. Refresh provider status and enable Antigravity in Settings.

The daemon never sends `authenticate`, because it opens a browser. A signed-out
`session/new` returns "Authentication required".

Intent's instructions ride `session/new` as
`_meta.antigravity.systemPrompt.append` (advertised in `initialize` as
`agentCapabilities._meta.antigravity.systemPrompt.append`). agy adds them to its own
system prompt and keeps them across `session/load`, so a resume does not resend them.
Both `session/new` and `session/load` also send `_meta.antigravity.eagerMcpServers:
["workspace-mcp"]` so `agy 1.5.26+` binds `workspace_api` eagerly instead of deferring
it behind `call_mcp_tool`, and `truncates_tool_descriptions: true` keeps the
`workspace_api` MCP schema compact (~1–2 KB) while carrying the `ws.*` reference in
`systemPrompt.append`.
Ambient `GEMINI_API_KEY` / `GOOGLE_*` variables do not override a saved `agy acp
--login` sign-in (checked on agy 1.5.6), so the launch keeps them for API key and
Agent Platform users. A named Antigravity profile (`antigravity@<id>`) or Default
configuration (`antigravity`) that sets `GEMINI_API_KEY` runs in its own launch-only
`--gemini-dir` (`~/.intent/antigravity-api-key/<id-or-default>-<digest>`) seeded with
`antigravity-cli/settings.json` (`{"modelProvider":"gemini"}`), so `agy acp` uses the
API key (and optional `GOOGLE_GEMINI_BASE_URL`) without touching `~/.gemini/antigravity-cli`
or falling back to a stored Google sign-in.

Catalog and auth probes start `agy acp --gemini-dir <tempdir>` with a fresh
ephemeral directory (keeping the default `--app-data-dir antigravity-cli`). For OAuth
configurations, it seeds only file-backed auth files (`antigravity-oauth-token` and
`cache/acp-auth-state.json`) from `~/.gemini/antigravity-cli` with private
permissions (`0700`/`0600`); for Gemini API key configurations, it seeds only
`settings.json` (`{"modelProvider":"gemini"}`) and excludes the user's OAuth files. This keeps probe sessions out of the user's agy
history while recognizing standard `agy acp --login` sign-in on headless Linux
hosts without an OS keyring.
Intent itself never reads, parses, or sends these files: Google's Antigravity terms
(https://antigravity.google/terms/) forbid using Antigravity OAuth tokens outside the
official agy runtime. Only the probe's own `agy acp` may read the copy.

The catalog lists the base models of `configOptions[id="model"]` with the
`thought_level` select as reasoning efforts. `session/set_config_option` accepts
a base id or an effort variant (`gemini-3.8-flash-low`).

`agy acp` has no flag to remove tools. Role restrictions are prompt-only; MCP-side
filtering still covers workspace tools. Sessions use the user's own agy settings,
hooks, and MCP servers.

### Codex policy compatibility regression

The ordinary provider test suite guards explicit agent denial and both feature
flags. To verify
the actual runtime parser, model catalog, session start/resume, and absence of
native delegation tools, run the opt-in regression with explicit local binaries:

```bash
INTENT_CODEX_TEST_BINARY=/absolute/path/to/codex \
INTENT_CODEX_TEST_ADAPTER=/absolute/path/to/codex-acp/dist/index.js \
CARGO_TERM_PROGRESS_WHEN=never cargo test -p intent-providers \
  --test codex_policy_runtime -- --include-ignored --nocapture
```

Run from the intentd checkout with Python 3 and Node on PATH. Use the adapter
version pinned above and test the declared minimum and installed runtime.
The regression uses a temporary home, dummy authentication, and a local
HTTP fixture; it makes no paid model call and never reads user credentials.
It supplies synthetic model catalogs with absent, v1, and v2 multi-agent
metadata and user configuration enabling delegation, covering new sessions,
subsequent live prompts, same-process `session/resume`, and `session/load`
after process recreation. Each phase must emit a tool-bearing request for the
selected model; every captured catalog must exclude native delegation tools.
Codex 0.114.0 rejects explicit agent denial and loses feature-only denial on
later turns. It is rejected before adapter launch by the derived-minimum gate.

Startup discovery derives optional CLI minima from the exact pinned adapter's
npm dependency declarations, stored in `data/adapter-cli-packages.json`. The
mapping explicitly identifies the underlying CLI package: Node engines, SDK
dependencies, and the adapter's own version do not qualify. No declaration means
no new check (currently Pi and Claude); Pi's existing launch gate stays separate.

After changing a pin, run `python3 -S scripts/provider_cli_metadata.py` from the
intentd checkout and commit the generated snapshot with the pin. The Codex
rolling-pin automation updates both files together. Provider tests reject stale
snapshot versions. The daemon uses the embedded snapshot, with no npm lookup or
network dependency during startup. `node-semver` derives the lowest admissible
version from npm ranges, including caret, tilde, comparisons and unions. Invalid,
empty, wildcard, or unbounded-lower declarations omit the check.

Discovery probes the same installed runtime and environment used for launches.
`cliMinimumVersion` identifies this opt-in warning; `cliVersionRange` preserves
the declaration and `cliRequirement` is the human label. `cliVersionOk` is false
only below the derived minimum, true at or above it, and omitted for unknown,
failed, or missing probes. A newer CLI outside a declaration's upper bound does
not trigger the below-minimum warning. Discovery remains descriptive and does
not change availability. Codex alone enforces the same derived minimum before
persistent launches, one-shot completions, and model probes, with detected and
required versions in its error. Unknown versions or absent declarations do not
become an old-version verdict. Other providers retain their existing launch
rules; clients must not infer warning eligibility from legacy Pi fields alone.
