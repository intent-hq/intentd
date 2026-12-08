//! Spawning piped-stdio provider processes (§6.2).
//!
//! Resolves args/env from the `intent_providers` registry, enriches `PATH` so a
//! `#!/usr/bin/env node` shebang resolves the right `node`, applies Codex
//! subagent policy, and spawns with all three pipes captured and
//! `kill_on_drop(true)`. The captured pipes are handed to a [`Connection`].
//!
//! Children start at reduced scheduling priority relative to the daemon's own
//! (nice `daemon + 5` on Unix, one priority class below the daemon's on
//! Windows; see [`agent_nice`]) so an agent process tree competing for CPU
//! never starves the daemon that drives it — and never outranks it, however
//! the daemon itself was niced. Disk IO is demoted the same way (see
//! [`crate::io_priority`]). [`AgentPriority`] bundles both so every agent
//! launch path — including the short-lived adapter runs spawned outside this
//! module — applies the same policy.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use intent_providers::{
    build_provider_args, build_provider_env_for_spawn, enhanced_path, ArgInputs, ProviderConfig,
    UnslothEndpoint, CODEX_SUBAGENT_POLICY_CONFIG,
};
use tokio::io::AsyncRead;
use tokio::process::{Child, Command};

use intent_core::AgentTempDir;

use crate::error::{AcpError, AcpResult};
use crate::io_priority::{
    agent_io_priority, apply_reduced_io_priority, io_priority_shortfall, AgentIoPriority,
};
use crate::profile_env::ProfileEnv;
use crate::transport::{Connection, ConnectionHooks};

/// Inputs for spawning a provider process.
pub struct SpawnOptions<'a> {
    /// The resolved provider config (registry entry, §6.9).
    pub provider: &'a ProviderConfig,
    /// Raw (provider-stripped) model id, or `None`.
    pub model: Option<&'a str>,
    /// Session-level reasoning-effort level (PROTOCOL §5.5, Option B), or
    /// `None` for the provider default. Codex receives it through ACP session
    /// configuration; the pinned adapter does not consume CLI effort flags.
    pub reasoning_effort: Option<&'a str>,
    /// The agent's workspace: the ACP session cwd, and the child's working
    /// directory for resolved-binary and bare-command launches. An npx
    /// launch does NOT start here — see [`SpawnOptions::npx_launch_root`].
    pub cwd: Option<&'a Path>,
    /// Parent directory for the neutral per-spawn [`NpxLaunchDir`] an npx
    /// launch starts in (`None` → the OS temp dir). npm reads the package
    /// configuration of its cwd, so `npx -y <adapter>` run inside a Bun/pnpm
    /// workspace with `catalog:` specifiers dies before the adapter starts
    /// (intent-hq/intent#5738); the workspace stays the ACP session cwd,
    /// never the npx process cwd. The launch dir plus
    /// [`NPX_NO_WORKSPACES_ARG`] shield npx from this root's ancestors too, so
    /// any daemon-owned directory serves. Ignored by every other launch tier.
    pub npx_launch_root: Option<&'a Path>,
    /// Path to a rules file (appended when the provider supports rules).
    pub rules_file: Option<&'a str>,
    /// Path to an MCP config file (appended when the provider supports MCP).
    pub mcp_config_file: Option<&'a str>,
    /// Pre-serialized MCP block (`OpenCode` `mcp` config shape) merged into
    /// `OPENCODE_CONFIG_CONTENT` for providers that take env config
    /// (opencode, unsloth). Ignored by every other provider.
    pub env_mcp_config: Option<&'a str>,
    /// Unsloth-managed server endpoint injected as the
    /// `provider.unsloth-studio` block in `OPENCODE_CONFIG_CONTENT` (unsloth
    /// provider only; supplied by the managed-server lifecycle at spawn
    /// time). Ignored by every other provider.
    pub unsloth_endpoint: Option<&'a UnslothEndpoint>,
    /// Whether to append the provider's quiet flag.
    pub quiet: bool,
    /// Discovered provider binary, used for `PATH` enrichment.
    pub provider_binary: Option<&'a Path>,
    /// Extra environment overrides, applied before provider-owned launch policy.
    pub extra_env: BTreeMap<String, String>,
    /// Provider-native tools to strip via the provider's `--remove-tool`
    /// equivalent (§18.4 CLI-side enforcement). Gated on
    /// [`ProviderConfig::remove_tool_flag`] — providers that don't advertise a
    /// flag silently ignore the input rather than receive an unknown arg.
    pub tools_to_remove: Vec<&'static str>,
    /// When `provider_binary` is None and the provider spawns via npx (either a
    /// `fallback_npx_package` or an npx-only provider's pinned
    /// `npx_only_package`), this is the resolved npx path.
    pub npx_fallback_binary: Option<&'a Path>,
    /// The package spec to pass to npx when `npx_fallback_binary` is set (may
    /// carry a pinned `@<version>` suffix).
    pub npx_fallback_package: Option<&'static str>,
    /// The `agents.acpNodeMaxOldSpaceMb` setting at spawn time: the V8
    /// `--max-old-space-size` cap (MB) injected via `NODE_OPTIONS` for
    /// Node/Electron children (and npx spawns). `None` means unset — the
    /// built-in 8192 MB default applies. The `INTENTD_ACP_NODE_MAX_OLD_SPACE_MB`
    /// env var still overrides either. Native runtimes ignore it.
    pub node_max_old_space_mb: Option<u32>,
    /// The selected named profile's resolved overlay (PROTOCOL §5.54), or
    /// `None` for the provider's Default configuration. Applied over the
    /// inherited and captured environment, below Intent's launch wiring.
    pub profile_env: Option<&'a ProfileEnv>,
    /// Existing root under which [`prepare_provider`] creates this launch's
    /// private [`AgentTempDir`], exported as `TMPDIR` / `TMP` / `TEMP` so
    /// agents never share fixed temp file names. `None` leaves the child's
    /// temp variables as inherited.
    pub agent_tmp_root: Option<&'a Path>,
    /// Stable key (the agent id) naming the folder under
    /// [`Self::agent_tmp_root`], so every launch of one agent reuses the same
    /// folder and its contents ([`AgentTempDir::for_agent`]). `None` gives
    /// the launch a fresh folder removed with it.
    pub agent_tmp_key: Option<&'a str>,
    /// A directory put first on the child's `PATH`, ahead of the enriched
    /// one (a remote sub-agent's `git-remote-intent` helper).
    pub path_prefix: Option<&'a Path>,
    /// The agent's own permission policy override (PROTOCOL §8), or `None`
    /// for the spawning manager's default. Read by the client-request
    /// handler that answers the child's `session/request_permission`.
    pub permission_policy: Option<crate::PermissionPolicy>,
}

impl<'a> SpawnOptions<'a> {
    /// True when this spawn will run via npx: no resolved provider binary and
    /// both npx fields set. Single source of truth for the program selection,
    /// the `-y <pkg>` arg prepend, and the Node-child heap cap.
    #[must_use]
    pub fn via_npx(&self) -> bool {
        self.provider_binary.is_none()
            && self.npx_fallback_binary.is_some()
            && self.npx_fallback_package.is_some()
    }

    /// The launch tier this spawn will use and the program it execs:
    /// `provider_binary` > npx fallback (both fields) > bare `provider.command`.
    /// Single decision point shared by [`build_command`] and the spawn-failure
    /// attribution in [`spawn_provider`].
    #[must_use]
    pub fn launch_target(&self) -> (LaunchMode, &'a std::ffi::OsStr) {
        if let Some(p) = self.provider_binary {
            (LaunchMode::ResolvedBinary, p.as_os_str())
        } else if let (true, Some(npx)) = (self.via_npx(), self.npx_fallback_binary) {
            (LaunchMode::NpxFallback, npx.as_os_str())
        } else {
            (
                LaunchMode::BareCommand,
                std::ffi::OsStr::new(self.provider.command),
            )
        }
    }

    /// The binary whose parent dir enriches the child's `PATH`
    /// (`provider_binary`, else the npx binary when a package is pinned).
    fn path_enrichment_binary(&self) -> Option<&'a Path> {
        self.provider_binary.or_else(|| {
            if self.npx_fallback_package.is_some() {
                self.npx_fallback_binary
            } else {
                None
            }
        })
    }

    /// Construct options for a provider with all optional inputs unset.
    #[must_use]
    pub fn new(provider: &'a ProviderConfig) -> Self {
        Self {
            provider,
            model: None,
            reasoning_effort: None,
            cwd: None,
            npx_launch_root: None,
            rules_file: None,
            mcp_config_file: None,
            env_mcp_config: None,
            unsloth_endpoint: None,
            quiet: false,
            provider_binary: None,
            extra_env: BTreeMap::new(),
            tools_to_remove: Vec::new(),
            npx_fallback_binary: None,
            npx_fallback_package: None,
            node_max_old_space_mb: None,
            profile_env: None,
            agent_tmp_root: None,
            agent_tmp_key: None,
            path_prefix: None,
            permission_policy: None,
        }
    }
}

/// Which launch tier [`SpawnOptions::launch_target`] selected. Carried by
/// [`AcpError::ProviderNotFound`] so a missing **bare** command (nothing
/// resolved a provider binary and the `PATH` lookup failed) is told apart
/// from a resolved binary path that vanished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchMode {
    /// `provider_binary` — an explicit `providers.paths` override or a
    /// discovered install — is exec'd directly.
    ResolvedBinary,
    /// No resolved binary; the provider's pinned npx package runs via npx.
    NpxFallback,
    /// No resolved binary and no npx fallback: the bare `provider.command`
    /// is exec'd and resolution is left to the enriched `PATH`.
    BareCommand,
}

/// The neutral directory an npx launch starts in (intent-hq/intent#5738).
/// Created per spawn under [`SpawnOptions::npx_launch_root`] (owner-only on
/// Unix, named `intent_core::NPX_LAUNCH_DIR_PREFIX` + uuid so a launch root
/// sweep can tell it from ordinary leftovers) and removed when dropped — the
/// owner keeps it alive for the child's lifetime, since Node resolves
/// relative paths against, and `process.cwd()` fails inside, a removed
/// directory.
///
/// Being empty is not enough: npm picks its project root by walking up from
/// the cwd to the nearest `package.json` (or `node_modules`) and reads that
/// root's `.npmrc`, so the directory holds [`NPX_LAUNCH_SENTINEL_MANIFEST`] — a
/// private, dependency-less manifest that makes the launch dir npm's nearest
/// root. The sentinel alone is not enough either: npm walks on past it to an
/// ancestor whose `workspaces` glob matches the launch dir, so
/// [`build_args`] also passes [`NPX_NO_WORKSPACES_ARG`]; together they keep
/// the launch dir the project root whatever the launch root's ancestors
/// contain.
#[derive(Debug)]
pub struct NpxLaunchDir {
    path: PathBuf,
}

/// The `package.json` written into every [`NpxLaunchDir`].
pub const NPX_LAUNCH_SENTINEL_MANIFEST: &str =
    "{\n  \"name\": \"intentd-npx-launch\",\n  \"private\": true\n}\n";

/// The npx argument that keeps npm's project root at the [`NpxLaunchDir`]
/// (intent-hq/intent#5738). The sentinel manifest is only npm's *first*
/// candidate: `@npmcli/config` `loadLocalPrefix` keeps walking up and adopts
/// any ancestor `package.json` whose `workspaces` glob matches the launch
/// dir — loading that root's `.npmrc`, and rejecting two live launch dirs as
/// duplicate workspace names — unless `workspaces` is `false` on the command
/// line (the env layer does not count). Must precede the package positional:
/// npx passes everything after it to the adapter.
pub const NPX_NO_WORKSPACES_ARG: &str = "--workspaces=false";

/// The npx argv that runs the pinned `package`: [`NPX_NO_WORKSPACES_ARG`],
/// [`intent_providers::npx_install_args`], then `-y <package>`. The package's
/// own arguments follow it. Every npx package launch builds its argv here, and
/// the shared test fake npx accepts exactly this argv.
#[must_use]
pub fn npx_run_args(package: &str) -> Vec<String> {
    let mut args = vec![NPX_NO_WORKSPACES_ARG.to_owned()];
    args.extend(intent_providers::npx_install_args(package));
    args.extend(["-y".to_owned(), package.to_owned()]);
    args
}

/// Whether `key` is an npm environment config selecting workspaces. npm reads
/// every `npm_config_<key>` variable case-insensitively and normalises
/// `<key>` like `@npmcli/config` `loadEnv` (`_` → `-`, lowercased), so
/// `npm_config_workspace`, `NPM_CONFIG_WORKSPACE` and
/// `npm_config_include_workspace_root` all count. An inherited `workspace`
/// selector is fatal next to [`NPX_NO_WORKSPACES_ARG`] (`npm error Cannot use
/// --no-workspaces and --workspace at the same time`) and, without the
/// switch, when the launch dir has no such workspace (`No workspaces found`);
/// `workspaces` / `include-workspace-root` steer the same selection.
#[must_use]
pub fn is_npm_workspace_selector_env(key: &str) -> bool {
    const PREFIX: &str = "npm_config_";
    let Some(prefix) = key.get(..PREFIX.len()) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case(PREFIX) {
        return false;
    }
    let normalized = key[PREFIX.len()..].replace('_', "-").to_ascii_lowercase();
    matches!(
        normalized.as_str(),
        "workspace" | "workspaces" | "include-workspace-root"
    )
}

/// Inherited macOS `launchd` environment flag stripped from daemon-spawned
/// children. When `intentd` runs under `launchd`, inheriting `XPC_FLAGS` into
/// child processes causes macOS DNS resolution (`getaddrinfo` / Node
/// `dns.lookup`) to return `ENOTFOUND`, stalling `npx` packument lookups for
/// ~70s before falling back to stale cache and breaking child-process DNS.
pub const LAUNCHD_XPC_FLAGS_ENV: &str = "XPC_FLAGS";

/// The environment keys a managed npx launch removes so no workspace selector
/// reaches npm: every [`is_npm_workspace_selector_env`] key in the daemon's own
/// environment (the child inherits it) plus those among `explicit`, the keys
/// the launch would otherwise set itself. Apply with `env_remove` after every
/// other env merge.
#[must_use]
pub fn npm_workspace_selector_env_keys<'a>(
    explicit: impl IntoIterator<Item = &'a str>,
) -> std::collections::BTreeSet<String> {
    std::env::vars_os()
        .filter_map(|(key, _)| key.into_string().ok())
        .chain(explicit.into_iter().map(str::to_owned))
        .filter(|key| is_npm_workspace_selector_env(key))
        .collect()
}

impl NpxLaunchDir {
    /// Create a fresh directory under `root` (the OS temp dir when `None`),
    /// creating missing parents, holding only the sentinel `package.json`.
    ///
    /// # Errors
    ///
    /// Returns the underlying I/O error when the directory or its sentinel
    /// manifest cannot be created.
    pub fn create(root: Option<&Path>) -> std::io::Result<Self> {
        let root = root.map_or_else(std::env::temp_dir, Path::to_path_buf);
        let path = root.join(format!(
            "{}{}",
            intent_core::NPX_LAUNCH_DIR_PREFIX,
            uuid::Uuid::new_v4()
        ));
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        let dir = Self { path };
        std::fs::write(dir.path.join("package.json"), NPX_LAUNCH_SENTINEL_MANIFEST)?;
        std::fs::write(dir.path.join(NPX_ENV_PRELOAD_FILE), NPX_ENV_PRELOAD_SCRIPT)?;
        Ok(dir)
    }

    /// The directory the npx child runs in.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// The Node preload every [`NpxLaunchDir`] holds beside its sentinel manifest
/// (see [`apply_npx_env_preload`]).
pub const NPX_ENV_PRELOAD_FILE: &str = "intentd-npx-env.cjs";

/// The `NODE_OPTIONS` entry that loads [`NPX_ENV_PRELOAD_FILE`]. Its
/// presence tells the preload it runs in npm's own process; the preload
/// removes it, and strips this text from `NODE_OPTIONS`, before npm starts
/// anything.
pub const NPX_ENV_PRELOAD_ENV: &str = "INTENTD_NPX_ENV_PRELOAD";

/// npm exports its settings as `npm_config_*` into the package it runs
/// (`@npmcli/config` `setEnvs`: `yes`, `allow-scripts`, the npx project root,
/// every CLI flag), so the adapter, its provider CLI and every shell an agent
/// starts would inherit them (intent-hq/intentd#3840: `EALLOWSCRIPTS` from an
/// agent's `npm install`), along with npm's run variables (`INIT_CWD` and
/// `npm_package_json` into the launch dir, `npm_lifecycle_event`,
/// `npm_execpath`, `NODE`, …). npm's own process loads this file through
/// `NODE_OPTIONS` before it exports anything. The file records the npm
/// variables (`npm_*`, `INIT_CWD`, `NODE`) npx was launched with, takes
/// itself out of the environment npm's children inherit, and wraps
/// `child_process.spawn` so the npx run (npm's `npx` lifecycle event, which
/// npm always spawns with an explicit env) starts with exactly those —
/// whatever program the adapter is, and whatever `NODE_OPTIONS` a user's npm
/// `node-options` setting gives it. Other npm children (install scripts)
/// keep npm's environment.
///
/// npm also puts the package's bin folders, a `node_modules/.bin` for every
/// ancestor of the launch dir and its `node-gyp-bin` ahead of `PATH`, and
/// finds the adapter through them (`sh -c '<bin>' <args>`). On Unix the npx run
/// starts the adapter by its absolute path instead and gets back the launch
/// `PATH`, with only the package's bin folders after it as a fallback, so an
/// agent's shells resolve the user's tools first and never a stray
/// `~/node_modules/.bin`. Windows (`cmd.exe` and `.cmd` shims) and any other
/// command shape keep npm's `PATH`.
const NPX_ENV_PRELOAD_SCRIPT: &str = r"'use strict';
(() => {
  const env = process.env;
  const preload = env.INTENTD_NPX_ENV_PRELOAD;
  if (!preload) return;
  delete env.INTENTD_NPX_ENV_PRELOAD;
  const withoutPreload = (vars) => {
    const options = vars.NODE_OPTIONS || '';
    const at = options.lastIndexOf(preload);
    if (at < 0) return;
    const rest = (options.slice(0, at) + options.slice(at + preload.length)).trim();
    if (rest) vars.NODE_OPTIONS = rest;
    else delete vars.NODE_OPTIONS;
  };
  withoutPreload(env);
  const isNpmVar = (key) =>
    key.slice(0, 4).toLowerCase() === 'npm_' || key === 'INIT_CWD' || key === 'NODE';
  const launched = Object.entries(env).filter(([key]) => isNpmVar(key));
  const fs = require('fs');
  const path = require('path');
  const launchedPath = process.platform === 'win32' ? undefined : env.PATH;
  const ancestors = new Set();
  for (let dir = process.cwd(), up; dir !== up; up = dir, dir = path.dirname(dir)) {
    ancestors.add(path.join(dir, 'node_modules', '.bin'));
  }
  const isExecutable = (file) => {
    try {
      fs.accessSync(file, fs.constants.X_OK);
      return fs.statSync(file).isFile();
    } catch {
      return false;
    }
  };
  const restorePath = (vars, cmd, args) => {
    if (launchedPath === undefined || !Array.isArray(args) || args.length !== 2 || args[0] !== '-c') return args;
    const script = args[1];
    const name = typeof cmd === 'string' && /^(?:'([\w@.+-]+)'|([\w@.+-]+))$/.exec(cmd);
    if (!name || (script !== cmd && !script.startsWith(cmd + ' '))) return args;
    const bin = name[1] || name[2];
    const dirs = (vars.PATH || '').split(path.delimiter);
    const found = dirs.filter((dir) => path.isAbsolute(dir)).map((dir) => path.join(dir, bin)).find(isExecutable);
    if (!found) return args;
    const launchedDirs = new Set(launchedPath.split(path.delimiter));
    const packageBins = dirs.filter((dir) => path.isAbsolute(dir) && !launchedDirs.has(dir)
      && !ancestors.has(dir) && path.basename(dir) !== 'node-gyp-bin');
    vars.PATH = [launchedPath, ...packageBins].filter(Boolean).join(path.delimiter);
    return ['-c', `'${found.replace(/'/g, `'\\''`)}'` + script.slice(cmd.length)];
  };
  const childProcess = require('child_process');
  const spawn = childProcess.spawn;
  childProcess.spawn = function (file, args, options) {
    const withArgs = Array.isArray(args);
    const opts = (withArgs ? options : args) || {};
    const vars = opts.env;
    if (!vars || vars.npm_lifecycle_event !== 'npx') return spawn.apply(this, arguments);
    const clean = {};
    for (const [key, value] of Object.entries(vars)) if (!isNpmVar(key)) clean[key] = value;
    for (const [key, value] of launched) clean[key] = value;
    withoutPreload(clean);
    const next = { ...opts, env: clean };
    if (!withArgs) return spawn.call(this, file, next);
    return spawn.call(this, file, restorePath(clean, vars.npm_lifecycle_script, args), next);
  };
})();
";

/// Load [`NPX_ENV_PRELOAD_FILE`] from `launch_dir` in npm's own process for
/// the npx launch `cmd`, so the adapter starts with only the npm variables
/// npx itself was given. Apply after every other env merge.
/// `inherits_env` is whether `cmd` inherits the daemon's environment (it has
/// not been `env_clear`ed): the preload is appended to the effective
/// `NODE_OPTIONS`, which npm's children get back unchanged.
pub fn apply_npx_env_preload(
    cmd: &mut std::process::Command,
    launch_dir: &Path,
    inherits_env: bool,
) {
    let preload = launch_dir.join(NPX_ENV_PRELOAD_FILE);
    let quoted = preload
        .to_string_lossy()
        .replace('\\', "\\\\")
        .replace('"', "\\\"");
    let entry = format!("--require \"{quoted}\"");
    let explicit = cmd
        .get_envs()
        .find(|(key, _)| *key == "NODE_OPTIONS")
        .map(|(_, value)| value.map(std::ffi::OsStr::to_owned));
    let current = match explicit {
        Some(value) => value,
        None if inherits_env => std::env::var_os("NODE_OPTIONS"),
        None => None,
    };
    let mut node_options = current.unwrap_or_default();
    if !node_options.is_empty() {
        node_options.push(" ");
    }
    node_options.push(&entry);
    cmd.env("NODE_OPTIONS", node_options)
        .env(NPX_ENV_PRELOAD_ENV, entry);
}

impl Drop for NpxLaunchDir {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.path) {
            if e.kind() != std::io::ErrorKind::NotFound {
                tracing::debug!(
                    path = %self.path.display(),
                    error = %e,
                    "failed to remove npx launch dir"
                );
            }
        }
    }
}

impl std::fmt::Display for LaunchMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ResolvedBinary => "resolved provider binary",
            Self::NpxFallback => "npx fallback binary",
            Self::BareCommand => {
                "bare command; no providers.paths override or discovered binary resolved, \
                 so it was looked up on the daemon PATH"
            }
        })
    }
}

/// Assemble provider launch arguments. Codex model and effort are applied
/// through ACP config options; its selected adapter ignores CLI config flags.
/// When spawning via npx, prepends [`npx_run_args`] before the provider's
/// args.
#[must_use]
pub fn build_args(opts: &SpawnOptions) -> Vec<String> {
    let mut args = Vec::new();

    // When using npx fallback (provider_binary not set AND both npx fields are set),
    // prepend the npx-specific args before the provider's args
    if opts.via_npx() {
        if let Some(pkg) = opts.npx_fallback_package {
            args = npx_run_args(pkg);
        }
    }

    // Then append the provider's normal ACP args
    let provider_args = build_provider_args(
        opts.provider,
        &ArgInputs {
            model: opts.model,
            rules_file: opts.rules_file,
            mcp_config_file: opts.mcp_config_file,
            quiet: opts.quiet,
            tools_to_remove: &opts.tools_to_remove,
        },
    );
    args.extend(provider_args);
    if opts.provider.id == intent_providers::antigravity::PROVIDER_ID {
        if let Some(gemini_dir) = opts
            .profile_env
            .and_then(ProfileEnv::antigravity_gemini_dir)
        {
            args.push("--gemini-dir".to_owned());
            args.push(gemini_dir.to_owned());
        }
    }
    args
}

/// Env var tuning how much ACP agent children are niced relative to the
/// daemon (added to the daemon's own nice value, capped at 19). `0` disables
/// the priority reduction; other values are clamped to `0..=19`.
pub const AGENT_NICE_ENV: &str = "INTENTD_AGENT_NICE";

/// Nice increment ACP agent children get when [`AGENT_NICE_ENV`] is unset.
pub const DEFAULT_AGENT_NICE: i32 = 5;

/// The nice increment ACP agent children start with over the daemon's own
/// nice value: [`AGENT_NICE_ENV`] when set (clamped to `0..=19`; an
/// unparseable value falls back to the default), else [`DEFAULT_AGENT_NICE`].
/// The child's nice is `min(daemon + increment, 19)`, so a child never
/// outranks the daemon even when the daemon is already niced. `0` leaves the
/// child at the daemon's priority. On Windows any non-zero value maps to the
/// priority class one step below the daemon's (see [`apply_reduced_priority`]).
#[must_use]
pub fn agent_nice() -> i32 {
    agent_nice_from(std::env::var(AGENT_NICE_ENV).ok().as_deref())
}

/// [`agent_nice`] over an injected raw env value.
fn agent_nice_from(raw: Option<&str>) -> i32 {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return DEFAULT_AGENT_NICE;
    };
    let Ok(n) = raw.parse::<i64>() else {
        tracing::warn!(
            env = AGENT_NICE_ENV,
            value = raw,
            default = DEFAULT_AGENT_NICE,
            "unparseable agent nice value; using the default"
        );
        return DEFAULT_AGENT_NICE;
    };
    i32::try_from(n.clamp(0, 19)).unwrap_or(DEFAULT_AGENT_NICE)
}

/// Cap on the nice value the demotion targets — the portable
/// least-favourable value (Linux's `PRIO_MAX`). Not every OS stops there
/// (macOS's `PRIO_MAX` is 20), so a parent already at or above it is left
/// where it is rather than pulled down to the cap.
#[cfg(unix)]
const MAX_NICE: i32 = 19;

/// The nice value of process `pid` (`0` = the calling process), or the raw
/// `errno` when it cannot be read. `getpriority` legitimately returns `-1`
/// for nice `-1`, so the error is told apart via `errno`, which is cleared
/// first. Only plain syscall wrappers and thread-local `errno` are touched,
/// so this is safe to call between fork and exec.
#[cfg(unix)]
fn nice_of(pid: libc::id_t) -> Result<i32, i32> {
    use nix::errno::Errno;
    Errno::clear();
    // SAFETY: plain syscall wrapper with no pointer arguments.
    let got = unsafe { libc::getpriority(libc::PRIO_PROCESS, pid) };
    let errno = Errno::last_raw();
    if got == -1 && errno != 0 {
        Err(errno)
    } else {
        Ok(got)
    }
}

/// The nice value a child of a process at `parent` nice should run at for
/// increment `increment`: `parent + increment`, capped at [`MAX_NICE`], but
/// never below `parent` — a parent already at or past the cap (possible on
/// macOS, whose range reaches 20) keeps its value — so the child never
/// outranks the daemon.
#[cfg(unix)]
fn target_nice(parent: i32, increment: i32) -> i32 {
    parent
        .saturating_add(increment.max(0))
        .min(MAX_NICE)
        .max(parent)
}

/// Configure `cmd` so the child starts at reduced scheduling priority
/// relative to the spawning daemon. `increment <= 0` leaves the command
/// untouched.
///
/// On Unix the child reads the nice value it inherited (the daemon's) in
/// `pre_exec` and raises it by `increment` (see [`target_nice`]); it is never
/// lowered, so a daemon that is itself niced keeps its edge over the child.
/// On Windows the child gets the priority class one step below the daemon's
/// (`REALTIME`→`HIGH`, `HIGH`→`ABOVE_NORMAL`, `ABOVE_NORMAL`→`NORMAL`,
/// `NORMAL`→`BELOW_NORMAL`, `BELOW_NORMAL`→`IDLE`); an `IDLE` daemon's child
/// inherits `IDLE`.
///
/// A failure to lower the priority must never fail the spawn, so on Unix the
/// `getpriority`/`setpriority` results are deliberately ignored inside
/// `pre_exec` (logging is not async-signal-safe there);
/// [`reduced_priority_shortfall`] reports it from the parent once the child
/// is up.
fn apply_reduced_priority(cmd: &mut std::process::Command, increment: i32) {
    if increment <= 0 {
        return;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: `getpriority`/`setpriority` are plain syscall wrappers that
        // take no pointers and touch no locks or heap state, so they are safe
        // to call between fork and exec.
        unsafe {
            cmd.pre_exec(move || {
                if let Ok(inherited) = nice_of(0) {
                    let target = target_nice(inherited, increment);
                    if target > inherited {
                        libc::setpriority(libc::PRIO_PROCESS, 0, target);
                    }
                }
                Ok(())
            });
        }
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::System::Threading::{
            GetCurrentProcess, GetPriorityClass, ABOVE_NORMAL_PRIORITY_CLASS,
            BELOW_NORMAL_PRIORITY_CLASS, HIGH_PRIORITY_CLASS, IDLE_PRIORITY_CLASS,
            NORMAL_PRIORITY_CLASS, REALTIME_PRIORITY_CLASS,
        };
        // SAFETY: both take no pointers; `GetCurrentProcess` returns a
        // pseudo-handle that needs no closing.
        let own = unsafe { GetPriorityClass(GetCurrentProcess()) };
        let below = match own {
            REALTIME_PRIORITY_CLASS => HIGH_PRIORITY_CLASS,
            HIGH_PRIORITY_CLASS => ABOVE_NORMAL_PRIORITY_CLASS,
            ABOVE_NORMAL_PRIORITY_CLASS => NORMAL_PRIORITY_CLASS,
            NORMAL_PRIORITY_CLASS => BELOW_NORMAL_PRIORITY_CLASS,
            BELOW_NORMAL_PRIORITY_CLASS | IDLE_PRIORITY_CLASS => IDLE_PRIORITY_CLASS,
            // Unknown or unreadable: leave the default (never above the
            // parent's class) rather than guess.
            _ => return,
        };
        std::os::windows::process::CommandExt::creation_flags(cmd, below);
    }
}

/// Why the freshly spawned child `pid` is NOT running at the nice value
/// [`target_nice`] derives from this process's own nice and `increment` (or
/// a less favourable one), if it is not — `None` when it is, when
/// `increment <= 0`, or when the child is already gone. `Command::spawn`
/// returns only after the exec, so the `pre_exec` `setpriority` has already
/// run when this is read.
#[cfg(unix)]
fn reduced_priority_shortfall(pid: u32, increment: i32) -> Option<String> {
    if increment <= 0 {
        return None;
    }
    let parent = match nice_of(0) {
        Ok(n) => n,
        Err(errno) => {
            return Some(format!(
                "could not read the daemon's own priority: {}",
                std::io::Error::from_raw_os_error(errno)
            ))
        }
    };
    let expected = target_nice(parent, increment);
    let got = match nice_of(pid as libc::id_t) {
        Ok(n) => n,
        Err(libc::ESRCH) => return None,
        Err(errno) => {
            return Some(format!(
                "could not read the child's priority: {}",
                std::io::Error::from_raw_os_error(errno)
            ))
        }
    };
    (got < expected).then(|| {
        format!("child runs at nice {got}, expected at least {expected} (daemon at {parent})")
    })
}

/// The CPU + IO priority demotion an agent child starts with: nice
/// increment per [`agent_nice`] and IO priority per
/// [`crate::io_priority::agent_io_priority`]. Use [`Self::from_env`] +
/// [`Self::apply`] on any command that launches an agent process tree (ACP
/// adapter, npx/node, provider CLI) so it can never starve the daemon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentPriority {
    /// Nice increment over the daemon's own nice (`0` = unchanged).
    pub nice_increment: i32,
    /// Disk IO demotion.
    pub io: AgentIoPriority,
}

impl AgentPriority {
    /// The configured demotion ([`AGENT_NICE_ENV`],
    /// [`crate::io_priority::AGENT_IO_PRIORITY_ENV`]), read once per process
    /// so a misconfigured value warns once rather than on every spawn.
    #[must_use]
    pub fn from_env() -> Self {
        static RESOLVED: std::sync::OnceLock<AgentPriority> = std::sync::OnceLock::new();
        *RESOLVED.get_or_init(|| Self {
            nice_increment: agent_nice(),
            io: agent_io_priority(),
        })
    }

    /// Configure `cmd` so its child starts at this reduced CPU and IO
    /// priority (never above the daemon's). Never makes the spawn fail.
    pub fn apply(self, cmd: &mut Command) {
        self.apply_std(cmd.as_std_mut());
    }

    /// The nice value a child of this process gets under this demotion
    /// (`None` when this process's own nice cannot be read).
    #[cfg(unix)]
    #[must_use]
    pub fn expected_nice(self) -> Option<i32> {
        let own = nice_of(0).ok()?;
        Some(if self.nice_increment > 0 {
            target_nice(own, self.nice_increment)
        } else {
            own
        })
    }

    /// [`Self::apply`] for a synchronous [`std::process::Command`].
    pub fn apply_std(self, cmd: &mut std::process::Command) {
        apply_reduced_priority(cmd, self.nice_increment);
        apply_reduced_io_priority(cmd, self.io);
    }

    /// Why the freshly spawned child `pid` is not running at this demotion,
    /// if it is not (see [`reduced_priority_shortfall`] and
    /// [`io_priority_shortfall`]); `None` when it is or cannot be checked.
    #[must_use]
    pub fn shortfall(self, pid: u32) -> Option<String> {
        #[cfg(unix)]
        let cpu = reduced_priority_shortfall(pid, self.nice_increment);
        #[cfg(not(unix))]
        let cpu: Option<String> = None;
        let io = io_priority_shortfall(pid, self.io);
        match (cpu, io) {
            (None, None) => None,
            (Some(a), None) | (None, Some(a)) => Some(a),
            (Some(a), Some(b)) => Some(format!("{a}; {b}")),
        }
    }

    /// Log a warning when the child `pid` (if known) missed this demotion.
    pub fn warn_on_shortfall(self, pid: Option<u32>, command: &str) {
        if let Some(shortfall) = pid.and_then(|pid| self.shortfall(pid)) {
            tracing::warn!(
                command = %command,
                pid,
                nice_increment = self.nice_increment,
                io_priority = ?self.io,
                "agent child not started at reduced priority: {shortfall}"
            );
        }
    }
}

/// Build the `tokio` command (args + env + enriched `PATH` + piped stdio +
/// `kill_on_drop` + reduced CPU/IO priority per [`AgentPriority`]) without spawning
/// it. Exposed for testing/inspection.
///
/// When `opts.provider_binary` is set (resolved to an absolute path), spawns
/// that path directly; otherwise, when `opts.npx_fallback_binary` is set,
/// spawns npx; otherwise falls back to the bare `opts.provider.command`
/// and relies on the enriched `PATH`.
///
/// An npx launch built here starts in `opts.npx_launch_root` (else the OS
/// temp dir) rather than the workspace; only [`spawn_provider`] creates the
/// per-spawn [`NpxLaunchDir`] underneath it.
#[must_use]
pub fn build_command(opts: &SpawnOptions) -> Command {
    build_command_with_captured_env(opts, captured_credential_env(), agent_nice())
}

/// The working directory the child starts in: for an npx launch the neutral
/// `npx_launch_dir` (falling back to `npx_launch_root` / the OS temp dir when
/// no per-spawn dir was created), otherwise the workspace `opts.cwd`.
fn process_cwd(opts: &SpawnOptions, npx_launch_dir: Option<&Path>) -> Option<PathBuf> {
    if opts.via_npx() {
        Some(
            npx_launch_dir
                .or(opts.npx_launch_root)
                .map_or_else(std::env::temp_dir, Path::to_path_buf),
        )
    } else {
        opts.cwd.map(Path::to_path_buf)
    }
}

/// The login-shell credential capture merged by [`build_command`]. In this
/// crate's unit tests this compiles to an empty map, so env assertions are
/// deterministic and real captured credentials never enter a test-built
/// `Command`. The seam does NOT prevent the login-shell spawn itself
/// ([`build_command`]'s `enhanced_path` still triggers the shared PATH
/// capture), and `#[cfg(test)]` is crate-local — a cross-crate test calling
/// [`build_command`] gets the production capture, so such tests must not
/// assert on the command's env. The merge logic itself is covered by driving
/// [`build_command_with_captured_env`] directly.
fn captured_credential_env() -> &'static BTreeMap<String, String> {
    #[cfg(not(test))]
    {
        intent_core::path_utils::login_shell_credential_env()
    }
    #[cfg(test)]
    {
        static EMPTY: BTreeMap<String, String> = BTreeMap::new();
        &EMPTY
    }
}

/// [`build_command`] with an injectable captured credential-env map (the
/// cached login-shell capture in production) and nice increment
/// ([`agent_nice`] in production). Captured vars are gap-fill only — see the
/// precedence comment at the merge site below.
fn build_command_with_captured_env(
    opts: &SpawnOptions,
    captured: &BTreeMap<String, String>,
    nice_increment: i32,
) -> Command {
    let priority = AgentPriority {
        nice_increment,
        ..AgentPriority::from_env()
    };
    build_command_in(opts, captured, priority, None, None, None)
}

/// [`build_command_with_captured_env`] with the per-spawn [`NpxLaunchDir`]
/// an npx launch starts in (`None` → see [`process_cwd`]) and the launch's
/// private temp folder (`None` → temp variables stay as inherited).
fn build_command_in(
    opts: &SpawnOptions,
    captured: &BTreeMap<String, String>,
    priority: AgentPriority,
    npx_launch_dir: Option<&Path>,
    args: Option<Vec<String>>,
    agent_tmp_dir: Option<&AgentTempDir>,
) -> Command {
    let args = args.unwrap_or_else(|| build_args(opts));

    // Decide which binary to spawn: provider_binary > npx_fallback (both fields) > provider.command
    let (_, command) = opts.launch_target();

    let mut cmd = Command::new(command);
    cmd.args(&args);
    if let Some(cwd) = process_cwd(opts, npx_launch_dir) {
        cmd.current_dir(cwd);
    }
    // An npx spawn (fallback or npx-only) always runs a Node child, so env
    // assembly applies the V8 heap cap regardless of its declared runtime.
    let via_npx = opts.via_npx();
    let mut provider_env = build_provider_env_for_spawn(
        opts.provider,
        opts.model,
        opts.rules_file,
        opts.env_mcp_config,
        opts.unsloth_endpoint,
        via_npx,
        opts.node_max_old_space_mb,
    );
    // Codex's full-access default never sends `session/request_permission`,
    // so a stricter policy starts it in a mode that asks before escalating.
    if opts.provider.id == "codex"
        && opts
            .permission_policy
            .is_some_and(|policy| policy != crate::PermissionPolicy::AllowAll)
    {
        if let Some(mode) = provider_env.get_mut(intent_providers::CODEX_INITIAL_AGENT_MODE_ENV) {
            "workspace-write".clone_into(mode);
        }
    }
    // A named profile's overlay beats the inherited and captured environment
    // but never Intent's own wiring: provider env and extra_env are applied
    // after it (an unset never removes them), and the enforced config, npm
    // scrub and PATH below come last.
    if let Some(profile) = opts.profile_env {
        profile.apply_to_command(&mut cmd);
    }
    for (key, value) in &provider_env {
        cmd.env(key, value);
    }
    for (key, value) in &opts.extra_env {
        cmd.env(key, value);
    }

    // Gap-fill the login-shell-captured credential vars (monorepo#1671).
    // Precedence: provider env / extra_env win, then the daemon's own process
    // env (the child inherits it; a var already set there is never
    // overridden), then captured vars fill the remaining gaps — the
    // Dock/auto-update launch case where the daemon env is stripped.
    // SECURITY: values are secrets — never log, trace, or return them.
    for (key, value) in captured {
        if provider_env.contains_key(key)
            || opts.extra_env.contains_key(key)
            || opts.profile_env.is_some_and(|p| p.controls(key))
            || std::env::var_os(key).is_some()
        {
            continue;
        }
        cmd.env(key, value);
    }

    // The launch's private temp folder is Intent wiring: it beats every
    // inherited, captured, profile and caller value so no two agents share
    // a temp dir (and so a fixed temp file name cannot collide).
    if let Some(dir) = agent_tmp_dir {
        for (key, value) in dir.env() {
            cmd.env(key, value);
        }
    }

    // Enforce both native-subagent denial settings after every env merge.
    // The services launch boundary selects the installed executable on this
    // prepared command before version validation and spawning. The adapter
    // applies this config on thread start and resume.
    if opts.provider.id == "codex" {
        cmd.env("CODEX_CONFIG", CODEX_SUBAGENT_POLICY_CONFIG);
        tracing::debug!(
            mechanism = "CODEX_CONFIG",
            package = intent_providers::CODEX_ACP_NPX_PACKAGE,
            "applied Codex subagent policy for pinned npx adapter"
        );
    }

    // The npx bootstrap targets the neutral launch dir only: an inherited (or
    // merged) npm workspace selector such as `npm_config_workspace` makes npm
    // reject `--workspaces=false` before the adapter starts
    // (intent-hq/intent#5738). Applies after every env merge above so no
    // source — provider env, extra_env, captured login shell, daemon env —
    // can reintroduce one; unrelated npm settings (registry, auth, proxy,
    // cache) pass through untouched.
    if via_npx {
        let explicit = provider_env
            .keys()
            .chain(opts.extra_env.keys())
            .chain(captured.keys())
            .map(String::as_str)
            .chain(
                opts.profile_env
                    .into_iter()
                    .flat_map(|p| p.entries().map(|(k, _)| k)),
            );
        for key in npm_workspace_selector_env_keys(explicit) {
            cmd.env_remove(key);
        }
    }

    // Strip macOS launchd's `XPC_FLAGS` after every env merge so child
    // processes (npx, adapters, provider CLIs, and tools they spawn) never
    // inherit it and suffer `ENOTFOUND` DNS failures.
    cmd.env_remove(LAUNCHD_XPC_FLAGS_ENV);

    // Enhanced PATH must include the binary's parent dir so dependencies resolve
    // (e.g., when spawning npx, node must be findable)
    cmd.env("PATH", child_path(opts));
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Put the provider in its own process group (leader pgid == child pid) so
    // reaping/stop can signal the WHOLE tree via `killpg(-pgid)` — `kill_on_drop`
    // only reaches the direct child, leaving grandchildren orphaned (§5.6).
    #[cfg(unix)]
    cmd.process_group(0);
    priority.apply(&mut cmd);
    cmd
}

/// The child's `PATH`: [`enhanced_path`], after [`SpawnOptions::path_prefix`].
fn child_path(opts: &SpawnOptions<'_>) -> std::ffi::OsString {
    let path = enhanced_path(opts.path_enrichment_binary());
    let Some(prefix) = opts.path_prefix else {
        return path.into();
    };
    std::env::join_paths(std::iter::once(prefix.to_path_buf()).chain(std::env::split_paths(&path)))
        .unwrap_or_else(|_| path.into())
}

/// A spawned provider child paired with its live ACP [`Connection`] and, for
/// an npx launch, the neutral directory it started in.
pub struct SpawnedAgent {
    child: Child,
    connection: Connection,
    npx_launch_dir: Option<NpxLaunchDir>,
    agent_tmp_dir: Option<AgentTempDir>,
    leaf: Option<intent_core::workload::Leaf>,
}

impl SpawnedAgent {
    /// The live JSON-RPC connection to this agent.
    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    /// Mutable access to the underlying child process.
    pub fn child_mut(&mut self) -> &mut Child {
        &mut self.child
    }

    /// Kill the child process and, on unix, its whole process group — the
    /// child is its own group leader (`process_group(0)` in [`build_command`]),
    /// so `killpg` terminates grandchildren a bare `kill()` would orphan (the
    /// direct child is reaped via `wait()` below; grandchildren are reaped by
    /// init). Descendants that escaped into their OWN process groups survive
    /// the `killpg`, so they are snapshotted before the kill and swept
    /// afterwards ([`crate::descendant_sweep`]).
    ///
    /// # Errors
    ///
    /// Returns the first I/O error from the kill or the wait; a child that already exited is tolerated.
    pub async fn kill(&mut self) -> std::io::Result<()> {
        #[cfg(unix)]
        let descendants = match self.child.id() {
            Some(pid) => crate::descendant_sweep::descendant_pids(pid).await,
            None => Vec::new(),
        };
        #[cfg(unix)]
        if let Some(pid) = self.child.id() {
            use nix::sys::signal::{killpg, Signal};
            use nix::unistd::Pid;
            let _ = killpg(Pid::from_raw(pid.cast_signed()), Signal::SIGKILL);
        }
        // The group SIGKILL above may already have terminated the direct child,
        // making `start_kill` report a spurious "already exited" error
        // (InvalidInput) — tolerate it. `wait()` runs unconditionally so the
        // child is always reaped instead of lingering as a zombie (the group
        // SIGKILL was already sent even when `start_kill` errors), and the
        // sweep likewise runs on every path; the first error is then returned.
        let kill_result = match self.child.start_kill() {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => Ok(()),
            Err(e) => Err(e),
        };
        let wait_result = self.child.wait().await.map(|_| ());
        #[cfg(unix)]
        crate::descendant_sweep::sweep_escaped_descendants(&descendants).await;
        if let Some(leaf) = &self.leaf {
            leaf.kill();
        }
        kill_result.and(wait_result)
    }

    /// Decompose into the child, connection, npx launch dir and private temp
    /// folder (see [`SpawnOptions::agent_tmp_root`]), e.g. to store them
    /// separately. The launch dir and a per-launch temp folder are removed
    /// when dropped (a per-agent one is released for the next launch), so
    /// keep them alive as long as the child's process tree.
    pub fn into_parts(
        self,
    ) -> (
        Child,
        Connection,
        Option<NpxLaunchDir>,
        Option<AgentTempDir>,
    ) {
        (
            self.child,
            self.connection,
            self.npx_launch_dir,
            self.agent_tmp_dir,
        )
    }
}

/// Spawn the provider and wire up its [`Connection`] (§6.2 + §6.3).
///
/// # Errors
///
/// Returns [`AcpError::ProviderNotFound`] when the spawn failed with `ENOENT`
/// and the launched program is established to be missing (see
/// [`classify_not_found`]), naming the launch tier that was missing, and
/// [`AcpError::Spawn`] for every other spawn failure, when the neutral npx
/// launch directory cannot be created, or when the stdio pipes cannot be
/// taken.
/// A fully assembled launch; callers may validate its exact environment and cwd
/// before spawning. The neutral directory remains owned through process cleanup.
pub struct PreparedProvider {
    pub command: Command,
    npx_launch_dir: Option<NpxLaunchDir>,
    agent_tmp_dir: Option<AgentTempDir>,
    /// The demotion applied to `command`, checked against the child once it
    /// is spawned.
    priority: AgentPriority,
}

/// Build a launch without starting a process.
/// # Errors
/// Returns a spawn error when the neutral directory cannot be created.
pub fn prepare_provider(opts: &SpawnOptions) -> AcpResult<PreparedProvider> {
    let priority = AgentPriority::from_env();
    let (_, target) = opts.launch_target();
    let command_name = target.to_string_lossy().into_owned();
    // An npx launch starts in a fresh neutral directory, never the workspace
    // (intent-hq/intent#5738); the workspace remains the ACP session cwd.
    let npx_launch_dir = if opts.via_npx() {
        Some(NpxLaunchDir::create(opts.npx_launch_root).map_err(|e| {
            AcpError::Spawn(format!(
                "{command_name}: cannot create npx launch directory: {e}"
            ))
        })?)
    } else {
        None
    };
    let launch_cwd = npx_launch_dir.as_ref().map(NpxLaunchDir::path);
    let agent_tmp_dir = create_agent_tmp_dir(opts, &command_name);
    let mut command = build_command_in(
        opts,
        captured_credential_env(),
        priority,
        launch_cwd,
        None,
        agent_tmp_dir.as_ref(),
    );
    // Not in `prepare_npx_package`: its environment keys the preparation
    // cache, and its metadata reader starts no agent shells.
    if let Some(dir) = launch_cwd {
        apply_npx_env_preload(command.as_std_mut(), dir, true);
    }
    Ok(PreparedProvider {
        command,
        npx_launch_dir,
        agent_tmp_dir,
        priority,
    })
}

/// The launch's private temp folder under [`SpawnOptions::agent_tmp_root`]:
/// the agent's own folder when [`SpawnOptions::agent_tmp_key`] is set.
/// Fail-soft: a folder that cannot be created leaves the inherited temp
/// variables in place rather than failing the launch.
fn create_agent_tmp_dir(opts: &SpawnOptions, command_name: &str) -> Option<AgentTempDir> {
    let root = opts.agent_tmp_root?;
    let dir = match opts.agent_tmp_key {
        Some(key) => AgentTempDir::for_agent(root, key),
        None => AgentTempDir::create(root),
    };
    match dir {
        Ok(dir) => Some(dir),
        Err(e) => {
            tracing::warn!(
                command = command_name,
                root = %root.display(),
                error = %e,
                "cannot create agent temp dir; the agent inherits the daemon's temp dir"
            );
            None
        }
    }
}

/// Prepare an npm package using launch isolation and environment, without running
/// its entrypoint. `script` is daemon-owned JavaScript, never a caller input.
/// npm uses the same package-spec cache key for `--package` and positional launches.
/// # Errors
/// Returns a spawn error for missing npm inputs or launch-directory I/O errors.
pub fn prepare_npx_package(opts: &SpawnOptions, script: &str) -> AcpResult<PreparedProvider> {
    let Some(package) = opts.npx_fallback_package.filter(|_| opts.via_npx()) else {
        return Err(AcpError::Spawn("package preparation requires npx".into()));
    };
    let dir =
        NpxLaunchDir::create(opts.npx_launch_root).map_err(|e| AcpError::Spawn(e.to_string()))?;
    let script_path = dir.path().join("prepare.cjs");
    std::fs::write(&script_path, script).map_err(|e| AcpError::Spawn(e.to_string()))?;
    let args = vec![
        NPX_NO_WORKSPACES_ARG.into(),
        "--yes".into(),
        "--ignore-scripts".into(),
        // npx-launch-flags: allow — preparation skips install scripts on purpose, so it cannot reuse NPM_INSTALL_ARGS
        "--include=optional".into(),
        format!("--package={package}"),
        "--".into(),
        "node".into(),
        script_path.to_string_lossy().into_owned(),
    ];
    let priority = AgentPriority::from_env();
    let mut command = build_command_in(
        opts,
        captured_credential_env(),
        priority,
        Some(dir.path()),
        Some(args),
        None,
    );
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    Ok(PreparedProvider {
        command,
        npx_launch_dir: Some(dir),
        agent_tmp_dir: None,
        priority,
    })
}

/// Prepare and spawn a provider.
/// # Errors
/// Returns launch-directory, process, or stdio setup failures.
pub fn spawn_provider(opts: &SpawnOptions, hooks: ConnectionHooks) -> AcpResult<SpawnedAgent> {
    spawn_prepared_provider(opts, prepare_provider(opts)?, hooks)
}

/// Spawn a previously validated launch without rebuilding its environment.
/// # Errors
/// Returns process/stdio setup failures, like `spawn_provider`.
pub fn spawn_prepared_provider(
    opts: &SpawnOptions,
    prepared: PreparedProvider,
    hooks: ConnectionHooks,
) -> AcpResult<SpawnedAgent> {
    let PreparedProvider {
        command: mut cmd,
        npx_launch_dir,
        agent_tmp_dir,
        priority,
    } = prepared;
    let (launch, target) = opts.launch_target();
    let command_name = target.to_string_lossy().into_owned();
    let launch_cwd = npx_launch_dir.as_ref().map(NpxLaunchDir::path);
    let process_cwd = process_cwd(opts, launch_cwd);
    // The agent's memory box (intent-hq/intent#9809). Pinned: the registry
    // owns it until the agent's processes exit, so its OOM kills are logged
    // however the caller stores the child.
    let leaf = intent_core::workload::Workload::new(
        intent_core::workload::WorkloadKind::Agent,
        format!("agent {}", opts.agent_tmp_key.unwrap_or(&command_name)),
    )
    .apply_tokio(&mut cmd);
    let mut child = cmd.spawn().map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            classify_not_found(
                opts,
                launch,
                target,
                &command_name,
                process_cwd.as_deref(),
                &e,
            )
        } else {
            AcpError::Spawn(format!("{command_name}: {e}"))
        }
    })?;
    priority.warn_on_shortfall(child.id(), &command_name);
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| AcpError::Spawn("child stdin not piped".to_string()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| AcpError::Spawn("child stdout not piped".to_string()))?;
    let stderr = child
        .stderr
        .take()
        .map(|s| Box::new(s) as Box<dyn AsyncRead + Unpin + Send>);
    let connection = Connection::new(stdin, stdout, stderr, hooks);
    if let Some(leaf) = &leaf {
        leaf.pin();
    }
    Ok(SpawnedAgent {
        child,
        connection,
        npx_launch_dir,
        agent_tmp_dir,
        leaf,
    })
}

/// Attribute a spawn `ENOENT`. The kernel returns `ENOENT` for more than a
/// missing program — a missing `cwd` and a script whose shebang interpreter is
/// absent surface identically — so [`AcpError::ProviderNotFound`] is reserved
/// for the case where the program is established to be missing: a resolved
/// path (or a bare command containing a path separator) that does not exist,
/// or a bare command that no directory of the child's `PATH` (the same
/// [`enhanced_path`] `build_command` sets) contains. Every other `ENOENT`
/// stays an [`AcpError::Spawn`] carrying the original error plus the
/// established fact (missing working directory, or "program exists").
/// `process_cwd` is the directory the child was actually started in (the
/// neutral npx launch dir for an npx launch, else `opts.cwd`).
pub(crate) fn classify_not_found(
    opts: &SpawnOptions,
    launch: LaunchMode,
    target: &std::ffi::OsStr,
    command_name: &str,
    process_cwd: Option<&Path>,
    e: &std::io::Error,
) -> AcpError {
    let child_path = child_path(opts);
    classify_not_found_with_path(
        launch,
        target,
        command_name,
        process_cwd,
        e,
        child_path.as_ref(),
    )
}

/// [`classify_not_found`] with the child's `PATH` injected (test seam — avoids
/// mutating the process-global `PATH` in parallel tests).
pub(crate) fn classify_not_found_with_path(
    launch: LaunchMode,
    target: &std::ffi::OsStr,
    command_name: &str,
    process_cwd: Option<&Path>,
    e: &std::io::Error,
    child_path: &std::ffi::OsStr,
) -> AcpError {
    if let Some(cwd) = process_cwd.filter(|cwd| !cwd.is_dir()) {
        return AcpError::Spawn(format!(
            "{command_name}: {e} (working directory `{}` does not exist)",
            cwd.display()
        ));
    }
    let program = Path::new(target);
    // The exec happens after the chdir, so a relative program path — and a
    // relative `PATH` entry — resolves against the child's working directory.
    let in_child_cwd = |p: &Path| match process_cwd {
        Some(cwd) if p.is_relative() => cwd.join(p).exists(),
        _ => p.exists(),
    };
    let program_exists = if launch != LaunchMode::BareCommand || program.components().count() > 1 {
        in_child_cwd(program)
    } else {
        std::env::split_paths(child_path).any(|dir| in_child_cwd(&dir.join(program)))
    };
    if program_exists {
        AcpError::Spawn(format!(
            "{command_name}: {e} (the program exists; ENOENT from a missing shebang \
             interpreter or dynamic loader)"
        ))
    } else {
        AcpError::ProviderNotFound {
            command: command_name.to_string(),
            launch,
        }
    }
}

#[cfg(test)]
mod build_args_tests {
    use super::*;

    #[test]
    fn build_args_codex_npx_uses_pinned_package_without_ignored_config_flags() {
        let codex = intent_providers::find_provider("codex").unwrap();
        let npx = Path::new("/usr/local/bin/npx");
        for model in [
            None,
            Some(""),
            Some("default"),
            Some("gpt-5.3-codex"),
            Some("gpt-5.3-codex/high"),
        ] {
            for effort in [None, Some(""), Some("xhigh")] {
                let mut opts = SpawnOptions::new(codex);
                opts.npx_fallback_binary = Some(npx);
                opts.npx_fallback_package = codex.npx_only_package;
                opts.model = model;
                opts.reasoning_effort = effort;
                assert_eq!(
                    build_args(&opts),
                    npx_run_args(intent_providers::CODEX_ACP_NPX_PACKAGE),
                    "model={model:?}, effort={effort:?}"
                );
            }
        }
    }

    #[test]
    fn build_args_keeps_codex_policy_out_of_other_providers() {
        for provider in intent_providers::ACP_PROVIDERS {
            if provider.id == "codex" {
                continue;
            }
            let args = build_args(&SpawnOptions::new(provider));
            assert!(
                !args.iter().any(|arg| arg.contains("agents.enabled")),
                "{} must not receive Codex config: {args:?}",
                provider.id
            );
        }
    }

    #[test]
    fn build_args_propagates_tools_to_remove_for_auggie() {
        let auggie = intent_providers::find_provider("auggie").unwrap();
        let mut opts = SpawnOptions::new(auggie);
        opts.tools_to_remove = vec!["str-replace-editor", "sub-agent-explore"];
        let args = build_args(&opts);
        assert!(args
            .windows(2)
            .any(|w| w == ["--remove-tool", "str-replace-editor"]));
        assert!(args
            .windows(2)
            .any(|w| w == ["--remove-tool", "sub-agent-explore"]));
    }

    #[test]
    fn build_args_passes_gemini_dir_for_antigravity_api_key_profile() {
        let home = tempfile::tempdir().unwrap();
        let antigravity = intent_providers::find_provider("antigravity").unwrap();
        let profile = ProfileEnv::new(
            "antigravity@p1",
            "f1",
            vec![("GEMINI_API_KEY".into(), Some("AIzaTest123".into()))],
        )
        .with_api_key_home(Some(home.path()));
        let expected_dir = profile.antigravity_gemini_dir().unwrap().to_owned();
        let mut opts = SpawnOptions::new(antigravity);
        opts.profile_env = Some(&profile);
        let args = build_args(&opts);
        assert_eq!(args, vec!["acp", "--gemini-dir", expected_dir.as_str()]);

        let plain = build_args(&SpawnOptions::new(antigravity));
        assert_eq!(plain, vec!["acp"]);
    }

    #[test]
    fn build_args_ignores_reasoning_effort_for_non_codex_providers() {
        let auggie = intent_providers::find_provider("auggie").unwrap();
        let mut opts = SpawnOptions::new(auggie);
        opts.reasoning_effort = Some("high");
        let args = build_args(&opts);
        assert!(
            !args.iter().any(|a| a.contains("model_reasoning_effort")),
            "non-codex spawn args unexpectedly carry effort config: {args:?}"
        );
    }

    #[test]
    fn build_args_propagates_tools_to_remove_for_droid() {
        // droid takes a single comma-joined denylist flag.
        let droid = intent_providers::find_provider("droid").unwrap();
        let mut opts = SpawnOptions::new(droid);
        opts.tools_to_remove = vec!["Edit", "Create", "ApplyPatch", "Task"];
        let args = build_args(&opts);
        assert!(
            args.windows(2)
                .any(|w| w == ["--disabled-tools", "Edit,Create,ApplyPatch,Task"]),
            "droid spawn args missing comma-joined denylist: {args:?}"
        );
    }

    #[test]
    fn build_args_omits_remove_tool_flags_for_non_supporting_providers() {
        // claude-code / codex etc. don't advertise a spawn-time tool-removal
        // flag; the spawn layer must not leak an unknown flag to them. grok
        // is in this set: its `--disallowed-tools` flag is headless-only and
        // clap-rejected on `agent stdio`, so the registry leaves it unset.
        for id in [
            "claude-code",
            "codex",
            "cortex",
            "grok",
            "opencode",
            "pi",
            "mock",
        ] {
            let provider = intent_providers::find_provider(id).unwrap();
            let mut opts = SpawnOptions::new(provider);
            opts.tools_to_remove = vec!["str-replace-editor"];
            let args = build_args(&opts);
            assert!(
                !args.iter().any(|a| a == "--remove-tool"
                    || a == "--disallowed-tools"
                    || a == "--disabled-tools"),
                "{id} spawn args unexpectedly include a tool-removal flag: {args:?}"
            );
        }
    }
}

#[cfg(all(test, unix))]
mod kill_tests {
    use super::*;
    use std::time::Duration;

    /// `SpawnedAgent::kill` must terminate the WHOLE process group: a `sh`
    /// child that forks a `sleep 30` grandchild (writing its pid to a file)
    /// leaves no survivor after `kill()` — a direct-child-only kill would
    /// orphan it (the grandchild is reaped by init once killed).
    #[tokio::test]
    async fn kill_reaps_grandchildren_via_process_group() {
        let pidfile =
            std::env::temp_dir().join(format!("intent-acp-groupkill-{}.pid", uuid::Uuid::new_v4()));
        let base = *intent_providers::find_provider("auggie").unwrap();
        let provider = intent_providers::ProviderConfig {
            command: "sh",
            base_args: &["-c", r#"sleep 30 & echo $! > "$INTENT_TEST_PIDFILE"; wait"#],
            model_flag: None,
            rules_flag: None,
            mcp_config_flag: None,
            quiet_flag: None,
            supports_mcp_config: false,
            supports_rules_file: false,
            ..base
        };
        let mut opts = SpawnOptions::new(&provider);
        opts.extra_env.insert(
            "INTENT_TEST_PIDFILE".to_string(),
            pidfile.display().to_string(),
        );
        let mut agent = spawn_provider(&opts, ConnectionHooks::default()).expect("spawn sh child");

        let mut grandchild_pid = None;
        for _ in 0..100 {
            if let Ok(s) = tokio::fs::read_to_string(&pidfile).await {
                if let Ok(pid) = s.trim().parse::<i32>() {
                    grandchild_pid = Some(pid);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let grandchild_pid = grandchild_pid.expect("grandchild pid written");

        agent.kill().await.expect("kill agent");
        tokio::fs::remove_file(&pidfile).await.ok();

        // The grandchild is not our direct child, so it lingers until init
        // reaps it; `kill(pid, 0)` returns ESRCH once the pid is gone.
        for _ in 0..100 {
            if nix::sys::signal::kill(nix::unistd::Pid::from_raw(grandchild_pid), None).is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("grandchild pid {grandchild_pid} still alive after group kill");
    }

    #[expect(clippy::similar_names)] // pid/pgid are the POSIX terms; preset/present name distinct env sets
    /// Regression for the killpg-escape vector: an MCP-server-style grandchild
    /// that moves into its OWN process group survives the group SIGKILL in
    /// `kill()` (observed live: codex-acp's auggie ran with pgid == its own
    /// pid); the descendant sweep must still reap it. The grandchild escapes
    /// the group via `set -m` job control (background jobs become their own
    /// group leaders).
    #[tokio::test]
    async fn kill_sweeps_grandchild_in_foreign_process_group() {
        use nix::unistd::{getpgid, Pid};

        let pidfile =
            std::env::temp_dir().join(format!("intent-acp-sweep-{}.pid", uuid::Uuid::new_v4()));
        let base = *intent_providers::find_provider("auggie").unwrap();
        let provider = intent_providers::ProviderConfig {
            command: "bash",
            base_args: &[
                "-c",
                r#"set -m; sleep 300 & echo $! > "$INTENT_TEST_PIDFILE"; wait"#,
            ],
            model_flag: None,
            rules_flag: None,
            mcp_config_flag: None,
            quiet_flag: None,
            supports_mcp_config: false,
            supports_rules_file: false,
            ..base
        };
        let mut opts = SpawnOptions::new(&provider);
        opts.extra_env.insert(
            "INTENT_TEST_PIDFILE".to_string(),
            pidfile.display().to_string(),
        );
        let mut agent =
            spawn_provider(&opts, ConnectionHooks::default()).expect("spawn bash child");

        let mut grandchild_pid = None;
        for _ in 0..250 {
            if let Ok(s) = tokio::fs::read_to_string(&pidfile).await {
                if let Ok(pid) = s.trim().parse::<i32>() {
                    grandchild_pid = Some(pid);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let grandchild_pid = grandchild_pid.expect("grandchild pid written");

        // Prove the grandchild actually escaped the child's process group —
        // otherwise killpg would reach it and the test would be vacuous.
        let child_pid = agent.child_mut().id().expect("child pid");
        let child_pgid = getpgid(Some(Pid::from_raw(child_pid.cast_signed()))).expect("child pgid");
        let grandchild_pgid =
            getpgid(Some(Pid::from_raw(grandchild_pid))).expect("grandchild pgid");
        assert_ne!(
            grandchild_pgid, child_pgid,
            "grandchild must be in a foreign process group for this regression test"
        );

        // Distinct failure signal for the snapshot path: if `ps` stalls past
        // its budget on a loaded runner the snapshot comes back empty and the
        // sweep silently no-ops — fail here, not at the terminal panic below.
        let snapshot = crate::descendant_sweep::descendant_pids(child_pid).await;
        assert!(
            snapshot.contains(&grandchild_pid),
            "descendant snapshot {snapshot:?} must include grandchild {grandchild_pid} \
             (empty/partial snapshot ⇒ `ps` walk failed, not the sweep)"
        );

        agent.kill().await.expect("kill agent");
        tokio::fs::remove_file(&pidfile).await.ok();

        // `kill(pid, 0)` returns ESRCH once the pid is gone (the grandchild
        // is not our direct child, so init reaps it after the sweep's kill).
        for _ in 0..100 {
            if nix::sys::signal::kill(nix::unistd::Pid::from_raw(grandchild_pid), None).is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("grandchild pid {grandchild_pid} still alive after kill() sweep");
    }
}

#[cfg(test)]
mod build_command_tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn build_command_uses_bare_command_when_provider_binary_is_none() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let opts = SpawnOptions::new(provider);
        let cmd = build_command(&opts);
        let program = cmd.as_std().get_program();
        assert_eq!(program, "auggie");
    }

    #[test]
    fn build_command_uses_absolute_path_when_provider_binary_is_set() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let resolved_path = PathBuf::from("/usr/local/bin/auggie");
        opts.provider_binary = Some(&resolved_path);
        let cmd = build_command(&opts);
        let program = cmd.as_std().get_program();
        assert_eq!(program, resolved_path.as_os_str());
    }

    #[test]
    fn build_command_enriches_path_with_provider_binary_parent() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let resolved_path = PathBuf::from("/custom/dir/auggie");
        opts.provider_binary = Some(&resolved_path);
        let cmd = build_command(&opts);
        let env_path = cmd.as_std().get_envs().find(|(k, _)| *k == "PATH");
        assert!(env_path.is_some());
        let path_value = env_path.unwrap().1.unwrap().to_string_lossy();
        // The parent dir should be first in the PATH
        let parent_dir = resolved_path.parent().unwrap().display().to_string();
        let sep = if cfg!(windows) { ";" } else { ":" };
        let expected_prefix = format!("{parent_dir}{sep}");
        assert!(
            path_value.starts_with(&expected_prefix),
            "PATH should start with {expected_prefix}, got: {path_value}"
        );
    }

    #[test]
    fn build_command_merges_env_mcp_config_into_opencode_config_content() {
        let provider = intent_providers::find_provider("opencode").unwrap();
        let mut opts = SpawnOptions::new(provider);
        opts.model = Some("claude-sonnet-4");
        let mcp_json = r#"{"workspace-mcp":{"type":"local","command":["intentd","mcp-bridge","--connect","127.0.0.1:9999"],"enabled":true,"environment":{}}}"#;
        opts.env_mcp_config = Some(mcp_json);
        let cmd = build_command(&opts);
        let content = cmd
            .as_std()
            .get_envs()
            .find(|(k, _)| *k == "OPENCODE_CONFIG_CONTENT")
            .and_then(|(_, v)| v)
            .expect("OPENCODE_CONFIG_CONTENT must be set")
            .to_string_lossy()
            .into_owned();
        let parsed: serde_json::Value =
            serde_json::from_str(&content).expect("OPENCODE_CONFIG_CONTENT must be valid JSON");
        assert_eq!(parsed["permission"]["task"], "deny");
        assert_eq!(parsed["model"], "claude-sonnet-4");
        assert_eq!(
            parsed["mcp"]["workspace-mcp"]["command"][1], "mcp-bridge",
            "bridge server must ride in the mcp block"
        );
    }

    #[test]
    fn build_command_uses_npx_when_no_provider_binary() {
        let provider = intent_providers::find_provider("claude-code").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = Some(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE);
        let cmd = build_command(&opts);
        let program = cmd.as_std().get_program();
        assert_eq!(program, npx_path.as_os_str());
    }

    #[test]
    fn claude_code_npx_spawn_argv_is_pinned() {
        // The exact spawn argv for claude-code: `<npx> <npx_run_args>` — no
        // other args (claude-code has no base args).
        let provider = intent_providers::find_provider("claude-code").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = provider.npx_only_package;
        let cmd = build_command(&opts);
        assert_eq!(cmd.as_std().get_program(), npx_path.as_os_str());
        let args = build_args(&opts);
        // The package itself is the registry golden's fact.
        assert_eq!(args, npx_run_args(provider.npx_only_package.unwrap()));
    }

    #[test]
    fn claude_code_override_binary_spawns_directly_without_npx() {
        // monorepo#4352: a validated `providers.paths["claude-code"]` override
        // arrives as `provider_binary` with the npx fields unset — the argv is
        // the override alone, no `npx -y <pinned>`.
        let provider = intent_providers::find_provider("claude-code").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let adapter = PathBuf::from(
            "/opt/lib/node_modules/@agentclientprotocol/claude-agent-acp/dist/index.js",
        );
        opts.provider_binary = Some(&adapter);
        let cmd = build_command(&opts);
        assert_eq!(cmd.as_std().get_program(), adapter.as_os_str());
        assert!(!opts.via_npx());
        let args = build_args(&opts);
        assert!(
            args.is_empty(),
            "no npx args on the override path: {args:?}"
        );
    }

    #[test]
    fn build_command_prefers_claude_override_over_npx() {
        let provider = intent_providers::find_provider("claude-code").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let adapter = Path::new("/custom/claude-agent-acp");
        opts.provider_binary = Some(adapter);
        opts.npx_fallback_binary = Some(Path::new("/usr/local/bin/npx"));
        opts.npx_fallback_package = provider.npx_only_package;
        let cmd = build_command(&opts);
        assert_eq!(cmd.as_std().get_program(), adapter.as_os_str());
        assert!(!build_args(&opts).contains(&"-y".to_string()));
    }

    /// intent-hq/intent#5738: an npx launch (npx-only provider or npx
    /// fallback) must NOT start in the workspace — npm reads the package
    /// configuration of its cwd, so a Bun/pnpm workspace with `catalog:`
    /// specifiers breaks `npx -y <adapter>` before the adapter starts. The
    /// workspace stays the ACP session cwd (passed separately by the agent
    /// manager), never the npx process cwd.
    #[test]
    fn build_command_does_not_start_npx_launches_in_the_workspace() {
        let workspace = PathBuf::from("/repos/bun workspace");
        let npx_path = PathBuf::from("/usr/local/bin/npx");

        // npx-only provider (claude-code).
        let claude = intent_providers::find_provider("claude-code").unwrap();
        let mut opts = SpawnOptions::new(claude);
        opts.cwd = Some(&workspace);
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = claude.npx_only_package;
        assert!(opts.via_npx());
        let cmd = build_command(&opts);
        assert_ne!(
            cmd.as_std().get_current_dir(),
            Some(workspace.as_path()),
            "npx-only launch must not run npx inside the workspace"
        );

        // pinned npx Codex adapter.
        let codex = intent_providers::find_provider("codex").unwrap();
        let mut opts = SpawnOptions::new(codex);
        opts.cwd = Some(&workspace);
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = codex.npx_only_package;
        assert!(opts.via_npx());
        let cmd = build_command(&opts);
        assert_ne!(
            cmd.as_std().get_current_dir(),
            Some(workspace.as_path()),
            "npx fallback launch must not run npx inside the workspace"
        );
    }

    /// The counterpart of the test above: resolved binaries (discovered or
    /// `providers.paths` overrides) and bare commands keep the workspace as
    /// their process cwd — only the npx tier is isolated.
    #[test]
    fn build_command_keeps_workspace_cwd_for_resolved_binaries_and_bare_commands() {
        let workspace = PathBuf::from("/repos/bun workspace");
        let npx_path = PathBuf::from("/usr/local/bin/npx");

        let droid = intent_providers::find_provider("droid").unwrap();
        let resolved = PathBuf::from("/custom/droid");
        let mut opts = SpawnOptions::new(droid);
        opts.cwd = Some(&workspace);
        opts.provider_binary = Some(&resolved);
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = droid.fallback_npx_package;
        assert!(!opts.via_npx());
        let cmd = build_command(&opts);
        assert_eq!(cmd.as_std().get_current_dir(), Some(workspace.as_path()));

        let claude = intent_providers::find_provider("claude-code").unwrap();
        let adapter = PathBuf::from("/opt/claude-agent-acp/dist/index.js");
        let mut opts = SpawnOptions::new(claude);
        opts.cwd = Some(&workspace);
        opts.provider_binary = Some(&adapter);
        assert!(!opts.via_npx());
        let cmd = build_command(&opts);
        assert_eq!(cmd.as_std().get_current_dir(), Some(workspace.as_path()));

        let auggie = intent_providers::find_provider("auggie").unwrap();
        let mut opts = SpawnOptions::new(auggie);
        opts.cwd = Some(&workspace);
        assert_eq!(opts.launch_target().0, LaunchMode::BareCommand);
        let cmd = build_command(&opts);
        assert_eq!(cmd.as_std().get_current_dir(), Some(workspace.as_path()));
    }

    #[test]
    fn build_command_enriches_path_with_npx_parent_when_spawning_via_npx() {
        let provider = intent_providers::find_provider("claude-code").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let npx_path = PathBuf::from("/custom/node/bin/npx");
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = Some(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE);
        let cmd = build_command(&opts);
        let env_path = cmd.as_std().get_envs().find(|(k, _)| *k == "PATH");
        assert!(env_path.is_some());
        let path_value = env_path.unwrap().1.unwrap().to_string_lossy();
        let parent_dir = npx_path.parent().unwrap().display().to_string();
        let sep = if cfg!(windows) { ";" } else { ":" };
        let expected_prefix = format!("{parent_dir}{sep}");
        assert!(
            path_value.starts_with(&expected_prefix),
            "PATH should start with {expected_prefix} so npx can find node, got: {path_value}"
        );
    }

    /// The npx tier needs both an npx binary and a package: with npx alone the
    /// bare command runs. Which providers carry a package is the registry
    /// golden's fact (intent-providers `provider_registry_golden`).
    #[test]
    fn npx_binary_without_a_package_runs_the_bare_command() {
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        let provider = intent_providers::find_provider("cursor").unwrap();
        let mut opts = SpawnOptions::new(provider);
        opts.npx_fallback_binary = Some(&npx_path);
        assert!(!opts.via_npx());
        assert_eq!(opts.launch_target().0, LaunchMode::BareCommand);
        assert_eq!(
            build_command(&opts).as_std().get_program(),
            provider.command
        );

        opts.npx_fallback_package = Some("example-acp@1.2.3");
        assert!(opts.via_npx());
        assert_eq!(opts.launch_target().0, LaunchMode::NpxFallback);
        assert_eq!(
            build_command(&opts).as_std().get_program(),
            npx_path.as_os_str()
        );
        let args = build_args(&opts);
        assert!(
            args.windows(2).any(|w| w == ["-y", "example-acp@1.2.3"]),
            "{args:?}"
        );
    }

    /// Whether `cmd` explicitly removes `key` from the child's inherited env
    /// (`get_envs()` yields `(key, None)` for `env_remove` entries).
    fn env_removed(cmd: &Command, key: &str) -> bool {
        cmd.as_std()
            .get_envs()
            .any(|(k, v)| k == key && v.is_none())
    }

    /// The explicitly-set value of `key` on `cmd`, if any.
    fn env_value(cmd: &Command, key: &str) -> Option<String> {
        cmd.as_std()
            .get_envs()
            .find(|(k, _)| *k == key)
            .and_then(|(_, v)| v)
            .map(|v| v.to_string_lossy().into_owned())
    }

    /// Claude Code's remote launch env is the remote node's to apply: a
    /// local spawn keeps its background tasks.
    #[test]
    fn build_command_leaves_remote_launch_env_to_the_remote_node() {
        let provider = intent_providers::find_provider("claude-code").unwrap();
        assert!(!provider.remote_launch_env.is_empty());
        let npx = Path::new("/usr/local/bin/npx");
        let mut opts = SpawnOptions::new(provider);
        opts.npx_fallback_binary = Some(npx);
        opts.npx_fallback_package = provider.npx_only_package;
        let cmd = build_command(&opts);
        for (key, _) in provider.remote_launch_env {
            assert_eq!(env_value(&cmd, key), None, "{key} set on a local spawn");
        }
    }

    #[test]
    fn build_command_scrubs_launchd_xpc_flags() {
        let provider = intent_providers::find_provider("claude-code").unwrap();
        let mut captured = BTreeMap::new();
        captured.insert(LAUNCHD_XPC_FLAGS_ENV.to_string(), "0x2".to_string());

        let mut npx_opts = SpawnOptions::new(provider);
        npx_opts
            .extra_env
            .insert(LAUNCHD_XPC_FLAGS_ENV.to_string(), "0x2".to_string());
        npx_opts.npx_fallback_binary = Some(Path::new("/usr/local/bin/npx"));
        npx_opts.npx_fallback_package = Some(intent_providers::CLAUDE_AGENT_ACP_NPX_PACKAGE);
        let npx_cmd = build_command_in(
            &npx_opts,
            &captured,
            AgentPriority::from_env(),
            None,
            None,
            None,
        );
        assert!(env_removed(&npx_cmd, LAUNCHD_XPC_FLAGS_ENV));

        let mut bin_opts = SpawnOptions::new(provider);
        bin_opts.provider_binary = Some(Path::new("/usr/local/bin/claude"));
        let bin_cmd = build_command_in(
            &bin_opts,
            &captured,
            AgentPriority::from_env(),
            None,
            None,
            None,
        );
        assert!(env_removed(&bin_cmd, LAUNCHD_XPC_FLAGS_ENV));
    }

    #[test]
    fn build_command_codex_initial_mode_default_and_extra_env_precedence() {
        let provider = intent_providers::find_provider("codex").unwrap();
        let npx = Path::new("/usr/local/bin/npx");
        let mut opts = SpawnOptions::new(provider);
        opts.npx_fallback_binary = Some(npx);
        opts.npx_fallback_package = provider.npx_only_package;
        let cmd = build_command(&opts);
        let expected = std::env::var_os("INITIAL_AGENT_MODE")
            .is_none()
            .then_some("agent-full-access");
        assert_eq!(env_value(&cmd, "INITIAL_AGENT_MODE").as_deref(), expected);
        assert!(!env_removed(&cmd, "INITIAL_AGENT_MODE"));
        for explicit in [
            "agent",
            "read-only",
            "agent-full-access",
            "",
            "invalid-mode",
        ] {
            opts.extra_env
                .insert("INITIAL_AGENT_MODE".to_string(), explicit.to_string());
            let cmd = build_command(&opts);
            assert_eq!(
                env_value(&cmd, "INITIAL_AGENT_MODE").as_deref(),
                Some(explicit)
            );
        }
    }

    /// Codex in full access never asks, so any policy other than allow-all
    /// starts it in `workspace-write`, which asks before escalating. An
    /// explicit operator value still wins.
    #[test]
    fn build_command_codex_initial_mode_follows_permission_policy() {
        if std::env::var_os("INITIAL_AGENT_MODE").is_some() {
            return;
        }
        let provider = intent_providers::find_provider("codex").unwrap();
        let npx = Path::new("/usr/local/bin/npx");
        let mut opts = SpawnOptions::new(provider);
        opts.npx_fallback_binary = Some(npx);
        opts.npx_fallback_package = provider.npx_only_package;
        for (policy, expected) in [
            (None, "agent-full-access"),
            (Some(crate::PermissionPolicy::AllowAll), "agent-full-access"),
            (
                Some(crate::PermissionPolicy::Interactive),
                "workspace-write",
            ),
            (Some(crate::PermissionPolicy::AutoByRisk), "workspace-write"),
            (Some(crate::PermissionPolicy::DenyAll), "workspace-write"),
        ] {
            opts.permission_policy = policy;
            let cmd = build_command(&opts);
            assert_eq!(
                env_value(&cmd, "INITIAL_AGENT_MODE").as_deref(),
                Some(expected),
                "{policy:?}"
            );
        }
        opts.extra_env
            .insert("INITIAL_AGENT_MODE".to_string(), "agent-full-access".into());
        assert_eq!(
            env_value(&build_command(&opts), "INITIAL_AGENT_MODE").as_deref(),
            Some("agent-full-access")
        );

        let mock = intent_providers::find_provider("claude-code").unwrap();
        let mut other = SpawnOptions::new(mock);
        other.permission_policy = Some(crate::PermissionPolicy::Interactive);
        assert_eq!(
            env_value(&build_command(&other), "INITIAL_AGENT_MODE"),
            None
        );
    }

    #[test]
    fn build_command_applies_heap_cap_on_codex_npx() {
        // Codex always runs the pinned Node adapter, with the V8 heap cap.
        let provider = intent_providers::find_provider("codex").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = provider.npx_only_package;
        let cmd = build_command(&opts);
        let node_options = env_value(&cmd, "NODE_OPTIONS");
        if std::env::var("NODE_OPTIONS").is_ok_and(|v| v.contains("--max-old-space-size")) {
            // An inherited cap wins: injection is (correctly) skipped.
            assert!(
                node_options.is_none(),
                "inherited --max-old-space-size must suppress injection"
            );
        } else {
            let v = node_options.expect("pinned npx Codex spawn must set NODE_OPTIONS");
            assert!(
                v.contains("--max-old-space-size="),
                "NODE_OPTIONS must carry the heap cap, got: {v}"
            );
        }
    }

    #[test]
    fn build_command_threads_configured_heap_cap_into_node_options() {
        // `agents.acpNodeMaxOldSpaceMb` rides SpawnOptions into the injected
        // NODE_OPTIONS for a Node-runtime provider (intent-hq/intent#4330).
        // Skipped when the ambient env pins the cap itself (env var / inherited
        // NODE_OPTIONS), since both legitimately win over the setting.
        if std::env::var_os("INTENTD_ACP_NODE_MAX_OLD_SPACE_MB").is_some()
            || std::env::var("NODE_OPTIONS").is_ok_and(|v| v.contains("--max-old-space-size"))
        {
            return;
        }
        let provider = intent_providers::find_provider("mock").unwrap();
        let mut opts = SpawnOptions::new(provider);
        opts.node_max_old_space_mb = Some(4096);
        let cmd = build_command(&opts);
        let v = env_value(&cmd, "NODE_OPTIONS").expect("Node provider must set NODE_OPTIONS");
        assert!(
            v.contains("--max-old-space-size=4096"),
            "NODE_OPTIONS must carry the configured cap, got: {v}"
        );

        // Unset setting keeps the built-in default.
        let opts = SpawnOptions::new(provider);
        let cmd = build_command(&opts);
        let v = env_value(&cmd, "NODE_OPTIONS").expect("Node provider must set NODE_OPTIONS");
        assert!(
            v.contains("--max-old-space-size=8192"),
            "unset setting must fall back to the 8192 default, got: {v}"
        );
    }

    #[test]
    fn build_command_no_heap_cap_on_native_droid() {
        let provider = intent_providers::find_provider("droid").unwrap();
        let mut opts = SpawnOptions::new(provider);
        opts.provider_binary = Some(Path::new("/custom/droid"));
        assert!(env_value(&build_command(&opts), "NODE_OPTIONS").is_none());
    }

    #[test]
    fn installed_cli_regression_preserves_selected_codex_path() {
        let provider = intent_providers::find_provider("codex").unwrap();
        let mut opts = SpawnOptions::new(provider);
        opts.extra_env
            .insert("CODEX_PATH".into(), "/selected/codex".into());
        let cmd = build_command(&opts);
        assert_eq!(
            env_value(&cmd, "CODEX_PATH"),
            Some("/selected/codex".into())
        );
        assert_eq!(
            env_value(&cmd, "CODEX_CONFIG"),
            Some(CODEX_SUBAGENT_POLICY_CONFIG.into())
        );
    }

    #[test]
    fn build_command_sets_codex_subagent_policy_on_npx_spawn() {
        // The pinned npx adapter is daemon-managed: a stray CODEX_PATH /
        // CODEX_CONFIG in the daemon env must not redirect the adapter (#555).
        let provider = intent_providers::find_provider("codex").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = provider.npx_only_package;
        let cmd = build_command(&opts);
        assert!(
            !env_removed(&cmd, "CODEX_PATH"),
            "command assembly must preserve the selected installed runtime"
        );
        let config = env_value(&cmd, "CODEX_CONFIG")
            .expect("pinned npx Codex spawn must set daemon-owned CODEX_CONFIG");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&config).unwrap(),
            serde_json::json!({"agents": {"enabled": false}, "features": {"multi_agent": false, "multi_agent_v2": false}})
        );
    }

    #[test]
    fn build_command_leaves_codex_env_alone_for_other_npx_providers() {
        let provider = intent_providers::find_provider("claude-code").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = provider.npx_only_package;
        let cmd = build_command(&opts);
        let touched = cmd
            .as_std()
            .get_envs()
            .any(|(k, _)| k == "CODEX_PATH" || k == "CODEX_CONFIG");
        assert!(
            !touched,
            "non-codex npx spawns must not touch CODEX_PATH/CODEX_CONFIG"
        );
    }

    /// npm's env-config normalisation (`@npmcli/config` `loadEnv`): the
    /// `npm_config_` prefix is case-insensitive and `_` folds to `-`, so every
    /// spelling of the workspace selectors is recognised while the registry /
    /// auth / proxy / cache settings and non-npm keys are not.
    #[test]
    fn npm_workspace_selector_env_recognises_npm_case_and_separator_variants() {
        for key in [
            "npm_config_workspace",
            "NPM_CONFIG_WORKSPACE",
            "Npm_Config_Workspace",
            "npm_config_workspaces",
            "npm_config_include_workspace_root",
            "npm_config_include-workspace-root",
            "NPM_CONFIG_INCLUDE_WORKSPACE_ROOT",
        ] {
            assert!(is_npm_workspace_selector_env(key), "{key}");
        }
        for key in [
            "npm_config_registry",
            "npm_config_userconfig",
            "npm_config_cache",
            "npm_config_offline",
            "npm_config_proxy",
            "npm_config_//registry.npmjs.org/:_authToken",
            "npm_config_workspace_root",
            "npm_config_",
            "npm_config",
            "workspace",
            "NPM_WORKSPACE",
            "",
        ] {
            assert!(!is_npm_workspace_selector_env(key), "{key}");
        }
        let keys = npm_workspace_selector_env_keys(["NPM_CONFIG_WORKSPACE", "npm_config_registry"]);
        assert!(keys.contains("NPM_CONFIG_WORKSPACE"));
        assert!(!keys.contains("npm_config_registry"));
    }

    /// intent-hq/intent#5738: a workspace selector reaching the npx bootstrap
    /// from any env source — here the explicit `extra_env` merged last — is
    /// removed from the child env on both npx tiers (npx-only claude-code,
    /// codex), while unrelated npm settings merged alongside it stay.
    #[test]
    fn build_command_strips_npm_workspace_selectors_on_npx_spawns() {
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        let claude = intent_providers::find_provider("claude-code").unwrap();
        let codex = intent_providers::find_provider("codex").unwrap();
        for (provider, package) in [
            (claude, claude.npx_only_package),
            (codex, codex.npx_only_package),
        ] {
            let mut opts = SpawnOptions::new(provider);
            opts.npx_fallback_binary = Some(&npx_path);
            opts.npx_fallback_package = package;
            for (k, v) in [
                ("npm_config_workspace", "some-workspace"),
                ("NPM_CONFIG_WORKSPACE", "some-workspace"),
                ("npm_config_include_workspace_root", "true"),
                ("npm_config_registry", "https://registry.example.test/"),
                ("npm_config_proxy", "http://proxy.example.test:3128"),
            ] {
                opts.extra_env.insert(k.to_string(), v.to_string());
            }
            assert!(opts.via_npx());
            let cmd = build_command(&opts);
            for key in [
                "npm_config_workspace",
                "NPM_CONFIG_WORKSPACE",
                "npm_config_include_workspace_root",
            ] {
                assert!(
                    env_removed(&cmd, key),
                    "{}: {key} must be env_remove'd from the npx spawn",
                    provider.id
                );
            }
            assert_eq!(
                env_value(&cmd, "npm_config_registry").as_deref(),
                Some("https://registry.example.test/"),
                "{}: unrelated npm settings must survive",
                provider.id
            );
            assert_eq!(
                env_value(&cmd, "npm_config_proxy").as_deref(),
                Some("http://proxy.example.test:3128"),
                "{}: unrelated npm settings must survive",
                provider.id
            );
        }
    }

    /// Control: a resolved binary or bare command is not an npx bootstrap, so
    /// an explicit `npm_config_workspace` reaches it unchanged.
    #[test]
    fn build_command_keeps_npm_workspace_selectors_for_non_npx_spawns() {
        let droid = intent_providers::find_provider("droid").unwrap();
        let provider_binary = PathBuf::from("/custom/droid");
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        let mut resolved = SpawnOptions::new(droid);
        resolved.provider_binary = Some(&provider_binary);
        resolved.npx_fallback_binary = Some(&npx_path);
        resolved.npx_fallback_package = droid.fallback_npx_package;
        let auggie = intent_providers::find_provider("auggie").unwrap();
        let bare = SpawnOptions::new(auggie);
        for mut opts in [resolved, bare] {
            opts.extra_env.insert(
                "npm_config_workspace".to_string(),
                "some-workspace".to_string(),
            );
            assert!(!opts.via_npx());
            let cmd = build_command(&opts);
            assert_eq!(
                env_value(&cmd, "npm_config_workspace").as_deref(),
                Some("some-workspace"),
                "{}: non-npx spawns keep the selector",
                opts.provider.id
            );
            assert!(!env_removed(&cmd, "npm_config_workspace"));
        }
    }
}

#[cfg(test)]
mod captured_env_tests {
    use super::*;
    use std::path::PathBuf;

    /// The explicit env entry for `key` on `cmd`, if any (`None` also when the
    /// entry is an `env_remove` marker).
    fn env_value(cmd: &Command, key: &str) -> Option<String> {
        cmd.as_std()
            .get_envs()
            .find(|(k, _)| *k == key)
            .and_then(|(_, v)| v)
            .map(|v| v.to_string_lossy().into_owned())
    }

    /// A var name guaranteed absent from this process's env.
    fn absent_var_name() -> String {
        let name = format!(
            "INTENT_TEST_CAPTURED_{}",
            uuid::Uuid::new_v4().simple().to_string().to_uppercase()
        );
        assert!(std::env::var_os(&name).is_none());
        name
    }

    #[test]
    fn captured_var_gap_fills_when_absent_everywhere() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let opts = SpawnOptions::new(provider);
        let name = absent_var_name();
        let mut captured = BTreeMap::new();
        captured.insert(name.clone(), "captured-value".to_string());
        let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
        assert_eq!(env_value(&cmd, &name).as_deref(), Some("captured-value"));
    }

    #[expect(clippy::similar_names)] // pid/pgid are the POSIX terms; preset/present name distinct env sets
    #[test]
    fn captured_var_never_overrides_daemon_process_env() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let opts = SpawnOptions::new(provider);
        // Pick a var actually present in the daemon (test process) env that
        // the command does not already set explicitly (provider env / PATH).
        // Restricted to stable well-known names: scanning all of
        // `std::env::vars()` can race sibling tests that mutate process env
        // (e.g. session.rs's INTENTD_PROMPT_IDLE_TIMEOUT_MS guard).
        let baseline = build_command_with_captured_env(&opts, &BTreeMap::new(), DEFAULT_AGENT_NICE);
        let preset: std::collections::HashSet<String> = baseline
            .as_std()
            .get_envs()
            .map(|(k, _)| k.to_string_lossy().into_owned())
            .collect();
        let present = ["HOME", "USER", "TMPDIR", "SHELL", "PWD", "LOGNAME"]
            .into_iter()
            .find(|k| std::env::var_os(k).is_some() && !preset.contains(*k))
            .expect("process env has at least one stable var the command leaves alone")
            .to_string();
        let mut captured = BTreeMap::new();
        captured.insert(present.clone(), "captured-must-lose".to_string());
        let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
        assert!(
            !cmd.as_std()
                .get_envs()
                .any(|(k, _)| k.to_string_lossy() == present),
            "a var already in the daemon's process env must be inherited, not set from the capture"
        );
    }

    fn env_removed(cmd: &Command, key: &str) -> bool {
        cmd.as_std()
            .get_envs()
            .any(|(k, v)| k == key && v.is_none())
    }

    fn work_profile(extra: Vec<(String, Option<String>)>) -> crate::ProfileEnv {
        crate::ProfileEnv::new("codex@work", "fwork", extra)
    }

    #[test]
    fn profile_set_beats_conflicting_captured_credential() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let name = absent_var_name();
        let profile = work_profile(vec![(name.clone(), Some("work-value".into()))]);
        let mut opts = SpawnOptions::new(provider);
        opts.profile_env = Some(&profile);
        let captured = BTreeMap::from([(name.clone(), "personal-captured".to_string())]);
        let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
        assert_eq!(env_value(&cmd, &name).as_deref(), Some("work-value"));
    }

    #[test]
    fn codex_api_key_home_beats_a_captured_login_shell_codex_home() {
        let provider = intent_providers::find_provider("codex").unwrap();
        let home = tempfile::tempdir().unwrap();
        let profile = work_profile(vec![("CODEX_API_KEY".into(), Some("sk-work".into()))])
            .with_api_key_home(Some(home.path()));
        let mut opts = SpawnOptions::new(provider);
        opts.profile_env = Some(&profile);
        let captured = BTreeMap::from([("CODEX_HOME".to_string(), "/personal/.codex".to_string())]);
        let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
        let codex_home = env_value(&cmd, "CODEX_HOME").unwrap();
        assert!(
            std::path::Path::new(&codex_home)
                .starts_with(home.path().join(".intent/codex-api-key")),
            "{codex_home}"
        );
        assert_eq!(
            env_value(&cmd, "DEFAULT_AUTH_REQUEST").as_deref(),
            Some(crate::profile_env::CODEX_API_KEY_AUTH_REQUEST)
        );
    }

    #[test]
    fn profile_unset_removes_captured_and_inherited_credentials() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let captured_name = absent_var_name();
        // An unset is an explicit removal whether or not the daemon env
        // carries the variable.
        let inherited_name = "LOGNAME".to_string();
        let profile = work_profile(vec![
            (captured_name.clone(), None),
            (inherited_name.clone(), None),
        ]);
        let mut opts = SpawnOptions::new(provider);
        opts.profile_env = Some(&profile);
        let captured = BTreeMap::from([(captured_name.clone(), "captured".to_string())]);
        let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
        assert!(env_removed(&cmd, &captured_name));
        assert!(env_removed(&cmd, &inherited_name));
    }

    #[test]
    fn profile_never_overrides_intent_launch_wiring() {
        let provider = intent_providers::find_provider("codex").unwrap();
        let npx = Path::new("/usr/local/bin/npx");
        let profile = work_profile(vec![
            (
                "INTENT_SESSION_WIRING".into(),
                Some("profile-must-lose".into()),
            ),
            ("INTENT_UNSET_WIRING".into(), None),
            ("CODEX_CONFIG".into(), Some("profile-must-lose".into())),
            ("PATH".into(), Some("/profile/must/lose".into())),
            (
                "npm_config_workspace".into(),
                Some("profile-must-lose".into()),
            ),
        ]);
        let mut opts = SpawnOptions::new(provider);
        opts.npx_fallback_binary = Some(npx);
        opts.npx_fallback_package = provider.npx_only_package;
        opts.profile_env = Some(&profile);
        opts.extra_env
            .insert("INTENT_SESSION_WIRING".into(), "intent".into());
        opts.extra_env
            .insert("INTENT_UNSET_WIRING".into(), "intent".into());
        let cmd = build_command_with_captured_env(&opts, &BTreeMap::new(), DEFAULT_AGENT_NICE);
        assert_eq!(
            env_value(&cmd, "INTENT_SESSION_WIRING").as_deref(),
            Some("intent")
        );
        assert_eq!(
            env_value(&cmd, "INTENT_UNSET_WIRING").as_deref(),
            Some("intent")
        );
        assert_eq!(
            env_value(&cmd, "CODEX_CONFIG").as_deref(),
            Some(CODEX_SUBAGENT_POLICY_CONFIG)
        );
        assert_ne!(
            env_value(&cmd, "PATH").as_deref(),
            Some("/profile/must/lose")
        );
        assert!(env_removed(&cmd, "npm_config_workspace"));
    }

    #[test]
    fn two_profiles_build_independent_commands_without_touching_daemon_env() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let name = absent_var_name();
        let work = work_profile(vec![(name.clone(), Some("work".into()))]);
        let personal = crate::ProfileEnv::new(
            "codex@personal",
            "fp",
            vec![(name.clone(), Some("personal".into()))],
        );
        let mut work_opts = SpawnOptions::new(provider);
        work_opts.profile_env = Some(&work);
        let mut personal_opts = SpawnOptions::new(provider);
        personal_opts.profile_env = Some(&personal);
        let (a, b) = std::thread::scope(|s| {
            let a = s.spawn(|| build_command_with_captured_env(&work_opts, &BTreeMap::new(), 0));
            let b =
                s.spawn(|| build_command_with_captured_env(&personal_opts, &BTreeMap::new(), 0));
            (a.join().unwrap(), b.join().unwrap())
        });
        assert_eq!(env_value(&a, &name).as_deref(), Some("work"));
        assert_eq!(env_value(&b, &name).as_deref(), Some("personal"));
        assert!(std::env::var_os(&name).is_none());
    }

    #[test]
    fn provider_env_wins_over_captured() {
        // OPENCODE_CONFIG_CONTENT is both provider-built (opencode always
        // emits it) and on the capture allow-list (OPENCODE_ prefix) — the
        // provider-built value must win.
        let provider = intent_providers::find_provider("opencode").unwrap();
        let opts = SpawnOptions::new(provider);
        let mut captured = BTreeMap::new();
        captured.insert(
            "OPENCODE_CONFIG_CONTENT".to_string(),
            "captured-must-lose".to_string(),
        );
        let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
        let value = env_value(&cmd, "OPENCODE_CONFIG_CONTENT")
            .expect("opencode provider env sets OPENCODE_CONFIG_CONTENT");
        assert_ne!(value, "captured-must-lose");
        serde_json::from_str::<serde_json::Value>(&value)
            .expect("provider-built config must win and stay valid JSON");
    }

    #[test]
    fn extra_env_wins_over_captured() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let mut opts = SpawnOptions::new(provider);
        opts.extra_env
            .insert("ANTHROPIC_API_KEY".to_string(), "from-extra".to_string());
        let mut captured = BTreeMap::new();
        captured.insert(
            "ANTHROPIC_API_KEY".to_string(),
            "captured-must-lose".to_string(),
        );
        let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
        assert_eq!(
            env_value(&cmd, "ANTHROPIC_API_KEY").as_deref(),
            Some("from-extra")
        );
    }

    #[test]
    fn codex_subagent_policy_overrides_captured_and_extra_env_on_npx() {
        // The daemon policy runs after every env merge, replacing arbitrary
        // CODEX_CONFIG; installed runtime selection follows on the prepared launch.
        let provider = intent_providers::find_provider("codex").unwrap();
        let mut opts = SpawnOptions::new(provider);
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        opts.npx_fallback_binary = Some(&npx_path);
        opts.npx_fallback_package = provider.npx_only_package;
        let unrelated = absent_var_name();
        for source in ["captured", "extra", "both"] {
            let mut captured = BTreeMap::new();
            opts.extra_env.clear();
            for (key, value) in [
                ("CODEX_PATH", "/untrusted/codex"),
                (
                    "CODEX_CONFIG",
                    r#"{"agents":{"enabled":true},"features":{"multi_agent":true,"multi_agent_v2":true},"model":"untrusted"}"#,
                ),
                (unrelated.as_str(), "preserved"),
            ] {
                if source != "extra" {
                    captured.insert(key.to_string(), value.to_string());
                }
                if source != "captured" {
                    opts.extra_env.insert(key.to_string(), value.to_string());
                }
            }
            let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
            assert!(
                cmd.as_std()
                    .get_envs()
                    .any(|(k, v)| k == "CODEX_PATH" && v.is_some()),
                "runtime selection is finalized on the prepared launch for {source} env"
            );
            let config = env_value(&cmd, "CODEX_CONFIG")
                .expect("pinned adapter must set the daemon-owned subagent policy");
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&config).unwrap(),
                serde_json::json!({"agents": {"enabled": false}, "features": {"multi_agent": false, "multi_agent_v2": false}}),
                "policy must win over {source} env"
            );
            assert_eq!(env_value(&cmd, &unrelated).as_deref(), Some("preserved"));
        }
    }

    #[test]
    fn codex_policy_preserves_env_precedence_for_other_providers() {
        let binary = PathBuf::from("/custom/provider");
        let npx_path = PathBuf::from("/usr/local/bin/npx");
        for id in ["claude-code", "auggie", "opencode", "droid"] {
            let provider = intent_providers::find_provider(id).unwrap();
            let mut opts = SpawnOptions::new(provider);
            if id == "claude-code" {
                opts.npx_fallback_binary = Some(&npx_path);
                opts.npx_fallback_package = provider.npx_only_package;
            } else {
                opts.provider_binary = Some(&binary);
            }
            let captured = BTreeMap::from([
                ("CODEX_PATH".to_string(), "/captured/codex".to_string()),
                ("CODEX_CONFIG".to_string(), "captured-config".to_string()),
            ]);
            let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
            for (key, value) in &captured {
                if std::env::var_os(key).is_some() {
                    assert!(
                        !cmd.as_std().get_envs().any(|(k, _)| k == key.as_str()),
                        "{id} must inherit {key} when present in the daemon env"
                    );
                } else {
                    assert_eq!(env_value(&cmd, key).as_deref(), Some(value.as_str()));
                }
            }
            opts.extra_env = BTreeMap::from([
                ("CODEX_PATH".to_string(), "/extra/codex".to_string()),
                ("CODEX_CONFIG".to_string(), "extra-config".to_string()),
            ]);
            let cmd = build_command_with_captured_env(&opts, &captured, DEFAULT_AGENT_NICE);
            for (key, value) in &opts.extra_env {
                assert_eq!(env_value(&cmd, key).as_deref(), Some(value.as_str()));
            }
        }
    }
}

#[cfg(test)]
mod agent_nice_tests {
    use super::*;

    #[test]
    fn agent_nice_defaults_when_unset_or_blank() {
        assert_eq!(agent_nice_from(None), DEFAULT_AGENT_NICE);
        assert_eq!(agent_nice_from(Some("")), DEFAULT_AGENT_NICE);
        assert_eq!(agent_nice_from(Some("  ")), DEFAULT_AGENT_NICE);
    }

    #[test]
    fn agent_nice_zero_disables() {
        assert_eq!(agent_nice_from(Some("0")), 0);
    }

    #[test]
    fn agent_nice_honours_and_clamps_values() {
        assert_eq!(agent_nice_from(Some("7")), 7);
        assert_eq!(agent_nice_from(Some(" 12 ")), 12);
        assert_eq!(agent_nice_from(Some("19")), 19);
        assert_eq!(agent_nice_from(Some("40")), 19);
        assert_eq!(agent_nice_from(Some("-3")), 0);
        assert_eq!(agent_nice_from(Some("99999999999999")), 19);
    }

    #[test]
    fn agent_nice_unparseable_falls_back_to_default() {
        assert_eq!(agent_nice_from(Some("high")), DEFAULT_AGENT_NICE);
        assert_eq!(agent_nice_from(Some("5.5")), DEFAULT_AGENT_NICE);
    }
}

#[cfg(all(test, unix))]
mod reduced_priority_tests {
    use super::*;

    /// A provider whose child is `sh -c <script>` with no ACP flags (the
    /// args slice is leaked to satisfy the registry's `'static` lifetime).
    fn sh_provider(script: &'static str) -> intent_providers::ProviderConfig {
        let base = *intent_providers::find_provider("auggie").unwrap();
        intent_providers::ProviderConfig {
            command: "sh",
            base_args: Box::leak(vec!["-c", script].into_boxed_slice()),
            model_flag: None,
            rules_flag: None,
            mcp_config_flag: None,
            quiet_flag: None,
            supports_mcp_config: false,
            supports_rules_file: false,
            ..base
        }
    }

    /// The nice value of process `pid` (`0` = this test process), read with
    /// `getpriority` so the check needs no platform-specific `nice(1)`
    /// (macOS's prints nothing and exits 1 without a utility argument).
    fn nice_of(pid: u32) -> i32 {
        super::nice_of(pid as libc::id_t).unwrap_or_else(|errno| {
            panic!(
                "getpriority({pid}) failed: {}",
                std::io::Error::from_raw_os_error(errno)
            )
        })
    }

    /// This test process's own nice value.
    fn own_nice() -> i32 {
        nice_of(0)
    }

    /// Nice value a live child built with `increment` is running at, read
    /// from the parent. `spawn` returns after the exec, so the `pre_exec`
    /// `setpriority` has already taken effect.
    fn child_nice(increment: i32) -> i32 {
        let provider = sh_provider("exec sleep 30");
        let opts = SpawnOptions::new(&provider);
        let mut cmd = build_command_with_captured_env(&opts, &BTreeMap::new(), increment);
        let child = cmd.spawn().expect("spawn sleeper");
        let got = nice_of(child.id().expect("child pid"));
        drop(child);
        got
    }

    #[test]
    fn target_nice_is_parent_plus_increment_capped() {
        assert_eq!(target_nice(0, DEFAULT_AGENT_NICE), DEFAULT_AGENT_NICE);
        assert_eq!(target_nice(10, DEFAULT_AGENT_NICE), 15);
        assert_eq!(target_nice(-10, DEFAULT_AGENT_NICE), -5);
        assert_eq!(target_nice(15, DEFAULT_AGENT_NICE), MAX_NICE);
        assert_eq!(target_nice(19, DEFAULT_AGENT_NICE), MAX_NICE);
        assert_eq!(target_nice(3, 19), MAX_NICE);
        assert_eq!(target_nice(7, i32::MAX), MAX_NICE);
        // Never below the parent.
        assert_eq!(target_nice(7, 0), 7);
        assert_eq!(target_nice(7, -4), 7);
        // A parent past the portable cap (macOS PRIO_MAX is 20) stays put
        // rather than being pulled down to the cap.
        assert_eq!(target_nice(20, DEFAULT_AGENT_NICE), 20);
        assert_eq!(target_nice(20, 0), 20);
        assert_eq!(target_nice(i32::MAX, DEFAULT_AGENT_NICE), i32::MAX);
    }

    #[tokio::test]
    async fn child_starts_at_default_increment_over_parent() {
        let expected = target_nice(own_nice(), DEFAULT_AGENT_NICE);
        assert_eq!(child_nice(DEFAULT_AGENT_NICE), expected);
    }

    #[tokio::test]
    async fn child_starts_at_configured_increment_over_parent() {
        let expected = target_nice(own_nice(), 12);
        assert_eq!(child_nice(12), expected);
    }

    #[tokio::test]
    async fn nice_zero_leaves_child_at_daemon_priority() {
        assert_eq!(child_nice(0), own_nice());
    }

    /// Nice value [`child_of_niced_parent_is_niced_relative_to_it`] re-runs
    /// this test binary under, so the builder runs from a parent already
    /// niced above [`DEFAULT_AGENT_NICE`].
    const NICED_PARENT: i32 = 10;

    /// Driven only via [`child_of_niced_parent_is_niced_relative_to_it`]
    /// (hence `#[ignore]`): asserts this process is at nice ≥
    /// [`NICED_PARENT`] and its children land at `parent + increment`,
    /// capped at [`MAX_NICE`] — never back down at the absolute increment.
    #[tokio::test]
    #[ignore = "re-executed under nice(1) by child_of_niced_parent_is_niced_relative_to_it"]
    async fn niced_parent_inner() {
        let own = own_nice();
        assert!(
            own >= NICED_PARENT.min(MAX_NICE),
            "expected to run at nice >= {NICED_PARENT}, got {own}"
        );
        assert_eq!(
            child_nice(DEFAULT_AGENT_NICE),
            target_nice(own, DEFAULT_AGENT_NICE)
        );
        assert!(child_nice(DEFAULT_AGENT_NICE) > DEFAULT_AGENT_NICE);
        assert_eq!(child_nice(12), target_nice(own, 12));
        assert_eq!(child_nice(0), own);
    }

    #[test]
    fn child_of_niced_parent_is_niced_relative_to_it() {
        use std::os::unix::process::CommandExt;

        let exe = std::env::current_exe().expect("test binary path");
        // libtest names omit the crate segment of `module_path!()`.
        let (_, module) = module_path!().split_once("::").expect("crate::module path");
        // Set an absolute target nice (>= NICED_PARENT) rather than a relative
        // `nice -n` delta: CI runners can start with a negative nice (e.g. -10),
        // where `nice -n 10` lands at 0 instead of >= 10.
        let target = own_nice().max(NICED_PARENT.min(MAX_NICE));
        let mut cmd = std::process::Command::new(&exe);
        cmd.args([
            "--exact",
            &format!("{module}::niced_parent_inner"),
            "--ignored",
            "--nocapture",
        ]);
        // SAFETY: `setpriority` is a plain syscall wrapper with no locks or heap state.
        unsafe {
            cmd.pre_exec(move || {
                if libc::setpriority(libc::PRIO_PROCESS, 0, target) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let out = cmd
            .output()
            .expect("re-exec the test binary at target nice");
        assert!(
            out.status.success(),
            "niced re-run failed ({}):\nstdout:\n{}\nstderr:\n{}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout).contains("test result: ok. 1 passed"),
            "niced re-run did not run the inner test:\n{}",
            String::from_utf8_lossy(&out.stdout)
        );
    }

    #[tokio::test]
    async fn reduced_priority_shortfall_reports_only_when_child_is_not_niced() {
        let provider = sh_provider("exec sleep 30");
        let opts = SpawnOptions::new(&provider);
        let mut cmd = build_command_with_captured_env(&opts, &BTreeMap::new(), DEFAULT_AGENT_NICE);
        let child = cmd.spawn().expect("spawn sleeper");
        let pid = child.id().expect("child pid");

        assert_eq!(reduced_priority_shortfall(pid, 0), None);
        assert_eq!(reduced_priority_shortfall(pid, DEFAULT_AGENT_NICE), None);
        let own = own_nice();
        if target_nice(own, DEFAULT_AGENT_NICE) < target_nice(own, 19) {
            let shortfall =
                reduced_priority_shortfall(pid, 19).expect("child is below the +19 target");
            assert!(
                shortfall.contains(&format!(
                    "expected at least {} (daemon at {own})",
                    target_nice(own, 19)
                )),
                "{shortfall}"
            );
        }
        drop(child);
    }

    /// The production builder applies the configured IO demotion too: the
    /// child it spawns reports no IO shortfall against the env-derived
    /// [`AgentPriority`].
    #[tokio::test]
    async fn build_command_applies_the_configured_io_priority() {
        let provider = sh_provider("exec sleep 30");
        let opts = SpawnOptions::new(&provider);
        let mut cmd = build_command_with_captured_env(&opts, &BTreeMap::new(), DEFAULT_AGENT_NICE);
        let child = cmd.spawn().expect("spawn sleeper");
        let pid = child.id().expect("child pid");
        let priority = AgentPriority {
            nice_increment: DEFAULT_AGENT_NICE,
            io: crate::io_priority::agent_io_priority(),
        };
        assert_eq!(priority.shortfall(pid), None);
        #[cfg(target_os = "linux")]
        if priority.io != crate::io_priority::AgentIoPriority::Off {
            use crate::io_priority::linux;
            let own = linux::get_effective(0).expect("own ioprio");
            let got = linux::get_effective(i32::try_from(pid).unwrap()).expect("child ioprio");
            let expected = linux::target(own, priority.io).unwrap_or(own);
            assert!(
                linux::rank(got) >= linux::rank(own),
                "child never outranks the daemon"
            );
            assert!(
                linux::rank(got) >= linux::rank(expected),
                "child at {}, expected {}",
                linux::describe(got),
                linux::describe(expected)
            );
        }
        drop(child);
    }

    #[test]
    fn reduced_priority_shortfall_is_silent_for_a_gone_child() {
        // pid_max on Linux is at most 2^22; this pid cannot exist.
        assert_eq!(
            reduced_priority_shortfall(0x7fff_fff0, DEFAULT_AGENT_NICE),
            None
        );
    }
}

#[cfg(all(test, unix))]
mod agent_tmp_tests {
    //! Each launch gets its own `TMPDIR` / `TMP` / `TEMP` folder, so agents
    //! on one host never share a temp file name; the folder lives as long
    //! as the launch and is removed with it.

    use super::*;
    use std::time::Duration;

    fn env_value(cmd: &Command, key: &str) -> Option<String> {
        cmd.as_std()
            .get_envs()
            .find(|(k, _)| *k == key)
            .and_then(|(_, v)| v.map(|v| v.to_string_lossy().into_owned()))
    }

    fn tmp_root() -> (tempfile::TempDir, PathBuf) {
        let base = tempfile::Builder::new()
            .prefix("intent-acp-agent-tmp-")
            .tempdir()
            .expect("temp base");
        let root = base.path().join("root");
        intent_core::prepare_agent_tmp_root(&root).expect("prepare root");
        (base, root)
    }

    #[test]
    fn agent_tmp_dir_beats_caller_env_and_is_unset_without_a_root() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let (_base, root) = tmp_root();
        let mut opts = SpawnOptions::new(provider);
        opts.extra_env
            .insert("TMPDIR".to_string(), "/shared/tmp".to_string());
        let dir = AgentTempDir::create(&root).unwrap();
        let cmd = build_command_in(
            &opts,
            &BTreeMap::new(),
            AgentPriority::from_env(),
            None,
            None,
            Some(&dir),
        );
        for key in intent_core::AGENT_TMP_ENV_KEYS {
            assert_eq!(
                env_value(&cmd, key).as_deref(),
                Some(dir.path().to_str().unwrap()),
                "{key}"
            );
        }
        // Without a root the caller's value is left alone.
        let cmd = build_command_with_captured_env(&opts, &BTreeMap::new(), 0);
        assert_eq!(env_value(&cmd, "TMPDIR").as_deref(), Some("/shared/tmp"));
        assert_eq!(env_value(&cmd, "TEMP"), None);
    }

    /// A launch whose root cannot hold a folder still starts, inheriting the
    /// daemon's temp variables.
    #[test]
    fn missing_root_fails_soft() {
        let provider = intent_providers::find_provider("auggie").unwrap();
        let (base, _root) = tmp_root();
        let missing = base.path().join("missing");
        let mut opts = SpawnOptions::new(provider);
        opts.agent_tmp_root = Some(&missing);
        let prepared = prepare_provider(&opts).expect("launch still prepared");
        assert!(prepared.agent_tmp_dir.is_none());
        assert_eq!(env_value(&prepared.command, "TEMP"), None);
    }

    /// Two real launches report distinct private folders through the shell's
    /// `$TMPDIR` / `$TMP` / `$TEMP` and `mktemp`; each folder exists while its
    /// child runs and is gone once the launch is killed and dropped.
    #[tokio::test]
    async fn two_launches_get_distinct_tmp_dirs_removed_with_the_launch() {
        let base_provider = *intent_providers::find_provider("auggie").unwrap();
        let provider = intent_providers::ProviderConfig {
            command: "sh",
            base_args: &[
                "-c",
                r#"printf '%s\n%s\n%s\n%s\n' "$TMPDIR" "$TMP" "$TEMP" "$(mktemp)" > "$INTENT_TEST_OUT.part" && mv "$INTENT_TEST_OUT.part" "$INTENT_TEST_OUT"; exec sleep 30"#,
            ],
            model_flag: None,
            rules_flag: None,
            mcp_config_flag: None,
            quiet_flag: None,
            supports_mcp_config: false,
            supports_rules_file: false,
            ..base_provider
        };
        let (base, root) = tmp_root();
        let mut launches = Vec::new();
        for tag in ["one", "two"] {
            let out = base.path().join(format!("{tag}.out"));
            let mut opts = SpawnOptions::new(&provider);
            opts.agent_tmp_root = Some(&root);
            opts.extra_env
                .insert("INTENT_TEST_OUT".to_string(), out.display().to_string());
            let agent = spawn_provider(&opts, ConnectionHooks::default()).expect("spawn sh");
            launches.push((agent, out));
        }
        let mut dirs = Vec::new();
        for (_, out) in &launches {
            let mut report = None;
            for _ in 0..3000 {
                if let Ok(text) = std::fs::read_to_string(out) {
                    report = Some(text);
                    break;
                }
                // timing-guard: poll interval
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let report = report.expect("child reported its temp dir");
            let lines: Vec<&str> = report.lines().collect();
            assert_eq!(lines.len(), 4, "{report}");
            let dir = PathBuf::from(lines[0]);
            assert_eq!(lines[1], lines[0], "TMP matches TMPDIR");
            assert_eq!(lines[2], lines[0], "TEMP matches TMPDIR");
            assert_eq!(dir.parent(), Some(root.as_path()), "{report}");
            // macOS mktemp prefers _CS_DARWIN_USER_TEMP_DIR over TMPDIR (mktemp(1)).
            if !cfg!(target_os = "macos") {
                assert!(
                    Path::new(lines[3]).starts_with(&dir),
                    "mktemp honoured TMPDIR: {report}"
                );
            }
            assert!(dir.is_dir());
            dirs.push(dir);
        }
        assert_ne!(dirs[0], dirs[1], "each launch has its own temp dir");

        let (mut first, _) = launches.remove(0);
        first.kill().await.expect("kill first");
        drop(first);
        assert!(!dirs[0].exists(), "first launch's temp dir removed");
        assert!(dirs[1].is_dir(), "second launch's temp dir untouched");

        let (mut second, _) = launches.remove(0);
        second.kill().await.expect("kill second");
        drop(second);
        assert!(!dirs[1].exists(), "second launch's temp dir removed");
        assert!(root.is_dir());
    }
}
