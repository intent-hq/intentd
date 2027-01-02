//! Typed, strictly-parsed schema for `config.toml` — the daemon's non-secret
//! settings file (`<data_dir>/config.toml`, `INTENTD_CONFIG` override).
//!
//! The struct tree mirrors the dotted `settings.*` wire paths as nested TOML
//! tables with camelCase keys (`server.wsApi.enabled` ↔ `[server.wsApi]
//! enabled = …`). Every table carries `deny_unknown_fields`, so an unknown
//! key, a wrong type, an out-of-range number, or a bad enum value fails the
//! parse with an error naming the offending key precisely. This crate only
//! **returns** those errors — the composition root decides what a startup
//! parse failure means for the daemon.
//!
//! Deliberately excluded from this schema:
//! - **Secrets** (`mcp.servers`, `server.auth.token`, `sourceControl.github.
//!   token`, `linear.token`, `accounts.sentry.token`) — they
//!   live in `.secrets.json` ([`crate::FileSecretStore`]) and must never
//!   appear in `config.toml`.
//! - **Machine-state blobs** (`workspace.changeHistory`,
//!   `workspaceInitializer.state`, `hardwareConsole.state`,
//!   `providerSwitch.state`, `setupScriptBanner.state`, `repos.known`,
//!   `endUserRules`, `permissions.rules`, `userRules`, `workspaceRules`) —
//!   high-churn state that stays SQLite-backed.
//!
//! Keys that older daemons **used to** persist here but that have since moved
//! back to `SQLite` or been removed outright are listed in
//! [`LEGACY_SETTINGS_PATHS`]. A file containing one of them still parses (the
//! value is captured for a one-time boot import-or-discard-and-strip by the
//! composition root); any other unknown key remains a hard parse error.
//!
//! When the file is absent, [`SettingsFile::load_or_init`] writes a
//! fully-commented default file (every key with its default value plus its
//! catalog label/description) and returns [`SettingsFile::default`].

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::config::{
    ACP_NODE_MAX_OLD_SPACE_MB_MAX, ACP_NODE_MAX_OLD_SPACE_MB_MIN,
    DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS, DEFAULT_HOOKS_MAX_PER_AGENT,
    DEFAULT_IDLE_REAP_MINUTES, DEFAULT_IMAGE_RETENTION_TURNS, DEFAULT_MAX_CONCURRENT_ADAPTERS,
    DEFAULT_MAX_DELEGATION_DEPTH, DEFAULT_MAX_SUB_AGENTS, DEFAULT_MAX_TOP_LEVEL_AGENTS,
    DEFAULT_PR_CACHE_MAX_AGE_SECONDS, DEFAULT_PR_MONITORS_MAX_PER_AGENT,
    DEFAULT_PR_MONITOR_DEBOUNCE_SECONDS, DEFAULT_PR_MONITOR_HOURLY_REQUEST_BUDGET,
    DEFAULT_PR_MONITOR_POLL_SECONDS, DEFAULT_PR_MONITOR_QUOTA_SHARE_PERCENT,
    DEFAULT_REPORT_TO_PARENT_DEBOUNCE_SECONDS, DEFAULT_SERVER_MAX_OUTSTANDING_RPCS,
    DEFAULT_SHARING_MAX_CONNECTIONS_PER_GUEST, DEFAULT_SHARING_MAX_GUESTS_PER_WORKSPACE,
    DEFAULT_SHARING_MAX_GUEST_CONNECTIONS, DEFAULT_STREAM_RETENTION_HOURS,
    DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS, DEFAULT_TURN_COMPACT_CLAUDE_THRESHOLD_TOKENS,
    DEFAULT_TURN_COMPACT_CODEX_THRESHOLD_TOKENS, DEFAULT_UPDATES_CHECK_ON_IDLE,
    DEFAULT_UPDATES_IDLE_CHECK_INTERVAL_MINUTES, DEFAULT_UPDATES_IDLE_GRACE_SECONDS,
    DEFAULT_WAKE_RESUME_ENABLED, DEFAULT_WAKE_RESUME_THRESHOLD_SECONDS,
    DEFAULT_WORKSPACE_API_MAX_OUTPUT_CHARS, DEFAULT_WORKSPACE_API_TOON_OUTPUT,
    HISTORY_REPLAY_TOOL_CONTENT_CHARS_MAX, HISTORY_REPLAY_TOOL_CONTENT_CHARS_MIN,
    IMAGE_RETENTION_TURNS_MAX, MAX_CONCURRENT_ADAPTERS_LIMIT, MAX_DELEGATION_DEPTH_LIMIT,
    MAX_SHARING_MAX_GUESTS_PER_WORKSPACE, MIN_UPDATES_IDLE_CHECK_INTERVAL_MINUTES,
    MIN_UPDATES_IDLE_GRACE_SECONDS, TOOL_PAYLOAD_RETENTION_DAYS_MAX,
};
use crate::config::{
    CONTEXT_THRESHOLD_TOKENS_MAX, CONTEXT_THRESHOLD_TOKENS_MIN, DEFAULT_CONTEXT_THRESHOLD_TOKENS,
};
use crate::config::{
    DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN, DEFAULT_SCRIPT_OUTPUT_RETENTION_HOURS,
    SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX, SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN,
    SCRIPT_OUTPUT_RETENTION_HOURS_MAX,
};
use crate::error::{Error, Result};

/// Root of the `config.toml` schema. One field per top-level TOML table.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct SettingsFile {
    pub providers: ProvidersSettings,
    pub model: ModelSettings,
    pub quick_actions: QuickActionsSettings,
    pub specialists: SpecialistsSettings,
    pub workspace: WorkspaceSettings,
    pub git: GitSettings,
    pub mcp: McpSettings,
    pub notifications: NotificationsSettings,
    pub rtk: RtkSettings,
    pub push: PushSettings,
    pub server: ServerSettings,
    pub sharing: SharingSettings,
    pub source_control: SourceControlSettings,
    pub identity: IdentitySettings,
    pub accounts: AccountsSettings,
    pub voice: VoiceSettings,
    pub autocomplete: AutocompleteSettings,
    pub context: ContextSettings,
    pub storage: StorageSettings,
    pub workspaces: WorkspacesSettings,
    pub logging: LoggingSettings,
    pub agents: AgentsSettings,
    pub events: EventsSettings,
    pub scripts: ScriptsSettings,
    pub workspace_api: WorkspaceApiSettings,
    pub hooks: HooksSettings,
    pub agent_features: AgentFeaturesSettings,
    pub wake_resume: WakeResumeSettings,
    pub pr_monitor: PrMonitorSettings,
    pub pr_cache: PrCacheSettings,
    pub updates: UpdatesSettings,
    pub remote_agents: RemoteAgentsSettings,
    pub daemon: DaemonSettings,
    pub labs: LabsSettings,
}

/// `[providers]` — agent-provider selection (`providers.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ProvidersSettings {
    /// `providers.active` — deprecated legacy default-provider key, superseded
    /// by `model.defaultProvider`. Still parsed so an upgraded config loads,
    /// but the boot migration carries it over and removes it from the file.
    pub active: Option<String>,
    /// `providers.enabled` — providers offered to users (id → enabled).
    pub enabled: Option<BTreeMap<String, bool>>,
    /// `providers.order` — display order for enabled base providers in
    /// Settings and model pickers.
    pub order: Vec<String>,
    /// `providers.paths` — per-provider CLI path overrides.
    pub paths: BTreeMap<String, String>,
    /// Session-only Fast mode preference keyed by `claude-code` / `codex` or
    /// a named-profile reference of either (`<base>@<profileId>`). Each key is
    /// its own setting: an absent key is off, and a profile never reads its
    /// base provider's entry.
    pub fast_mode: BTreeMap<String, bool>,
}

/// `[model]` — model defaults (`model.*`). The per-workspace override layer
/// (`model.workspaceOverrides`) is retired (monorepo#1000) and only survives
/// as a tolerated legacy key (see [`LEGACY_SETTINGS_PATHS`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ModelSettings {
    /// `model.default` — fallback model for new agents (a bare model id;
    /// pair with `model.defaultProvider`).
    pub default: Option<String>,
    /// `model.defaultProvider` — the provider leg of the default-model
    /// triple: the provider new agents run on when none is requested
    /// explicitly. A blank value reads as unset.
    #[serde(deserialize_with = "de_blank_as_none")]
    pub default_provider: Option<String>,
    /// `model.providerDefaults` — default model per provider.
    pub provider_defaults: BTreeMap<String, String>,
    /// `model.defaultReasoningEffort` — fallback reasoning effort for new
    /// agents. Stored as-is (providers own the vocabulary); a blank value
    /// reads as unset.
    #[serde(deserialize_with = "de_blank_as_none")]
    pub default_reasoning_effort: Option<String>,
}

/// `[quickActions]` — model config for single-shot quick actions
/// (`quickActions.*`): commit messages and PR descriptions. These
/// keys never apply to interactive or delegated agent sessions
/// (monorepo#1729); the group was named `backgroundAgents` before that
/// rename (see [`LEGACY_SETTINGS_PATHS`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct QuickActionsSettings {
    /// `quickActions.defaultModel` — deprecated shared model; boot copies it
    /// into `type_overrides` and removes it. Never consulted.
    pub default_model: Option<String>,
    /// `quickActions.typeOverrides` — per-quick-action model overrides
    /// (`commit`, `pr`, `review`, `fast`).
    pub type_overrides: BTreeMap<String, String>,
    /// Deprecated shared effort; boot copies it into
    /// `type_reasoning_effort_overrides` and removes it. Never consulted.
    #[serde(deserialize_with = "de_blank_as_none")]
    pub default_reasoning_effort: Option<String>,
    /// Per-action effort, independent of the per-action model override.
    pub type_reasoning_effort_overrides: BTreeMap<String, String>,
    /// `quickActions.providerSettings` — per-provider quick-action settings
    /// (opaque FE-owned bags; validated structurally as a table only).
    pub provider_settings: toml::Table,
}

/// `[specialists]` — specialist selection (`specialists.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct SpecialistsSettings {
    /// `specialists.default` — specialist applied when none is chosen.
    pub default: Option<String>,
    /// `specialists.dir` — base specialist directory replacing the built-in
    /// set. Read-only on the wire: it takes a value via the
    /// `INTENTD_SPECIALISTS_DIR` startup pin (or `--specialists-dir`), else a
    /// file-written `[specialists] dir` in config.toml.
    pub dir: Option<String>,
}

/// Default `workspace.autoArchiveIdleAfterDays`: `0`, the idle auto-archive
/// sweep is off until the user picks a number of days.
pub const DEFAULT_AUTO_ARCHIVE_IDLE_AFTER_DAYS: u32 = 0;

/// Default `workspace.repoCacheRefreshHours`: re-clone and re-warm each
/// cached repository once a day.
pub const DEFAULT_REPO_CACHE_REFRESH_HOURS: u32 = 24;

/// Upper bound accepted for `workspace.repoCacheRefreshHours` (30 days).
pub const REPO_CACHE_REFRESH_HOURS_MAX: u32 = 720;

/// `[workspace]` — workspace/git-adjacent knobs (`workspace.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct WorkspaceSettings {
    /// `workspace.branchPrefix` — prefix for agent-created branches.
    pub branch_prefix: Option<String>,
    /// `workspace.worktreesLocation` — directory for created worktrees.
    pub worktrees_location: Option<String>,
    /// `workspace.sshKeyPath` — path to the SSH key used for git.
    pub ssh_key_path: Option<String>,
    /// `workspace.defaultShell` — shell used for terminals/scripts.
    pub default_shell: Option<String>,
    /// `workspace.autoArchiveIdleAfterDays` — archive workspaces idle for
    /// this many days (PROTOCOL §5.12). Defaults to
    /// [`DEFAULT_AUTO_ARCHIVE_IDLE_AFTER_DAYS`] (`0`, off).
    pub auto_archive_idle_after_days: u32,
    /// `workspace.purgeArchivedAfterDays` — purge (retire) the folders of
    /// workspaces archived longer than this many days (PROTOCOL §5.12).
    /// Absent (`None`, the default) = off; a hand-edited `0` also reads as
    /// off.
    pub purge_archived_after_days: Option<u32>,
    /// `workspace.autoRetireArchivedAfterDays` — the deprecated predecessor
    /// of `purgeArchivedAfterDays`. Still parsed so an upgraded config.toml
    /// loads; the boot migration rewrites it to the new key, and the purge
    /// sweep falls back to it while the new key is unset.
    pub auto_retire_archived_after_days: Option<u32>,
    /// `workspace.repoCacheRefreshHours` — hours between fresh clones of a
    /// cached repository that sets `cacheWarmScript` in its
    /// `.intent/config.json`; the script runs in each fresh clone. `0` turns
    /// the re-clone off. Defaults to [`DEFAULT_REPO_CACHE_REFRESH_HOURS`].
    pub repo_cache_refresh_hours: u32,
}

impl Default for WorkspaceSettings {
    fn default() -> Self {
        Self {
            branch_prefix: None,
            worktrees_location: None,
            ssh_key_path: None,
            default_shell: None,
            auto_archive_idle_after_days: DEFAULT_AUTO_ARCHIVE_IDLE_AFTER_DAYS,
            purge_archived_after_days: None,
            auto_retire_archived_after_days: None,
            repo_cache_refresh_hours: DEFAULT_REPO_CACHE_REFRESH_HOURS,
        }
    }
}

/// `[git]` — git behavior (`git.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct GitSettings {
    /// `git.autoCommit` — allow agents to commit without explicit user request.
    pub auto_commit: bool,
}

impl Default for GitSettings {
    fn default() -> Self {
        Self { auto_commit: true }
    }
}

/// `[mcp]` — MCP server lifecycle knobs (`mcp.*`). The server catalog itself
/// (`mcp.servers`) is a secret and lives in `.secrets.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct McpSettings {
    /// `mcp.enableUserServers` — start user-scoped MCP servers.
    pub enable_user_servers: bool,
    /// `mcp.disabledServers` — server ids that stay stopped.
    pub disabled_servers: Vec<String>,
}

impl Default for McpSettings {
    fn default() -> Self {
        Self {
            enable_user_servers: true,
            disabled_servers: Vec::new(),
        }
    }
}

/// `[notifications]` — user notification prefs (`notifications.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct NotificationsSettings {
    /// `notifications.enabled` — whether app notifications are enabled.
    pub enabled: bool,
    /// `notifications.soundEnabled` — whether notification sounds are enabled.
    pub sound_enabled: bool,
    /// `notifications.soundOnlyWhenUnfocused` — only play sounds when the app
    /// is unfocused.
    pub sound_only_when_unfocused: bool,
    /// `notifications.volume` — notification sound volume from 0 to 1.
    #[serde(deserialize_with = "de_lenient_f64")]
    pub volume: f64,
}

impl Default for NotificationsSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            sound_enabled: true,
            sound_only_when_unfocused: true,
            volume: 0.5,
        }
    }
}

/// `[rtk]` — RTK compressed-CLI-output mode (`rtk.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct RtkSettings {
    /// `rtk.enabled` — enable RTK compressed CLI output mode in agent prompts.
    pub enabled: bool,
}

/// `[labs]` — daemon-side mirrors of the desktop app's Labs switches
/// (`labs.*`). The desktop app writes them when its switch changes.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct LabsSettings {
    /// `labs.intentApps` — Intent apps are on in Labs: the daemon installs
    /// and lists the bundled `intent-app` skill only while this is on.
    pub intent_apps: bool,
}

/// `[push]` — the push relay that keeps iOS Live Activities and alerts current
/// while the app is closed (`push.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct PushSettings {
    /// `push.relayEnabled` — publish workspace activity to the push relay
    /// and allow `push.createLink`.
    pub relay_enabled: bool,
}

/// `server.bindAddress` — a single IP string (back-compat) or a list of IP
/// strings, so selected interfaces (e.g. LAN + Tailscale) can be bound
/// without resorting to `0.0.0.0` (monorepo#3314). Serializes back to the
/// shape it was written in (`One` → string, `Many` → array).
///
/// Shape-only at the type level: [`BindAddress::resolve`] performs the
/// semantic validation (every entry a valid IP; no duplicates; an
/// unspecified `0.0.0.0`/`::` only allowed alone), which
/// [`SettingsFile::validate`] enforces at parse/write time.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum BindAddress {
    /// The historical single-string form (`bindAddress = "127.0.0.1"`).
    One(String),
    /// The list form (`bindAddress = ["192.168.1.7", "100.64.0.3"]`).
    Many(Vec<String>),
}

impl Default for BindAddress {
    fn default() -> Self {
        BindAddress::One("127.0.0.1".to_string())
    }
}

// Manual visitor instead of `#[serde(untagged)]` deserialize so a wrong type
// still yields a precise "expected …" message (untagged buffering reports
// only "data did not match any variant").
impl<'de> Deserialize<'de> for BindAddress {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct BindAddressVisitor;
        impl<'de> serde::de::Visitor<'de> for BindAddressVisitor {
            type Value = BindAddress;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an IP address string or an array of IP address strings")
            }

            fn visit_str<E: serde::de::Error>(
                self,
                v: &str,
            ) -> std::result::Result<Self::Value, E> {
                Ok(BindAddress::One(v.to_string()))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = seq.next_element::<String>()? {
                    entries.push(entry);
                }
                Ok(BindAddress::Many(entries))
            }
        }
        deserializer.deserialize_any(BindAddressVisitor)
    }
}

impl BindAddress {
    /// The raw configured entries, list-shaped regardless of the input form.
    #[must_use]
    pub fn entries(&self) -> &[String] {
        match self {
            BindAddress::One(s) => std::slice::from_ref(s),
            BindAddress::Many(v) => v.as_slice(),
        }
    }

    /// Parse + semantically validate the configured entries into the bind
    /// set: every entry must be a valid IP, duplicates are rejected, an
    /// unspecified address (`0.0.0.0` / `::`) is only allowed as the sole
    /// entry, and the list form must not be empty. Entries are canonicalized
    /// (v4-mapped IPv6 → IPv4), so `::ffff:127.0.0.1` duplicates `127.0.0.1`
    /// instead of colliding at bind time on dual-stack hosts.
    ///
    /// # Errors
    ///
    /// Returns a human-readable message (no key prefix — callers name the
    /// key) describing the first violation.
    pub fn resolve(&self) -> std::result::Result<Vec<std::net::IpAddr>, String> {
        let entries = self.entries();
        if entries.is_empty() {
            return Err("must list at least one IP address".to_string());
        }
        let mut addrs: Vec<std::net::IpAddr> = Vec::with_capacity(entries.len());
        for entry in entries {
            let addr: std::net::IpAddr = entry.parse().map_err(|_| {
                format!("must be an IP address (e.g. 127.0.0.1 or 0.0.0.0), got {entry:?}")
            })?;
            let addr = addr.to_canonical();
            if addrs.contains(&addr) {
                return Err(format!("duplicate address {addr}"));
            }
            addrs.push(addr);
        }
        if addrs.len() > 1 {
            if let Some(wide) = addrs.iter().find(|a| a.is_unspecified()) {
                return Err(format!(
                    "unspecified address {wide} binds every interface and must be the only entry"
                ));
            }
        }
        Ok(addrs)
    }
}

impl std::fmt::Display for BindAddress {
    /// Comma-separated entries (`"127.0.0.1"` / `"192.168.1.7, 100.64.0.3"`)
    /// for log and warning messages.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.entries().join(", "))
    }
}

/// `[server]` — transport/listener config (`server.*`). The bearer token
/// (`server.auth.token`) is a secret and lives in `.secrets.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ServerSettings {
    /// `server.socketPath` — Unix socket path for the UDS listener.
    pub socket_path: Option<String>,
    /// `server.bindAddress` — address(es) the TCP listener binds: a single IP
    /// string or a list of IP strings (one listener per address, same port).
    /// Defaults to loopback (`127.0.0.1`); set `0.0.0.0` to expose the
    /// listener on every interface, including untrusted networks.
    pub bind_address: BindAddress,
    /// `server.port` — legacy value preserved for compatibility (1024–65535).
    /// Unused by listeners; the backend connection port is `server.wsApi.port`.
    pub port: u16,
    /// `server.originAllowList` — permitted WS origins.
    pub origin_allow_list: Option<Vec<String>>,
    /// `server.maxOutstandingRpcs` — daemon-wide cap on outstanding slow-path
    /// RPCs across every connection; `0` means unlimited.
    pub max_outstanding_rpcs: u32,
    /// `[server.wsApi]` — WSS API listener runtime toggle.
    pub ws_api: WsApiSettings,
    /// `[server.tunnel]` — tailcat tunnel sidecar (`server.tunnel.*`).
    pub tunnel: TunnelSettings,
    /// `[server.tls]` — TLS for the TCP listener.
    pub tls: TlsSettings,
    /// `[server.auth]` — bearer-token auth on TCP.
    pub auth: AuthSettings,
}

impl Default for ServerSettings {
    fn default() -> Self {
        Self {
            socket_path: None,
            bind_address: BindAddress::default(),
            port: 5181,
            origin_allow_list: None,
            max_outstanding_rpcs: DEFAULT_SERVER_MAX_OUTSTANDING_RPCS,
            ws_api: WsApiSettings::default(),
            tunnel: TunnelSettings::default(),
            tls: TlsSettings::default(),
            auth: AuthSettings::default(),
        }
    }
}

/// `[sharing]` — guest (collaborator) caps (`sharing.*`). The membership cap
/// is read live by the invite flow; the connection caps are read live by the
/// WSS listener's guest admission gate, so a change applies to the next guest
/// upgrade (never evicting an admitted connection) without a restart.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct SharingSettings {
    /// Owner-chosen label for collaborators; empty keeps the OS-name fallback.
    pub machine_name: String,
    /// `sharing.maxGuestsPerWorkspace` — guests one workspace admits besides
    /// its owner: open invites count against it at mint time, collaborators
    /// at join time (0–100; `0` closes every workspace to guests).
    pub max_guests_per_workspace: u32,
    /// `sharing.maxGuestConnections` — listener-wide cap on concurrent WSS
    /// connections held by non-primary principals; `0` means unlimited.
    pub max_guest_connections: u32,
    /// `sharing.maxConnectionsPerGuest` — concurrent WSS connections one
    /// guest principal may hold; `0` means unlimited.
    pub max_connections_per_guest: u32,
}

impl SharingSettings {
    /// The optional collaboration label, separate from OS and personal device names.
    #[must_use]
    pub fn collaboration_name(&self) -> Option<&str> {
        let name = self.machine_name.trim();
        (!name.is_empty()).then_some(name)
    }

    /// Validate and trim an owner-supplied collaboration label.
    ///
    /// # Errors
    /// Returns invalid input for control characters or over 100 Unicode scalar values.
    pub fn normalize_machine_name(name: &str) -> Result<String> {
        if name.chars().any(char::is_control) || name.trim().chars().count() > 100 {
            return Err(Error::InvalidInput(
                "sharing.machineName must contain at most 100 characters and no control characters"
                    .into(),
            ));
        }
        Ok(name.trim().to_string())
    }
}

impl Default for SharingSettings {
    fn default() -> Self {
        Self {
            machine_name: String::new(),
            max_guests_per_workspace: DEFAULT_SHARING_MAX_GUESTS_PER_WORKSPACE,
            max_guest_connections: DEFAULT_SHARING_MAX_GUEST_CONNECTIONS,
            max_connections_per_guest: DEFAULT_SHARING_MAX_CONNECTIONS_PER_GUEST,
        }
    }
}

/// `[server.wsApi]` — WSS listener runtime toggle (`server.wsApi.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct WsApiSettings {
    /// `server.wsApi.enabled` — enable the TCP/WSS listener at runtime.
    pub enabled: bool,
    /// `server.wsApi.port` — TCP port for the WSS listener (1024–65535).
    /// An omitted key is unassigned; the registry tracks that distinction
    /// while this typed view keeps the effective default 5181 for clients.
    pub port: u16,
}

impl Default for WsApiSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            port: 5181,
        }
    }
}

/// `[server.tunnel]` — tailcat tunnel sidecar (`server.tunnel.*`). When
/// enabled and the WSS listener is up, the daemon supervises a bundled
/// `tailcat` process that forwards tunnel traffic to the local WSS port,
/// giving the daemon a stable `tc...` address across restarts (the tailcat
/// key is persisted in the data dir).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct TunnelSettings {
    /// `server.tunnel.enabled` — run the tailcat tunnel sidecar.
    pub enabled: bool,
    /// `server.tunnel.derpUrl` — optional self-hosted DERP relay URL; empty
    /// means tailcat's default relay.
    pub derp_url: Option<String>,
    /// `server.tunnel.only` — accept tunnel-forwarded traffic only: the WSS
    /// listener binds loopback, refusing direct LAN connections.
    pub only: bool,
}

/// `[server.tls]` — TLS toggle (`server.tls.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct TlsSettings {
    /// `server.tls.enabled` — enable TLS for the TCP listener.
    pub enabled: bool,
}

/// `[server.auth]` — bearer auth toggle (`server.auth.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct AuthSettings {
    /// `server.auth.enabled` — require a bearer token on TCP.
    pub enabled: bool,
}

impl Default for AuthSettings {
    fn default() -> Self {
        Self { enabled: true }
    }
}

/// `[sourceControl]` — forge integration (`sourceControl.*`). The GitHub PAT
/// (`sourceControl.github.token`) and the GitLab credential
/// (`sourceControl.gitlab.token`) are secrets and live in `.secrets.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct SourceControlSettings {
    /// `sourceControl.activeProvider` — active forge implementation.
    pub active_provider: SourceControlProvider,
    /// `[sourceControl.github]` — GitHub client config.
    pub github: GithubSettings,
    /// `[sourceControl.gitlab]` — GitLab instance config (§5.27
    /// "Provider-generic auth — `sourceControl.*`").
    pub gitlab: GitlabSettings,
}

/// Default `sourceControl.gitlab.host`: the hosted instance.
pub const DEFAULT_GITLAB_HOST: &str = "gitlab.com";

/// `[sourceControl.gitlab]` — GitLab instance config (`sourceControl.gitlab.*`).
/// One bound instance per daemon; the credential itself is the
/// `sourceControl.gitlab.token` secret.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct GitlabSettings {
    /// Explicit canonical HTTPS instance root, including its installation prefix.
    /// Transport overrides never supply this logical identity.
    pub instance_base_url: Option<String>,
    /// `sourceControl.gitlab.host` — the bound instance as a bare
    /// `host[:port]` (no scheme). Written by a successful
    /// `sourceControl.connect { provider: "gitlab" }`.
    pub host: String,
    /// `sourceControl.gitlab.oauthClientId` — public OAuth application id for
    /// the device authorization grant against `host`. Empty ⇒ the compiled
    /// gitlab.com default applies on gitlab.com only.
    pub oauth_client_id: String,
    /// `sourceControl.gitlab.apiBaseUrl` — optional origin override for the
    /// API calls to the bound host (test seam); never changes the reported
    /// `host`.
    pub api_base_url: Option<String>,
    /// `sourceControl.gitlab.shareTokenWithRemoteMachines` — hand the
    /// backend's GitLab token to its remote machines, where every remote
    /// agent gets it as `GITLAB_TOKEN` (nodeProtocol 24). Off sends none.
    pub share_token_with_remote_machines: bool,
}

impl Default for GitlabSettings {
    fn default() -> Self {
        Self {
            host: DEFAULT_GITLAB_HOST.to_string(),
            instance_base_url: None,
            oauth_client_id: String::new(),
            api_base_url: None,
            share_token_with_remote_machines: true,
        }
    }
}

/// `sourceControl.activeProvider` values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceControlProvider {
    #[default]
    Github,
}

/// Default `sourceControl.github.oauthClientId`: the intent-hq OAuth App
/// registered for the device flow. OAuth device-flow client ids are public by
/// design (no client secret exists or is used), so baking it in is safe.
pub const DEFAULT_GITHUB_OAUTH_CLIENT_ID: &str = "Ov23li8bvmPsd4B4pW38";

/// `[sourceControl.github]` — GitHub client config (`sourceControl.github.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct GithubSettings {
    /// `sourceControl.github.tokenSource` — where the GitHub token comes from.
    pub token_source: GithubTokenSource,
    /// `sourceControl.github.apiBaseUrl` — GitHub (Enterprise) API base.
    pub api_base_url: String,
    /// `sourceControl.github.oauthClientId` — OAuth App client id for the
    /// device flow (public, not a secret).
    pub oauth_client_id: String,
    /// `sourceControl.github.exposeGitCredentialToChildren` — inject the
    /// daemon-managed GitHub credential into child process environments as a
    /// github.com-scoped credential helper (never raw
    /// `GITHUB_TOKEN`/`GH_TOKEN`).
    pub expose_git_credential_to_children: bool,
}

impl Default for GithubSettings {
    fn default() -> Self {
        Self {
            token_source: GithubTokenSource::Auto,
            api_base_url: "https://api.github.com".to_string(),
            oauth_client_id: DEFAULT_GITHUB_OAUTH_CLIENT_ID.to_string(),
            expose_git_credential_to_children: true,
        }
    }
}

/// `sourceControl.github.tokenSource` values. `auto` (the default) tries the
/// secrets store, then env, then the `gh` CLI — mirroring
/// `intent_sourcecontrol::TokenSource::Auto`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GithubTokenSource {
    #[default]
    Auto,
    Env,
    GhCli,
    Explicit,
}

/// `[identity]` — which linked forge account keys the primary principal
/// (`identity.*`, protocol 10.8).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct IdentitySettings {
    /// `identity.provider` — `"github"` | `"gitlab"`, or unset: the forge the
    /// primary principal's identity triple is refreshed from. Unset, the
    /// daemon uses the only connected forge (github when both are). Setting
    /// it while the primary carries another forge's identity is the explicit
    /// re-key (`principal:identity-changed`).
    #[serde(deserialize_with = "de_blank_as_none")]
    pub provider: Option<String>,
}

/// `[accounts]` — external account config (`accounts.*`). The Sentry API
/// token (`accounts.sentry.token`) is a secret and lives in `.secrets.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct AccountsSettings {
    /// `[accounts.sentry]` — Sentry account config.
    pub sentry: SentrySettings,
}

/// `[accounts.sentry]` — Sentry account config (`accounts.sentry.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct SentrySettings {
    /// `accounts.sentry.organization` — Sentry organization slug (non-secret
    /// companion of `accounts.sentry.token`).
    pub organization: Option<String>,
}

/// `[voice]` — speech-to-text (`voice.*`). The provider API keys
/// (`voice.elevenlabs.apiKey`, `voice.openai.apiKey`) are secrets and live in
/// `.secrets.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct VoiceSettings {
    /// `voice.provider` — active speech-to-text provider.
    pub provider: VoiceProvider,
    /// `voice.language` — default transcription language hint (ISO-639-1
    /// code, e.g. `"en"`) applied when a `voice.transcribe` call carries no
    /// per-call `language`. Unset/empty → provider auto-detection.
    pub language: Option<String>,
    /// `[voice.openai]` — `OpenAI` provider tuning.
    pub openai: VoiceOpenAiSettings,
    /// Hosted fal.ai model settings.
    pub fal: VoiceFalSettings,
    /// `[voice.whisper]` — local Whisper provider tuning.
    pub whisper: VoiceWhisperSettings,
    /// `[voice.workspaceVocabulary]` — auto-derived workspace vocabulary.
    pub workspace_vocabulary: VoiceWorkspaceVocabularySettings,
}

/// `voice.provider` values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VoiceProvider {
    #[default]
    Elevenlabs,
    Openai,
    Fal,
    /// Local whisper.cpp on the daemon host (no API key).
    Whisper,
}

/// Hosted fal.ai dictation settings.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct VoiceFalSettings {
    /// Transcription model identifier.
    pub model: Option<String>,
}

/// `[voice.whisper]` — local Whisper tuning (`voice.whisper.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct VoiceWhisperSettings {
    /// `voice.whisper.model` — downloaded ggml model used for transcription.
    pub model: VoiceWhisperModel,
    /// `voice.whisper.allowOnOrchestrator` — an orchestrator runs local
    /// Whisper on its own host (on by default; changeable only over the local
    /// UDS seat; read live).
    pub allow_on_orchestrator: bool,
}

impl Default for VoiceWhisperSettings {
    fn default() -> Self {
        Self {
            model: VoiceWhisperModel::default(),
            allow_on_orchestrator: true,
        }
    }
}

/// Wire path of the `voice.whisper.allowOnOrchestrator` setting.
pub const WHISPER_ON_ORCHESTRATOR_SETTING: &str = "voice.whisper.allowOnOrchestrator";

/// The settings only the local UDS seat may write: they decide what this
/// host runs, so a remote owner cannot change them.
pub const LOCAL_SEAT_SETTINGS: &[&str] = &[DAEMON_MODE_SETTING, WHISPER_ON_ORCHESTRATOR_SETTING];

/// `voice.whisper.model` values (the intent-voice Whisper catalog).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoiceWhisperModel {
    #[serde(rename = "tiny")]
    Tiny,
    #[default]
    #[serde(rename = "base")]
    Base,
    #[serde(rename = "base.en")]
    BaseEn,
    #[serde(rename = "small")]
    Small,
    #[serde(rename = "small.en")]
    SmallEn,
    #[serde(rename = "large-v3-turbo-q5_0")]
    LargeV3TurboQ5,
}

/// `[voice.openai]` — `OpenAI` speech-to-text tuning (`voice.openai.*`,
/// non-secret; the API key is a secret in `.secrets.json`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct VoiceOpenAiSettings {
    /// `voice.openai.model` — transcription model.
    pub model: VoiceOpenAiModel,
}

/// `voice.openai.model` values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoiceOpenAiModel {
    #[default]
    #[serde(rename = "gpt-4o-transcribe")]
    Gpt4oTranscribe,
    #[serde(rename = "gpt-4o-mini-transcribe")]
    Gpt4oMiniTranscribe,
    #[serde(rename = "whisper-1")]
    Whisper1,
}

/// Default `voice.workspaceVocabulary.maxTerms`.
pub const DEFAULT_VOICE_WORKSPACE_VOCABULARY_MAX_TERMS: u32 = 50;

/// `[voice.workspaceVocabulary]` — auto-derived workspace vocabulary tuning
/// (`voice.workspaceVocabulary.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct VoiceWorkspaceVocabularySettings {
    /// `voice.workspaceVocabulary.maxTerms` — cap on the auto-derived
    /// workspace vocabulary injected into `voice.transcribe` calls carrying a
    /// `workspaceId` and served by `voice.getWorkspaceVocabulary` (0 disables
    /// derivation and injection entirely; max 100).
    pub max_terms: u32,
}

impl Default for VoiceWorkspaceVocabularySettings {
    fn default() -> Self {
        Self {
            max_terms: DEFAULT_VOICE_WORKSPACE_VOCABULARY_MAX_TERMS,
        }
    }
}

/// `[autocomplete]` — composer autocomplete (`autocomplete.*`, served by
/// `input.autocomplete`). The service API keys (`autocomplete.kilo.apiKey`,
/// `autocomplete.openrouter.apiKey`) are secrets and live in `.secrets.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct AutocompleteSettings {
    /// `autocomplete.enabled` — suggest a continuation while the user types.
    pub enabled: bool,
    /// `autocomplete.service` — the OpenAI-compatible gateway asked for
    /// suggestions.
    pub service: AutocompleteService,
    /// `autocomplete.model` — base model id (without a `:free` suffix; the
    /// daemon adds it when the service and key call for it).
    pub model: AutocompleteModel,
}

/// `autocomplete.service` values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AutocompleteService {
    #[default]
    Kilo,
    Openrouter,
}

/// `autocomplete.model` values (base ids shared by both services).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum AutocompleteModel {
    #[default]
    #[serde(rename = "nvidia/nemotron-3.5-lightning")]
    Nemotron35Lightning,
    #[serde(rename = "particle-ai/particle-1")]
    Particle1,
}

/// `[context]` — context engine (`context.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ContextSettings {
    /// `context.enabled` — enable the auggie context engine.
    pub enabled: bool,
    /// `context.auggiePath` — path to the auggie binary.
    pub auggie_path: Option<String>,
    /// `context.allowIndexing` — permit codebase indexing.
    pub allow_indexing: bool,
}

impl Default for ContextSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            auggie_path: None,
            allow_indexing: true,
        }
    }
}

/// `[storage]` — storage locations and proactive disk cleanup (`storage.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct StorageSettings {
    /// `storage.dataDir` — daemon data directory.
    pub data_dir: Option<String>,
    /// `storage.autoCleanupEnabled` — enable proactive disk cleanup when space
    /// is low or predicted to run out (off by default).
    pub auto_cleanup_enabled: bool,
    /// `storage.lowSpaceThresholdGb` — available GiB below which proactive
    /// cleanup triggers.
    pub low_space_threshold_gb: u32,
    /// `storage.targetFreeSpaceGb` — target available GiB to reach when
    /// proactive cleanup runs.
    pub target_free_space_gb: u32,
    /// `storage.predictHorizonHours` — trigger proactive cleanup when the
    /// current consumption rate predicts running out within this many hours.
    pub predict_horizon_hours: u32,
    /// `storage.idleArtifactAgeHours` — minimum idle hours before untracked
    /// build artifacts inside non-archived workspaces become eligible.
    pub idle_artifact_age_hours: u32,
    /// `storage.autoCleanupIncludeArchivedWorkspaces` — allow proactive
    /// cleanup to also retire clean archived workspaces (Tier 5) when Tiers
    /// 1-4 are not enough.
    pub auto_cleanup_include_archived_workspaces: bool,
}

impl Default for StorageSettings {
    fn default() -> Self {
        Self {
            data_dir: None,
            auto_cleanup_enabled: crate::storage::DEFAULT_STORAGE_AUTO_CLEANUP_ENABLED,
            low_space_threshold_gb: crate::storage::DEFAULT_STORAGE_LOW_SPACE_THRESHOLD_GB,
            target_free_space_gb: crate::storage::DEFAULT_STORAGE_TARGET_FREE_SPACE_GB,
            predict_horizon_hours: crate::storage::DEFAULT_STORAGE_PREDICT_HORIZON_HOURS,
            idle_artifact_age_hours: crate::storage::DEFAULT_STORAGE_IDLE_ARTIFACT_AGE_HOURS,
            auto_cleanup_include_archived_workspaces:
                crate::storage::DEFAULT_STORAGE_AUTO_CLEANUP_INCLUDE_ARCHIVED,
        }
    }
}

/// `[workspaces]` — workspace roots (`workspaces.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct WorkspacesSettings {
    /// `workspaces.root` — root directory for workspaces.
    pub root: Option<String>,
}

/// `[logging]` — daemon logging (`logging.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct LoggingSettings {
    /// `logging.level` — daemon log verbosity.
    pub level: LogLevel,
}

/// `logging.level` values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

/// `[agents]` — agent lifecycle knobs (`agents.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentsSettings {
    /// `agents.maxConcurrent` — concurrent agent session cap (0 = auto based
    /// on system RAM; changes apply on daemon restart; max 200).
    pub max_concurrent: u32,
    /// `agents.memoryBudgetMb` — aggregate resident-memory budget for the
    /// daemon's whole child-process tree. It reclaims only while the tree is
    /// over budget *and* the host's available memory is below 8 GiB plus one
    /// provisional agent: then new agent spawns queue behind idle-process
    /// eviction instead of starting immediately and the periodic reap sweep
    /// drains idle agents largest-first without waiting for a spawn or the
    /// idle TTL (monorepo#2063 level 2); when available memory cannot be
    /// sampled, over budget alone reclaims. Absent
    /// (`None`, the default) = auto (budget derived from system RAM); explicit
    /// `0` = off — preserved because config files written before the auto
    /// default carried a literal `memoryBudgetMb = 0` meaning off, and per the
    /// monorepo#2109 no-migration precedent their behaviour must not change;
    /// positive = budget in MB (changes apply on daemon restart; max
    /// 1,024,000).
    pub memory_budget_mb: Option<u32>,
    /// `agents.workloadMemoryMaxMb` — the memory ceiling (MB) of the shared
    /// cgroup every workload (agents, scripts, terminals, `host.exec`, MCP
    /// and model servers) runs in on Linux (intent-hq/intent#9809). Absent
    /// (`None`, the default) = auto (total memory less the daemon reserve);
    /// explicit `0` = no cgroup containment (workload roots still get a
    /// raised `oom_score_adj`); positive = ceiling in MB (changes apply on
    /// daemon restart; max 1,024,000).
    pub workload_memory_max_mb: Option<u32>,
    /// `agents.acpNodeMaxOldSpaceMb` — V8 `--max-old-space-size` cap in MB
    /// injected via `NODE_OPTIONS` into Node/Electron ACP provider processes.
    /// Absent (`None`, the default) = [`DEFAULT_ACP_NODE_MAX_OLD_SPACE_MB`]
    /// (8192); an explicit value must lie within
    /// [`ACP_NODE_MAX_OLD_SPACE_MB_MIN`]–[`ACP_NODE_MAX_OLD_SPACE_MB_MAX`].
    /// Applies to newly started agent processes; the
    /// `INTENTD_ACP_NODE_MAX_OLD_SPACE_MB` env var overrides it.
    ///
    /// [`DEFAULT_ACP_NODE_MAX_OLD_SPACE_MB`]: crate::config::DEFAULT_ACP_NODE_MAX_OLD_SPACE_MB
    pub acp_node_max_old_space_mb: Option<u32>,
    /// `agents.maxConcurrentAdapters` — daemon-wide cap on concurrently live
    /// ephemeral ACP adapters (one-shot `agent.completeOnce` completions and
    /// model probes; changes apply on daemon restart; range 1–64). Unlike
    /// `maxConcurrent` this has no "auto" value and no unlimited setting: the
    /// bound exists because each chain costs ~610 MB and one-shots hold no
    /// agent slot, so removing the ceiling is exactly the failure being
    /// fixed (monorepo#2062).
    pub max_concurrent_adapters: u32,
    /// `agents.maxTopLevelAgents` — cap on live top-level (parentless)
    /// agents per workspace, enforced on the top-level-create path
    /// (`ws.agent.create({ topLevel: true })`) as the runaway-spawn guard;
    /// user/FE-created agents are never blocked by it (minimum 1; no
    /// unlimited value).
    pub max_top_level_agents: u32,
    /// `agents.maxSubAgents` — cap on live (non-deleted, non-retired) direct
    /// sub-agents per parent agent in a workspace, enforced on sub-agent
    /// delegation and creation paths as a runaway-spawn guard (minimum 1; no
    /// unlimited value; read live per call).
    pub max_sub_agents: u32,
    /// `agents.maxDelegationDepth` — maximum sub-agent delegation depth
    /// (depth 0 = top-level, depth 1 = child, depth 2 = grandchild; `0`
    /// disables sub-agent delegation; range `0`–[`MAX_DELEGATION_DEPTH_LIMIT`];
    /// read live per call, no restart required).
    pub max_delegation_depth: u32,
    /// `agents.idleReapMinutes` — minutes before an idle agent is reaped
    /// (0 disables idle reaping).
    pub idle_reap_minutes: u32,
    /// `agents.reportToParentDebounceSeconds` — grace window in seconds
    /// before an ungrouped child's `reportToParent` wake is delivered to the
    /// parent, so a child that finishes its turn within the window produces
    /// one combined wake instead of two (0 disables the debounce — legacy
    /// immediate wake; read live per call, no restart required).
    pub report_to_parent_debounce_seconds: u32,
    /// `agents.historyReplayToolContentChars` — per-block character cap
    /// applied to each `tool_use` input and `tool_result` output in the
    /// recovery replay that rebuilds a lost ACP session; longer bodies are
    /// middle-truncated (range
    /// [`HISTORY_REPLAY_TOOL_CONTENT_CHARS_MIN`]–[`HISTORY_REPLAY_TOOL_CONTENT_CHARS_MAX`];
    /// read live at replay time, no restart required).
    pub history_replay_tool_content_chars: u32,
    /// `agents.toolPayloadRetentionDays` — retention window in days after
    /// which stored tool payloads older than the window are shrunk to the
    /// replay-shaped preview (the full body is deleted and cannot be
    /// recovered); `0` disables the sweep and keeps full bodies forever (max
    /// [`TOOL_PAYLOAD_RETENTION_DAYS_MAX`]; read live at each sweep tick, no
    /// restart required).
    pub tool_payload_retention_days: u32,
    /// `agents.resumeInterruptedOnStart` — whether the daemon resumes
    /// interrupted agents at startup when `--resume-all` is absent: `auto`
    /// resumes only on headless hosts (no display detected), `on` always
    /// resumes, `off` never resumes. The `--resume-all` flag forces the
    /// sweep regardless of this setting.
    pub resume_interrupted_on_start: ResumeInterruptedOnStart,
    /// `agents.permissionPolicy` — how local agents' provider permission
    /// prompts are answered by default: `interactive` asks the user,
    /// `allow` approves, `auto` approves reads only, `deny` refuses. A
    /// chat's `agent.update { permissionPolicy }` overrides it, and the
    /// `INTENTD_PERMISSION_POLICY` env var overrides this setting. Applies
    /// at each agent's next turn.
    pub permission_policy: AgentPermissionPolicy,
    /// `agents.resumePromptEnabled` — whether clients ask before a user send
    /// re-sends a large, cache-expired context (client-consumed;
    /// intent-hq/intent#10787).
    pub resume_prompt_enabled: bool,
    /// `agents.resumePromptThresholdTokens` — the minimum
    /// `contextUsage.used` for that prompt (client-consumed; range
    /// [`CONTEXT_THRESHOLD_TOKENS_MIN`]–[`CONTEXT_THRESHOLD_TOKENS_MAX`]).
    pub resume_prompt_threshold_tokens: u32,
    /// `agents.autoCompactEnabled` — whether the daemon compacts a large idle
    /// agent shortly before its prompt cache expires (read live).
    pub auto_compact_enabled: bool,
    /// `agents.autoCompactThresholdTokens` — the minimum `contextUsage.used`
    /// for auto-compaction (read live; same range as the prompt threshold).
    pub auto_compact_threshold_tokens: u32,
    /// `agents.turnCompactEnabled` — whether the daemon compacts a large
    /// Claude Code or Codex agent between turns (read live).
    pub turn_compact_enabled: bool,
    /// `agents.turnCompactClaudeThresholdTokens` — the `contextUsage.used`
    /// at which a Claude Code agent is compacted between turns (read live).
    pub turn_compact_claude_threshold_tokens: u32,
    /// `agents.turnCompactCodexThresholdTokens` — the same for Codex.
    pub turn_compact_codex_threshold_tokens: u32,
    /// `agents.imageRetentionTurns` — how many of the newest user turns keep
    /// their tool images when a session whose prompt cache expired is
    /// resumed; `0` keeps every image (read at each resume).
    pub image_retention_turns: u32,
}

/// `agents.permissionPolicy` values (PROTOCOL §8).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentPermissionPolicy {
    Interactive,
    #[default]
    Allow,
    Auto,
    Deny,
}

impl AgentPermissionPolicy {
    /// The wire/TOML string for this value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Allow => "allow",
            Self::Auto => "auto",
            Self::Deny => "deny",
        }
    }
}

impl Default for AgentsSettings {
    fn default() -> Self {
        Self {
            max_concurrent: 0,
            memory_budget_mb: None,
            workload_memory_max_mb: None,
            acp_node_max_old_space_mb: None,
            max_concurrent_adapters: DEFAULT_MAX_CONCURRENT_ADAPTERS,
            max_top_level_agents: DEFAULT_MAX_TOP_LEVEL_AGENTS,
            max_sub_agents: DEFAULT_MAX_SUB_AGENTS,
            max_delegation_depth: DEFAULT_MAX_DELEGATION_DEPTH,
            idle_reap_minutes: DEFAULT_IDLE_REAP_MINUTES,
            report_to_parent_debounce_seconds: DEFAULT_REPORT_TO_PARENT_DEBOUNCE_SECONDS,
            history_replay_tool_content_chars: DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS,
            tool_payload_retention_days: DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS,
            resume_interrupted_on_start: ResumeInterruptedOnStart::Auto,
            permission_policy: AgentPermissionPolicy::Allow,
            resume_prompt_enabled: false,
            resume_prompt_threshold_tokens: DEFAULT_CONTEXT_THRESHOLD_TOKENS,
            auto_compact_enabled: false,
            auto_compact_threshold_tokens: DEFAULT_CONTEXT_THRESHOLD_TOKENS,
            turn_compact_enabled: true,
            turn_compact_claude_threshold_tokens: DEFAULT_TURN_COMPACT_CLAUDE_THRESHOLD_TOKENS,
            turn_compact_codex_threshold_tokens: DEFAULT_TURN_COMPACT_CODEX_THRESHOLD_TOKENS,
            image_retention_turns: DEFAULT_IMAGE_RETENTION_TURNS,
        }
    }
}

/// Test-only env seam that resolves an `agents.resumeInterruptedOnStart` of
/// `auto` (the schema default, also written out by the generated config
/// template); an explicit `on` / `off`, `--resume-all`, and update restarts
/// keep precedence, and a value other than `auto` / `on` / `off` fails daemon
/// startup. The intentd
/// hermetic test launcher pins it to `off`: the `auto` default resumes only
/// on display-less hosts, so restart suites otherwise picked up an extra
/// agent turn on CI alone (intent-hq/intent#6058, intent-hq/intent#7706).
/// Production never sets it. Shared here so the daemon and the harness
/// cannot drift apart on the name.
pub const RESUME_ON_START_TEST_DEFAULT_ENV: &str = "INTENTD_TEST_RESUME_ON_START_DEFAULT";

/// `agents.resumeInterruptedOnStart` values. Serializes as lowercase strings
/// (`"auto"`, `"on"`, `"off"`). Governs plain starts only: update-triggered
/// restarts (the sitter respawning a freshly installed version, signaled via
/// `INTENTD_UPDATE_RESTART=1`) always resume, regardless of this setting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ResumeInterruptedOnStart {
    /// Resume interrupted agents at startup only on headless hosts.
    #[default]
    Auto,
    /// Always resume interrupted agents at startup.
    On,
    /// Never resume interrupted agents at startup (except update-triggered
    /// restarts, which always resume).
    Off,
}

impl ResumeInterruptedOnStart {
    /// The wire/TOML string for this value.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            ResumeInterruptedOnStart::Auto => "auto",
            ResumeInterruptedOnStart::On => "on",
            ResumeInterruptedOnStart::Off => "off",
        }
    }

    /// Parse the exact wire/TOML spelling ([`Self::as_str`]); anything else
    /// (other casing, `true`/`false`, surrounding whitespace) is `None`.
    #[must_use]
    pub fn from_wire(raw: &str) -> Option<Self> {
        [Self::Auto, Self::On, Self::Off]
            .into_iter()
            .find(|value| value.as_str() == raw)
    }
}

/// `[events]` — event retention (`events.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct EventsSettings {
    /// `events.streamRetentionHours` — hours ephemeral events are retained
    /// before the retention/compaction sweep deletes them (0 disables).
    pub stream_retention_hours: u32,
}

impl Default for EventsSettings {
    fn default() -> Self {
        Self {
            stream_retention_hours: DEFAULT_STREAM_RETENTION_HOURS,
        }
    }
}

/// `[scripts]` — on-disk script output retention (`scripts.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ScriptsSettings {
    /// `scripts.outputRetentionHours` — hours an on-disk script run log is
    /// kept before the output sweep deletes it; `0` disables the age sweep
    /// (logs live until their script or workspace is deleted). Max
    /// [`SCRIPT_OUTPUT_RETENTION_HOURS_MAX`]; read live at each sweep, no
    /// restart required. `INTENTD_SCRIPT_OUTPUT_RETENTION_HOURS` overrides it
    /// (see [`crate::config::script_output_retention_hours`]).
    pub output_retention_hours: u32,
    /// `scripts.outputMaxBytesPerRun` — per-run byte cap of one on-disk
    /// script log; past it the newest bytes are kept and the oldest dropped
    /// (range [`SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN`]–[`SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX`];
    /// read live at each run start, no restart required).
    pub output_max_bytes_per_run: u64,
}

impl Default for ScriptsSettings {
    fn default() -> Self {
        Self {
            output_retention_hours: DEFAULT_SCRIPT_OUTPUT_RETENTION_HOURS,
            output_max_bytes_per_run: DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN,
        }
    }
}

/// `[workspaceApi]` — `workspace_api` tool output knobs (`workspaceApi.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct WorkspaceApiSettings {
    /// `workspaceApi.maxOutputChars` — max characters of one `workspace_api`
    /// tool result before the output is redirected to a file (0 = unlimited;
    /// min 1000 when non-zero, max 10000000).
    pub max_output_chars: u32,
    /// `workspaceApi.toonOutput` — TOON-encode `workspace_api` tool results
    /// (token-efficient) instead of plain JSON.
    pub toon_output: bool,
}

impl Default for WorkspaceApiSettings {
    fn default() -> Self {
        Self {
            max_output_chars: DEFAULT_WORKSPACE_API_MAX_OUTPUT_CHARS,
            toon_output: DEFAULT_WORKSPACE_API_TOON_OUTPUT,
        }
    }
}

/// `[hooks]` — background-hook scheduler knobs (`hooks.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct HooksSettings {
    /// `hooks.maxPerAgent` — cap on concurrently active (scheduled/running)
    /// hooks per agent.
    pub max_per_agent: u32,
}

impl Default for HooksSettings {
    fn default() -> Self {
        Self {
            max_per_agent: DEFAULT_HOOKS_MAX_PER_AGENT,
        }
    }
}

/// `[agentFeatures]` — per-feature toggles for what agents see and may call
/// (`agentFeatures.*`). All default **on** except `crossWorkspaceSearch`
/// (default **off**); prompt/tool-surface changes apply to new agent sessions
/// only.
// One bool per independent settings toggle; the flat shape IS the settings
// file contract.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentFeaturesSettings {
    /// `agentFeatures.backgroundHooks` — expose background hooks
    /// (`ws.hook.*`) to agents.
    pub background_hooks: bool,
    /// `agentFeatures.hostExec` — expose one-shot host command execution
    /// (`ws.host.exec`) to agents.
    pub host_exec: bool,
    /// `agentFeatures.scripts` — expose saved scripts (`ws.script.*`) to
    /// agents.
    pub scripts: bool,
    /// `agentFeatures.terminalAccess` — expose terminal read access
    /// (`ws.terminal.*`) to agents.
    pub terminal_access: bool,
    /// `agentFeatures.browserAutomation` — expose browser automation
    /// (`ws.browser.*`) to agents.
    pub browser_automation: bool,
    /// `agentFeatures.desktopControl` — desktop consent and actions for new sessions.
    pub desktop_control: bool,
    /// `agentFeatures.richChatBlocks` — include rich chat block guidance
    /// (mermaid, ws-block, nav-link) in agent prompts.
    pub rich_chat_blocks: bool,
    /// `agentFeatures.structuredQuestions` — expose structured questions
    /// (`ws.app.question.ask`) to agents.
    pub structured_questions: bool,
    /// `agentFeatures.secretRequests` — expose agent secret requests
    /// (`ws.secret.*` and the `ws.host.exec` `secretEnv` option) to new
    /// top-level sessions (PROTOCOL §5.56). Defaults **on**; effective only
    /// while `hostExec` is also on.
    pub secret_requests: bool,
    /// `agentFeatures.attentionRequests` — expose attention requests
    /// (`ws.agent.reportBlocker` / `ws.agent.requestDiscussion`) to agents.
    pub attention_requests: bool,
    /// `agentFeatures.stateSnapshot` — inject the per-turn agent state
    /// snapshot line (`current ws.agent.snapshot() => {...}`) into outbound
    /// turn prompts. Captured into the per-session harness feature snapshot
    /// at creation like the other toggles, so flipping it applies to new
    /// sessions only. The `ws.agent.snapshot()` MCP tool itself is never
    /// gated.
    pub state_snapshot: bool,
    /// `agentFeatures.prMonitor` — expose centralized PR monitoring
    /// (`ws.pr.monitor` / `ws.pr.unmonitor`) to agents.
    pub pr_monitor: bool,
    /// `agentFeatures.taskGraph` — teach agents the task-graph workflow:
    /// batch `ws.agent.delegate({ tasks })` guidance, `dependsOn` /
    /// `conflictsWith` relations, inline `@@@task` fence attributes, and the
    /// "Tasks now unblocked…" wake section. Docs/prompt only — the underlying
    /// APIs are never dispatch-denied. Prompt/help gating and unblocked-wake
    /// teaching use the value captured when the parent session is created;
    /// changing the live setting does not affect existing sessions' wakes.
    /// Defaults **on** like the other toggles (originally opt-in —
    /// intent-hq/monorepo#2445 — before the default flipped).
    pub task_graph: bool,
    /// `agentFeatures.peerAgents` — expose independent top-level-agent
    /// creation (`ws.agent.create({ topLevel: true })`) and self-retirement
    /// (`ws.agent.retire`) to agents. Defaults **on**.
    pub peer_agents: bool,
    /// `agentFeatures.mcpTools` — expose the user's external MCP servers'
    /// tools to agents (`ws.mcp.*`). Unlike the prompt-gating toggles, this
    /// is also enforced server-side on every forwarded call, reading the
    /// live setting.
    pub mcp_tools: bool,
    /// `agentFeatures.crossWorkspaceSearch` — allow read-only cross-workspace
    /// search and reads (`ws.crossWorkspace.search`, `listNotes`, `readNote`,
    /// `listAgents`, `readConversation`) across all visible workspaces in any
    /// repository, and hint agents that they can search across all workspaces
    /// for relevant information. Defaults **off** (`false`); read-only scope
    /// widening is checked live in the services layer (and blocked while the
    /// caller workspace has guest collaborators), while the prompt hint and
    /// tool docs are captured at session creation.
    pub cross_workspace_search: bool,
}

impl Default for AgentFeaturesSettings {
    fn default() -> Self {
        Self {
            background_hooks: true,
            host_exec: true,
            scripts: true,
            terminal_access: true,
            browser_automation: true,
            desktop_control: true,
            rich_chat_blocks: true,
            structured_questions: true,
            secret_requests: true,
            attention_requests: true,
            state_snapshot: true,
            pr_monitor: true,
            task_graph: true,
            peer_agents: true,
            mcp_tools: true,
            cross_workspace_search: false,
        }
    }
}

/// `[wakeResume]` — host sleep/wake detection + resume (`wakeResume.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct WakeResumeSettings {
    /// `wakeResume.enabled` — detect host sleep/wake and resume work on wake.
    pub enabled: bool,
    /// `wakeResume.thresholdSeconds` — minimum suspend duration (seconds) that
    /// counts as a sleep; also the resume/enrollment gate.
    pub threshold_seconds: u32,
}

impl Default for WakeResumeSettings {
    fn default() -> Self {
        Self {
            enabled: DEFAULT_WAKE_RESUME_ENABLED,
            threshold_seconds: DEFAULT_WAKE_RESUME_THRESHOLD_SECONDS,
        }
    }
}

/// `[prMonitor]` — centralized PR-monitor loop knobs (`prMonitor.*`). All
/// values are read live by the monitor loop, so a change applies without a
/// daemon restart; sub-floor values are clamped at read time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct PrMonitorSettings {
    /// `prMonitor.maxPerAgent` — active monitors per owner, across repositories
    /// and workspaces. Read live on registration/adoption; lowering the limit
    /// preserves existing monitors. Supported range 1–100, clamped at read time.
    pub max_per_agent: u32,
    /// `prMonitor.debounceSeconds` — quiet window a changed PR must observe
    /// before its consolidated wake is delivered.
    pub debounce_seconds: u64,
    /// `prMonitor.pollSeconds` — tick cadence of the centralized monitor
    /// loop and the per-PR poll interval floor (config-file key; not exposed
    /// in the Settings UI).
    pub poll_seconds: u64,
    /// `prMonitor.hourlyRequestBudget` — the forge calls per hour every
    /// background forge job (PR monitor polls, PR refresh, git-root
    /// discovery) of every process shares: the refill rate of the shared
    /// forge budget, which jobs reserve from and settle against. The PR
    /// monitor also stretches its per-PR interval above `pollSeconds` once
    /// the monitored-PR count would exceed it (config-file key; not exposed
    /// in the Settings UI).
    pub hourly_request_budget: u64,
    /// `prMonitor.quotaSharePercent` — the share of the forge's REMAINING
    /// quota (from a shared probe; GitHub probes at most once per minute)
    /// the loop may plan to spend before the window resets. Stretches the
    /// per-PR interval ahead of exhaustion; a host without the signal
    /// falls back to the hourly-budget model alone (config-file key; not
    /// exposed in the Settings UI).
    pub quota_share_percent: u64,
}

impl Default for PrMonitorSettings {
    fn default() -> Self {
        Self {
            max_per_agent: DEFAULT_PR_MONITORS_MAX_PER_AGENT,
            debounce_seconds: DEFAULT_PR_MONITOR_DEBOUNCE_SECONDS,
            poll_seconds: DEFAULT_PR_MONITOR_POLL_SECONDS,
            hourly_request_budget: DEFAULT_PR_MONITOR_HOURLY_REQUEST_BUDGET,
            quota_share_percent: DEFAULT_PR_MONITOR_QUOTA_SHARE_PERCENT,
        }
    }
}

/// `[prCache]` — the shared in-memory PR cache every PR read goes through
/// (`prCache.*`). Read live like `prMonitor.*`; out-of-range values are
/// clamped at read time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct PrCacheSettings {
    /// `prCache.maxAgeSeconds` — how old a cached PR read may be and still
    /// be served to an on-demand reader (`github.pulls.get`,
    /// `ws.pr.snapshot`) without a forge call.
    pub max_age_seconds: u64,
}

impl Default for PrCacheSettings {
    fn default() -> Self {
        Self {
            max_age_seconds: DEFAULT_PR_CACHE_MAX_AGE_SECONDS,
        }
    }
}

/// Default `remoteAgents.purgeIdleAfterDays`: purge idle remote agent
/// checkouts and workspace homes on a runner after 7 days (`0` disables).
pub const DEFAULT_REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS: u32 = 7;

/// `[remoteAgents]` — machine side of daemon-to-daemon remote agents
/// (`remoteAgents.*`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct RemoteAgentsSettings {
    /// `remoteAgents.permission` — how remote agents' provider permission
    /// prompts are answered, since no client is attached.
    pub permission: RemoteAgentPermission,
    /// `remoteAgents.allowHomes` — whether this machine may hold workspace
    /// homes for the backends it is exposed to (default `true`).
    pub allow_homes: bool,
    /// `remoteAgents.workDir` — base directory for remote agent checkouts and
    /// workspace homes (`<workDir>/<8 hex of the credential>/...`). Empty or
    /// omitted uses `<workspace.worktreesLocation>/w` when configured as a
    /// valid plain absolute path, else `~/.intentd/w`; overridden by
    /// `INTENTD_EXECUTOR_WORK_DIR`.
    pub work_dir: Option<String>,
    /// `remoteAgents.purgeIdleAfterDays` — purge remote agent checkouts and
    /// workspace homes on this machine after this many idle days. Defaults to
    /// [`DEFAULT_REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS`] (`7`); `0` turns
    /// automatic cleanup off.
    pub purge_idle_after_days: u32,
}

impl Default for RemoteAgentsSettings {
    fn default() -> Self {
        Self {
            permission: RemoteAgentPermission::default(),
            allow_homes: true,
            work_dir: None,
            purge_idle_after_days: DEFAULT_REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS,
        }
    }
}

impl RemoteAgentsSettings {
    /// The effective `remoteAgents.allowHomes`.
    #[must_use]
    pub fn allows_homes(&self) -> bool {
        self.allow_homes
    }
}

/// Validate and clean an absolute directory setting (tilde-expanded against
/// `abs_home`), rejecting NUL bytes, non-absolute paths, and `..` segments.
fn normalize_plain_abs_dir(
    raw: &str,
    abs_home: Option<&std::path::Path>,
    setting_name: &str,
) -> crate::Result<std::path::PathBuf> {
    use std::path::{Component, PathBuf};

    if raw.contains('\0') {
        return Err(crate::Error::InvalidParams(format!(
            "{setting_name} must not contain NUL bytes"
        )));
    }
    let expanded = match abs_home {
        Some(h) => crate::expand_tilde_with(raw, h),
        None => PathBuf::from(raw),
    };
    if !expanded.is_absolute() {
        return Err(crate::Error::InvalidParams(format!(
            "{setting_name} must be an absolute path, got `{raw}`"
        )));
    }
    let mut clean = PathBuf::new();
    for comp in expanded.components() {
        match comp {
            Component::ParentDir => {
                return Err(crate::Error::InvalidParams(format!(
                    "{setting_name} must not contain `..` segments, got `{raw}`"
                )));
            }
            Component::CurDir => {}
            other => clean.push(other.as_os_str()),
        }
    }
    Ok(clean)
}

/// Resolve the base directory for runner checkouts (`remoteAgents.workDir` or
/// `INTENTD_EXECUTOR_WORK_DIR`), expanding `~` against `home` for configured
/// values. When `configured` is empty or unset, defaults to
/// `<worktrees_location>/w` when `worktrees_location` resolves to a valid plain
/// absolute path, and otherwise falls back to `<home>/.intentd/w`.
///
/// The returned path is stripped of redundant `.` segments and trailing slashes
/// and rejects `..` parent-directory segments so pointer readers (`read_home`,
/// `read_workspace_home`) always round-trip every accepted path.
///
/// # Errors
///
/// Returns `Error::InvalidParams` when a non-empty configured
/// `remoteAgents.workDir` contains a NUL byte, contains `..` segments, or does
/// not resolve to an absolute path.
pub fn resolve_remote_agents_work_dir(
    configured: Option<&str>,
    worktrees_location: Option<&str>,
    home: Option<&std::path::Path>,
) -> crate::Result<Option<std::path::PathBuf>> {
    use std::path::{Component, PathBuf};

    let abs_home = home.filter(|h| h.is_absolute());
    if let Some(raw) = configured.map(str::trim).filter(|s| !s.is_empty()) {
        return normalize_plain_abs_dir(raw, abs_home, "remoteAgents.workDir").map(Some);
    }
    if let Some(raw_wt) = worktrees_location.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(clean_wt) =
            normalize_plain_abs_dir(raw_wt, abs_home, "workspace.worktreesLocation")
        {
            return Ok(Some(clean_wt.join("w")));
        }
    }
    Ok(abs_home.map(|h| {
        let mut clean = PathBuf::new();
        for comp in h.components() {
            if !matches!(comp, Component::CurDir) {
                clean.push(comp.as_os_str());
            }
        }
        clean.join(".intentd").join("w")
    }))
}

/// Normalize an absolute path for overlap comparison, resolving symlinks on
/// existing prefixes *before* folding `..` segments so `/link/../target`
/// matches kernel resolution even when `target` does not exist yet.
fn normalize_for_overlap(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::{Component, PathBuf};

    if path.exists() {
        if let Ok(canon) = crate::canonicalize(path) {
            return canon;
        }
    }
    let mut resolved = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                resolved.pop();
            }
            other => {
                resolved.push(other.as_os_str());
                if resolved.exists() {
                    if let Ok(canon) = crate::canonicalize(&resolved) {
                        resolved = canon;
                    }
                }
            }
        }
    }
    resolved
}

/// Whether `parent` equals or encloses `child` after symlink-aware normalization.
#[must_use]
pub fn path_contains(parent: &std::path::Path, child: &std::path::Path) -> bool {
    let np = normalize_for_overlap(parent);
    let nc = normalize_for_overlap(child);
    crate::canonical_path_starts_with(&nc, &np)
}

/// Whether `a` and `b` are the same directory or one lies inside the other.
#[must_use]
pub fn paths_overlap(a: &std::path::Path, b: &std::path::Path) -> bool {
    let na = normalize_for_overlap(a);
    let nb = normalize_for_overlap(b);
    crate::canonical_path_starts_with(&na, &nb) || crate::canonical_path_starts_with(&nb, &na)
}

/// Whether `a` and `b` refer to the same directory after symlink-aware
/// normalization.
#[must_use]
pub fn paths_same_dir(a: &std::path::Path, b: &std::path::Path) -> bool {
    let na = normalize_for_overlap(a);
    let nb = normalize_for_overlap(b);
    crate::canonical_path_starts_with(&na, &nb) && crate::canonical_path_starts_with(&nb, &na)
}

/// `remoteAgents.permission` values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RemoteAgentPermission {
    #[default]
    AllowAll,
    AutoByRisk,
    DenyAll,
}

/// `[daemon]` — how this daemon runs (`daemon.*`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct DaemonSettings {
    /// `daemon.mode` — `regular` (default), `node` or `orchestrator`.
    /// Changeable only over the local UDS seat; read once at startup.
    pub mode: DaemonMode,
}

/// Wire path of the `daemon.mode` setting.
pub const DAEMON_MODE_SETTING: &str = "daemon.mode";

/// The `settings.*` key families a daemon in node mode reads and writes;
/// any other key is refused with `node-mode`.
pub const NODE_MODE_SETTING_PREFIXES: &[&str] = &["remoteAgents.", "daemon.", "server."];

/// Whether a daemon in node mode reads and writes the setting at `path`.
#[must_use]
pub fn node_mode_setting_allowed(path: &str) -> bool {
    NODE_MODE_SETTING_PREFIXES
        .iter()
        .any(|prefix| path.starts_with(prefix))
}

/// `daemon.mode` values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DaemonMode {
    /// The full daemon: workspaces, local agents and their background work.
    #[default]
    Regular,
    /// Orchestration off: the daemon serves only the node-mode method list
    /// and runs agents for the backends it is exposed to.
    Node,
    /// Orchestration on, local agent execution off: every agent runs on an
    /// exposed machine or a cloud machine, and the daemon never starts a
    /// provider process itself.
    Orchestrator,
}

impl DaemonMode {
    /// Parse a wire/TOML mode name (`regular`, `node`, or `orchestrator`).
    #[must_use]
    pub fn from_wire(value: &str) -> Option<Self> {
        match value {
            "regular" => Some(Self::Regular),
            "node" => Some(Self::Node),
            "orchestrator" => Some(Self::Orchestrator),
            _ => None,
        }
    }

    /// Enforce the one-way daemon mode upgrade ladder:
    /// `node` (runner) -> `orchestrator` -> `regular` (host).
    ///
    /// Same-mode writes are no-ops. Downgrades are rejected with a detailed
    /// explanation so users never lose access to workspaces or strand
    /// in-flight local agents.
    ///
    /// # Errors
    ///
    /// Returns a detailed explanation when transitioning from `self` to
    /// `target` is disallowed.
    pub fn check_transition_to(self, target: Self) -> std::result::Result<(), &'static str> {
        match (self, target) {
            (Self::Regular, Self::Regular)
            | (Self::Node, Self::Node | Self::Orchestrator | Self::Regular)
            | (Self::Orchestrator, Self::Orchestrator | Self::Regular) => Ok(()),
            (Self::Regular, Self::Node) => Err(
                "cannot switch daemon.mode from regular (host) to node (runner): a host holds \
                 your workspaces, notes, and agent history, and switching to runner mode turns \
                 off local orchestration so you would lose access to your workspaces. A host can \
                 already run agents for other hosts (expose it in Settings -> Machines). To \
                 replace this host with a runner-only install, run `intentd uninstall` first \
                 (your workspaces on disk are kept) and reinstall in runner mode.",
            ),
            (Self::Orchestrator, Self::Node) => Err(
                "cannot switch daemon.mode from orchestrator to node (runner): an orchestrator \
                 holds your workspaces, notes, and remote agent history, and switching to runner \
                 mode turns off orchestration so you would lose access to your workspaces. To \
                 replace this orchestrator with a runner-only install, run `intentd uninstall` \
                 first (your workspaces on disk are kept) and reinstall in runner mode.",
            ),
            (Self::Regular, Self::Orchestrator) => Err(
                "cannot switch daemon.mode from regular (host) to orchestrator: this host may \
                 have in-flight or local agents running on this computer, and an orchestrator \
                 never runs agents locally. Wait for local agent work to finish, then run \
                 `intentd uninstall` (your workspaces on disk are kept) and install fresh in \
                 orchestrator mode, or install orchestrator mode on a fresh machine.",
            ),
        }
    }
}

/// `[updates]` — idle-triggered update-check knobs (`updates.*`). The raw
/// values are kept as parsed; consumers read them through the `effective_*`
/// accessors, which clamp sub-floor values up to their floors (mirroring the
/// `prMonitor.*` read-time clamp).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct UpdatesSettings {
    /// `updates.checkOnIdle` — ask the sitter (via `SIGUSR2`) to check for
    /// updates once the daemon has been continuously idle.
    pub check_on_idle: bool,
    /// `updates.idleCheckIntervalMinutes` — minimum spacing (minutes) between
    /// two idle-triggered checks, also applied from process start.
    pub idle_check_interval_minutes: u32,
    /// `updates.idleGraceSeconds` — how long (seconds) the daemon must be
    /// continuously idle before requesting a check.
    pub idle_grace_seconds: u32,
}

impl UpdatesSettings {
    /// `idleCheckIntervalMinutes` clamped up to
    /// [`MIN_UPDATES_IDLE_CHECK_INTERVAL_MINUTES`].
    #[must_use]
    pub fn effective_idle_check_interval_minutes(&self) -> u32 {
        self.idle_check_interval_minutes
            .max(MIN_UPDATES_IDLE_CHECK_INTERVAL_MINUTES)
    }

    /// `idleGraceSeconds` clamped up to [`MIN_UPDATES_IDLE_GRACE_SECONDS`].
    #[must_use]
    pub fn effective_idle_grace_seconds(&self) -> u32 {
        self.idle_grace_seconds.max(MIN_UPDATES_IDLE_GRACE_SECONDS)
    }
}

impl Default for UpdatesSettings {
    fn default() -> Self {
        Self {
            check_on_idle: DEFAULT_UPDATES_CHECK_ON_IDLE,
            idle_check_interval_minutes: DEFAULT_UPDATES_IDLE_CHECK_INTERVAL_MINUTES,
            idle_grace_seconds: DEFAULT_UPDATES_IDLE_GRACE_SECONDS,
        }
    }
}

/// Accept both TOML integers and floats for `f64` fields, so `volume = 1`
/// parses the same as `volume = 1.0` (users hand-edit this file).
fn de_lenient_f64<'de, D>(deserializer: D) -> std::result::Result<f64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct V;
    impl serde::de::Visitor<'_> for V {
        type Value = f64;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a number")
        }
        fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<f64, E> {
            Ok(v)
        }
        // Precision loss beyond 2^53 is accepted for JSON-sourced numbers.
        #[expect(clippy::cast_precision_loss)]
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<f64, E> {
            Ok(v as f64)
        }
        // Precision loss beyond 2^53 is accepted for JSON-sourced numbers.
        #[expect(clippy::cast_precision_loss)]
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<f64, E> {
            Ok(v as f64)
        }
    }
    deserializer.deserialize_any(V)
}

/// Normalize a blank optional string to `None`, so a key left as `""` in the
/// file (or cleared with an empty string over the wire) reads as unset rather
/// than as an explicit empty value.
fn de_blank_as_none<'de, D>(deserializer: D) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw: Option<String> = Option::deserialize(deserializer)?;
    Ok(raw.filter(|v| !v.trim().is_empty()))
}

/// Dotted wire paths that older daemons persisted in `config.toml` but that
/// have since moved back to the `SQLite` `settings` table or been removed from
/// the product entirely. A file containing one of these still parses via
/// [`SettingsFile::parse_str_with_legacy`] — the value is captured so the
/// composition root can run a one-time import-into-SQLite (or discard, for
/// keys with no catalog entry) + strip-from-file at boot. Any other unknown
/// key remains a hard parse error. `ai` covers the whole retired `[ai]`
/// table (the app drives AI via ACP agent providers, not a direct provider).
/// `server.listenMode` is retired outright: the daemon always serves UDS and
/// the TCP/WSS listener is governed by `server.wsApi.enabled` — the value is
/// discarded (no catalog entry remains) and stripped from the file.
/// `workspace.autoFetch` is likewise retired outright (the periodic-fetch
/// feature was removed) — discarded and stripped. `backgroundAgents` covers
/// the whole renamed `[backgroundAgents]` table (monorepo#1729): its captured
/// values are migrated into the `quickActions.*` keys at boot and the table is
/// then stripped. `remoteAgents.enabled` and the `[experimental]` table (its
/// only key was `remoteAgents`) are the retired remote-agent switches: remote
/// agents need no daemon setting, so both are discarded and stripped.
/// `workspace.cowIsolation` is retired outright too: local-repository
/// workspaces are always linked worktrees and `CoW` is used only to hydrate
/// from the repo cache — discarded and stripped.
pub const LEGACY_SETTINGS_PATHS: &[&str] = &[
    "model.workspaceOverrides",
    "ai",
    "server.listenMode",
    "workspace.autoFetch",
    "backgroundAgents",
    "agents.flushQueuedMessages",
    "remoteAgents.enabled",
    "experimental",
    "workspace.cowIsolation",
];

/// Whether `key` is a valid `providers.fastMode` key: a Fast mode capable
/// base provider id, or a well-formed profile reference of one
/// (`<base>@<id>`, id matching `^[a-z0-9][a-z0-9-]{0,31}$`). Existence of
/// the profile is checked by the daemon's `settings.update` front door.
fn is_fast_mode_key(key: &str) -> bool {
    const BASES: [&str; 2] = ["claude-code", "codex"];
    let Some((base, id)) = key.split_once('@') else {
        return BASES.contains(&key);
    };
    let bytes = id.as_bytes();
    BASES.contains(&base)
        && !bytes.is_empty()
        && bytes.len() <= 32
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Legacy values captured during a tolerant parse: dotted wire path → the
/// JSON shape of the TOML value found in the file.
pub type LegacySettings = BTreeMap<String, serde_json::Value>;

impl SettingsFile {
    /// Parse `text` as a strict `config.toml`. Unknown keys (including
    /// [`LEGACY_SETTINGS_PATHS`]), wrong types, and bad enum values are
    /// rejected; the error message names the offending key path (camelCase,
    /// dotted) plus the TOML line/column context.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` if the TOML fails to parse, contains unknown keys or wrong types, or fails semantic validation.
    pub fn parse_str(text: &str) -> Result<Self> {
        let de = toml::de::Deserializer::parse(text).map_err(|e| {
            let detail = e.to_string();
            Error::InvalidInput(format!("invalid config.toml: {}", detail.trim_end()))
        })?;
        let file: SettingsFile = serde_path_to_error::deserialize(de).map_err(|e| {
            let key_path = e.path().to_string();
            let detail = e.into_inner().to_string();
            let detail = detail.trim_end();
            if key_path.is_empty() || key_path == "." {
                Error::InvalidInput(format!("invalid config.toml: {detail}"))
            } else {
                Error::InvalidInput(format!("invalid config.toml at `{key_path}`: {detail}"))
            }
        })?;
        // Normalize BEFORE validating so semantic checks (present and
        // future) always observe split values — the same shape every
        // downstream consumer sees.
        let mut file = file;
        file.normalize_legacy_compounds();
        file.validate()?;
        Ok(file)
    }

    /// Parse `text` like [`SettingsFile::parse_str`], but tolerate the known
    /// [`LEGACY_SETTINGS_PATHS`]: their values are removed from the document
    /// before the strict parse and returned in the legacy map (dotted wire
    /// path → JSON value) so the caller can import them into `SQLite` and strip
    /// the file. Every **other** unknown key is still a hard error.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` under the same conditions as [`SettingsFile::parse_str`], with the legacy paths tolerated.
    pub fn parse_str_with_legacy(text: &str) -> Result<(Self, LegacySettings)> {
        let raw: toml::Table = text.parse().map_err(|e: toml::de::Error| {
            Error::InvalidInput(format!("invalid config.toml: {e}"))
        })?;
        let mut legacy = LegacySettings::new();
        let mut pruned = raw;
        for &path in LEGACY_SETTINGS_PATHS {
            if let Some(value) = toml_table_remove(&mut pruned, path) {
                let json = serde_json::to_value(&value).map_err(|e| {
                    Error::InvalidInput(format!(
                        "invalid config.toml at `{path}`: not representable as JSON: {e}"
                    ))
                })?;
                legacy.insert(path.to_string(), json);
            }
        }
        if legacy.is_empty() {
            // Common case: no legacy keys — the plain strict parse keeps the
            // precise TOML line/column error context.
            return Ok((Self::parse_str(text)?, legacy));
        }
        let file: SettingsFile = serde_path_to_error::deserialize(toml::Value::Table(pruned))
            .map_err(|e| {
                let key_path = e.path().to_string();
                let detail = e.into_inner().to_string();
                let detail = detail.trim_end();
                if key_path.is_empty() || key_path == "." {
                    Error::InvalidInput(format!("invalid config.toml: {detail}"))
                } else {
                    Error::InvalidInput(format!("invalid config.toml at `{key_path}`: {detail}"))
                }
            })?;
        // Normalize before validating — see `parse_str`.
        let mut file = file;
        file.normalize_legacy_compounds();
        file.validate()?;
        Ok((file, legacy))
    }

    /// Normalize legacy compound `provider:model` values on read (the
    /// settings model triple): user-authored TOML that predates the bare-id
    /// wire contract is split, never rejected.
    ///
    /// - A compound `model.default` splits at the first `:`: the prefix
    ///   fills `model.defaultProvider` when that key is unset (an explicit
    ///   split-form value always wins), the remainder becomes the bare
    ///   `model.default`. Blank halves read as unset.
    /// - A `model.providerDefaults` entry whose value carries its own map
    ///   key as the prefix (`codex = "codex:gpt-5"`) is stripped to the bare
    ///   id, with both halves trimmed exactly like `model.default`; a blank
    ///   remainder (`codex = "codex:"`) reads as unset (the entry is
    ///   removed). A foreign prefix is left as-is — the read-side ownership
    ///   guards drop it per use, exactly like any other foreign model id.
    ///
    /// Runs in both parse entry points BEFORE `validate()`, so semantic
    /// validation and every layer built on a parsed file (registry
    /// snapshots, effective JSON, consumers) observe only split values; a
    /// legacy file behaves identically to its split form. The on-disk TOML
    /// is deliberately NOT rewritten.
    fn normalize_legacy_compounds(&mut self) {
        if let Some((provider, model)) = self
            .model
            .default
            .as_deref()
            .and_then(|raw| raw.split_once(':'))
        {
            let provider = provider.trim();
            let model = model.trim();
            if self.model.default_provider.is_none() && !provider.is_empty() {
                self.model.default_provider = Some(provider.to_string());
            }
            self.model.default = (!model.is_empty()).then(|| model.to_string());
        }
        for (provider, value) in &mut self.model.provider_defaults {
            if let Some(rest) = value
                .trim()
                .strip_prefix(provider.as_str())
                .map(str::trim_start)
                .and_then(|r| r.strip_prefix(':'))
            {
                *value = rest.trim().to_string();
            }
        }
        // A stripped-to-blank remainder reads as unset, mirroring
        // `model.default = "codex:"`.
        self.model.provider_defaults.retain(|_, v| !v.is_empty());
    }

    /// Range/semantic checks the type system cannot express. Errors name the
    /// offending key with its dotted camelCase path.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` naming the offending key when a value is out of range.
    pub fn validate(&self) -> Result<()> {
        fn bad(key: &str, msg: &str) -> Error {
            Error::InvalidInput(format!("invalid config.toml at `{key}`: {msg}"))
        }
        SharingSettings::normalize_machine_name(&self.sharing.machine_name)?;
        if self
            .providers
            .fast_mode
            .keys()
            .any(|id| !is_fast_mode_key(id))
        {
            return Err(bad(
                "providers.fastMode",
                "only claude-code and codex (or one of their named profiles) support Fast mode",
            ));
        }
        let mut seen_order = std::collections::BTreeSet::new();
        for id in &self.providers.order {
            if id.is_empty() || id.trim() != id || id.contains('@') {
                return Err(bad(
                    "providers.order",
                    "entries must be non-empty trimmed base provider ids without `@`",
                ));
            }
            if !seen_order.insert(id.as_str()) {
                return Err(bad(
                    "providers.order",
                    &format!("duplicate provider id `{id}`"),
                ));
            }
        }
        let v = self.notifications.volume;
        if !(0.0..=1.0).contains(&v) {
            return Err(bad(
                "notifications.volume",
                &format!("must be between 0 and 1, got {v}"),
            ));
        }
        if self.server.port < 1024 {
            return Err(bad(
                "server.port",
                &format!("must be between 1024 and 65535, got {}", self.server.port),
            ));
        }
        if self.server.ws_api.port < 1024 {
            return Err(bad(
                "server.wsApi.port",
                &format!(
                    "must be between 1024 and 65535, got {}",
                    self.server.ws_api.port
                ),
            ));
        }
        // Reject invalid bind sets at write time (settings.update
        // re-validates through here) instead of deferring the failure to the
        // next listener start (monorepo#2900 review): every entry a valid IP,
        // no duplicates, unspecified (0.0.0.0/::) only alone (monorepo#3314).
        if let Err(msg) = self.server.bind_address.resolve() {
            return Err(bad("server.bindAddress", &msg));
        }
        // Mirrors the catalog bound so a hand-edited config.toml cannot boot a
        // cap the `settings.update` RPC would have rejected (`0` = unlimited).
        if self.server.max_outstanding_rpcs > 100_000 {
            return Err(bad(
                "server.maxOutstandingRpcs",
                &format!(
                    "must be 0 (unlimited) or between 1 and 100000, got {}",
                    self.server.max_outstanding_rpcs
                ),
            ));
        }
        if self.agents.max_concurrent > 200 {
            return Err(bad(
                "agents.maxConcurrent",
                &format!(
                    "must be between 0 and 200, got {}",
                    self.agents.max_concurrent
                ),
            ));
        }
        if let Some(mb) = self.agents.memory_budget_mb {
            if mb > 1_024_000 {
                return Err(bad(
                    "agents.memoryBudgetMb",
                    &format!("must be absent (auto), 0 (off), or between 1 and 1024000, got {mb}"),
                ));
            }
        }
        if let Some(mb) = self.agents.workload_memory_max_mb {
            if mb > 1_024_000 {
                return Err(bad(
                    "agents.workloadMemoryMaxMb",
                    &format!("must be absent (auto), 0 (off), or between 1 and 1024000, got {mb}"),
                ));
            }
        }
        if let Some(mb) = self.agents.acp_node_max_old_space_mb {
            if !(ACP_NODE_MAX_OLD_SPACE_MB_MIN..=ACP_NODE_MAX_OLD_SPACE_MB_MAX).contains(&mb) {
                return Err(bad(
                    "agents.acpNodeMaxOldSpaceMb",
                    &format!(
                        "must be absent (default {}) or between {ACP_NODE_MAX_OLD_SPACE_MB_MIN} and {ACP_NODE_MAX_OLD_SPACE_MB_MAX}, got {mb}",
                        crate::config::DEFAULT_ACP_NODE_MAX_OLD_SPACE_MB
                    ),
                ));
            }
        }
        // No `0` escape hatch here (unlike maxOutstandingRpcs): an unbounded
        // adapter spawn is the monorepo#2062 failure itself, so a hand-edited
        // config.toml cannot boot without a ceiling.
        let adapters = self.agents.max_concurrent_adapters;
        if !(1..=MAX_CONCURRENT_ADAPTERS_LIMIT).contains(&adapters) {
            return Err(bad(
                "agents.maxConcurrentAdapters",
                &format!("must be between 1 and {MAX_CONCURRENT_ADAPTERS_LIMIT}, got {adapters}"),
            ));
        }
        // Minimum 1, no unlimited value: the cap is the runaway-spawn guard,
        // so a hand-edited config.toml cannot disable it.
        let top_level = self.agents.max_top_level_agents;
        if top_level < 1 {
            return Err(bad(
                "agents.maxTopLevelAgents",
                &format!("must be at least 1, got {top_level}"),
            ));
        }
        let sub_agents = self.agents.max_sub_agents;
        if sub_agents < 1 {
            return Err(bad(
                "agents.maxSubAgents",
                &format!("must be at least 1, got {sub_agents}"),
            ));
        }
        let max_depth = self.agents.max_delegation_depth;
        if max_depth > MAX_DELEGATION_DEPTH_LIMIT {
            return Err(bad(
                "agents.maxDelegationDepth",
                &format!("must be between 0 and {MAX_DELEGATION_DEPTH_LIMIT}, got {max_depth}"),
            ));
        }
        let replay_chars = self.agents.history_replay_tool_content_chars;
        if !(HISTORY_REPLAY_TOOL_CONTENT_CHARS_MIN..=HISTORY_REPLAY_TOOL_CONTENT_CHARS_MAX)
            .contains(&replay_chars)
        {
            return Err(bad(
                "agents.historyReplayToolContentChars",
                &format!(
                    "must be between {HISTORY_REPLAY_TOOL_CONTENT_CHARS_MIN} and {HISTORY_REPLAY_TOOL_CONTENT_CHARS_MAX}, got {replay_chars}"
                ),
            ));
        }
        let retention_days = self.agents.tool_payload_retention_days;
        if retention_days > TOOL_PAYLOAD_RETENTION_DAYS_MAX {
            return Err(bad(
                "agents.toolPayloadRetentionDays",
                &format!(
                    "must be 0 (keep forever) or between 1 and {TOOL_PAYLOAD_RETENTION_DAYS_MAX}, got {retention_days}"
                ),
            ));
        }
        for (path, tokens) in [
            (
                "agents.resumePromptThresholdTokens",
                self.agents.resume_prompt_threshold_tokens,
            ),
            (
                "agents.autoCompactThresholdTokens",
                self.agents.auto_compact_threshold_tokens,
            ),
            (
                "agents.turnCompactClaudeThresholdTokens",
                self.agents.turn_compact_claude_threshold_tokens,
            ),
            (
                "agents.turnCompactCodexThresholdTokens",
                self.agents.turn_compact_codex_threshold_tokens,
            ),
        ] {
            if !(CONTEXT_THRESHOLD_TOKENS_MIN..=CONTEXT_THRESHOLD_TOKENS_MAX).contains(&tokens) {
                return Err(bad(
                    path,
                    &format!(
                        "must be between {CONTEXT_THRESHOLD_TOKENS_MIN} and {CONTEXT_THRESHOLD_TOKENS_MAX}, got {tokens}"
                    ),
                ));
            }
        }
        let image_turns = self.agents.image_retention_turns;
        if image_turns > IMAGE_RETENTION_TURNS_MAX {
            return Err(bad(
                "agents.imageRetentionTurns",
                &format!(
                    "must be 0 (keep every image) or between 1 and {IMAGE_RETENTION_TURNS_MAX}, got {image_turns}"
                ),
            ));
        }
        let cache_hours = self.workspace.repo_cache_refresh_hours;
        if cache_hours > REPO_CACHE_REFRESH_HOURS_MAX {
            return Err(bad(
                "workspace.repoCacheRefreshHours",
                &format!(
                    "must be 0 (off) or between 1 and {REPO_CACHE_REFRESH_HOURS_MAX}, got {cache_hours}"
                ),
            ));
        }
        let script_hours = self.scripts.output_retention_hours;
        if script_hours > SCRIPT_OUTPUT_RETENTION_HOURS_MAX {
            return Err(bad(
                "scripts.outputRetentionHours",
                &format!(
                    "must be 0 (keep until deleted) or between 1 and {SCRIPT_OUTPUT_RETENTION_HOURS_MAX}, got {script_hours}"
                ),
            ));
        }
        let low_gb = self.storage.low_space_threshold_gb;
        if !(crate::storage::STORAGE_LOW_SPACE_THRESHOLD_GB_MIN
            ..=crate::storage::STORAGE_LOW_SPACE_THRESHOLD_GB_MAX)
            .contains(&low_gb)
        {
            return Err(bad(
                "storage.lowSpaceThresholdGb",
                &format!(
                    "must be between {} and {}, got {low_gb}",
                    crate::storage::STORAGE_LOW_SPACE_THRESHOLD_GB_MIN,
                    crate::storage::STORAGE_LOW_SPACE_THRESHOLD_GB_MAX
                ),
            ));
        }
        let target_gb = self.storage.target_free_space_gb;
        if !(crate::storage::STORAGE_TARGET_FREE_SPACE_GB_MIN
            ..=crate::storage::STORAGE_TARGET_FREE_SPACE_GB_MAX)
            .contains(&target_gb)
        {
            return Err(bad(
                "storage.targetFreeSpaceGb",
                &format!(
                    "must be between {} and {}, got {target_gb}",
                    crate::storage::STORAGE_TARGET_FREE_SPACE_GB_MIN,
                    crate::storage::STORAGE_TARGET_FREE_SPACE_GB_MAX
                ),
            ));
        }
        let horizon_h = self.storage.predict_horizon_hours;
        if !(crate::storage::STORAGE_PREDICT_HORIZON_HOURS_MIN
            ..=crate::storage::STORAGE_PREDICT_HORIZON_HOURS_MAX)
            .contains(&horizon_h)
        {
            return Err(bad(
                "storage.predictHorizonHours",
                &format!(
                    "must be between {} and {}, got {horizon_h}",
                    crate::storage::STORAGE_PREDICT_HORIZON_HOURS_MIN,
                    crate::storage::STORAGE_PREDICT_HORIZON_HOURS_MAX
                ),
            ));
        }
        let idle_h = self.storage.idle_artifact_age_hours;
        if !(crate::storage::STORAGE_IDLE_ARTIFACT_AGE_HOURS_MIN
            ..=crate::storage::STORAGE_IDLE_ARTIFACT_AGE_HOURS_MAX)
            .contains(&idle_h)
        {
            return Err(bad(
                "storage.idleArtifactAgeHours",
                &format!(
                    "must be between {} and {}, got {idle_h}",
                    crate::storage::STORAGE_IDLE_ARTIFACT_AGE_HOURS_MIN,
                    crate::storage::STORAGE_IDLE_ARTIFACT_AGE_HOURS_MAX
                ),
            ));
        }
        // No `0`/unlimited value: the per-run cap is the disk-growth guard.
        let script_bytes = self.scripts.output_max_bytes_per_run;
        if !(SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN..=SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX)
            .contains(&script_bytes)
        {
            return Err(bad(
                "scripts.outputMaxBytesPerRun",
                &format!(
                    "must be between {SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN} and {SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX}, got {script_bytes}"
                ),
            ));
        }
        let chars = self.workspace_api.max_output_chars;
        if chars != 0 && !(1_000..=10_000_000).contains(&chars) {
            return Err(bad(
                "workspaceApi.maxOutputChars",
                &format!("must be 0 (unlimited) or between 1000 and 10000000, got {chars}"),
            ));
        }
        let terms = self.voice.workspace_vocabulary.max_terms;
        if terms > 100 {
            return Err(bad(
                "voice.workspaceVocabulary.maxTerms",
                &format!("must be between 0 and 100, got {terms}"),
            ));
        }
        // Mirror the catalog bounds so a hand-edited config.toml cannot admit
        // more guests (or size larger permit pools) than the `settings.update`
        // RPC would allow (`0` = closed / unlimited respectively).
        let guests = self.sharing.max_guests_per_workspace;
        if guests > MAX_SHARING_MAX_GUESTS_PER_WORKSPACE {
            return Err(bad(
                "sharing.maxGuestsPerWorkspace",
                &format!(
                    "must be between 0 and {MAX_SHARING_MAX_GUESTS_PER_WORKSPACE}, got {guests}"
                ),
            ));
        }
        let guest_conns = self.sharing.max_guest_connections;
        if guest_conns > 100_000 {
            return Err(bad(
                "sharing.maxGuestConnections",
                &format!("must be 0 (unlimited) or between 1 and 100000, got {guest_conns}"),
            ));
        }
        let per_guest = self.sharing.max_connections_per_guest;
        if per_guest > 1_000 {
            return Err(bad(
                "sharing.maxConnectionsPerGuest",
                &format!("must be 0 (unlimited) or between 1 and 1000, got {per_guest}"),
            ));
        }
        Ok(())
    }

    /// Load `config.toml` from `path`. When the file does not exist, write
    /// [`DEFAULT_CONFIG_TEMPLATE`] (creating parent directories) and return the
    /// defaults. When it exists, parse it strictly except for the known
    /// [`LEGACY_SETTINGS_PATHS`] (tolerated so a daemon upgrade can boot and
    /// import them; see [`SettingsFile::load_or_init_with_legacy`]) — any
    /// other malformed content is an error, never silently ignored.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` if the file is malformed; `Error::Internal` if reading it or writing the default template fails.
    pub fn load_or_init(path: &Path) -> Result<Self> {
        Self::load_or_init_with_legacy(path).map(|(file, _)| file)
    }

    /// Like [`SettingsFile::load_or_init`], but also return the captured
    /// legacy values (dotted wire path → JSON value; empty when the file has
    /// none) so the composition root can run the one-time import-and-strip.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` if the file is malformed; `Error::Internal` if reading it or writing the default template fails.
    pub fn load_or_init_with_legacy(path: &Path) -> Result<(Self, LegacySettings)> {
        match std::fs::read_to_string(path) {
            Ok(text) => Self::parse_file_text(path, &text),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        Error::Internal(format!(
                            "could not create config directory {}: {e}",
                            parent.display()
                        ))
                    })?;
                }
                std::fs::write(path, DEFAULT_CONFIG_TEMPLATE).map_err(|e| {
                    Error::Internal(format!(
                        "could not write default config {}: {e}",
                        path.display()
                    ))
                })?;
                Ok((Self::default(), LegacySettings::new()))
            }
            Err(err) => Err(Error::Internal(format!(
                "could not read config {}: {err}",
                path.display()
            ))),
        }
    }

    /// Read `path` like [`SettingsFile::load_or_init`], but never create it:
    /// `None` when the file does not exist. For startup checks that must run
    /// before the daemon writes anything.
    ///
    /// # Errors
    ///
    /// Returns `Error::InvalidInput` if the file is malformed; `Error::Internal` if reading it fails.
    pub fn load_existing(path: &Path) -> Result<Option<Self>> {
        match std::fs::read_to_string(path) {
            Ok(text) => Self::parse_file_text(path, &text).map(|(file, _)| Some(file)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(Error::Internal(format!(
                "could not read config {}: {err}",
                path.display()
            ))),
        }
    }

    /// [`SettingsFile::parse_str_with_legacy`] with the file's path in the
    /// error.
    fn parse_file_text(path: &Path, text: &str) -> Result<(Self, LegacySettings)> {
        Self::parse_str_with_legacy(text).map_err(|e| match e {
            Error::InvalidInput(msg) => Error::InvalidInput(format!("{}: {msg}", path.display())),
            other => other,
        })
    }
}

/// Remove a dotted path from a parsed TOML table, returning the value when it
/// was present (no-op `None` otherwise). Empties left behind are kept — the
/// comment-preserving file strip is the registry's concern, not this parse.
fn toml_table_remove(table: &mut toml::Table, path: &str) -> Option<toml::Value> {
    let segs: Vec<&str> = path.split('.').collect();
    let (last, parents) = segs.split_last().expect("dotted path is never empty");
    let mut cur = table;
    for seg in parents {
        cur = cur.get_mut(*seg)?.as_table_mut()?;
    }
    cur.remove(*last)
}

/// The fully-commented default `config.toml` written by
/// [`SettingsFile::load_or_init`] when no file exists. Every key appears with
/// its default value (or a commented-out example when there is no default),
/// annotated with its catalog label and description — except
/// `agentFeatures.taskGraph` (intent-hq/monorepo#2643) and
/// `agentFeatures.peerAgents`, deliberately not seeded so configs without
/// those keys track default flips automatically.
/// Parsing this template must yield exactly [`SettingsFile::default`]
/// (enforced by a unit test).
pub const DEFAULT_CONFIG_TEMPLATE: &str = r#"# intentd configuration (non-secret settings).
#
# Strictly parsed: unknown keys, wrong types, and out-of-range values are
# startup errors. Secrets (API tokens, MCP server configs) never live here --
# they belong in .secrets.json next to this file.

[providers]
# Enabled providers -- providers offered to users (id -> enabled).
# enabled = { claude-code = true }
# Provider order -- display order for enabled providers in settings and model pickers.
# order = ["claude-code", "codex"]
# Provider paths -- per-provider CLI path overrides.
paths = {}

[model]
# Default model -- fallback model for new agents (a bare model id; pair with
# defaultProvider).
# default = "claude-sonnet-4-5"
# Default provider -- the provider leg of the default-model triple: the
# provider new agents run on when none is requested explicitly.
# defaultProvider = "claude-code"
# Provider default models -- default model per provider.
providerDefaults = {}
# Default reasoning effort -- fallback reasoning effort for new agents; the
# value is provider-defined and stored as-is, and a blank value means unset.
# defaultReasoningEffort = "high"

[quickActions]
# Quick action models -- model per single-shot quick action (commit, pr,
# review, walkthrough); never applied to agent sessions. Blank or absent
# uses the provider default.
typeOverrides = {}
# Per-action effort -- provider-defined; blank or absent uses the provider
# default.
typeReasoningEffortOverrides = {}
# Quick action provider settings -- per-provider quick-action settings.
providerSettings = {}

[specialists]
# Default specialist -- specialist applied when none is chosen.
# default = "developer"

[workspace]
# Branch prefix -- prefix for agent-created branches.
# branchPrefix = "agent/"
# Worktrees location -- directory for created worktrees.
# worktreesLocation = "/path/to/worktrees"
# SSH key path -- path to the SSH key used for git.
# sshKeyPath = "~/.ssh/id_ed25519"
# Default shell -- shell used for terminals/scripts.
# defaultShell = "/bin/zsh"
# Auto-archive -- archive workspaces idle for this many days (0 = off);
# workspaces with uncommitted changes or unpushed commits are skipped.
autoArchiveIdleAfterDays = 0
# Purge archived workspaces -- delete the folders of workspaces archived
# longer than this many days; conversations, notes and the git branch are
# kept, and folders with uncommitted changes are skipped (absent = off).
# purgeArchivedAfterDays = 7
# Repo cache refresh hours -- hours between fresh clones of a cached repository
# whose .intent/config.json sets cacheWarmScript; the script runs in each fresh
# clone so new workspaces copy its output (0 = off, max 720; read live).
repoCacheRefreshHours = 24

[git]
# Auto-commit -- allow agents to commit without explicit user request.
autoCommit = true

[mcp]
# Enable user MCP servers -- start user-scoped MCP servers.
enableUserServers = true
# Disabled MCP servers -- server ids that stay stopped.
disabledServers = []

[notifications]
# Notifications enabled -- whether app notifications are enabled.
enabled = true
# Notification sounds -- whether notification sounds are enabled.
soundEnabled = true
# Sound only when unfocused -- only play notification sounds when the app is
# unfocused.
soundOnlyWhenUnfocused = true
# Notification volume -- notification sound volume from 0 to 1.
volume = 0.5

[rtk]
# RTK enabled -- enable RTK compressed CLI output mode in agent prompts.
enabled = false

[push]
# Push relay -- publish workspace activity to the push relay for iOS Live
# Activities and alerts.
relayEnabled = false

[server]
# Socket path -- Unix socket path for the UDS listener.
# socketPath = "/path/to/intentd.sock"
# Bind address -- address(es) the TCP listener binds: a single IP or a list of
# IPs (e.g. ["192.168.1.7", "100.64.0.3"] -- one listener per address, same
# port); 0.0.0.0 exposes it on every interface, including untrusted networks.
bindAddress = "127.0.0.1"
# Backend connection port is configured under [server.wsApi] below.
# The legacy [server] port value is accepted but unused by listeners.
# Origin allow-list -- permitted WS origins.
# originAllowList = ["https://example.com"]
# Max outstanding RPCs -- daemon-wide cap on outstanding slow-path RPCs across
# every connection; over-limit requests are rejected with -32011 "Server
# overloaded" (0 = unlimited; changes apply on daemon restart).
maxOutstandingRpcs = 256

[server.wsApi]
# WS API enabled -- enable the TCP/WSS listener at runtime.
enabled = false
# Backend connection port -- omit to select once on first enable, trying 5181 upward.
# The selected port is saved here and required on every later start.
# Set a number (1024-65535) to require that port without selection.
# To deliberately select again, disable WSS, remove this key, and re-enable.
# port = 5181

[server.tunnel]
# Tunnel enabled -- run the bundled tailcat sidecar forwarding tunnel traffic
# to the local WSS port (requires the WSS listener to be enabled).
enabled = false
# DERP URL -- optional self-hosted DERP relay URL; unset uses tailcat's
# default relay.
# derpUrl = "https://derp.example.com"
# Tunnel only -- accept tunnel-forwarded traffic only: the WSS listener binds
# loopback, refusing direct LAN connections.
only = false

[server.tls]
# TLS enabled -- enable TLS for the TCP listener.
enabled = false

[server.auth]
# Auth enabled -- require a bearer token on TCP. The bearer token itself is a
# secret and lives in .secrets.json.
enabled = true

[sharing]
# Name shown to collaborators; empty uses the OS machine name.
# machineName = ""
# Max guests per workspace -- guests one workspace admits besides its owner;
# open invites count at mint time, collaborators at join time (0-100, 0
# closes every workspace to guests).
maxGuestsPerWorkspace = 10
# Max guest connections -- listener-wide cap on concurrent WSS connections
# held by guests (the owner's credential is never counted; 0 = unlimited;
# applies live to new connections, never disconnects admitted guests).
maxGuestConnections = 40
# Max connections per guest -- concurrent WSS connections one guest may hold
# (0 = unlimited; applies live to new connections, never disconnects
# admitted guests).
maxConnectionsPerGuest = 4

[sourceControl]
# Source-control provider -- active forge implementation: "github".
activeProvider = "github"

[sourceControl.github]
# GitHub token source -- where the GitHub token comes from: "auto" (secrets
# store, then env, then gh CLI), "env", "gh-cli", or "explicit".
tokenSource = "auto"
# GitHub API base URL -- GitHub (Enterprise) API base.
apiBaseUrl = "https://api.github.com"
# GitHub OAuth client ID -- OAuth App client id for the device flow (public,
# not a secret).
oauthClientId = "Ov23li8bvmPsd4B4pW38"
# Expose Git credential to terminals and agents -- inject the daemon-managed
# GitHub credential into child process environments as a scoped
# github.com-only credential helper (never raw GITHUB_TOKEN/GH_TOKEN).
exposeGitCredentialToChildren = true

[sourceControl.gitlab]
# Explicit logical HTTPS root for installations with a port or path prefix.
# instanceBaseUrl = "https://gitlab.com"
# GitLab host -- the bound instance as a bare host[:port], no scheme. Written
# by a successful sourceControl.connect { provider: "gitlab" }.
host = "gitlab.com"
# GitLab OAuth client ID -- public OAuth application id for the device
# authorization grant against the host (empty: the built-in gitlab.com id
# applies on gitlab.com only; self-managed instances need their own).
oauthClientId = ""
# GitLab API base URL -- optional origin override for API calls to the bound
# host (test seam); never changes the reported host. Unset means the host.
# apiBaseUrl = "https://gitlab.acme.internal"
# Share the GitLab token with remote machines -- every remote agent gets the
# backend's GitLab token as GITLAB_TOKEN, and agents of a GitLab workspace can
# push and use glab there. Off sends the machines none.
shareTokenWithRemoteMachines = true

[identity]
# Identity provider -- the linked forge the primary user's identity is keyed
# by: "github" or "gitlab". Unset means the only connected forge (github when
# both are connected). Changing it re-keys the primary identity.
# provider = "gitlab"

[accounts.sentry]
# Sentry organization -- Sentry organization slug (non-secret companion of the
# accounts.sentry.token secret).
# organization = "my-org"

[voice]
# Voice provider -- active speech-to-text provider: "elevenlabs", "openai",
# "fal", or "whisper" (local, no key). The API keys are secrets and live in
# .secrets.json (voice.elevenlabs.apiKey / voice.openai.apiKey / voice.fal.apiKey).
provider = "elevenlabs"
# Voice language -- default transcription language hint (ISO-639-1 code)
# used when a voice.transcribe call has no per-call language. Unset means
# provider auto-detection.
# language = "en"

[voice.openai]
# OpenAI voice model -- transcription model: "gpt-4o-transcribe",
# "gpt-4o-mini-transcribe", or "whisper-1".
model = "gpt-4o-transcribe"

[voice.whisper]
# Whisper model -- local model used by the "whisper" provider: "tiny",
# "base", "base.en", "small", "small.en", or "large-v3-turbo-q5_0". Download it
# in Settings first.
model = "base"
# Local Whisper on an orchestrator -- let a daemon in orchestrator mode run
# the "whisper" provider and keep its models on this host. Changeable only
# over the local socket.
allowOnOrchestrator = true

[voice.workspaceVocabulary]
# Workspace vocabulary max terms -- cap on the auto-derived workspace
# vocabulary injected into voice.transcribe calls carrying a workspaceId and
# served by voice.getWorkspaceVocabulary (0 disables derivation and injection
# entirely; max 100).
maxTerms = 50

[autocomplete]
# Suggest as you type -- ask the autocomplete service for a short
# continuation of the composer draft (input.autocomplete).
enabled = false
# Autocomplete service -- "kilo" (Kilo Gateway; free models work without a
# key) or "openrouter" (needs a key). The API keys are secrets and live in
# .secrets.json (autocomplete.kilo.apiKey / autocomplete.openrouter.apiKey).
service = "kilo"
# Autocomplete model -- base model id: "nvidia/nemotron-3.5-lightning" or
# "particle-ai/particle-1".
model = "nvidia/nemotron-3.5-lightning"

[context]
# Context engine -- enable the auggie context engine.
enabled = true
# auggie path -- path to the auggie binary.
# auggiePath = "/usr/local/bin/auggie"
# Allow indexing -- permit codebase indexing.
allowIndexing = true

[storage]
# Data directory -- daemon data directory.
# dataDir = "/path/to/data"
# Proactive disk cleanup -- delete prioritized temporary artifacts when space is low.
autoCleanupEnabled = false
# Low-space threshold (GiB) -- trigger proactive cleanup below this free space.
lowSpaceThresholdGb = 10
# Target free space (GiB) -- stop proactive cleanup once free space reaches this target.
targetFreeSpaceGb = 20
# Predictive horizon (hours) -- trigger cleanup if consumption rate predicts running out within this window.
predictHorizonHours = 4
# Idle artifact age (hours) -- minimum idle hours before non-archived workspace build artifacts are eligible.
idleArtifactAgeHours = 24
# Include clean archived workspaces in proactive cleanup when caches and build artifacts are not enough.
autoCleanupIncludeArchivedWorkspaces = false

[workspaces]
# Workspaces root -- root directory for workspaces.
# root = "/path/to/workspaces"

[logging]
# Log level -- daemon log verbosity: "error", "warn", "info", "debug", or
# "trace".
level = "info"

[agents]
# What an agent subtree actually costs, and what each knob below does and does
# not bound, is written up under "Agent process-tree memory" in
# docs/ARCHITECTURE.md of the intent-hq/intent repo. Every figure quoted in
# this table is measured (monorepo#2062, #2063, #2109).
# Max concurrent agents -- concurrent agent session cap (0 = auto based on
# system RAM; changes apply on daemon restart; max 200). This is a concurrency
# cap, not a memory cap: a measured agent subtree spans a 22x range (~0.66 GB
# idle, up to 9.6 GB running a test suite), so slot count does not predict
# memory -- idleReapMinutes and memoryBudgetMb are the memory bounds.
maxConcurrent = 0
# Agent memory budget (MB) -- aggregate resident memory of the daemon's whole
# child-process tree. The budget reclaims only when two conditions hold at
# once: the tree is over budget AND the host's available memory is below
# 8 GiB plus one provisional agent (~660 MB; on hosts under 12 GiB, half of
# RAM, at least 1 GiB, plus one provisional agent). Then new agent spawns queue
# behind idle-process eviction, and a background sweep drains idle agents
# largest-first (nothing running is ever killed; changes apply on daemon
# restart). An over-budget tree on a host with more available memory than
# that is left alone, whatever the budget value -- the tree sums resident
# set sizes of every descendant (dev servers, test runs, headless browsers
# included, shared pages double-counted), so a small budget on a large host
# is crossed while tens of gigabytes are still free. When available memory
# cannot be sampled the budget is strict: over budget alone reclaims.
# Absent (the default, as in this file) = auto: the daemon picks the budget
# ((RAM - 8 GB) / 2, min 4 GB; under 12 GiB of RAM the lower of that and
# (RAM - reserve) / 2, min 512 MB). Explicit 0 = off, always. Upgrade note:
# config files written before this key defaulted to auto carry a literal
# `memoryBudgetMb = 0`, which stays off -- delete the line to opt into
# auto. A positive value is the budget in MB (max 1024000). A soft
# admission gate rather than a ceiling: under the strict (host short)
# policy the measured transient overshoot was 65-105% and steady state ~16%
# over, so budget for roughly 2x the configured value as the transient. The
# overshoot is a fixed offset, not proportional to demand -- at 1500 MB a
# 20-agent burst peaked the same as an 8-agent one (3.06 vs 3.09 GB) where
# the same 20-agent burst unbounded reached 12.37 GB. That 2x rule sizes
# the admission transient for a burst of comparable agents; the gate runs
# at spawn only, so an already-admitted agent whose own workload grows (a
# test suite) is never re-checked and can carry the tree past the budget by
# itself.
# memoryBudgetMb = 8192
# Workload memory ceiling (MB) -- Linux only. Agents, scripts, terminals,
# host.exec commands, MCP servers and model servers run in one shared
# cgroup with this memory limit, so a runaway workload is killed inside it
# while the daemon keeps running. Absent (the default, as in this file) =
# auto: total memory less a daemon reserve (15%, between 768 MB and 2 GB).
# 0 = no cgroup limit (workloads still get a higher OOM score than the
# daemon). A positive value is the ceiling in MB (max 1024000). Needs a
# writable cgroup v2: run as root, or in a systemd unit with
# Delegate=memory pids; otherwise only the OOM score applies. Changes apply
# on daemon restart.
# workloadMemoryMaxMb = 3072
# ACP Node heap limit (MB) -- V8 --max-old-space-size cap injected via
# NODE_OPTIONS into Node/Electron ACP provider processes (1024-65536; applies
# to newly started agent processes). Absent (the default, as in this file) =
# 8192. The INTENTD_ACP_NODE_MAX_OLD_SPACE_MB env var overrides it.
# acpNodeMaxOldSpaceMb = 8192
# Max concurrent adapters -- daemon-wide cap on concurrently live ephemeral ACP
# adapters (one-shot completions and model probes). Each costs ~610 MB and
# holds no agent slot; over-limit calls queue and fail with "adapter-busy" if
# their own timeout expires first (1-64; changes apply on daemon restart).
# Once a burst exceeds the cap, peak live chains equal the cap exactly and are
# invariant to how much bigger the burst is (a smaller burst is unaffected and
# peaks at its own size). The over-limit caller has spawned nothing, so its
# retry is always safe.
maxConcurrentAdapters = 6
# Max top-level agents -- cap on live top-level (parentless) agents per
# workspace, enforced on the peer-spawn path as the runaway-spawn guard;
# user-created agents are never blocked by it (minimum 1; no unlimited value).
maxTopLevelAgents = 20
# Max sub-agents -- cap on live (non-deleted, non-retired) direct sub-agents
# per parent agent in a workspace, enforced on sub-agent delegation and
# creation paths as a runaway-spawn guard (minimum 1; no unlimited value; read
# live per call).
maxSubAgents = 50
# Max delegation depth -- maximum sub-agent delegation depth (0 = disable
# sub-agent delegation, 1 = children only, 2 = grandchildren; range 0-10;
# read live per call, no restart required).
maxDelegationDepth = 2
# Idle reap minutes -- minutes before an idle agent is reaped (0 disables idle
# reaping). The main lever on resident memory: every agent touched inside the
# window keeps its whole subtree alive (~0.66 GB each when idle), so a seat
# that touches 20 agents within the window holds all 20 subtrees at once --
# projecting to ~12 GB doing nothing, more if any of them ran a test suite.
# Measured at a 30-minute TTL (the default before monorepo#2109): 40 procs /
# 5.85 GB flat across 10 minutes of full idle, zero exits; the same tree at a
# 2-minute TTL drained to 0 in 122 s. The default is now 10 minutes, so that
# tree starts draining once the window passes instead of holding 5.85 GB for
# another 20. Raise it to keep processes warm for longer and reclaim their
# memory later; lower it for the reverse. Only agents idle past the TTL are
# candidates, and the sweep skips any agent reported busy when it checks, or
# still running a background task (a dev server, say) until that task ends --
# at most 24 hours past the TTL. An agent is selected within
# the TTL plus one sweep (sweep interval is ttl/4, clamped to 30-300 s); the
# memory comes back as each kill completes, so a large idle set drains over a
# tail rather than all at once.
idleReapMinutes = 10
# Report-to-parent debounce seconds -- grace window before an ungrouped
# child's reportToParent wake is delivered to the parent, so a child that
# finishes its turn within the window produces one combined wake instead of
# two (0 disables the debounce -- immediate wake; read live per call, no
# restart required).
reportToParentDebounceSeconds = 30
# History replay tool content chars -- per-block character cap applied to each
# tool_use input and tool_result output in the recovery replay that rebuilds a
# lost ACP session; longer bodies are middle-truncated (500-100000; read live
# at replay time, no restart required).
historyReplayToolContentChars = 4000
# Tool payload retention days -- stored tool payloads older than this many days
# are shrunk to the replay-shaped preview (the full body is deleted and cannot
# be recovered); 0 disables the sweep and keeps full bodies forever (max 3650;
# read live at each sweep tick, no restart required).
toolPayloadRetentionDays = 0
# Resume interrupted on start -- whether the daemon resumes interrupted
# agents at startup when --resume-all is absent: "auto" resumes only on
# headless hosts (no display detected), "on" always resumes, "off" never
# resumes. --resume-all forces the sweep regardless of this setting.
resumeInterruptedOnStart = "auto"
# Resume prompt -- whether the app asks before a send re-sends a large
# conversation whose prompt cache has expired, and the minimum context size in
# tokens for that prompt (10000-10000000).
resumePromptEnabled = false
resumePromptThresholdTokens = 200000
# Auto-compaction -- when on, the daemon compacts a large idle agent shortly
# before its prompt cache expires (only providers with a cache of at least 30
# minutes); the threshold is the minimum context size in tokens
# (10000-10000000). Read live, no restart required.
autoCompactEnabled = false
autoCompactThresholdTokens = 200000
# Between-turn compaction -- when on, the daemon compacts a Claude Code or
# Codex agent at the end of a turn that left its context at or above the
# threshold for its provider, in tokens (10000-10000000). Read live, no
# restart required.
turnCompactEnabled = true
turnCompactClaudeThresholdTokens = 165000
turnCompactCodexThresholdTokens = 200000
# Image retention turns -- when a session whose prompt cache has expired is
# resumed, tool images older than this many user turns are replaced with a
# short note in the provider's session file (0 keeps every image; max 1000).
imageRetentionTurns = 5

[events]
# Stream retention hours -- hours ephemeral events are retained before the
# retention/compaction sweep deletes them (0 disables).
streamRetentionHours = 72

[scripts]
# Script output retention hours -- hours an on-disk script run log is kept
# before the output sweep deletes it; 0 disables the age sweep and keeps logs
# until their script or workspace is deleted (max 87600; read live at each
# sweep, no restart required; INTENTD_SCRIPT_OUTPUT_RETENTION_HOURS overrides).
outputRetentionHours = 168
# Script output max bytes per run -- size cap of one run's on-disk log; past
# it the newest bytes are kept and the oldest dropped (65536-1073741824; read
# live at each run start, no restart required).
outputMaxBytesPerRun = 52428800

[workspaceApi]
# Max workspace API output chars -- max characters of one workspace_api tool
# result before the output is redirected to a file (0 = unlimited; min 1000
# when non-zero).
maxOutputChars = 25000
# TOON output -- TOON-encode workspace_api tool results (token-efficient)
# instead of plain JSON.
toonOutput = true

[hooks]
# Max hooks per agent -- cap on concurrently active (scheduled/running)
# background hooks per agent.
maxPerAgent = 5

[agentFeatures]
# All toggles listed here default to on; changes apply to new agent
# sessions only.
# Background hooks -- expose background hooks (ws.hook.*) to agents.
backgroundHooks = true
# Host exec -- expose one-shot host command execution (ws.host.exec) to
# agents.
hostExec = true
# Saved scripts -- expose saved scripts (ws.script.*) to agents.
scripts = true
# Terminal access -- expose terminal read access (ws.terminal.*) to agents.
terminalAccess = true
# Browser automation -- expose browser automation (ws.browser.*) to agents.
browserAutomation = true
# Desktop control -- consent-based primary desktop control (ws.desktop.*).
desktopControl = true
# Rich chat blocks -- include rich chat block guidance (mermaid, ws-block,
# nav-link) in agent prompts.
richChatBlocks = true
# Structured questions -- expose structured questions (ws.app.question.ask)
# to agents.
structuredQuestions = true
# Attention requests -- expose attention requests (ws.agent.reportBlocker /
# ws.agent.requestDiscussion) to agents.
attentionRequests = true
# State snapshot -- inject the per-turn agent state snapshot line into turn
# prompts.
stateSnapshot = true
# PR monitor -- expose centralized PR monitoring (ws.pr.monitor /
# ws.pr.unmonitor) to agents.
prMonitor = true

[wakeResume]
# Wake resume enabled -- detect host sleep/wake and resume work on wake.
enabled = true
# Wake resume threshold seconds -- minimum suspend duration (in seconds) that
# counts as a sleep; also the resume/enrollment gate.
thresholdSeconds = 10

[prMonitor]
# Active PR monitors per agent across repositories (minimum 1, maximum 100).
# Raise for review orchestrators; shared polling slows as inventory grows.
# Lowering the limit preserves existing monitors; applies without restart.
maxPerAgent = 5
# PR monitor debounce seconds -- quiet window (in seconds) a changed PR must
# observe before its consolidated wake is delivered (minimum 10).
debounceSeconds = 60
# PR monitor poll seconds -- tick cadence (in seconds) of the centralized loop
# and the active per-PR poll interval floor (minimum 10). Idle workspaces
# back off to 120/300/600/900 seconds at 15m/1h/6h/24h without content work.
# Running agents restore active cadence; slower configured intervals win.
pollSeconds = 60
# PR monitor hourly request budget -- forge calls per hour shared by every
# background forge job (PR monitor polls, PR refresh, git-root discovery)
# across all daemon processes. Jobs reserve their cost (a PR poll 3, a record
# read 4, a repository list 40) and wait when the budget is empty; the PR
# monitor also stretches its per-PR interval above pollSeconds once
# PRs x 3 x 3600 / budget exceeds it (minimum 60, maximum 5000).
hourlyRequestBudget = 1500
# PR monitor quota share percent -- the share of the forge's REMAINING PR-read
# quota (from a shared probe; GitHub probes at most once per minute) the loop
# may plan to spend before the window resets; the per-PR interval stretches
# ahead of exhaustion so the monitor slows down before the rate-limit pause
# has to stop it. A host without the signal uses the hourly budget alone
# (minimum 1, maximum 100).
quotaSharePercent = 50

[prCache]
# PR cache max age seconds -- how old (in seconds) a cached PR read may be
# and still be served to an on-demand reader (github.pulls.get,
# ws.pr.snapshot) without a forge call. PR-monitor polls refresh the cache
# (minimum 10, maximum 600).
maxAgeSeconds = 60

[updates]
# Check for updates when idle -- ask the sitter (via SIGUSR2) to check for
# updates once the daemon has been continuously idle.
checkOnIdle = true
# Idle check interval minutes -- minimum spacing (in minutes) between two
# idle-triggered update checks, also applied from process start (minimum 5).
idleCheckIntervalMinutes = 60
# Idle grace seconds -- how long (in seconds) the daemon must be continuously
# idle before it requests an update check (minimum 10).
idleGraceSeconds = 120

[remoteAgents]
# Runner work directory -- base directory for remote agent checkouts and
# workspace homes when this host runs work for another host (empty/absent uses
# <workspace.worktreesLocation>/w when configured, else ~/.intentd/w;
# INTENTD_EXECUTOR_WORK_DIR overrides; an explicit path must not overlap the
# local workspaces directory; short space-free paths are recommended).
# workDir = "/path/to/runner-work"
# Purge idle runner workspaces (days) -- remove idle remote agent checkouts and
# workspace homes on this machine after this many days (0 turns it off; a
# resuming agent recreates the checkout from saved work and re-runs setup).
purgeIdleAfterDays = 7
"#;

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("intentd-sf-{}-{}", name, uuid::Uuid::new_v4()))
    }

    #[test]
    fn gitlab_instance_base_url_is_optional_and_structurally_typed() {
        let settings = SettingsFile::parse_str(
            "[sourceControl.gitlab]\ninstanceBaseUrl = \"https://forge.test:8443/gitlab\"\n",
        )
        .unwrap();
        assert_eq!(
            settings.source_control.gitlab.instance_base_url.as_deref(),
            Some("https://forge.test:8443/gitlab")
        );
        let encoded = serde_json::to_value(&settings).unwrap();
        assert_eq!(
            encoded["sourceControl"]["gitlab"]["instanceBaseUrl"],
            "https://forge.test:8443/gitlab"
        );
        assert!(SettingsFile::parse_str("[sourceControl.gitlab]\ninstanceBaseUrl = 42\n").is_err());
    }

    #[test]
    fn empty_file_yields_defaults() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(parsed, SettingsFile::default());
    }

    #[test]
    fn default_template_parses_to_defaults() {
        let parsed = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(parsed, SettingsFile::default());
    }

    #[test]
    #[expect(clippy::float_cmp)] // asserting exact literals round-tripped through config parsing
    fn defaults_match_catalog() {
        let d = SettingsFile::default();
        assert_eq!(d.providers.active, None);
        assert_eq!(d.providers.enabled, None);
        assert!(d.providers.order.is_empty());
        assert!(d.providers.paths.is_empty());
        assert_eq!(d.model.default, None);
        assert_eq!(d.model.default_provider, None);
        assert_eq!(d.model.default_reasoning_effort, None);
        assert!(d.quick_actions.provider_settings.is_empty());
        assert!(d.git.auto_commit);
        assert!(d.mcp.enable_user_servers);
        assert!(d.mcp.disabled_servers.is_empty());
        assert!(d.notifications.enabled);
        assert!(d.notifications.sound_enabled);
        assert!(d.notifications.sound_only_when_unfocused);
        assert_eq!(d.notifications.volume, 0.5);
        assert!(!d.rtk.enabled);
        assert_eq!(
            d.server.bind_address,
            BindAddress::One("127.0.0.1".to_string())
        );
        assert_eq!(d.server.port, 5181);
        assert_eq!(d.server.origin_allow_list, None);
        assert!(!d.server.ws_api.enabled);
        assert_eq!(d.server.ws_api.port, 5181);
        assert!(!d.server.tls.enabled);
        assert!(d.server.auth.enabled);
        assert_eq!(
            d.source_control.active_provider,
            SourceControlProvider::Github
        );
        assert_eq!(
            d.source_control.github.token_source,
            GithubTokenSource::Auto
        );
        assert_eq!(
            d.source_control.github.api_base_url,
            "https://api.github.com"
        );
        assert_eq!(
            d.source_control.github.oauth_client_id,
            DEFAULT_GITHUB_OAUTH_CLIENT_ID
        );
        assert!(d.source_control.github.expose_git_credential_to_children);
        assert_eq!(d.source_control.gitlab.host, DEFAULT_GITLAB_HOST);
        assert!(d.source_control.gitlab.oauth_client_id.is_empty());
        assert_eq!(d.source_control.gitlab.api_base_url, None);
        assert_eq!(d.source_control.gitlab.instance_base_url, None);
        assert_eq!(d.accounts.sentry.organization, None);
        assert_eq!(d.voice.provider, VoiceProvider::Elevenlabs);
        assert_eq!(d.voice.language, None);
        assert_eq!(d.voice.openai.model, VoiceOpenAiModel::Gpt4oTranscribe);
        assert_eq!(d.voice.whisper.model, VoiceWhisperModel::Base);
        assert!(d.voice.whisper.allow_on_orchestrator);
        assert_eq!(
            d.voice.workspace_vocabulary.max_terms,
            DEFAULT_VOICE_WORKSPACE_VOCABULARY_MAX_TERMS
        );
        assert!(!d.autocomplete.enabled);
        assert_eq!(d.autocomplete.service, AutocompleteService::Kilo);
        assert_eq!(d.autocomplete.model, AutocompleteModel::Nemotron35Lightning);
        assert!(d.context.enabled);
        assert!(d.context.allow_indexing);
        assert_eq!(d.logging.level, LogLevel::Info);
        assert_eq!(d.agents.max_concurrent, 0);
        assert_eq!(d.agents.max_top_level_agents, DEFAULT_MAX_TOP_LEVEL_AGENTS);
        assert_eq!(d.agents.max_sub_agents, DEFAULT_MAX_SUB_AGENTS);
        assert_eq!(d.agents.max_delegation_depth, DEFAULT_MAX_DELEGATION_DEPTH);
        assert_eq!(d.agents.idle_reap_minutes, DEFAULT_IDLE_REAP_MINUTES);
        assert_eq!(
            d.agents.history_replay_tool_content_chars,
            DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS
        );
        assert_eq!(
            d.agents.tool_payload_retention_days,
            DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS
        );
        assert_eq!(
            d.events.stream_retention_hours,
            DEFAULT_STREAM_RETENTION_HOURS
        );
        assert_eq!(
            d.workspace_api.max_output_chars,
            DEFAULT_WORKSPACE_API_MAX_OUTPUT_CHARS
        );
        assert_eq!(
            d.workspace_api.toon_output,
            DEFAULT_WORKSPACE_API_TOON_OUTPUT
        );
        assert_eq!(d.hooks.max_per_agent, DEFAULT_HOOKS_MAX_PER_AGENT);
        assert!(d.agent_features.background_hooks);
        assert!(d.agent_features.host_exec);
        assert!(d.agent_features.scripts);
        assert!(d.agent_features.terminal_access);
        assert!(d.agent_features.browser_automation);
        assert!(d.agent_features.desktop_control);
        assert!(d.agent_features.rich_chat_blocks);
        assert!(d.agent_features.structured_questions);
        assert!(d.agent_features.secret_requests);
        // Configs seeded by older templates carry `secretRequests = false`; new
        // ones leave it unset so they track the default.
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("secretRequests"));
        assert!(d.agent_features.attention_requests);
        assert!(d.agent_features.state_snapshot);
        assert!(d.agent_features.peer_agents);
        assert_eq!(d.wake_resume.enabled, DEFAULT_WAKE_RESUME_ENABLED);
        assert_eq!(
            d.wake_resume.threshold_seconds,
            DEFAULT_WAKE_RESUME_THRESHOLD_SECONDS
        );
    }

    #[test]
    fn camel_case_keys_parse() {
        let parsed = SettingsFile::parse_str(
            "[agents]\nidleReapMinutes = 5\nmaxConcurrent = 4\nhistoryReplayToolContentChars = 8000\ntoolPayloadRetentionDays = 30\n\n[events]\nstreamRetentionHours = 24\n\n[workspaceApi]\nmaxOutputChars = 5000\ntoonOutput = false\n\n[server.wsApi]\nenabled = true\nport = 2000\n\n[hooks]\nmaxPerAgent = 9\n\n[agentFeatures]\nbackgroundHooks = false\nhostExec = false\nrichChatBlocks = false\n",
        )
        .unwrap();
        assert_eq!(parsed.agents.idle_reap_minutes, 5);
        assert_eq!(parsed.agents.max_concurrent, 4);
        assert_eq!(parsed.agents.history_replay_tool_content_chars, 8000);
        assert_eq!(parsed.agents.tool_payload_retention_days, 30);
        assert_eq!(parsed.events.stream_retention_hours, 24);
        assert_eq!(parsed.workspace_api.max_output_chars, 5000);
        assert!(!parsed.workspace_api.toon_output);
        assert!(parsed.server.ws_api.enabled);
        assert_eq!(parsed.server.ws_api.port, 2000);
        assert_eq!(parsed.hooks.max_per_agent, 9);
        assert!(!parsed.agent_features.background_hooks);
        assert!(!parsed.agent_features.host_exec);
        assert!(!parsed.agent_features.rich_chat_blocks);
        // Keys absent from a partial [agentFeatures] table keep their default.
        assert!(parsed.agent_features.scripts);
        assert!(parsed.agent_features.terminal_access);
        assert!(parsed.agent_features.browser_automation);
        assert!(parsed.agent_features.desktop_control);
        assert!(parsed.agent_features.structured_questions);
        assert!(parsed.agent_features.attention_requests);
        assert!(parsed.agent_features.state_snapshot);
        assert!(parsed.agent_features.pr_monitor);
        assert_eq!(
            parsed.pr_monitor.max_per_agent,
            DEFAULT_PR_MONITORS_MAX_PER_AGENT
        );
        assert!(parsed.agent_features.task_graph);
        assert!(parsed.agent_features.peer_agents);
    }

    #[test]
    fn agent_features_unknown_key_is_rejected() {
        let err = SettingsFile::parse_str("[agentFeatures]\nhostExek = false\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("agentFeatures"), "names the table: {msg}");
        assert!(msg.contains("hostExek"), "names the bad key: {msg}");
    }

    #[test]
    fn task_graph_defaults_on_and_opts_out() {
        // Default on (flipped from the intent-hq/monorepo#2445 opt-in): empty
        // file resolves to on, and the shipped template does not seed the key
        // (monorepo#2643), so configs without it track the default; an
        // explicit `taskGraph = false` opts out.
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert!(parsed.agent_features.task_graph);
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("taskGraph"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert!(templated.agent_features.task_graph);
        let parsed = SettingsFile::parse_str("[agentFeatures]\ntaskGraph = true\n")
            .expect("override parses");
        assert!(parsed.agent_features.task_graph);
        let parsed = SettingsFile::parse_str("[agentFeatures]\ntaskGraph = false\n")
            .expect("override parses");
        assert!(!parsed.agent_features.task_graph);
    }

    #[test]
    fn peer_agents_defaults_on_and_opts_out() {
        for config in [
            "",
            "[agentFeatures]\n",
            "[agentFeatures]\nhostExec = false\n",
        ] {
            let parsed = SettingsFile::parse_str(config).expect("config parses");
            assert!(parsed.agent_features.peer_agents);
        }
        // The shipped template leaves the toggle unset so new files track
        // the default without recording an explicit user choice.
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("peerAgents"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert!(templated.agent_features.peer_agents);

        for enabled in [false, true] {
            let parsed =
                SettingsFile::parse_str(&format!("[agentFeatures]\npeerAgents = {enabled}\n"))
                    .expect("explicit setting parses");
            assert_eq!(parsed.agent_features.peer_agents, enabled);
            let saved = toml::to_string(&parsed).expect("serialize settings");
            let reloaded = SettingsFile::parse_str(&saved).expect("saved settings parse");
            assert_eq!(reloaded.agent_features.peer_agents, enabled);
        }
    }

    #[test]
    fn cross_workspace_search_defaults_off_and_opts_in() {
        for config in [
            "",
            "[agentFeatures]\n",
            "[agentFeatures]\nhostExec = false\n",
        ] {
            let parsed = SettingsFile::parse_str(config).expect("config parses");
            assert!(!parsed.agent_features.cross_workspace_search);
        }
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("crossWorkspaceSearch"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert!(!templated.agent_features.cross_workspace_search);

        for enabled in [false, true] {
            let parsed = SettingsFile::parse_str(&format!(
                "[agentFeatures]\ncrossWorkspaceSearch = {enabled}\n"
            ))
            .expect("explicit setting parses");
            assert_eq!(parsed.agent_features.cross_workspace_search, enabled);
            let saved = toml::to_string(&parsed).expect("serialize settings");
            let reloaded = SettingsFile::parse_str(&saved).expect("saved settings parse");
            assert_eq!(reloaded.agent_features.cross_workspace_search, enabled);
        }
    }

    #[test]
    fn unknown_key_is_rejected_with_path() {
        let err = SettingsFile::parse_str("[agents]\nidleReapMinuets = 5\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("agents"), "names the table: {msg}");
        assert!(msg.contains("idleReapMinuets"), "names the bad key: {msg}");
    }

    #[test]
    fn unknown_top_level_table_is_rejected() {
        let err = SettingsFile::parse_str("[linear]\ntoken = \"secret\"\n").unwrap_err();
        assert!(err.to_string().contains("linear"), "{err}");
    }

    #[test]
    fn snake_case_key_is_rejected() {
        let err = SettingsFile::parse_str("[agents]\nidle_reap_minutes = 5\n").unwrap_err();
        assert!(err.to_string().contains("idle_reap_minutes"), "{err}");
    }

    #[test]
    fn wrong_type_is_rejected_with_path() {
        let err = SettingsFile::parse_str("[agents]\nidleReapMinutes = \"soon\"\n").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("agents.idleReapMinutes"),
            "names the key: {msg}"
        );
    }

    #[test]
    fn bad_enum_value_is_rejected() {
        let err = SettingsFile::parse_str("[logging]\nlevel = \"loud\"\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("logging.level"), "names the key: {msg}");
        assert!(msg.contains("info"), "lists the variants: {msg}");
    }

    #[test]
    fn flush_queued_messages_is_captured_as_retired() {
        for raw in [r#""all""#, r#""systemOnly""#, r#""off""#, "true", "false"] {
            let text = format!("[agents]\nflushQueuedMessages = {raw}\n");
            let (parsed, legacy) =
                SettingsFile::parse_str_with_legacy(&text).expect("legacy parses");
            assert!(legacy.contains_key("agents.flushQueuedMessages"));
            assert!(!serde_json::to_string(&parsed)
                .unwrap()
                .contains("flushQueuedMessages"));
        }
    }

    #[test]
    fn resume_interrupted_on_start_accepts_variants() {
        for (raw, expected) in [
            ("\"auto\"", ResumeInterruptedOnStart::Auto),
            ("\"on\"", ResumeInterruptedOnStart::On),
            ("\"off\"", ResumeInterruptedOnStart::Off),
        ] {
            let parsed =
                SettingsFile::parse_str(&format!("[agents]\nresumeInterruptedOnStart = {raw}\n"))
                    .expect("parses");
            assert_eq!(parsed.agents.resume_interrupted_on_start, expected, "{raw}");
        }
    }

    #[test]
    fn resume_interrupted_on_start_from_wire_is_exact() {
        for value in [
            ResumeInterruptedOnStart::Auto,
            ResumeInterruptedOnStart::On,
            ResumeInterruptedOnStart::Off,
        ] {
            assert_eq!(
                ResumeInterruptedOnStart::from_wire(value.as_str()),
                Some(value)
            );
        }
        for raw in ["", "OFF", " off", "true", "false", "0", "maybe"] {
            assert_eq!(ResumeInterruptedOnStart::from_wire(raw), None, "{raw:?}");
        }
    }

    #[test]
    fn resume_interrupted_on_start_defaults_to_auto() {
        let parsed = SettingsFile::parse_str("").expect("empty parses");
        assert_eq!(
            parsed.agents.resume_interrupted_on_start,
            ResumeInterruptedOnStart::Auto
        );
    }

    #[test]
    fn resume_interrupted_on_start_rejects_unknown_string() {
        let err = SettingsFile::parse_str("[agents]\nresumeInterruptedOnStart = \"maybe\"\n")
            .unwrap_err();
        assert!(
            err.to_string().contains("resumeInterruptedOnStart"),
            "{err}"
        );
    }

    #[test]
    fn negative_integer_for_u32_is_rejected() {
        let err = SettingsFile::parse_str("[agents]\nidleReapMinutes = -1\n").unwrap_err();
        assert!(err.to_string().contains("agents.idleReapMinutes"), "{err}");
    }

    #[test]
    fn out_of_range_values_are_rejected() {
        for (body, key) in [
            ("[notifications]\nvolume = 1.5\n", "notifications.volume"),
            ("[server]\nport = 80\n", "server.port"),
            ("[server.wsApi]\nport = 80\n", "server.wsApi.port"),
            ("[agents]\nmaxConcurrent = 500\n", "agents.maxConcurrent"),
            (
                "[agents]\nmaxTopLevelAgents = 0\n",
                "agents.maxTopLevelAgents",
            ),
            ("[agents]\nmaxSubAgents = 0\n", "agents.maxSubAgents"),
            (
                "[agents]\nmaxDelegationDepth = 11\n",
                "agents.maxDelegationDepth",
            ),
            (
                "[workspaceApi]\nmaxOutputChars = 500\n",
                "workspaceApi.maxOutputChars",
            ),
            (
                "[workspaceApi]\nmaxOutputChars = 20000000\n",
                "workspaceApi.maxOutputChars",
            ),
        ] {
            let err = SettingsFile::parse_str(body).unwrap_err();
            assert!(
                err.to_string().contains(key),
                "{body:?} should fail naming `{key}`: {err}"
            );
        }
    }

    #[test]
    fn bind_address_must_be_an_ip_address() {
        // Rejected at write/parse time so a typo or hostname never defers the
        // failure to the next listener start (monorepo#2900 review).
        for body in [
            "[server]\nbindAddress = \"not-an-ip\"\n",
            "[server]\nbindAddress = \"localhost\"\n",
            "[server]\nbindAddress = \"\"\n",
        ] {
            let err = SettingsFile::parse_str(body).unwrap_err();
            assert!(
                err.to_string().contains("server.bindAddress"),
                "{body:?} should fail naming `server.bindAddress`: {err}"
            );
        }
        // Valid v4 / v6 forms (specific and unspecified) all parse.
        for addr in ["127.0.0.1", "0.0.0.0", "192.168.1.7", "::", "::1"] {
            let body = format!("[server]\nbindAddress = \"{addr}\"\n");
            let parsed = SettingsFile::parse_str(&body).unwrap();
            assert_eq!(
                parsed.server.bind_address,
                BindAddress::One(addr.to_string())
            );
        }
    }

    #[test]
    fn bind_address_accepts_a_list_of_ips() {
        // monorepo#3314: the array form binds selected interfaces.
        let parsed = SettingsFile::parse_str(
            "[server]\nbindAddress = [\"192.168.1.7\", \"100.64.0.3\", \"::1\"]\n",
        )
        .unwrap();
        assert_eq!(
            parsed.server.bind_address,
            BindAddress::Many(vec![
                "192.168.1.7".to_string(),
                "100.64.0.3".to_string(),
                "::1".to_string(),
            ])
        );
        assert_eq!(
            parsed.server.bind_address.resolve().unwrap(),
            vec![
                "192.168.1.7".parse::<std::net::IpAddr>().unwrap(),
                "100.64.0.3".parse().unwrap(),
                "::1".parse().unwrap(),
            ]
        );
        // A single-entry list is equivalent to the string form.
        let parsed = SettingsFile::parse_str("[server]\nbindAddress = [\"127.0.0.1\"]\n").unwrap();
        assert_eq!(
            parsed.server.bind_address.resolve().unwrap(),
            vec!["127.0.0.1".parse::<std::net::IpAddr>().unwrap()]
        );
    }

    #[test]
    fn bind_address_list_rejects_invalid_sets() {
        // Every entry an IP, no duplicates, unspecified only alone, non-empty.
        for body in [
            "[server]\nbindAddress = []\n",
            "[server]\nbindAddress = [\"not-an-ip\"]\n",
            "[server]\nbindAddress = [\"127.0.0.1\", \"not-an-ip\"]\n",
            "[server]\nbindAddress = [\"127.0.0.1\", \"127.0.0.1\"]\n",
            // v4-mapped IPv6 canonicalizes to the IPv4 it would collide with
            // at bind time on dual-stack hosts.
            "[server]\nbindAddress = [\"127.0.0.1\", \"::ffff:127.0.0.1\"]\n",
            "[server]\nbindAddress = [\"0.0.0.0\", \"192.168.1.7\"]\n",
            "[server]\nbindAddress = [\"::\", \"::1\"]\n",
            "[server]\nbindAddress = [\"192.168.1.7\", \"0.0.0.0\"]\n",
            "[server]\nbindAddress = 5181\n",
        ] {
            let err = SettingsFile::parse_str(body).unwrap_err();
            assert!(
                err.to_string().contains("server.bindAddress"),
                "{body:?} should fail naming `server.bindAddress`: {err}"
            );
        }
        // A sole unspecified entry stays valid in both shapes.
        for body in [
            "[server]\nbindAddress = \"0.0.0.0\"\n",
            "[server]\nbindAddress = [\"0.0.0.0\"]\n",
            "[server]\nbindAddress = [\"::\"]\n",
        ] {
            SettingsFile::parse_str(body).unwrap_or_else(|e| panic!("{body:?} should parse: {e}"));
        }
    }

    #[test]
    fn bind_address_display_joins_entries() {
        assert_eq!(
            BindAddress::One("127.0.0.1".into()).to_string(),
            "127.0.0.1"
        );
        assert_eq!(
            BindAddress::Many(vec!["192.168.1.7".into(), "100.64.0.3".into()]).to_string(),
            "192.168.1.7, 100.64.0.3"
        );
    }

    #[test]
    fn bind_address_serializes_in_its_written_shape() {
        // String stays a string; list stays a list — round-trip through the
        // JSON tree the settings registry uses for path-keyed access.
        let one = serde_json::to_value(BindAddress::One("127.0.0.1".into())).unwrap();
        assert_eq!(one, serde_json::json!("127.0.0.1"));
        let many = serde_json::to_value(BindAddress::Many(vec!["::1".into(), "127.0.0.1".into()]))
            .unwrap();
        assert_eq!(many, serde_json::json!(["::1", "127.0.0.1"]));
    }

    #[test]
    fn workspace_api_max_output_chars_zero_means_unlimited() {
        let parsed = SettingsFile::parse_str("[workspaceApi]\nmaxOutputChars = 0\n").unwrap();
        assert_eq!(parsed.workspace_api.max_output_chars, 0);
    }

    #[test]
    #[expect(clippy::float_cmp)] // asserting exact literals round-tripped through config parsing
    fn floats_accept_integer_literals() {
        let parsed = SettingsFile::parse_str("[notifications]\nvolume = 1\n").unwrap();
        assert_eq!(parsed.notifications.volume, 1.0);
    }

    #[test]
    fn provider_maps_and_lists_parse() {
        let parsed = SettingsFile::parse_str(
            "[providers]\nactive = \"claude-code\"\n\n[providers.enabled]\nclaude-code = true\ncodex = false\n\n[providers.paths]\ncodex = \"/usr/local/bin/codex\"\n\n[mcp]\ndisabledServers = [\"linear\"]\n\n[server]\noriginAllowList = [\"https://app.example.com\"]\n\n[quickActions.providerSettings.claude-code]\nmode = \"fast\"\n",
        )
        .unwrap();
        assert_eq!(parsed.providers.active.as_deref(), Some("claude-code"));
        let enabled = parsed.providers.enabled.unwrap();
        assert_eq!(enabled.get("claude-code"), Some(&true));
        assert_eq!(enabled.get("codex"), Some(&false));
        assert_eq!(
            parsed.providers.paths.get("codex").map(String::as_str),
            Some("/usr/local/bin/codex")
        );
        assert_eq!(parsed.mcp.disabled_servers, vec!["linear".to_string()]);
        assert_eq!(
            parsed.server.origin_allow_list,
            Some(vec!["https://app.example.com".to_string()])
        );
        assert!(parsed
            .quick_actions
            .provider_settings
            .contains_key("claude-code"));
    }

    #[test]
    fn provider_order_parses_and_validates() {
        let parsed = SettingsFile::parse_str(
            "[providers]\norder = [\"codex\", \"claude-code\", \"future-provider\"]\n",
        )
        .expect("valid provider order parses");
        assert_eq!(
            parsed.providers.order,
            vec![
                "codex".to_string(),
                "claude-code".to_string(),
                "future-provider".to_string()
            ]
        );

        for bad in [
            "[providers]\norder = \"codex\"\n",
            "[providers]\norder = [123]\n",
            "[providers]\norder = [\"\"]\n",
            "[providers]\norder = [\"   \"]\n",
            "[providers]\norder = [\" codex\"]\n",
            "[providers]\norder = [\"codex \"]\n",
            "[providers]\norder = [\"codex@work\"]\n",
            "[providers]\norder = [\"codex\", \"claude-code\", \"codex\"]\n",
        ] {
            let err = SettingsFile::parse_str(bad).expect_err(&format!("must reject: {bad}"));
            assert!(
                err.to_string().contains("providers.order"),
                "error should name providers.order: {err}"
            );
        }
    }

    #[test]
    fn load_or_init_writes_template_when_missing() {
        let dir = temp_path("init");
        let path = dir.join("config.toml");
        let loaded = SettingsFile::load_or_init(&path).expect("init succeeds");
        assert_eq!(loaded, SettingsFile::default());
        let written = std::fs::read_to_string(&path).expect("file was created");
        assert_eq!(written, DEFAULT_CONFIG_TEMPLATE);
        // Second load reads the file it just wrote.
        let reloaded = SettingsFile::load_or_init(&path).expect("reload succeeds");
        assert_eq!(reloaded, SettingsFile::default());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn load_existing_never_creates_a_missing_file() {
        let dir = temp_path("existing-missing");
        let path = dir.join("config.toml");
        assert_eq!(SettingsFile::load_existing(&path).unwrap(), None);
        assert!(
            !dir.exists(),
            "neither the file nor its directory is created"
        );
    }

    #[test]
    fn load_existing_reads_the_daemon_mode_and_rejects_malformed_files() {
        let dir = temp_path("existing");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, "[daemon]\nmode = \"orchestrator\"\n").unwrap();
        let loaded = SettingsFile::load_existing(&path)
            .unwrap()
            .expect("file exists");
        assert_eq!(loaded.daemon.mode, DaemonMode::Orchestrator);
        std::fs::write(&path, "[daemon]\nbogusKey = 1\n").unwrap();
        let err = SettingsFile::load_existing(&path).unwrap_err().to_string();
        assert!(err.contains(&path.display().to_string()), "{err}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn load_or_init_reads_existing_file() {
        let dir = temp_path("read");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, "[agents]\nidleReapMinutes = 7\n").unwrap();
        let loaded = SettingsFile::load_or_init(&path).unwrap();
        assert_eq!(loaded.agents.idle_reap_minutes, 7);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn load_or_init_fails_on_malformed_file_with_path_context() {
        let dir = temp_path("bad");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, "[agents]\nbogusKey = 1\n").unwrap();
        let err = SettingsFile::load_or_init(&path).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("config.toml"), "names the file: {msg}");
        assert!(msg.contains("bogusKey"), "names the key: {msg}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn round_trips_through_toml() {
        let mut file = SettingsFile::default();
        file.providers.active = Some("claude-code".to_string());
        file.server.ws_api.enabled = true;
        file.agents.idle_reap_minutes = 15;
        file.agents.history_replay_tool_content_chars = 12_000;
        file.agents.tool_payload_retention_days = 90;
        // An explicit 0 (off) must survive the round trip as `Some(0)`, never
        // collapsing into the absent-key auto default.
        file.agents.memory_budget_mb = Some(0);
        let text = toml::to_string(&file).expect("serializes");
        let back = SettingsFile::parse_str(&text).expect("re-parses");
        assert_eq!(back, file);
    }

    #[test]
    fn workspace_overrides_is_no_longer_a_schema_key() {
        // Strict parse rejects the legacy key like any other unknown key.
        let err = SettingsFile::parse_str("[model]\nworkspaceOverrides = { ws1 = \"m1\" }\n")
            .unwrap_err();
        assert!(err.to_string().contains("workspaceOverrides"), "{err}");
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("workspaceOverrides"));
    }

    #[test]
    fn ai_is_no_longer_a_schema_key() {
        // Strict parse rejects the retired [ai] table like any unknown key.
        let err = SettingsFile::parse_str("[ai]\nmodel = \"m1\"\n").unwrap_err();
        assert!(err.to_string().contains("ai"), "{err}");
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("[ai]"));
    }

    #[test]
    fn listen_mode_is_no_longer_a_schema_key() {
        // Strict parse rejects the retired key like any other unknown key.
        let err = SettingsFile::parse_str("[server]\nlistenMode = \"uds\"\n").unwrap_err();
        assert!(err.to_string().contains("listenMode"), "{err}");
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("listenMode"));
    }

    #[test]
    fn auto_fetch_is_no_longer_a_schema_key() {
        // Strict parse rejects the retired key like any other unknown key.
        let err = SettingsFile::parse_str("[workspace]\nautoFetch = false\n").unwrap_err();
        assert!(err.to_string().contains("autoFetch"), "{err}");
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("autoFetch"));
    }

    #[test]
    fn auto_retire_archived_after_days_still_parses_for_migration() {
        assert_eq!(
            SettingsFile::default()
                .workspace
                .auto_retire_archived_after_days,
            None
        );
        let file =
            SettingsFile::parse_str("[workspace]\nautoRetireArchivedAfterDays = 7\n").unwrap();
        assert_eq!(file.workspace.auto_retire_archived_after_days, Some(7));
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("autoRetireArchivedAfterDays"));
    }

    #[test]
    fn purge_archived_after_days_parses_and_defaults_to_off() {
        assert_eq!(
            SettingsFile::default().workspace.purge_archived_after_days,
            None
        );
        let file = SettingsFile::parse_str("[workspace]\npurgeArchivedAfterDays = 3\n").unwrap();
        assert_eq!(file.workspace.purge_archived_after_days, Some(3));
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("# purgeArchivedAfterDays = 7"));
    }

    #[test]
    fn auto_archive_idle_after_days_defaults_to_off_and_accepts_a_window() {
        assert_eq!(
            SettingsFile::default()
                .workspace
                .auto_archive_idle_after_days,
            DEFAULT_AUTO_ARCHIVE_IDLE_AFTER_DAYS
        );
        assert_eq!(DEFAULT_AUTO_ARCHIVE_IDLE_AFTER_DAYS, 0, "off by default");
        let absent = SettingsFile::parse_str("[workspace]\n").unwrap();
        assert_eq!(absent.workspace.auto_archive_idle_after_days, 0);
        let on = SettingsFile::parse_str("[workspace]\nautoArchiveIdleAfterDays = 7\n").unwrap();
        assert_eq!(on.workspace.auto_archive_idle_after_days, 7);
        assert!(SettingsFile::parse_str("[workspace]\nautoArchiveIdleAfterDays = -1\n").is_err());
        let template = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).unwrap();
        assert_eq!(template.workspace.auto_archive_idle_after_days, 0);
        assert_eq!(template.workspace.purge_archived_after_days, None);
    }

    #[test]
    fn repo_cache_refresh_hours_defaults_to_a_day_and_is_bounded() {
        let absent = SettingsFile::parse_str("[workspace]\n").unwrap();
        assert_eq!(absent.workspace.repo_cache_refresh_hours, 24);
        let template = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).unwrap();
        assert_eq!(template.workspace.repo_cache_refresh_hours, 24);
        for legal in [0, 1, REPO_CACHE_REFRESH_HOURS_MAX] {
            let parsed =
                SettingsFile::parse_str(&format!("[workspace]\nrepoCacheRefreshHours = {legal}\n"))
                    .unwrap();
            assert_eq!(parsed.workspace.repo_cache_refresh_hours, legal);
        }
        let err = SettingsFile::parse_str(&format!(
            "[workspace]\nrepoCacheRefreshHours = {}\n",
            REPO_CACHE_REFRESH_HOURS_MAX + 1
        ))
        .unwrap_err();
        assert!(
            err.to_string().contains("workspace.repoCacheRefreshHours"),
            "{err}"
        );
    }

    #[test]
    fn legacy_parse_captures_and_tolerates_auto_fetch() {
        let text = "[workspace]\nautoFetch = false\nbranchPrefix = \"me/\"\n";
        let (file, legacy) = SettingsFile::parse_str_with_legacy(text).expect("tolerant parse");
        assert_eq!(file.workspace.branch_prefix.as_deref(), Some("me/"));
        assert_eq!(
            legacy.get("workspace.autoFetch"),
            Some(&serde_json::json!(false))
        );
        assert_eq!(legacy.len(), 1);
    }

    /// The retired `workspace.cowIsolation` preference still loads from an
    /// older file as a legacy key (stripped at boot) and is gone from the
    /// template; the strict parse refuses it like any other unknown key.
    #[test]
    fn legacy_parse_captures_and_tolerates_cow_isolation() {
        let text = "[workspace]\ncowIsolation = true\nbranchPrefix = \"me/\"\n";
        let (file, legacy) = SettingsFile::parse_str_with_legacy(text).expect("tolerant parse");
        assert_eq!(file.workspace.branch_prefix.as_deref(), Some("me/"));
        assert_eq!(
            legacy.get("workspace.cowIsolation"),
            Some(&serde_json::json!(true))
        );
        assert_eq!(legacy.len(), 1);
        assert!(SettingsFile::parse_str(text).is_err());
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("cowIsolation"));
    }

    /// The retired remote-agent switches (`remoteAgents.enabled`,
    /// `experimental.remoteAgents`) still load from an older file: they are
    /// captured as legacy keys (logged once, then stripped at boot) while
    /// `remoteAgents.permission` keeps parsing. The strict parse refuses
    /// them like any other unknown key.
    #[test]
    fn legacy_parse_tolerates_retired_remote_agent_switches() {
        let text = "[remoteAgents]\nenabled = true\npermission = \"denyAll\"\n\n[experimental]\nremoteAgents = true\n";
        let (file, legacy) = SettingsFile::parse_str_with_legacy(text).expect("tolerant parse");
        assert_eq!(
            file.remote_agents.permission,
            RemoteAgentPermission::DenyAll
        );
        assert_eq!(
            legacy.get("remoteAgents.enabled"),
            Some(&serde_json::json!(true))
        );
        assert_eq!(
            legacy.get("experimental"),
            Some(&serde_json::json!({ "remoteAgents": true }))
        );
        assert_eq!(legacy.len(), 2);
        assert!(SettingsFile::parse_str("[remoteAgents]\nenabled = true\n").is_err());
        assert!(SettingsFile::parse_str("[experimental]\nremoteAgents = true\n").is_err());
    }

    #[test]
    fn legacy_parse_captures_and_tolerates_listen_mode() {
        let text = "[server]\nlistenMode = \"both\"\nport = 5181\n";
        let (file, legacy) = SettingsFile::parse_str_with_legacy(text).expect("tolerant parse");
        assert_eq!(file.server.port, 5181);
        assert_eq!(
            legacy.get("server.listenMode"),
            Some(&serde_json::json!("both"))
        );
        assert_eq!(legacy.len(), 1);
    }

    #[test]
    fn new_config_omits_legacy_port_but_existing_ports_remain_readable() {
        let template: toml::Value = toml::from_str(DEFAULT_CONFIG_TEMPLATE).unwrap();
        assert!(template["server"].get("port").is_none());
        for legacy_port in [5182, 6200] {
            let text = format!("[server]\nport = {legacy_port}\n[server.wsApi]\nport = 5182\n");
            let parsed = SettingsFile::parse_str(&text).unwrap();
            assert_eq!(parsed.server.port, legacy_port);
            assert_eq!(parsed.server.ws_api.port, 5182);
        }
    }

    #[test]
    fn legacy_parse_tolerates_listen_mode_values_the_old_enum_rejected() {
        // Legacy paths are captured BEFORE the strict parse, so even a value
        // the retired ListenMode enum would have rejected (`"quic"` was a
        // hard boot error) now boots — the daemon discards it at import time
        // (no catalog entry) and strips the key from the file.
        let (file, legacy) =
            SettingsFile::parse_str_with_legacy("[server]\nlistenMode = \"quic\"\n")
                .expect("tolerant parse");
        assert_eq!(file.server, ServerSettings::default());
        assert_eq!(
            legacy.get("server.listenMode"),
            Some(&serde_json::json!("quic"))
        );
        assert_eq!(legacy.len(), 1);
    }

    #[test]
    fn legacy_parse_captures_and_tolerates_ai_table() {
        let text = "[ai]\napiUrl = \"https://api.example\"\nmodel = \"m1\"\ntemperature = 0.5\n\n[git]\nautoCommit = false\n";
        let (file, legacy) = SettingsFile::parse_str_with_legacy(text).expect("tolerant parse");
        assert!(!file.git.auto_commit);
        assert_eq!(
            legacy.get("ai"),
            Some(&serde_json::json!({
                "apiUrl": "https://api.example",
                "model": "m1",
                "temperature": 0.5
            }))
        );
        assert_eq!(legacy.len(), 1);
    }

    #[test]
    fn quick_action_effort_blank_reads_unset_but_nonblank_spelling_survives() {
        for (input, expected) in [("", None), ("   ", None), (" High ", Some(" High "))] {
            let text = format!("[quickActions]\ndefaultReasoningEffort = {input:?}\n[quickActions.typeReasoningEffortOverrides]\ncommit = \"   \"\n");
            let parsed = SettingsFile::parse_str(&text).unwrap();
            assert_eq!(
                parsed.quick_actions.default_reasoning_effort.as_deref(),
                expected
            );
            assert_eq!(
                parsed.quick_actions.type_reasoning_effort_overrides["commit"],
                "   "
            );
        }
    }

    #[test]
    fn model_default_reasoning_effort_parses_as_an_optional_string() {
        let parsed = SettingsFile::parse_str(
            "[model]\ndefault = \"m0\"\ndefaultReasoningEffort = \"xhigh\"\n",
        )
        .expect("parse");
        assert_eq!(parsed.model.default.as_deref(), Some("m0"));
        assert_eq!(
            parsed.model.default_reasoning_effort.as_deref(),
            Some("xhigh")
        );

        // Stored as-is: the daemon never normalizes the provider vocabulary.
        let parsed = SettingsFile::parse_str("[model]\ndefaultReasoningEffort = \"Medium\"\n")
            .expect("parse");
        assert_eq!(
            parsed.model.default_reasoning_effort.as_deref(),
            Some("Medium")
        );

        // Absent from `[model]` leaves it unset.
        let parsed = SettingsFile::parse_str("[model]\ndefault = \"m0\"\n").expect("parse");
        assert_eq!(parsed.model.default_reasoning_effort, None);

        // A blank value reads as unset, so no consumer ever observes an
        // explicit empty effort.
        for text in [
            "[model]\ndefaultReasoningEffort = \"\"\n",
            "[model]\ndefaultReasoningEffort = \"   \"\n",
        ] {
            let parsed = SettingsFile::parse_str(text).expect("parse");
            assert_eq!(parsed.model.default_reasoning_effort, None, "{text}");
        }
    }

    #[test]
    fn model_default_provider_parses_as_an_optional_string() {
        let parsed =
            SettingsFile::parse_str("[model]\ndefault = \"m0\"\ndefaultProvider = \"codex\"\n")
                .expect("parse");
        assert_eq!(parsed.model.default.as_deref(), Some("m0"));
        assert_eq!(parsed.model.default_provider.as_deref(), Some("codex"));

        // Absent from `[model]` leaves it unset.
        let parsed = SettingsFile::parse_str("[model]\ndefault = \"m0\"\n").expect("parse");
        assert_eq!(parsed.model.default_provider, None);

        // A blank value reads as unset, so no consumer ever observes an
        // explicit empty provider.
        for text in [
            "[model]\ndefaultProvider = \"\"\n",
            "[model]\ndefaultProvider = \"   \"\n",
        ] {
            let parsed = SettingsFile::parse_str(text).expect("parse");
            assert_eq!(parsed.model.default_provider, None, "{text}");
        }
    }

    #[test]
    fn legacy_compound_model_default_splits_into_the_triple() {
        // A legacy compound `model.default` normalizes on read into the
        // split (defaultProvider, default) form — never rejected — so a
        // legacy file behaves identically to the split form.
        let parsed =
            SettingsFile::parse_str("[model]\ndefault = \"codex:gpt-5\"\n").expect("parse");
        assert_eq!(parsed.model.default.as_deref(), Some("gpt-5"));
        assert_eq!(parsed.model.default_provider.as_deref(), Some("codex"));
        let split =
            SettingsFile::parse_str("[model]\ndefault = \"gpt-5\"\ndefaultProvider = \"codex\"\n")
                .expect("parse");
        assert_eq!(parsed, split, "legacy and split forms must be identical");

        // An explicit defaultProvider wins over the compound prefix; the
        // model half is still stripped bare.
        let parsed = SettingsFile::parse_str(
            "[model]\ndefault = \"codex:gpt-5\"\ndefaultProvider = \"auggie\"\n",
        )
        .expect("parse");
        assert_eq!(parsed.model.default.as_deref(), Some("gpt-5"));
        assert_eq!(parsed.model.default_provider.as_deref(), Some("auggie"));

        // Only the FIRST colon splits; the rest stays in the model id.
        let parsed = SettingsFile::parse_str("[model]\ndefault = \"pi:org:m1\"\n").expect("parse");
        assert_eq!(parsed.model.default.as_deref(), Some("org:m1"));
        assert_eq!(parsed.model.default_provider.as_deref(), Some("pi"));

        // Blank halves read as unset — nothing is invented.
        let parsed = SettingsFile::parse_str("[model]\ndefault = \"codex:\"\n").expect("parse");
        assert_eq!(parsed.model.default, None);
        assert_eq!(parsed.model.default_provider.as_deref(), Some("codex"));
        let parsed = SettingsFile::parse_str("[model]\ndefault = \":gpt-5\"\n").expect("parse");
        assert_eq!(parsed.model.default.as_deref(), Some("gpt-5"));
        assert_eq!(parsed.model.default_provider, None);

        // The tolerant legacy-path parse normalizes identically.
        let (file, _) = SettingsFile::parse_str_with_legacy(
            "[model]\ndefault = \"codex:gpt-5\"\nworkspaceOverrides = { ws1 = \"m1\" }\n",
        )
        .expect("tolerant parse");
        assert_eq!(file.model.default.as_deref(), Some("gpt-5"));
        assert_eq!(file.model.default_provider.as_deref(), Some("codex"));
    }

    #[test]
    fn legacy_compound_provider_defaults_strip_their_own_prefix() {
        // A providerDefaults value prefixed with its own map key strips to
        // the bare id; a foreign prefix is left as-is for the read-side
        // ownership guards to drop per use.
        let parsed = SettingsFile::parse_str(
            "[model]\nproviderDefaults = { codex = \"codex:gpt-5\", auggie = \"codex:gpt-5\", pi = \"m2\" }\n",
        )
        .expect("parse");
        assert_eq!(
            parsed
                .model
                .provider_defaults
                .get("codex")
                .map(String::as_str),
            Some("gpt-5"),
            "own-prefix compound strips to the bare id"
        );
        assert_eq!(
            parsed
                .model
                .provider_defaults
                .get("auggie")
                .map(String::as_str),
            Some("codex:gpt-5"),
            "a foreign prefix is left untouched"
        );
        assert_eq!(
            parsed.model.provider_defaults.get("pi").map(String::as_str),
            Some("m2"),
            "bare values pass through"
        );

        // Both halves are trimmed exactly like `model.default`: padding
        // around the value, the prefix, or the remainder never defeats the
        // own-prefix strip.
        let parsed = SettingsFile::parse_str(
            "[model]\nproviderDefaults = { codex = \" codex : gpt-5 \" }\n",
        )
        .expect("parse");
        assert_eq!(
            parsed
                .model
                .provider_defaults
                .get("codex")
                .map(String::as_str),
            Some("gpt-5"),
            "padded own-prefix compound still strips and trims"
        );

        // An own-prefix with a blank remainder reads as unset — the entry is
        // removed, mirroring `model.default = \"codex:\"`.
        let parsed = SettingsFile::parse_str(
            "[model]\nproviderDefaults = { codex = \"codex:\", pi = \"pi:  \" }\n",
        )
        .expect("parse");
        assert!(
            parsed.model.provider_defaults.is_empty(),
            "blank remainders read as unset, got {:?}",
            parsed.model.provider_defaults
        );
    }

    #[test]
    fn legacy_parse_captures_and_tolerates_workspace_overrides() {
        let text =
            "[model]\ndefault = \"m0\"\nworkspaceOverrides = { ws1 = \"m1\", ws2 = \"m2\" }\n";
        let (file, legacy) = SettingsFile::parse_str_with_legacy(text).expect("tolerant parse");
        assert_eq!(file.model.default.as_deref(), Some("m0"));
        assert_eq!(
            legacy.get("model.workspaceOverrides"),
            Some(&serde_json::json!({ "ws1": "m1", "ws2": "m2" }))
        );
        assert_eq!(legacy.len(), 1);
    }

    #[test]
    fn legacy_parse_returns_empty_map_without_legacy_keys() {
        let (file, legacy) =
            SettingsFile::parse_str_with_legacy("[git]\nautoCommit = false\n").expect("parse");
        assert!(!file.git.auto_commit);
        assert!(legacy.is_empty());
    }

    #[test]
    fn legacy_parse_still_rejects_other_unknown_keys() {
        // An unrelated unknown key fails even when a legacy key is present.
        let err = SettingsFile::parse_str_with_legacy(
            "[model]\nworkspaceOverrides = {}\n\n[agents]\nbogusKey = 1\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("bogusKey"), "{err}");
        // …and without any legacy key too (delegates to the strict parse).
        let err = SettingsFile::parse_str_with_legacy("[bogus]\nkey = 1\n").unwrap_err();
        assert!(err.to_string().contains("bogus"), "{err}");
    }

    #[test]
    fn legacy_parse_still_range_validates() {
        let err = SettingsFile::parse_str_with_legacy(
            "[model]\nworkspaceOverrides = {}\n\n[server]\nport = 80\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("server.port"), "{err}");
    }

    #[test]
    fn sleep_resume_defaults_enabled_with_threshold_ten() {
        // A file with no [wakeResume] section resolves to the feature-on
        // defaults (enabled = true, thresholdSeconds = 10).
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert!(parsed.wake_resume.enabled);
        assert_eq!(parsed.wake_resume.threshold_seconds, 10);
        // The default template ships the commented [wakeResume] section and
        // parses back to the same defaults.
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("[wakeResume]"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert!(templated.wake_resume.enabled);
        assert_eq!(templated.wake_resume.threshold_seconds, 10);
    }

    #[test]
    fn sleep_resume_explicit_override_parses() {
        let parsed =
            SettingsFile::parse_str("[wakeResume]\nenabled = false\nthresholdSeconds = 45\n")
                .expect("override parses");
        assert!(!parsed.wake_resume.enabled);
        assert_eq!(parsed.wake_resume.threshold_seconds, 45);
    }

    #[test]
    fn pr_monitor_defaults_and_template_round_trip() {
        // A file with no [prMonitor] section resolves to the shipped defaults,
        // and `agentFeatures.prMonitor` defaults on.
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert!(parsed.agent_features.pr_monitor);
        assert_eq!(
            parsed.pr_monitor.max_per_agent,
            DEFAULT_PR_MONITORS_MAX_PER_AGENT
        );
        assert_eq!(
            parsed.pr_monitor.debounce_seconds,
            DEFAULT_PR_MONITOR_DEBOUNCE_SECONDS
        );
        assert_eq!(
            parsed.pr_monitor.poll_seconds,
            DEFAULT_PR_MONITOR_POLL_SECONDS
        );
        assert_eq!(parsed.pr_monitor.poll_seconds, 60);
        assert_eq!(
            parsed.pr_monitor.hourly_request_budget,
            DEFAULT_PR_MONITOR_HOURLY_REQUEST_BUDGET
        );
        assert_eq!(
            parsed.pr_monitor.quota_share_percent,
            DEFAULT_PR_MONITOR_QUOTA_SHARE_PERCENT
        );
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("[prMonitor]"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(templated.pr_monitor, parsed.pr_monitor);
        assert!(templated.agent_features.pr_monitor);
    }

    #[test]
    fn autocomplete_defaults_template_and_override_round_trip() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(parsed.autocomplete, AutocompleteSettings::default());
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("[autocomplete]"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(templated.autocomplete, parsed.autocomplete);

        let custom = SettingsFile::parse_str(
            "[autocomplete]\nenabled = true\nservice = \"openrouter\"\nmodel = \"particle-ai/particle-1\"\n",
        )
        .expect("custom autocomplete parses");
        assert!(custom.autocomplete.enabled);
        assert_eq!(custom.autocomplete.service, AutocompleteService::Openrouter);
        assert_eq!(custom.autocomplete.model, AutocompleteModel::Particle1);

        for bad in [
            "[autocomplete]\nservice = \"groq\"\n",
            "[autocomplete]\nmodel = \"particle-ai/particle-1:free\"\n",
            "[autocomplete]\napiKey = \"sk-x\"\n",
        ] {
            assert!(
                SettingsFile::parse_str(bad).is_err(),
                "{bad} must be rejected"
            );
        }
    }

    #[test]
    fn pr_cache_defaults_template_and_override_round_trip() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(
            parsed.pr_cache.max_age_seconds,
            DEFAULT_PR_CACHE_MAX_AGE_SECONDS
        );
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("[prCache]"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(templated.pr_cache, parsed.pr_cache);
        let overridden =
            SettingsFile::parse_str("[prCache]\nmaxAgeSeconds = 120\n").expect("override parses");
        assert_eq!(overridden.pr_cache.max_age_seconds, 120);
        let err = SettingsFile::parse_str("[prCache]\nmaxAge = 30\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("prCache"), "names the table: {msg}");
        assert!(msg.contains("maxAge"), "names the bad key: {msg}");
    }

    #[test]
    fn max_outstanding_rpcs_defaults_and_template_round_trip() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(
            parsed.server.max_outstanding_rpcs,
            DEFAULT_SERVER_MAX_OUTSTANDING_RPCS
        );
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("maxOutstandingRpcs"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(
            templated.server.max_outstanding_rpcs,
            DEFAULT_SERVER_MAX_OUTSTANDING_RPCS
        );
    }

    #[test]
    fn max_outstanding_rpcs_explicit_override_parses() {
        let parsed =
            SettingsFile::parse_str("[server]\nmaxOutstandingRpcs = 4\n").expect("override parses");
        assert_eq!(parsed.server.max_outstanding_rpcs, 4);
        // `0` is the documented "unlimited" value, not a range error.
        let unlimited =
            SettingsFile::parse_str("[server]\nmaxOutstandingRpcs = 0\n").expect("zero parses");
        assert_eq!(unlimited.server.max_outstanding_rpcs, 0);
    }

    /// The file path enforces the same `0..=100000` bound the catalog does, so
    /// a hand-edited config.toml cannot boot a cap `settings.update` rejects
    /// (a huge value would also blow past `Semaphore::MAX_PERMITS` on 32-bit).
    #[test]
    fn max_outstanding_rpcs_out_of_range_is_rejected() {
        let err = SettingsFile::parse_str("[server]\nmaxOutstandingRpcs = 500000\n")
            .expect_err("out-of-range value must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("server.maxOutstandingRpcs") && msg.contains("500000"),
            "error names the offending key and value: {msg}"
        );
        assert!(
            SettingsFile::parse_str("[server]\nmaxOutstandingRpcs = 100000\n").is_ok(),
            "the upper bound itself is legal"
        );
    }

    #[test]
    fn sharing_defaults_and_template_round_trip() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(parsed.sharing.max_guests_per_workspace, 10);
        assert_eq!(parsed.sharing.max_guest_connections, 40);
        assert_eq!(parsed.sharing.max_connections_per_guest, 4);
        assert_eq!(parsed.sharing, SharingSettings::default());
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("[sharing]"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(templated.sharing, parsed.sharing);
    }

    #[test]
    fn collaboration_machine_name_config_validation_and_unicode() {
        let name = "🦀".repeat(100);
        let parsed =
            SettingsFile::parse_str(&format!("[sharing]\nmachineName = \"  {name}  \"\n")).unwrap();
        assert_eq!(parsed.sharing.collaboration_name(), Some(name.as_str()));
        for invalid in ["x".repeat(101), "line\nname".into(), "\tname".into()] {
            assert!(SharingSettings::normalize_machine_name(&invalid).is_err());
            let mut settings = SettingsFile::default();
            settings.sharing.machine_name = invalid;
            assert!(settings.validate().is_err());
        }
        assert_eq!(SharingSettings::normalize_machine_name("   ").unwrap(), "");
        assert!(SettingsFile::default()
            .sharing
            .collaboration_name()
            .is_none());
    }

    #[test]
    fn sharing_explicit_override_parses() {
        let parsed = SettingsFile::parse_str(
            "[sharing]\nmaxGuestsPerWorkspace = 0\nmaxGuestConnections = 0\nmaxConnectionsPerGuest = 1\n",
        )
        .expect("override parses");
        assert_eq!(parsed.sharing.max_guests_per_workspace, 0);
        assert_eq!(parsed.sharing.max_guest_connections, 0);
        assert_eq!(parsed.sharing.max_connections_per_guest, 1);
    }

    /// The file path enforces the catalog bounds: `0..=100` on the membership
    /// cap, `0..=100000` / `0..=1000` on the connection caps.
    #[test]
    fn sharing_out_of_range_is_rejected() {
        let err = SettingsFile::parse_str("[sharing]\nmaxGuestsPerWorkspace = 101\n")
            .expect_err("out-of-range value must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("sharing.maxGuestsPerWorkspace") && msg.contains("101"),
            "error names the offending key and value: {msg}"
        );
        assert!(
            SettingsFile::parse_str("[sharing]\nmaxGuestsPerWorkspace = 100\n").is_ok(),
            "the upper bound itself is legal"
        );
        assert!(SettingsFile::parse_str("[sharing]\nmaxGuestConnections = 100000\n").is_ok());
        let err = SettingsFile::parse_str("[sharing]\nmaxGuestConnections = 100001\n")
            .expect_err("over-ceiling listener cap is rejected");
        assert!(err.to_string().contains("sharing.maxGuestConnections"));
        assert!(SettingsFile::parse_str("[sharing]\nmaxConnectionsPerGuest = 1000\n").is_ok());
        let err = SettingsFile::parse_str("[sharing]\nmaxConnectionsPerGuest = 1001\n")
            .expect_err("over-ceiling per-guest cap is rejected");
        assert!(err.to_string().contains("sharing.maxConnectionsPerGuest"));
    }

    #[test]
    fn sharing_unknown_key_is_rejected() {
        let err = SettingsFile::parse_str("[sharing]\nmaxGuests = 3\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("sharing"), "names the table: {msg}");
        assert!(msg.contains("maxGuests"), "names the bad key: {msg}");
    }

    /// The `agents.memoryBudgetMb` parse matrix (monorepo#2063): an absent
    /// key is auto (`None`), an explicit `0` is off (`Some(0)` — every config
    /// file the old template wrote carries that literal, so its behaviour is
    /// preserved), a positive value is an explicit MB budget, and the upper
    /// bound matches what the catalog enforces.
    #[test]
    fn memory_budget_mb_absent_auto_zero_off_positive_explicit() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(parsed.agents.memory_budget_mb, None, "absent key = auto");
        assert!(
            !DEFAULT_CONFIG_TEMPLATE.contains("\nmemoryBudgetMb ="),
            "the template for new installs must not write the key (auto)"
        );

        let off =
            SettingsFile::parse_str("[agents]\nmemoryBudgetMb = 0\n").expect("explicit 0 parses");
        assert_eq!(
            off.agents.memory_budget_mb,
            Some(0),
            "explicit 0 = off, distinct from the absent-key auto"
        );

        let overridden =
            SettingsFile::parse_str("[agents]\nmemoryBudgetMb = 20480\n").expect("override parses");
        assert_eq!(overridden.agents.memory_budget_mb, Some(20_480));

        let err = SettingsFile::parse_str("[agents]\nmemoryBudgetMb = 2000000\n")
            .expect_err("out-of-range value must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("agents.memoryBudgetMb") && msg.contains("2000000"),
            "error names the offending key and value: {msg}"
        );
        assert!(
            SettingsFile::parse_str("[agents]\nmemoryBudgetMb = 1024000\n").is_ok(),
            "the upper bound itself is legal"
        );
    }

    /// The `agents.workloadMemoryMaxMb` parse matrix (intent-hq/intent#9809):
    /// absent = auto, `0` = off, positive = MB, same upper bound as the budget.
    #[test]
    fn workload_memory_max_mb_absent_auto_zero_off_positive_explicit() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(
            parsed.agents.workload_memory_max_mb, None,
            "absent key = auto"
        );
        assert!(!DEFAULT_CONFIG_TEMPLATE.contains("\nworkloadMemoryMaxMb ="));
        let off = SettingsFile::parse_str("[agents]\nworkloadMemoryMaxMb = 0\n").expect("0 parses");
        assert_eq!(off.agents.workload_memory_max_mb, Some(0));
        let set = SettingsFile::parse_str("[agents]\nworkloadMemoryMaxMb = 3072\n")
            .expect("value parses");
        assert_eq!(set.agents.workload_memory_max_mb, Some(3072));
        let err = SettingsFile::parse_str("[agents]\nworkloadMemoryMaxMb = 2000000\n")
            .expect_err("out of range");
        assert!(
            err.to_string().contains("agents.workloadMemoryMaxMb"),
            "{err}"
        );
    }

    /// The `agents.acpNodeMaxOldSpaceMb` parse matrix: an absent key is the
    /// default (`None`, resolved to 8192 by the spawn path), an in-range value
    /// is an explicit MB cap, both bounds are legal, and out-of-range values
    /// are rejected naming the key.
    #[test]
    fn acp_node_max_old_space_mb_absent_default_in_range_explicit() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(
            parsed.agents.acp_node_max_old_space_mb, None,
            "absent key = default"
        );
        assert!(
            !DEFAULT_CONFIG_TEMPLATE.contains("\nacpNodeMaxOldSpaceMb ="),
            "the template for new installs must not write the key (default)"
        );
        assert!(
            DEFAULT_CONFIG_TEMPLATE.contains("# acpNodeMaxOldSpaceMb = 8192"),
            "the template documents the key as a commented-out example"
        );

        let overridden = SettingsFile::parse_str("[agents]\nacpNodeMaxOldSpaceMb = 16384\n")
            .expect("override parses");
        assert_eq!(overridden.agents.acp_node_max_old_space_mb, Some(16_384));

        for bound in [ACP_NODE_MAX_OLD_SPACE_MB_MIN, ACP_NODE_MAX_OLD_SPACE_MB_MAX] {
            let parsed =
                SettingsFile::parse_str(&format!("[agents]\nacpNodeMaxOldSpaceMb = {bound}\n"))
                    .expect("both bounds are legal");
            assert_eq!(parsed.agents.acp_node_max_old_space_mb, Some(bound));
        }

        for bad in ["0", "1023", "65537"] {
            let err = SettingsFile::parse_str(&format!("[agents]\nacpNodeMaxOldSpaceMb = {bad}\n"))
                .expect_err("out-of-range value must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("agents.acpNodeMaxOldSpaceMb") && msg.contains(bad),
                "error names the offending key and value: {msg}"
            );
        }
    }

    /// The ephemeral-adapter bound ships enabled: an empty file and the
    /// shipped template both resolve to the same in-range default, so a daemon
    /// that has never been configured still has a ceiling (monorepo#2062).
    #[test]
    fn max_concurrent_adapters_defaults_and_template_round_trip() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(
            parsed.agents.max_concurrent_adapters,
            DEFAULT_MAX_CONCURRENT_ADAPTERS
        );
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("maxConcurrentAdapters"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(
            templated.agents.max_concurrent_adapters,
            DEFAULT_MAX_CONCURRENT_ADAPTERS
        );
        assert!(
            (4..=8).contains(&DEFAULT_MAX_CONCURRENT_ADAPTERS),
            "the shipped default must stay inside the agreed 4-8 range"
        );
    }

    /// Unlike `maxOutstandingRpcs`, this key has no `0` = unlimited escape
    /// hatch: an unbounded adapter spawn is the failure the bound exists to
    /// prevent, so a hand-edited file cannot reintroduce it.
    #[test]
    fn max_concurrent_adapters_range_is_enforced_with_no_unlimited_value() {
        let parsed = SettingsFile::parse_str("[agents]\nmaxConcurrentAdapters = 4\n")
            .expect("in-range override parses");
        assert_eq!(parsed.agents.max_concurrent_adapters, 4);

        for bad_value in ["0", "65"] {
            let err = SettingsFile::parse_str(&format!(
                "[agents]\nmaxConcurrentAdapters = {bad_value}\n"
            ))
            .expect_err("out-of-range value must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("agents.maxConcurrentAdapters") && msg.contains(bad_value),
                "error names the offending key and value: {msg}"
            );
        }
        assert!(
            SettingsFile::parse_str(&format!(
                "[agents]\nmaxConcurrentAdapters = {MAX_CONCURRENT_ADAPTERS_LIMIT}\n"
            ))
            .is_ok(),
            "the upper bound itself is legal"
        );
    }

    /// Both retention knobs ship at today's behaviour: an empty file and the
    /// shipped template resolve to the 4000-char replay cap and a disabled
    /// (0-day) payload sweep, and the template documents both keys.
    #[test]
    fn tool_payload_retention_defaults_and_template_round_trip() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(
            parsed.agents.history_replay_tool_content_chars,
            DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS
        );
        assert_eq!(parsed.agents.tool_payload_retention_days, 0);
        assert_eq!(DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS, 4000);
        assert_eq!(DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS, 0);

        assert!(DEFAULT_CONFIG_TEMPLATE.contains("historyReplayToolContentChars = 4000"));
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("toolPayloadRetentionDays = 0"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(
            templated.agents.history_replay_tool_content_chars,
            DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS
        );
        assert_eq!(
            templated.agents.tool_payload_retention_days,
            DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS
        );
    }

    /// `agents.historyReplayToolContentChars` is bounded on both sides (no
    /// `0` escape hatch — a 0-char replay block is useless) and
    /// `agents.toolPayloadRetentionDays` accepts `0` (keep forever) up to
    /// ten years; out-of-range values fail the load with an error naming the
    /// key and the value.
    #[test]
    fn tool_payload_retention_ranges_are_enforced() {
        for bound in [
            HISTORY_REPLAY_TOOL_CONTENT_CHARS_MIN,
            HISTORY_REPLAY_TOOL_CONTENT_CHARS_MAX,
        ] {
            let parsed = SettingsFile::parse_str(&format!(
                "[agents]\nhistoryReplayToolContentChars = {bound}\n"
            ))
            .expect("both bounds are legal");
            assert_eq!(parsed.agents.history_replay_tool_content_chars, bound);
        }
        for bad in ["0", "499", "100001"] {
            let err = SettingsFile::parse_str(&format!(
                "[agents]\nhistoryReplayToolContentChars = {bad}\n"
            ))
            .expect_err("out-of-range value must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("agents.historyReplayToolContentChars") && msg.contains(bad),
                "error names the offending key and value: {msg}"
            );
        }

        for legal in [0, 1, TOOL_PAYLOAD_RETENTION_DAYS_MAX] {
            let parsed =
                SettingsFile::parse_str(&format!("[agents]\ntoolPayloadRetentionDays = {legal}\n"))
                    .expect("0, 1 and the upper bound are legal");
            assert_eq!(parsed.agents.tool_payload_retention_days, legal);
        }
        for bad in ["3651", "-1"] {
            let err =
                SettingsFile::parse_str(&format!("[agents]\ntoolPayloadRetentionDays = {bad}\n"))
                    .expect_err("out-of-range value must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("agents.toolPayloadRetentionDays"),
                "error names the offending key: {msg}"
            );
        }
    }

    /// The resume-cost keys (intent-hq/intent#10787): defaults, the template,
    /// a TOML round trip, and the shared 10k–10M threshold range.
    #[test]
    fn resume_cost_settings_defaults_template_and_ranges() {
        let d = SettingsFile::default().agents;
        assert!(!d.resume_prompt_enabled);
        assert!(!d.auto_compact_enabled);
        assert_eq!(d.resume_prompt_threshold_tokens, 200_000);
        assert_eq!(d.auto_compact_threshold_tokens, 200_000);
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(templated.agents, d);

        let parsed = SettingsFile::parse_str(
            "[agents]\nresumePromptEnabled = true\nresumePromptThresholdTokens = 50000\n\
             autoCompactEnabled = true\nautoCompactThresholdTokens = 10000\n",
        )
        .expect("legal values parse");
        assert!(parsed.agents.resume_prompt_enabled);
        assert_eq!(parsed.agents.resume_prompt_threshold_tokens, 50_000);
        assert!(parsed.agents.auto_compact_enabled);
        assert_eq!(parsed.agents.auto_compact_threshold_tokens, 10_000);

        for key in ["resumePromptThresholdTokens", "autoCompactThresholdTokens"] {
            for bound in [CONTEXT_THRESHOLD_TOKENS_MIN, CONTEXT_THRESHOLD_TOKENS_MAX] {
                SettingsFile::parse_str(&format!("[agents]\n{key} = {bound}\n"))
                    .expect("both bounds are legal");
            }
            for bad in ["9999", "10000001", "0"] {
                let err = SettingsFile::parse_str(&format!("[agents]\n{key} = {bad}\n"))
                    .expect_err("out-of-range value must be rejected");
                let msg = err.to_string();
                assert!(
                    msg.contains(&format!("agents.{key}")) && msg.contains(bad),
                    "error names the key and value: {msg}"
                );
            }
        }
    }

    /// Out-of-range retention values fail `load_or_init` (not just
    /// `parse_str`) with the file path and key in the message.
    #[test]
    fn tool_payload_retention_out_of_range_fails_load_or_init() {
        let dir = temp_path("retention-range");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, "[agents]\ntoolPayloadRetentionDays = 4000\n").unwrap();
        let err = SettingsFile::load_or_init(&path).expect_err("out-of-range value must fail");
        let msg = err.to_string();
        assert!(msg.contains("config.toml"), "names the file: {msg}");
        assert!(
            msg.contains("agents.toolPayloadRetentionDays") && msg.contains("4000"),
            "names the key and value: {msg}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// `[scripts]` ships a one-week retention window and a 50 MiB per-run
    /// cap; an empty file and the shipped template both resolve to them.
    #[test]
    fn script_output_defaults_and_template_round_trip() {
        assert_eq!(DEFAULT_SCRIPT_OUTPUT_RETENTION_HOURS, 168);
        assert_eq!(DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN, 52_428_800);
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(parsed.scripts, ScriptsSettings::default());
        assert_eq!(parsed.scripts.output_retention_hours, 168);
        assert_eq!(parsed.scripts.output_max_bytes_per_run, 52_428_800);

        assert!(DEFAULT_CONFIG_TEMPLATE.contains("[scripts]"));
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("outputRetentionHours = 168"));
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("outputMaxBytesPerRun = 52428800"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(templated.scripts, ScriptsSettings::default());

        let custom = SettingsFile::parse_str(
            "[scripts]\noutputRetentionHours = 0\noutputMaxBytesPerRun = 1048576\n",
        )
        .expect("custom values parse");
        assert_eq!(custom.scripts.output_retention_hours, 0);
        assert_eq!(custom.scripts.output_max_bytes_per_run, 1_048_576);
        assert_eq!(
            crate::config::script_output_max_bytes_per_run(&custom),
            1_048_576
        );
    }

    /// `scripts.outputRetentionHours` accepts `0` (keep until deleted) up to
    /// ten years; `scripts.outputMaxBytesPerRun` is bounded on both sides with
    /// no `0` escape hatch. Out-of-range values fail with the key and value.
    #[test]
    fn script_output_ranges_are_enforced() {
        for legal in [0, 1, SCRIPT_OUTPUT_RETENTION_HOURS_MAX] {
            let parsed =
                SettingsFile::parse_str(&format!("[scripts]\noutputRetentionHours = {legal}\n"))
                    .expect("0, 1 and the upper bound are legal");
            assert_eq!(parsed.scripts.output_retention_hours, legal);
        }
        for bad in ["87601", "-1"] {
            let err =
                SettingsFile::parse_str(&format!("[scripts]\noutputRetentionHours = {bad}\n"))
                    .expect_err("out-of-range value must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("scripts.outputRetentionHours"),
                "error names the offending key: {msg}"
            );
        }

        for legal in [
            SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN,
            SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX,
        ] {
            let parsed =
                SettingsFile::parse_str(&format!("[scripts]\noutputMaxBytesPerRun = {legal}\n"))
                    .expect("both bounds are legal");
            assert_eq!(parsed.scripts.output_max_bytes_per_run, legal);
        }
        for bad in ["0", "65535", "1073741825"] {
            let err =
                SettingsFile::parse_str(&format!("[scripts]\noutputMaxBytesPerRun = {bad}\n"))
                    .expect_err("out-of-range value must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("scripts.outputMaxBytesPerRun") && msg.contains(bad),
                "error names the offending key and value: {msg}"
            );
        }
        let err = SettingsFile::parse_str("[scripts]\noutputMaxBytesPerRun = -1\n")
            .expect_err("negative cap must be rejected");
        assert!(
            err.to_string().contains("scripts.outputMaxBytesPerRun"),
            "{err}"
        );

        let err = SettingsFile::parse_str("[scripts]\nbogus = 1\n")
            .expect_err("unknown [scripts] key must be rejected");
        assert!(err.to_string().contains("bogus"), "{err}");
    }

    #[test]
    fn pr_monitor_explicit_override_parses() {
        let parsed = SettingsFile::parse_str(
            "[agentFeatures]\nprMonitor = false\n\n[prMonitor]\ndebounceSeconds = 15\npollSeconds = 90\nhourlyRequestBudget = 500\nquotaSharePercent = 25\n",
        )
        .expect("override parses");
        assert!(!parsed.agent_features.pr_monitor);
        assert_eq!(parsed.pr_monitor.debounce_seconds, 15);
        assert_eq!(parsed.pr_monitor.poll_seconds, 90);
        assert_eq!(parsed.pr_monitor.hourly_request_budget, 500);
        assert_eq!(parsed.pr_monitor.quota_share_percent, 25);
    }

    #[test]
    fn pr_monitor_unknown_key_is_rejected() {
        let err = SettingsFile::parse_str("[prMonitor]\ndebounceSecs = 30\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("prMonitor"), "names the table: {msg}");
        assert!(msg.contains("debounceSecs"), "names the bad key: {msg}");
    }

    #[test]
    fn updates_defaults_and_template_round_trip() {
        // A file with no [updates] section resolves to the shipped defaults.
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(parsed.updates.check_on_idle, DEFAULT_UPDATES_CHECK_ON_IDLE);
        assert!(parsed.updates.check_on_idle);
        assert_eq!(
            parsed.updates.idle_check_interval_minutes,
            DEFAULT_UPDATES_IDLE_CHECK_INTERVAL_MINUTES
        );
        assert_eq!(parsed.updates.idle_check_interval_minutes, 60);
        assert_eq!(
            parsed.updates.idle_grace_seconds,
            DEFAULT_UPDATES_IDLE_GRACE_SECONDS
        );
        assert_eq!(parsed.updates.idle_grace_seconds, 120);
        assert!(DEFAULT_CONFIG_TEMPLATE.contains("[updates]"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(templated.updates, parsed.updates);
    }

    #[test]
    fn updates_explicit_override_parses() {
        let parsed = SettingsFile::parse_str(
            "[updates]\ncheckOnIdle = false\nidleCheckIntervalMinutes = 15\nidleGraceSeconds = 30\n",
        )
        .expect("override parses");
        assert!(!parsed.updates.check_on_idle);
        assert_eq!(parsed.updates.idle_check_interval_minutes, 15);
        assert_eq!(parsed.updates.idle_grace_seconds, 30);
        assert_eq!(parsed.updates.effective_idle_check_interval_minutes(), 15);
        assert_eq!(parsed.updates.effective_idle_grace_seconds(), 30);
    }

    #[test]
    fn updates_sub_floor_values_clamp_at_read_time() {
        let parsed = SettingsFile::parse_str(
            "[updates]\nidleCheckIntervalMinutes = 0\nidleGraceSeconds = 3\n",
        )
        .expect("sub-floor values parse");
        // Raw values are preserved…
        assert_eq!(parsed.updates.idle_check_interval_minutes, 0);
        assert_eq!(parsed.updates.idle_grace_seconds, 3);
        // …and the effective accessors clamp up to the floors.
        assert_eq!(
            parsed.updates.effective_idle_check_interval_minutes(),
            MIN_UPDATES_IDLE_CHECK_INTERVAL_MINUTES
        );
        assert_eq!(parsed.updates.effective_idle_check_interval_minutes(), 5);
        assert_eq!(
            parsed.updates.effective_idle_grace_seconds(),
            MIN_UPDATES_IDLE_GRACE_SECONDS
        );
        assert_eq!(parsed.updates.effective_idle_grace_seconds(), 10);
    }

    #[test]
    fn updates_unknown_key_is_rejected() {
        let err = SettingsFile::parse_str("[updates]\ncheckOnIdel = true\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("updates"), "names the table: {msg}");
        assert!(msg.contains("checkOnIdel"), "names the bad key: {msg}");
    }

    #[test]
    fn updates_wrong_type_is_rejected() {
        let err = SettingsFile::parse_str("[updates]\nidleGraceSeconds = \"soon\"\n").unwrap_err();
        assert!(
            err.to_string().contains("updates.idleGraceSeconds"),
            "names the key: {err}"
        );
        let err = SettingsFile::parse_str("[updates]\nidleGraceSeconds = -1\n").unwrap_err();
        assert!(
            err.to_string().contains("updates.idleGraceSeconds"),
            "negative value names the key: {err}"
        );
    }

    #[test]
    fn sleep_resume_unknown_key_is_rejected() {
        let err = SettingsFile::parse_str("[wakeResume]\nthreshholdSeconds = 20\n").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("wakeResume"), "names the table: {msg}");
        assert!(
            msg.contains("threshholdSeconds"),
            "names the bad key: {msg}"
        );
    }

    #[test]
    fn sleep_resume_wrong_type_is_rejected() {
        let err =
            SettingsFile::parse_str("[wakeResume]\nthresholdSeconds = \"soon\"\n").unwrap_err();
        assert!(
            err.to_string().contains("wakeResume.thresholdSeconds"),
            "names the key: {err}"
        );
    }

    #[test]
    fn load_or_init_with_legacy_reads_existing_file() {
        let dir = temp_path("legacy");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(
            &path,
            "[model]\nworkspaceOverrides = { ws1 = \"m1\" }\n\n[git]\nautoCommit = false\n",
        )
        .unwrap();
        let (file, legacy) = SettingsFile::load_or_init_with_legacy(&path).expect("load");
        assert!(!file.git.auto_commit);
        assert_eq!(
            legacy.get("model.workspaceOverrides"),
            Some(&serde_json::json!({ "ws1": "m1" }))
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn node_mode_settings_are_limited_to_three_families() {
        for path in [
            "remoteAgents.permission",
            "remoteAgents.allowHomes",
            "remoteAgents.workDir",
            "remoteAgents.purgeIdleAfterDays",
            "daemon.mode",
            "server.wsApi.enabled",
            "server.tunnel.enabled",
        ] {
            assert!(node_mode_setting_allowed(path), "{path} must be allowed");
        }
        for path in [
            "",
            "remoteAgents",
            "daemonx.mode",
            "experimental.remoteAgents",
            "agents.maxConcurrent",
            "sourceControl.github.token",
            "providers.active",
            "serverx.port",
        ] {
            assert!(!node_mode_setting_allowed(path), "{path} must be refused");
        }
    }

    #[test]
    fn remote_agents_work_dir_parses_and_resolves() {
        let parsed = SettingsFile::parse_str("[remoteAgents]\nworkDir = \"/mnt/nvme/runner\"\n")
            .expect("parse workDir");
        assert_eq!(
            parsed.remote_agents.work_dir.as_deref(),
            Some("/mnt/nvme/runner")
        );
        let home = std::path::Path::new("/home/tester");
        assert_eq!(
            resolve_remote_agents_work_dir(None, None, Some(home)).unwrap(),
            Some(std::path::PathBuf::from("/home/tester/.intentd/w"))
        );
        assert_eq!(
            resolve_remote_agents_work_dir(Some("  "), Some("  "), Some(home)).unwrap(),
            Some(std::path::PathBuf::from("/home/tester/.intentd/w"))
        );
        // When `remoteAgents.workDir` is empty/unset, a configured
        // `workspace.worktreesLocation` supplies `<worktreesLocation>/w`.
        assert_eq!(
            resolve_remote_agents_work_dir(
                None,
                Some("/Volumes/Clement 2TB/./worktrees/"),
                Some(home),
            )
            .unwrap(),
            Some(std::path::PathBuf::from("/Volumes/Clement 2TB/worktrees/w"))
        );
        assert_eq!(
            resolve_remote_agents_work_dir(Some("  "), Some("~/worktrees"), Some(home)).unwrap(),
            Some(std::path::PathBuf::from("/home/tester/worktrees/w"))
        );
        assert_eq!(
            resolve_remote_agents_work_dir(None, Some("/mnt/ext/worktrees"), None).unwrap(),
            Some(std::path::PathBuf::from("/mnt/ext/worktrees/w"))
        );
        // Invalid `workspace.worktreesLocation` falls back to `<home>/.intentd/w`
        // rather than failing resolution.
        for bad_wt in ["relative/wt", "/mnt/a/../wt", "/bad\0wt"] {
            assert_eq!(
                resolve_remote_agents_work_dir(None, Some(bad_wt), Some(home)).unwrap(),
                Some(std::path::PathBuf::from("/home/tester/.intentd/w")),
                "invalid worktreesLocation `{bad_wt}` must fall back to ~/.intentd/w"
            );
        }
        assert_eq!(
            resolve_remote_agents_work_dir(None, Some("~/wt"), None).unwrap(),
            None
        );
        // Explicit `remoteAgents.workDir` wins over `workspace.worktreesLocation`.
        assert_eq!(
            resolve_remote_agents_work_dir(
                Some("/mnt/nvme/./runner/"),
                Some("/Volumes/Clement 2TB/worktrees"),
                Some(home),
            )
            .unwrap(),
            Some(std::path::PathBuf::from("/mnt/nvme/runner"))
        );
        // Tilde expansion uses the passed `home`, never leaking process $HOME.
        assert_eq!(
            resolve_remote_agents_work_dir(Some("~/runner"), None, Some(home)).unwrap(),
            Some(std::path::PathBuf::from("/home/tester/runner"))
        );
        assert_eq!(
            resolve_remote_agents_work_dir(Some("~"), None, Some(home)).unwrap(),
            Some(std::path::PathBuf::from("/home/tester"))
        );
        assert!(resolve_remote_agents_work_dir(Some("~/runner"), None, None).is_err());
        assert!(resolve_remote_agents_work_dir(Some("relative/path"), None, Some(home)).is_err());
        assert!(
            resolve_remote_agents_work_dir(Some("/mnt/a/../runner"), None, Some(home)).is_err()
        );
        assert!(resolve_remote_agents_work_dir(Some("~/../runner"), None, Some(home)).is_err());
        assert!(resolve_remote_agents_work_dir(Some("/bad\0path"), None, Some(home)).is_err());
        assert_eq!(
            resolve_remote_agents_work_dir(None, None, None).unwrap(),
            None
        );
    }

    #[test]
    fn remote_agents_purge_idle_after_days_defaults_to_7_and_accepts_zero() {
        assert_eq!(
            SettingsFile::default().remote_agents.purge_idle_after_days,
            DEFAULT_REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS
        );
        assert_eq!(DEFAULT_REMOTE_AGENTS_PURGE_IDLE_AFTER_DAYS, 7);
        let absent = SettingsFile::parse_str("[remoteAgents]\n").unwrap();
        assert_eq!(absent.remote_agents.purge_idle_after_days, 7);
        let off = SettingsFile::parse_str("[remoteAgents]\npurgeIdleAfterDays = 0\n").unwrap();
        assert_eq!(off.remote_agents.purge_idle_after_days, 0);
        let custom = SettingsFile::parse_str("[remoteAgents]\npurgeIdleAfterDays = 14\n").unwrap();
        assert_eq!(custom.remote_agents.purge_idle_after_days, 14);
        assert!(SettingsFile::parse_str("[remoteAgents]\npurgeIdleAfterDays = -1\n").is_err());
        let template = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).unwrap();
        assert_eq!(template.remote_agents.purge_idle_after_days, 7);
    }

    #[test]
    fn paths_overlap_catches_equal_nested_symlinks_and_excludes_siblings() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("intent");
        let child = a.join("runner");
        let sibling = dir.path().join("intent2");
        assert!(paths_overlap(&a, &a));
        assert!(paths_same_dir(&a, &a));
        assert!(paths_overlap(&a, &child));
        assert!(paths_overlap(&child, &a));
        assert!(!paths_same_dir(&a, &child));
        assert!(path_contains(&a, &child));
        assert!(!path_contains(&child, &a));
        assert!(!paths_overlap(&a, &sibling));
        assert!(!paths_overlap(&sibling, &a));
        assert!(!paths_same_dir(&a, &sibling));

        #[cfg(unix)]
        {
            let real_sub = a.join("sub");
            std::fs::create_dir_all(&real_sub).unwrap();
            let link = dir.path().join("link-to-sub");
            std::os::unix::fs::symlink(&real_sub, &link).unwrap();
            let via_symlink_parent = link.join("..").join("workspaces");
            let real_workspaces = a.join("workspaces");
            assert!(
                paths_overlap(&via_symlink_parent, &real_workspaces),
                "symlink + `..` must resolve through the symlink target"
            );
            assert!(paths_overlap(&link, &real_sub));
        }
    }

    #[test]
    fn paths_overlap_detects_short_root_and_long_nested_runner_dir() {
        let dir = tempfile::tempdir().unwrap();
        let short_root = dir.path().join("intent");
        std::fs::create_dir_all(&short_root).unwrap();
        let segments = [
            "r".repeat(60),
            "u".repeat(60),
            "n".repeat(60),
            "s".repeat(60),
        ];
        // Setup through verbatim canonicalization so creating the >260-char
        // directory succeeds on Windows even without LongPathsEnabled.
        #[expect(clippy::disallowed_methods)]
        let setup_root = std::fs::canonicalize(&short_root).unwrap();
        let long_runner = segments.iter().fold(setup_root, |path, seg| path.join(seg));
        std::fs::create_dir_all(&long_runner).unwrap();
        assert!(
            long_runner.to_string_lossy().len() > 260,
            "fixture path must exceed Windows MAX_PATH"
        );
        assert!(paths_overlap(&short_root, &long_runner));
        assert!(paths_overlap(&long_runner, &short_root));
        assert!(path_contains(&short_root, &long_runner));
        assert!(!path_contains(&long_runner, &short_root));
    }

    #[test]
    fn daemon_mode_defaults_to_regular_and_parses_node() {
        assert_eq!(SettingsFile::default().daemon.mode, DaemonMode::Regular);
        let parsed: SettingsFile = toml::from_str("[daemon]\nmode = \"node\"\n").unwrap();
        assert_eq!(parsed.daemon.mode, DaemonMode::Node);
        assert!(toml::from_str::<SettingsFile>("[daemon]\nmode = \"hub\"\n").is_err());
    }

    #[test]
    fn daemon_mode_transitions_enforce_upgrade_ladder() {
        use DaemonMode::{Node, Orchestrator, Regular};
        for (from, to) in [
            (Regular, Regular),
            (Node, Node),
            (Orchestrator, Orchestrator),
            (Node, Orchestrator),
            (Node, Regular),
            (Orchestrator, Regular),
        ] {
            assert!(
                from.check_transition_to(to).is_ok(),
                "expected {from:?} -> {to:?} to be allowed"
            );
        }
        let host_to_runner = Regular.check_transition_to(Node).unwrap_err();
        assert!(host_to_runner.contains("workspaces"));
        assert!(host_to_runner.contains("intentd uninstall"));

        let orch_to_runner = Orchestrator.check_transition_to(Node).unwrap_err();
        assert!(orch_to_runner.contains("workspaces"));
        assert!(orch_to_runner.contains("intentd uninstall"));

        let host_to_orch = Regular.check_transition_to(Orchestrator).unwrap_err();
        assert!(host_to_orch.contains("in-flight or local agents"));
        assert!(host_to_orch.contains("intentd uninstall"));
    }

    #[test]
    fn max_delegation_depth_defaults_bounds_and_template_round_trip() {
        let parsed = SettingsFile::parse_str("").expect("empty file parses");
        assert_eq!(parsed.agents.max_delegation_depth, 2);
        assert_eq!(DEFAULT_MAX_DELEGATION_DEPTH, 2);
        assert_eq!(MAX_DELEGATION_DEPTH_LIMIT, 10);

        assert!(DEFAULT_CONFIG_TEMPLATE.contains("maxDelegationDepth = 2"));
        let templated = SettingsFile::parse_str(DEFAULT_CONFIG_TEMPLATE).expect("template parses");
        assert_eq!(
            templated.agents.max_delegation_depth,
            DEFAULT_MAX_DELEGATION_DEPTH
        );

        for legal in [0, 1, 2, 5, MAX_DELEGATION_DEPTH_LIMIT] {
            let file =
                SettingsFile::parse_str(&format!("[agents]\nmaxDelegationDepth = {legal}\n"))
                    .expect("legal value parses");
            assert_eq!(file.agents.max_delegation_depth, legal);
        }

        for bad in [MAX_DELEGATION_DEPTH_LIMIT + 1, 100] {
            let err = SettingsFile::parse_str(&format!("[agents]\nmaxDelegationDepth = {bad}\n"))
                .expect_err("over-limit value must fail");
            assert!(
                err.to_string().contains("agents.maxDelegationDepth"),
                "error should name key: {err}"
            );
        }
        assert!(SettingsFile::parse_str("[agents]\nmaxDelegationDepth = -1\n").is_err());
    }
}
