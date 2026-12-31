//! Daemon configuration and path resolution (§11.2).
//!
//! Paths are resolved via the `directories` crate, honoring the
//! `INTENTD_DATA_DIR` and `INTENTD_CONFIG` environment overrides. The data dir
//! holds the `SQLite` database (`intentd.db`), the UDS (`intentd.sock`), and the
//! non-secret settings file (`config.toml`), which is loaded strictly through
//! [`crate::settings_file::SettingsFile`] — a malformed file fails `resolve()`
//! instead of being silently ignored.

use std::path::PathBuf;

use crate::error::{Error, Result};
use crate::settings_file::SettingsFile;

/// Default idle-reap TTL in minutes (`agents.idleReapMinutes`, §11.1); `0`
/// disables the sweep entirely. Lowered from 30 to 10 (monorepo#2109): idle
/// reaping is the main lever on resident memory — every agent touched inside
/// the window holds its whole subtree alive (~0.66 GB idle each) — and a
/// 30-minute window kept a day's worth of touched agents resident at once.
pub const DEFAULT_IDLE_REAP_MINUTES: u32 = 10;

/// Default daemon-wide cap on concurrently live ephemeral ACP adapters
/// (`agents.maxConcurrentAdapters`): the one-shot `agent.completeOnce`
/// completions and model probes that spawn a provider-CLI chain without
/// holding an agent slot. Each chain measures ~610 MB, so 6 bounds a
/// quick-action fan-out at ~3.7 GB (monorepo#2062). There is no unlimited
/// value — see [`MAX_CONCURRENT_ADAPTERS_LIMIT`].
pub const DEFAULT_MAX_CONCURRENT_ADAPTERS: u32 = 6;

/// Upper bound accepted for `agents.maxConcurrentAdapters`. Well above the
/// 4–8 product range so an operator on a large host can raise it, and low
/// enough that the setting cannot be turned back into the unbounded spawn
/// this bound replaced (~610 MB × 64 ≈ 39 GB is already a bad day).
pub const MAX_CONCURRENT_ADAPTERS_LIMIT: u32 = 64;

/// Default cap on live top-level (depth-0) agents in a workspace
/// (`agents.maxTopLevelAgents`), enforced on the top-level-create path
/// (`ws.agent.create({ topLevel: true })`) as a runaway-spawn guard;
/// user-created agents are never blocked by it. Minimum 1 — there is no
/// unlimited value.
pub const DEFAULT_MAX_TOP_LEVEL_AGENTS: u32 = 20;

/// Default cap on live (non-deleted, non-retired) direct sub-agents per parent
/// agent in a workspace (`agents.maxSubAgents`), enforced on sub-agent
/// delegation and creation paths (`agent.delegate`, `agent.create` with a
/// parent, `agent.wakeOrCreate` create branch) as a runaway-spawn guard.
/// Minimum 1 — there is no unlimited value.
pub const DEFAULT_MAX_SUB_AGENTS: u32 = 50;

/// Default maximum sub-agent delegation depth (`agents.maxDelegationDepth`).
/// Depth 0 = top-level (user-created or peer) agent, depth 1 = child, depth 2 =
/// grandchild. Setting `0` disables sub-agent delegation completely. Read live
/// per delegation call — no daemon restart required.
pub const DEFAULT_MAX_DELEGATION_DEPTH: u32 = 2;

/// Upper bound accepted for `agents.maxDelegationDepth` so a hand-edited
/// config or settings update cannot remove the runaway-recursion guard.
pub const MAX_DELEGATION_DEPTH_LIMIT: u32 = 10;

/// Default V8 `--max-old-space-size` cap in MB (`agents.acpNodeMaxOldSpaceMb`)
/// injected via `NODE_OPTIONS` into Node/Electron ACP provider processes.
/// V8's own default (~1.7 GB) is too small for long-lived coordinator
/// sessions, which V8-OOM mid-turn with no error surfaced (STAB-50); 8 GB
/// gives ample headroom. The `INTENTD_ACP_NODE_MAX_OLD_SPACE_MB` env var
/// overrides the setting. Applies to newly started agent processes only.
pub const DEFAULT_ACP_NODE_MAX_OLD_SPACE_MB: u32 = 8192;

/// Lower bound accepted for `agents.acpNodeMaxOldSpaceMb`: below 1 GB the
/// cap is smaller than V8's own default and would only make the STAB-50
/// OOM more likely.
pub const ACP_NODE_MAX_OLD_SPACE_MB_MIN: u32 = 1024;

/// Upper bound accepted for `agents.acpNodeMaxOldSpaceMb` (64 GB).
pub const ACP_NODE_MAX_OLD_SPACE_MB_MAX: u32 = 65_536;

/// Default grace window in seconds (`agents.reportToParentDebounceSeconds`)
/// before an ungrouped child's `reportToParent` wake is delivered to the
/// parent, giving the child time to finish its turn so the parent receives
/// one combined wake instead of two; `0` disables the debounce (legacy
/// immediate wake). Read live from the settings snapshot at each call — no
/// restart required.
pub const DEFAULT_REPORT_TO_PARENT_DEBOUNCE_SECONDS: u32 = 30;

/// Default per-block character cap (`agents.historyReplayToolContentChars`)
/// applied to each `tool_use` input and `tool_result` output in the recovery
/// replay that rebuilds a lost ACP session; longer bodies are middle-truncated.
/// Read live at replay time — no restart required.
pub const DEFAULT_HISTORY_REPLAY_TOOL_CONTENT_CHARS: u32 = 4000;

/// Lower bound accepted for `agents.historyReplayToolContentChars`: below
/// 500 characters a replayed tool block carries too little of the original
/// call to orient the resumed agent.
pub const HISTORY_REPLAY_TOOL_CONTENT_CHARS_MIN: u32 = 500;

/// Upper bound accepted for `agents.historyReplayToolContentChars` (100k
/// characters per block).
pub const HISTORY_REPLAY_TOOL_CONTENT_CHARS_MAX: u32 = 100_000;

/// Default retention window in days (`agents.toolPayloadRetentionDays`) after
/// which stored tool payloads are shrunk to the replay-shaped preview; `0`
/// (the default) disables the sweep and keeps full bodies forever. Read live
/// at each sweep tick — no restart required.
pub const DEFAULT_TOOL_PAYLOAD_RETENTION_DAYS: u32 = 0;

/// Upper bound accepted for `agents.toolPayloadRetentionDays` (ten years).
pub const TOOL_PAYLOAD_RETENTION_DAYS_MAX: u32 = 3650;

/// Default `agents.resumePromptThresholdTokens` and
/// `agents.autoCompactThresholdTokens` (intent-hq/intent#10787): the minimum
/// `contextUsage.used` for the client's resume prompt and for idle
/// auto-compaction.
pub const DEFAULT_CONTEXT_THRESHOLD_TOKENS: u32 = 200_000;

/// Default `agents.turnCompactClaudeThresholdTokens`: below Claude's
/// 200,000-token long-context boundary, with room for one large turn.
pub const DEFAULT_TURN_COMPACT_CLAUDE_THRESHOLD_TOKENS: u32 = 165_000;

/// Default `agents.turnCompactCodexThresholdTokens`.
pub const DEFAULT_TURN_COMPACT_CODEX_THRESHOLD_TOKENS: u32 = 200_000;

/// Default `agents.imageRetentionTurns`: how many of the newest user turns
/// keep their tool images when a session whose prompt cache expired is
/// resumed. `0` keeps every image.
pub const DEFAULT_IMAGE_RETENTION_TURNS: u32 = 5;

/// Upper bound accepted for `agents.imageRetentionTurns`.
pub const IMAGE_RETENTION_TURNS_MAX: u32 = 1_000;

/// Lower bound accepted for the context-size thresholds.
pub const CONTEXT_THRESHOLD_TOKENS_MIN: u32 = 10_000;

/// Upper bound accepted for the context-size thresholds.
pub const CONTEXT_THRESHOLD_TOKENS_MAX: u32 = 10_000_000;

/// Default ephemeral-event retention TTL in hours (`events.streamRetentionHours`,
/// §10.2); `0` disables the retention/compaction sweep entirely. Defaults to 72h
/// (3 days) so dev/release databases do not grow unboundedly; set to `0` to opt
/// out and preserve all events.
pub const DEFAULT_STREAM_RETENTION_HOURS: u32 = 72;

/// Default age in hours (`scripts.outputRetentionHours`) after which on-disk
/// script run logs are deleted by the output sweep (one week). `0` disables
/// the age sweep: logs are kept until their script or workspace is deleted.
/// Read live at each sweep — no restart required.
pub const DEFAULT_SCRIPT_OUTPUT_RETENTION_HOURS: u32 = 168;

/// Upper bound accepted for `scripts.outputRetentionHours` (ten years).
pub const SCRIPT_OUTPUT_RETENTION_HOURS_MAX: u32 = 87_600;

/// Env override for `scripts.outputRetentionHours`; read live by
/// [`script_output_retention_hours`] so it wins over the file value.
pub const SCRIPT_OUTPUT_RETENTION_HOURS_ENV: &str = "INTENTD_SCRIPT_OUTPUT_RETENTION_HOURS";

/// Default per-run size cap in bytes for an on-disk script log
/// (`scripts.outputMaxBytesPerRun`, 50 MiB). Past the cap the newest bytes are
/// kept and the oldest dropped. Read live at each run start.
pub const DEFAULT_SCRIPT_OUTPUT_MAX_BYTES_PER_RUN: u64 = 52_428_800;

/// Lower bound accepted for `scripts.outputMaxBytesPerRun` (64 KiB). There is
/// no `0`/unlimited value: the cap is the disk-growth guard.
pub const SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MIN: u64 = 65_536;

/// Upper bound accepted for `scripts.outputMaxBytesPerRun` (1 GiB).
pub const SCRIPT_OUTPUT_MAX_BYTES_PER_RUN_MAX: u64 = 1_073_741_824;

/// Default max characters of one `workspace_api` tool result before the
/// output is redirected to a file (`workspaceApi.maxOutputChars`); `0` means
/// unlimited (never redirect).
pub(crate) const DEFAULT_WORKSPACE_API_MAX_OUTPUT_CHARS: u32 = 25_000;

/// Default for `workspaceApi.toonOutput` — whether `workspace_api` tool
/// results are TOON-encoded (token-efficient) instead of plain JSON.
pub(crate) const DEFAULT_WORKSPACE_API_TOON_OUTPUT: bool = true;

/// Default cap on concurrently active (scheduled/running) background hooks per
/// agent (`hooks.maxPerAgent`).
pub const DEFAULT_HOOKS_MAX_PER_AGENT: u32 = 5;

/// Default daemon-wide cap on outstanding slow-path RPCs
/// (`server.maxOutstandingRpcs`); `0` means unlimited.
pub const DEFAULT_SERVER_MAX_OUTSTANDING_RPCS: u32 = 256;

/// Default for `sharing.maxGuestsPerWorkspace` — how many guests
/// (collaborators plus open invites) one workspace admits besides its owner.
pub const DEFAULT_SHARING_MAX_GUESTS_PER_WORKSPACE: u32 = 10;

/// Ceiling for `sharing.maxGuestsPerWorkspace`; `0` closes every workspace
/// to guests.
pub const MAX_SHARING_MAX_GUESTS_PER_WORKSPACE: u32 = 100;

/// Default for `sharing.maxGuestConnections` — the listener-wide cap on
/// concurrent WSS connections held by non-primary principals; `0` means
/// unlimited. The primary credential is never counted.
pub const DEFAULT_SHARING_MAX_GUEST_CONNECTIONS: u32 = 40;

/// Default for `sharing.maxConnectionsPerGuest` — concurrent WSS connections
/// one guest principal may hold; `0` means unlimited.
pub const DEFAULT_SHARING_MAX_CONNECTIONS_PER_GUEST: u32 = 4;

/// Default for `wakeResume.enabled` — whether the daemon detects host
/// sleep/wake and resumes work on wake. On by default.
pub const DEFAULT_WAKE_RESUME_ENABLED: bool = true;

/// Default for `wakeResume.thresholdSeconds` — the minimum suspend duration
/// (in seconds) that counts as a sleep for the resume/enrollment gate.
pub const DEFAULT_WAKE_RESUME_THRESHOLD_SECONDS: u32 = 10;

/// Floor for `wakeResume.thresholdSeconds`. The clock-skew detector samples
/// roughly every second and flags a suspend when `skew >= threshold`; skew is
/// non-negative by construction, so a `0` threshold classifies EVERY ~1s tick
/// as a suspend (and the wake debounce may never settle). Clamp any sub-minimum
/// value (notably `0`) up to this floor so the detector always requires a real
/// ≥1s wall/monotonic divergence.
pub const MIN_WAKE_RESUME_THRESHOLD_SECONDS: u32 = 1;

/// Default active PR monitors per agent (`prMonitor.maxPerAgent`). The
/// centralized scheduler shares reads and stretches polling as inventory grows.
pub const DEFAULT_PR_MONITORS_MAX_PER_AGENT: u32 = 5;

/// Hard ceiling for the configurable per-agent monitor quota. There is no
/// unlimited value; the shared scheduler independently bounds forge polling.
pub const MAX_PR_MONITORS_PER_AGENT: u32 = 100;

/// Default poll cadence for the centralized PR-monitor loop
/// (`prMonitor.pollSeconds`).
pub const DEFAULT_PR_MONITOR_POLL_SECONDS: u64 = 60;

/// Floor for `prMonitor.pollSeconds` — a tighter interval would hammer the
/// forge. Sub-minimum values (notably `0`) are clamped up at read time.
pub const MIN_PR_MONITOR_POLL_SECONDS: u64 = 10;

/// Default for `prMonitor.hourlyRequestBudget` — the forge calls per hour
/// every background forge job (PR monitor polls, PR refresh, git-root
/// discovery) of every process of the tenant shares: the refill rate of the
/// shared forge budget (`intent-services` `forge_budget`). Jobs reserve their
/// cost before calling the forge, settle it against the HTTP attempts they
/// made, and wait while the budget is empty. The PR-monitor loop also
/// derives its per-PR poll interval from it, costing each distinct-PR poll
/// `PR_MONITOR_REQUESTS_PER_POLL` (3) calls and stretching the interval
/// above `pollSeconds` once `distinct PRs × 3 × 3600 / budget` exceeds it.
/// On-demand reads take nothing from it. 1500/h is ~30% of GitHub's
/// 5,000/h authenticated core quota, leaving headroom for agents' own `gh`
/// use.
pub const DEFAULT_PR_MONITOR_HOURLY_REQUEST_BUDGET: u64 = 1500;

/// Floor for `prMonitor.hourlyRequestBudget` (one call per minute). Sub-floor
/// values (notably `0`, which would divide by zero) are clamped up at read
/// time.
pub const MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET: u64 = 60;

/// Ceiling for `prMonitor.hourlyRequestBudget` — GitHub's authenticated core
/// quota; a larger model would plan more polling than the forge can serve.
/// Over-ceiling values are clamped down at read time, mirroring the floor
/// (the settings catalog also rejects them up front).
pub const MAX_PR_MONITOR_HOURLY_REQUEST_BUDGET: u64 = 5000;

/// Default for `prMonitor.quotaSharePercent` — the share of the forge's
/// REMAINING PR-read quota (from shared authoritative quota probes)
/// the PR-monitor loop may plan to spend before the window resets. The
/// hourly budget plans the steady state; this stretches the per-PR
/// interval ahead of exhaustion once the quota is running low (agents'
/// own `gh` use, the PR-refresh sweep, and paginated reads all draw on the
/// same window), so the monitor slows down BEFORE the shared rate-limit
/// pause has to stop it. Half leaves the other half for everything else.
pub const DEFAULT_PR_MONITOR_QUOTA_SHARE_PERCENT: u64 = 50;

/// Floor for `prMonitor.quotaSharePercent`. Sub-floor values (notably `0`,
/// which would plan no polling at all) are clamped up at read time.
pub const MIN_PR_MONITOR_QUOTA_SHARE_PERCENT: u64 = 1;

/// Ceiling for `prMonitor.quotaSharePercent` — the whole remaining quota.
/// Over-ceiling values are clamped down at read time.
pub const MAX_PR_MONITOR_QUOTA_SHARE_PERCENT: u64 = 100;

/// Default quiet window a changed PR must observe before its consolidated
/// wake is delivered (`prMonitor.debounceSeconds`).
pub const DEFAULT_PR_MONITOR_DEBOUNCE_SECONDS: u64 = 60;

/// Floor for `prMonitor.debounceSeconds`. Sub-minimum values (notably `0`)
/// are clamped up at read time.
pub const MIN_PR_MONITOR_DEBOUNCE_SECONDS: u64 = 10;

/// Default for `prCache.maxAgeSeconds` — how old a cached PR read may be
/// and still be served to an on-demand reader (`github.pulls.get`,
/// `ws.pr.snapshot`) without a forge call. The shared PR cache is refreshed
/// by the PR monitor's polls, so a PR under an active monitor is usually
/// served from its last poll; an unmonitored PR is re-read once per window.
pub const DEFAULT_PR_CACHE_MAX_AGE_SECONDS: u64 = 60;

/// Floor for `prCache.maxAgeSeconds` — below this every hover would re-read
/// the forge. Sub-floor values (notably `0`) are clamped up at read time.
pub const MIN_PR_CACHE_MAX_AGE_SECONDS: u64 = 10;

/// Ceiling for `prCache.maxAgeSeconds` — the staleness an on-demand reader
/// may be shown. Over-ceiling values are clamped down at read time.
pub const MAX_PR_CACHE_MAX_AGE_SECONDS: u64 = 600;

/// Default for `updates.checkOnIdle` — whether the daemon asks the sitter
/// (via `SIGUSR2`) to check for updates once it has been continuously idle;
/// on by default.
pub const DEFAULT_UPDATES_CHECK_ON_IDLE: bool = true;

/// Default for `updates.idleCheckIntervalMinutes` — minimum spacing (in
/// minutes) between two idle-triggered update checks, also applied from
/// process start since the sitter checks at startup.
pub const DEFAULT_UPDATES_IDLE_CHECK_INTERVAL_MINUTES: u32 = 60;

/// Floor for `updates.idleCheckIntervalMinutes` — a tighter interval would
/// re-request checks the sitter already answered. Sub-minimum values
/// (notably `0`) are clamped up at read time.
pub const MIN_UPDATES_IDLE_CHECK_INTERVAL_MINUTES: u32 = 5;

/// Default for `updates.idleGraceSeconds` — how long (in seconds) the daemon
/// must be continuously idle before it requests an update check.
pub const DEFAULT_UPDATES_IDLE_GRACE_SECONDS: u32 = 120;

/// Floor for `updates.idleGraceSeconds` — below this a momentary lull between
/// agent turns would count as idle. Sub-minimum values (notably `0`) are
/// clamped up at read time.
pub const MIN_UPDATES_IDLE_GRACE_SECONDS: u32 = 10;

/// Resolved filesystem locations for the daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Data directory (database, certs, runtime socket).
    pub data_dir: PathBuf,
    /// Path to `config.toml` (non-secret settings).
    pub config_path: PathBuf,
    /// Path to the `SQLite` database file.
    pub db_path: PathBuf,
    /// Path to the Unix-domain-socket the daemon listens on.
    pub socket_path: PathBuf,
    /// Path to the single-instance pidfile (`intentd.pid`, §5.6/§9.3).
    pub pid_path: PathBuf,
    /// Minutes an agent may sit idle before the reap sweep evicts it
    /// (`agents.idleReapMinutes`, §11.1); `0` disables idle reaping.
    pub idle_reap_minutes: u32,
    /// Hours ephemeral events (`agent:stream:*`, `file:*`, `terminal:data`,
    /// `host:exec:*`) are retained before the retention/compaction sweep deletes
    /// them (`events.streamRetentionHours`, §10.2); `0` disables the sweep.
    /// Lifecycle/tool/note/task/workspace events are preserved regardless of age.
    pub stream_retention_hours: u32,
    /// Cap on concurrently active (scheduled/running) background hooks per
    /// agent (`hooks.maxPerAgent`).
    pub hooks_max_per_agent: u32,
    /// Daemon-wide cap on outstanding slow-path RPCs
    /// (`server.maxOutstandingRpcs`); `0` means unlimited.
    pub server_max_outstanding_rpcs: u32,
    /// Whether the daemon detects host sleep/wake and resumes work on wake
    /// (`wakeResume.enabled`); on by default.
    pub wake_resume_enabled: bool,
    /// Minimum suspend duration in seconds that counts as a sleep for the
    /// resume/enrollment gate (`wakeResume.thresholdSeconds`).
    pub wake_resume_threshold_seconds: u32,
}

impl Config {
    /// Resolve paths from the platform defaults and env overrides (§11.2),
    /// then load `config.toml` strictly via [`SettingsFile::load_or_init`].
    ///
    /// `config.toml` lives in the **data dir** (`<data_dir>/config.toml`);
    /// `INTENTD_CONFIG` overrides the full path. A missing file is initialized
    /// with the commented default template; a malformed file (unknown key,
    /// wrong type, out-of-range value) is an error — never silently ignored.
    /// `INTENTD_IDLE_REAP_MINUTES` / `INTENTD_STREAM_RETENTION_HOURS` env vars
    /// still take precedence over the file for their respective knobs.
    ///
    /// # Errors
    ///
    /// Returns `Error::Internal` if the data directory cannot be resolved or `config.toml` cannot be read/initialized; `Error::InvalidInput` if the file is malformed.
    pub fn resolve() -> Result<Self> {
        let data_dir = resolve_data_dir()?;
        let config_path = config_path_in(&data_dir, std::env::var_os("INTENTD_CONFIG"));

        let settings = SettingsFile::load_or_init(&config_path)?;

        let db_path = data_dir.join("intentd.db");
        let socket_path = data_dir.join("intentd.sock");
        let pid_path = data_dir.join("intentd.pid");
        let idle_reap_minutes =
            env_u32("INTENTD_IDLE_REAP_MINUTES").unwrap_or(settings.agents.idle_reap_minutes);
        let stream_retention_hours = env_u32("INTENTD_STREAM_RETENTION_HOURS")
            .unwrap_or(settings.events.stream_retention_hours);
        let hooks_max_per_agent = settings.hooks.max_per_agent;
        let server_max_outstanding_rpcs = settings.server.max_outstanding_rpcs;
        let wake_resume_enabled = settings.wake_resume.enabled;
        // Clamp the configured threshold up to the floor: a `0` (or any
        // sub-minimum) value would make the clock-skew detector flag every
        // sampling tick as a suspend (see [`MIN_WAKE_RESUME_THRESHOLD_SECONDS`]).
        let wake_resume_threshold_seconds = settings
            .wake_resume
            .threshold_seconds
            .max(MIN_WAKE_RESUME_THRESHOLD_SECONDS);

        Ok(Self {
            data_dir,
            config_path,
            db_path,
            socket_path,
            pid_path,
            idle_reap_minutes,
            stream_retention_hours,
            hooks_max_per_agent,
            server_max_outstanding_rpcs,
            wake_resume_enabled,
            wake_resume_threshold_seconds,
        })
    }
}

/// The data dir [`Config::resolve`] uses: `INTENTD_DATA_DIR`, else the
/// platform default. Resolves the path without reading or creating
/// `config.toml` (for `intentd-server`, whose tenant settings live in
/// Postgres rather than a local `config.toml`).
///
/// # Errors
///
/// Returns `Error::Internal` if the platform data directory cannot be resolved.
pub fn resolve_data_dir() -> Result<PathBuf> {
    match std::env::var_os("INTENTD_DATA_DIR") {
        Some(p) => Ok(PathBuf::from(p)),
        None => directories::ProjectDirs::from("", "", "intentd")
            .map(|d| d.data_dir().to_path_buf())
            .ok_or_else(|| Error::Internal("could not resolve data directory".to_string())),
    }
}

/// `config.toml`'s path: the `INTENTD_CONFIG` override, else
/// `<data_dir>/config.toml`.
fn config_path_in(
    data_dir: &std::path::Path,
    override_path: Option<std::ffi::OsString>,
) -> PathBuf {
    override_path.map_or_else(|| data_dir.join("config.toml"), PathBuf::from)
}

/// The `config.toml` path [`Config::resolve`] reads, found without reading,
/// creating or initializing anything (unlike `Config::resolve`, which writes
/// the default template when the file is missing). For startup checks that
/// must run before the daemon touches its data dir.
///
/// # Errors
///
/// Returns `Error::Internal` if the data directory cannot be resolved.
pub fn resolve_config_path() -> Result<PathBuf> {
    Ok(config_path_in(
        &resolve_data_dir()?,
        std::env::var_os("INTENTD_CONFIG"),
    ))
}

/// Effective `scripts.outputRetentionHours` for one sweep: the
/// [`SCRIPT_OUTPUT_RETENTION_HOURS_ENV`] override when it parses to an
/// in-range value, otherwise the live settings snapshot's value. `0` means
/// the age sweep is disabled. Call it at each sweep with the current
/// snapshot so config edits apply without a restart.
#[must_use]
pub fn script_output_retention_hours(settings: &SettingsFile) -> u32 {
    env_u32(SCRIPT_OUTPUT_RETENTION_HOURS_ENV)
        .filter(|h| *h <= SCRIPT_OUTPUT_RETENTION_HOURS_MAX)
        .unwrap_or(settings.scripts.output_retention_hours)
}

/// Effective `scripts.outputMaxBytesPerRun` for one run, read from the live
/// settings snapshot at run start (no restart required).
#[must_use]
pub fn script_output_max_bytes_per_run(settings: &SettingsFile) -> u64 {
    settings.scripts.output_max_bytes_per_run
}

/// Read a `u32` env override; unset or unparseable values yield `None` so the
/// caller falls through to the file-backed value.
fn env_u32(name: &str) -> Option<u32> {
    std::env::var_os(name)?
        .to_string_lossy()
        .trim()
        .parse()
        .ok()
}

#[cfg(test)]
mod config_path_tests {
    use super::*;

    #[test]
    fn config_path_defaults_to_the_data_dir_and_honors_the_override() {
        let data_dir = std::path::Path::new("/data/intentd");
        assert_eq!(config_path_in(data_dir, None), data_dir.join("config.toml"));
        assert_eq!(
            config_path_in(data_dir, Some("/etc/intentd.toml".into())),
            PathBuf::from("/etc/intentd.toml")
        );
    }
}
