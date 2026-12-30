//! System control fast-path: `system.status`, `system.shutdown`,
//! `system.gitCredential` (monorepo#884), and
//! `system.requestUpdate` (§5.7).
//!
//! These control methods surface live daemon state and request graceful
//! shutdown. They sit above the domain [`WorkspaceApi`] router because
//! the data they expose (bound port, connected clients, active agents, the TLS
//! fingerprint) and the action they take (tear down the listener) are
//! transport/process concerns, not domain operations. The composition root
//! (`intentd`) implements [`SystemControl`]; each listener intercepts these
//! methods before the JSON-RPC dispatcher, mirroring the `events.` fast-path.

use std::future::Future;
use std::pin::Pin;

use serde_json::{json, Value};

use crate::events::{error_frame, success_frame};
use crate::protocol::PROTOCOL_VERSION;

/// A point-in-time snapshot of daemon state for `system.status` (§5.7, §12.3).
/// `locality` is derived per-connection (UDS ⇒ `local`, WSS ⇒ `remote`) and so
/// is not stored here; it is applied when the snapshot is rendered to JSON.
// The bools (`uds`, `tcp`, `has_display`, `update_supported`) are independent
// wire-facing status flags, not an encoded state machine.
#[expect(clippy::struct_excessive_bools)]
#[derive(Debug, Clone)]
pub struct SystemStatus {
    /// Derived listen mode: `both` while the TCP listener (secure WSS, or
    /// plain-ws under `--insecure`) is up, else `uds` (the UDS listener
    /// always serves).
    pub listen_mode: String,
    /// Whether the UDS listener is active (always true in practice).
    pub uds: bool,
    /// Whether the TCP/WSS listener is currently active (runtime state, not a
    /// boot-time flag).
    pub tcp: bool,
    /// The bound TCP listener port (secure WSS, or plain-ws under
    /// `--insecure`), when the listener is running.
    pub port: Option<u16>,
    /// Currently-connected WebSocket clients (UDS connections are not tracked).
    pub clients: usize,
    /// Live agent processes registered with the manager.
    pub agents: usize,
    /// The pinned SHA-256 certificate fingerprint, when a cert exists.
    pub fingerprint: Option<String>,
    /// Host OS identifier (`std::env::consts::OS`).
    pub os: String,
    /// Host CPU architecture (`std::env::consts::ARCH`).
    pub arch: String,
    /// Whether a GUI/display is available on the host (§12.3).
    pub has_display: bool,
    /// The `AgentManager` concurrency cap (resolved maxConcurrent incl. auto-detection).
    pub max_agents: usize,
    /// The `intentd` crate version (the binary's `CARGO_PKG_VERSION`).
    pub version: String,
    /// Source commit embedded at build time. `None` when the build environment
    /// cannot identify a commit (for example, a source archive without Git metadata).
    pub build_commit: Option<String>,
    /// Uptime in seconds since daemon start.
    pub uptime_seconds: u64,
    /// Non-loopback IPv4 addresses the host is reachable on (same source as
    /// `server.pairingInfo` — `collect_local_ips`), so an authenticated remote
    /// client can discover alternative routes to the daemon.
    pub local_ips: Vec<String>,
    /// The tailcat tunnel's stable `tc...` address (`server.tunnel.*`), when
    /// the sidecar is running — served alongside `localIps` so connected
    /// clients can refresh their stored tunnel route from `system.status`
    /// alone. Presence-detected on the wire: omitted when `None`, never null.
    pub tc_address: Option<String>,
    /// Local OS hostname (same source as `server.pairingInfo`).
    pub hostname: String,
    /// OS "pretty" device name (macOS Computer Name), falling back to the
    /// hostname when unavailable (same source as `server.pairingInfo` /
    /// `host.status`).
    pub pretty_hostname: String,
    /// Detected device category, omitted from the host block when unknown.
    pub device_kind: Option<String>,
    /// Raw hardware product/model name, omitted from the host block when unknown.
    pub hardware_model: Option<String>,
    /// CPU usage of the daemon process, raw `sysinfo` convention: 100 = one
    /// full core, so values may exceed 100 on multi-core hosts. The first
    /// sample after startup may legitimately read 0.
    pub cpu_percent: f32,
    /// Whole-host CPU usage across all cores (`[0.0, 100.0]`) from the
    /// background sampler. `None` until the second sample establishes a delta
    /// or when the OS returns an invalid/unavailable reading; presence-detected
    /// on the wire (omitted when `None`, never null). Administrator-only.
    pub host_cpu_percent: Option<f32>,
    /// Host 1-, 5-, and 15-minute load averages from the background sampler.
    /// `None` on platforms without load averages (Windows) or when the OS
    /// returns invalid readings; presence-detected on the wire (omitted when
    /// `None`, never null). Administrator-only.
    pub load_average: Option<LoadAverage>,
    /// Resident memory of the daemon process, in bytes.
    pub memory_bytes: u64,
    /// Number of OS processes in the daemon's descendant tree — every agent
    /// provider CLI plus whatever it spawns (ACP adapters, MCP bridges, the
    /// tool children an agent runs), the Unsloth server, and `host.exec`
    /// children. `None` until the background sampler has taken its first
    /// sample, or on platforms where the tree cannot be walked.
    pub child_processes: Option<usize>,
    /// Aggregate resident memory of [`Self::child_processes`], in bytes. This
    /// is the daemon's *real* memory footprint from the OS's point of view —
    /// [`Self::memory_bytes`] covers only the daemon binary itself, which is a
    /// small fraction of it once agents are live. `None` alongside
    /// `child_processes`.
    pub child_memory_bytes: Option<u64>,
    /// High-water mark of the daemon's descendant-tree memory since daemon
    /// start. The instantaneous value is not enough on its own: quick-action
    /// and model-probe adapters live for seconds, and by the time a debug
    /// bundle is captured any overshoot has drained back to baseline. `None`
    /// alongside `child_processes`.
    ///
    /// Sampled more often than [`Self::child_memory_bytes`], so it can exceed
    /// any value that field ever published: the tree is swept every 500 ms
    /// while an ephemeral adapter chain is live, against the 5 s baseline the
    /// published sample keeps (monorepo#2107). Bursts are short and steep
    /// enough that the baseline alone missed them almost entirely — measured,
    /// a 16-chain burst peaking at 6.97 GB reported 0.01 GB.
    pub child_memory_peak_bytes: Option<u64>,
    /// The share of [`Self::child_memory_bytes`] attributable to spawned
    /// agents: the sum of the per-agent subtree buckets from the same sweep
    /// (each descendant's RSS credited to its nearest registered agent root).
    /// Descendants under no registered root (one-shot adapter chains,
    /// `host.exec` children) count only in the aggregate. `None` alongside
    /// `child_processes`.
    pub agent_memory_bytes: Option<u64>,
    /// Spawned agents with a live root pid in the same sweep — the number of
    /// buckets behind [`Self::agent_memory_bytes`]. `None` alongside
    /// `child_processes`.
    pub agent_process_count: Option<usize>,
    /// The installed aggregate agent memory budget in bytes
    /// (`agents.memoryBudgetMb`, monorepo#2063). `None` when the budget is
    /// off. The three budget fields are presence-detected on the wire —
    /// omitted when `None`, never null — unlike the child-tree sample fields
    /// above, which are null until the first sample.
    pub agent_memory_budget_bytes: Option<u64>,
    /// The bytes admission actually compares against the budget: the last
    /// descendant-tree sample plus the provisional correction for spawns
    /// admitted / processes released since it was taken. `None` when the
    /// budget is off, and also while the budget is on but no sample has
    /// landed yet (the budget is inert until then).
    pub agent_memory_charged_bytes: Option<u64>,
    /// Spawns currently queued behind the admission gate (slot cap or memory
    /// budget). `None` when the budget is off.
    pub queued_spawns: Option<u64>,
    /// Available bytes on the volume containing the daemon's resolved
    /// workspaces root. `None` until the background disk sampler lands its
    /// first sample, or when no mounted volume matches the root (e.g. an
    /// empty disks list in a locked-down container, or an unmounted drive
    /// letter on Windows — a merely not-yet-created root still matches its
    /// would-be volume). Presence-detected on the wire — omitted when `None`,
    /// never null or 0.
    pub workspaces_disk_available_bytes: Option<u64>,
    /// Total bytes of the volume containing the workspaces root. `None`
    /// alongside `workspaces_disk_available_bytes`.
    pub workspaces_disk_total_bytes: Option<u64>,
    /// File-watch coverage snapshot (intent-hq/intent#3708): `None` until the
    /// backgrounded watcher registry has started (and again after it is torn
    /// down), so the whole `fileWatch` object is presence-detected on the
    /// wire — absent when `None`, never null.
    pub file_watch: Option<FileWatchStatus>,
    /// Open file descriptors held by the daemon process, from the background
    /// own-process sampler (intent-hq/intent#4390). `None` until the first
    /// sample lands or where the count is unavailable (non-Linux/macOS).
    /// Presence-detected on the wire — omitted when `None`, never null.
    pub fd_count: Option<u64>,
    /// Soft `RLIMIT_NOFILE` in effect after the startup raise. `None` where
    /// the limit could not be read (non-Unix). Presence-detected on the wire.
    pub fd_limit: Option<u64>,
    /// Whether `system.requestUpdate` can currently succeed
    /// (intent-hq/intent#3875): true exactly when the daemon is
    /// sitter-supervised, per the same pidfile + parent/name verification
    /// that method performs — evaluated signal-free at read time. Always
    /// `false` on platforms without unix signals, where
    /// `system.requestUpdate` is unsupported.
    pub update_supported: bool,
    /// Agents with a turn in flight right now (`AgentManager::list_busy`),
    /// the count the idle-update handshake gates on — distinct from
    /// [`Self::agents`], which counts every live agent process.
    pub busy_agents: usize,
    /// Idle-triggered update check state (the daemon→sitter SIGUSR2
    /// handshake). Always present on the wire.
    pub idle_update_check: IdleUpdateCheckStatus,
    /// Live daemon-to-daemon link counts. `None` on daemons that do not
    /// report them: `remoteLinks` is presence-detected, never null.
    pub remote_links: Option<RemoteLinks>,
    /// Workload memory containment (intent-hq/intent#9809): mode, the reason
    /// when the cgroup box is not active, and the box's limit, usage and OOM
    /// kills. Presence-detected on the wire; administrator-only.
    pub workload_containment: Option<intent_core::workload::ContainmentStatus>,
    /// What each backend's runner on this machine waits on now: pending
    /// launches, home locks and the checkout caches' lock. `None` on a
    /// daemon that runs no agents for backends; presence-detected on the
    /// wire, administrator-only.
    pub runner_waits: Option<Vec<RunnerWaits>>,
}

/// `system.status.runnerWaits[]`: what one backend's runner waits on now.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerWaits {
    /// The backend the runner runs agents for.
    pub backend: String,
    /// Launches not started yet, longest waiting first.
    pub launches: Vec<LaunchWait>,
    /// Home locks held or awaited.
    pub home_locks: Vec<HomeLockWait>,
    /// The checkout caches' lock, while held or awaited.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_lock: Option<LockWait>,
}

/// One launch that has not started its agent yet.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LaunchWait {
    pub agent_id: String,
    pub workspace_id: String,
    /// `checkoutRemoval`, `reclaim`, `homeLock`, `homeSetup`, `checkout` or
    /// `provider`.
    pub stage: String,
    /// The home the launch works in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub home_id: Option<String>,
    /// Since the launch arrived.
    pub waited_ms: u64,
    /// Since it entered `stage`.
    pub stage_ms: u64,
}

/// One home's lock, held or awaited.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HomeLockWait {
    pub home_id: String,
    /// `home` (open, reopen, push, stop, purge) or `stop` (one stop at a
    /// time).
    pub lock: String,
    #[serde(flatten)]
    pub state: LockWait,
}

/// Who holds a lock and who waits for it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LockWait {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder: Option<LockHolder>,
    /// Longest waiting first.
    pub waiters: Vec<LockWaiter>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LockHolder {
    pub op: String,
    pub held_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LockWaiter {
    pub op: String,
    pub waited_ms: u64,
}

/// Host 1-, 5-, and 15-minute load averages (`system.status.loadAverage`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LoadAverage {
    pub one: f64,
    pub five: f64,
    pub fifteen: f64,
}

impl LoadAverage {
    /// Construct a validated load-average reading. Rejects non-finite or
    /// negative components so malformed OS readings stay omitted on the wire.
    #[must_use]
    pub fn new(one: f64, five: f64, fifteen: f64) -> Option<Self> {
        let valid = |v: f64| v.is_finite() && v >= 0.0;
        (valid(one) && valid(five) && valid(fifteen)).then_some(Self { one, five, fifteen })
    }
}

/// `system.status.remoteLinks`: the daemons linked to this one right now.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RemoteLinks {
    /// Backends holding an open inbound executor link to this machine.
    pub backends: usize,
    /// Exposed machines this daemon, as a backend, holds a live link to.
    pub machines: usize,
}

/// The idle-triggered update check state for `system.status`: the daemon
/// asks its supervising sitter for an idle-mode update check (SIGUSR2) while
/// no turn is in flight and no command script runs, and exits for a staged
/// update only once idle (the script wait is bounded).
/// Timestamps are RFC 3339 UTC strings, `None` (null on the wire) when unset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdleUpdateCheckStatus {
    /// `updates.checkOnIdle` is on.
    pub enabled: bool,
    /// Idle checks can actually be sent: the sitter advertised the handshake
    /// at boot AND the daemon is currently sitter-supervised. Always `false`
    /// on platforms without unix signals.
    pub supported: bool,
    /// When SIGUSR2 was last sent (or last failed to send).
    pub last_requested_at: Option<String>,
    /// Earliest time the interval rule allows another request; `None` while
    /// the requester is disabled.
    pub next_eligible_at: Option<String>,
    /// The sitter staged a newer version: the daemon exits for the restart
    /// at the next moment no turn is in flight and no command script runs.
    pub restart_pending: bool,
    /// Command-mode script runs in flight right now. They count as busy for
    /// the handshake: no idle request is sent and a staged restart waits for
    /// them (bounded; see `restart_deferred_until`). Services never count.
    pub running_scripts: usize,
    /// While a staged restart is pending and held by running command
    /// scripts: when the daemon stops waiting for them and restarts anyway.
    pub restart_deferred_until: Option<String>,
}

/// Live file-watch coverage for `system.status` (intent-hq/intent#3708):
/// whether the roots the daemon *wants* watched are actually registered with
/// the OS. `failed_roots > 0` means lost coverage — file events under those
/// roots are silently missed until a retry recovers them (e.g. inotify
/// instance exhaustion, `fseventsd` load).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileWatchStatus {
    /// Shared OS watch streams whose watcher is actually created (one `notify`
    /// watcher each). A stream stuck retrying watcher creation is not counted,
    /// so this reads 0 while `total_roots > 0` under creation failure.
    pub active_streams: usize,
    /// Watch roots currently requested, whatever their registration state.
    pub total_roots: usize,
    /// Roots whose OS registration failed; 0 when coverage is healthy.
    pub failed_roots: usize,
}

/// A `(username, password)` pair resolved for `system.gitCredential`.
pub type GitCredential = (String, String);

/// Services explicitly registered by a trusted composition root. This is not
/// caller permission: authentication, roles and transport checks still apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemServices {
    /// Existing daemon control providers expose the complete control surface.
    Full,
    /// Only the status read is installed; commands keep absent-provider routing.
    StatusOnly,
}

impl SystemServices {
    pub(crate) fn admits(self, method: &SystemMethod) -> bool {
        self == Self::Full || matches!(method, SystemMethod::Status)
    }
}

/// Live daemon control surface implemented by the composition root (`intentd`).
/// Lets a listener answer `system.status` from real state and trigger a
/// graceful shutdown for `system.shutdown` without reaching into domain code.
pub trait SystemControl: Send + Sync {
    /// In-memory startup status, available only in the full daemon composition.
    fn startup_status(&self) -> Option<intent_core::startup::StartupStatus> {
        None
    }

    /// Select the installed services. Existing providers retain their full surface.
    fn services(&self) -> SystemServices {
        SystemServices::Full
    }
    /// Snapshot the current daemon state.
    fn status(&self) -> SystemStatus;
    /// The daemon binary's own version, advertised as `server.version` in
    /// `client.hello` (intent-hq/intent#7256). Required so every composition
    /// root states it: a library crate's `CARGO_PKG_VERSION` can lag the
    /// `intentd` crate, because release-plz versions them separately.
    fn daemon_version(&self) -> &str;
    /// Metadata-only compositions may await their original listener snapshot.
    /// Full providers keep the existing synchronous status dispatch below.
    fn metadata_status(&self) -> Pin<Box<dyn Future<Output = SystemStatus> + Send + '_>> {
        Box::pin(async { self.status() })
    }
    /// Current owner-chosen collaboration label, read from the settings snapshot.
    /// Separate from OS identity and personal pairing aliases.
    fn collaboration_name(&self) -> Option<String> {
        None
    }
    /// Cached host identity, refreshed by the composition root off the RPC path.
    fn host_environment(&self) -> crate::host_env::HostEnvironment;
    /// Request a graceful shutdown (idempotent). Returns immediately; the daemon
    /// tears the listeners down asynchronously.
    fn request_shutdown(&self);
    /// Ask the supervising `intentd-sitter` to run an update check now
    /// (`system.requestUpdate`): locate the sitter pidfile, verify the pid is
    /// live, and send it SIGUSR1.
    ///
    /// # Errors
    ///
    /// Returns a human-readable reason when the daemon is not
    /// sitter-supervised (or signaling is unsupported on this platform);
    /// the handler maps it to `-32603`.
    fn request_update(&self) -> Result<(), String>;
    /// Whether this daemon can install a fixed release through its supervisor.
    fn exact_update_supported(&self) -> bool {
        false
    }
    /// Latest exact update operation; absent before the first request.
    fn target_update_status(&self) -> Option<Value> {
        None
    }
    /// Start an asynchronous fixed-release install. Never falls back to a channel.
    ///
    /// # Errors
    /// Returns a reason when the request cannot be started.
    fn request_exact_update(&self, _target: &str) -> Result<(), String> {
        Err("exact-version updates are not supported".into())
    }
    /// Resolve the daemon-managed GitHub credential for the git-credential
    /// helper (monorepo#884): `Some((username, password))` when the
    /// `exposeGitCredentialToChildren` setting is on and a usable token
    /// resolves, else `None`. `client_pid` is the helper's self-reported pid,
    /// used only for audit logging — implementations must never log the token.
    fn git_credential(
        &self,
        client_pid: Option<u64>,
    ) -> Pin<Box<dyn Future<Output = Option<GitCredential>> + Send + '_>>;
}

/// The control methods, once classified.
pub(crate) enum SystemMethod {
    Status,
    Shutdown,
    RequestUpdate {
        target: Result<Option<String>, ()>,
    },
    GitCredential {
        pid: Option<u64>,
        protocol: Option<String>,
        host: Option<String>,
        path: Option<String>,
        username: Option<String>,
    },
}

/// A classified `system.*` request awaiting handling by the connection task.
pub(crate) struct SystemRequest {
    pub method: SystemMethod,
    pub id_present: bool,
    pub id_echo: Value,
}

/// Classify a parsed frame as a `system.status` / `system.shutdown` request, or
/// `None` to fall through to the events fast-path / JSON-RPC dispatcher. Mirrors
/// the `events::classify` pre-check: a JSON-RPC 2.0 object with a string
/// `method` and an `id` (if present) that is a string, number, or null.
pub(crate) fn classify(value: &Value) -> Option<SystemRequest> {
    let obj = value.as_object()?;
    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return None;
    }
    let method = obj.get("method").and_then(Value::as_str)?;
    let id_member = obj.get("id");
    if let Some(v) = id_member {
        if !v.is_null() && !v.is_string() && !v.is_number() {
            return None;
        }
    }
    let method = match method {
        "system.status" => SystemMethod::Status,
        "system.shutdown" => SystemMethod::Shutdown,
        "system.requestUpdate" => {
            let target = match obj.get("params") {
                None | Some(Value::Null) => Ok(None),
                Some(Value::Object(params)) if params.keys().all(|key| key == "targetVersion") => {
                    match params.get("targetVersion") {
                        None => Ok(None),
                        Some(Value::String(target)) => Ok(Some(target.clone())),
                        _ => Err(()),
                    }
                }
                _ => Err(()),
            };
            SystemMethod::RequestUpdate { target }
        }
        "system.gitCredential" => {
            // Lenient pid extraction: it is audit-only metadata, so a missing
            // or non-numeric value degrades to `None` rather than erroring.
            // `protocol`/`host` feed the server-side scope gate in `handle`;
            // a missing or non-string value simply fails that gate.
            let params = obj.get("params").and_then(Value::as_object);
            let pid = params.and_then(|p| p.get("pid")).and_then(Value::as_u64);
            let text = |key: &str| {
                params
                    .and_then(|p| p.get(key))
                    .and_then(Value::as_str)
                    .map(String::from)
            };
            SystemMethod::GitCredential {
                pid,
                protocol: text("protocol"),
                host: text("host"),
                path: text("path"),
                username: text("username"),
            }
        }
        _ => return None,
    };
    Some(SystemRequest {
        method,
        id_present: id_member.is_some(),
        id_echo: id_member.cloned().unwrap_or(Value::Null),
    })
}

/// The existing GitHub branch keeps its exact resolver and scope. Other HTTPS
/// helpers may use only an explicit path through the original local owner.
pub(crate) fn gitlab_credential_query(
    req: &SystemRequest,
) -> Option<intent_core::gitlab_child_git::GitlabChildGitCredentialQuery> {
    let SystemMethod::GitCredential {
        pid,
        protocol,
        host,
        path,
        username,
    } = &req.method
    else {
        return None;
    };
    if git_credential_scope_ok(protocol.as_deref(), host.as_deref()) {
        return None;
    }
    let protocol = protocol.as_ref()?;
    let host = host.as_ref()?;
    let path = path.as_ref()?;
    if !protocol.eq_ignore_ascii_case("https")
        || host.len() > 2048
        || path.len() > 4096
        || username.as_ref().is_some_and(|s| s.len() > 256)
    {
        return None;
    }
    Some(
        intent_core::gitlab_child_git::GitlabChildGitCredentialQuery {
            pid: *pid,
            protocol: protocol.clone(),
            host: host.clone(),
            path: path.clone(),
            username: username.clone(),
        },
    )
}

/// Only called for actual UDS admission; the Services owner independently
/// checks the captured local origin. The result uses ordinary private egress.
pub(crate) async fn prepare_gitlab_credential(
    req: SystemRequest,
    query: intent_core::gitlab_child_git::GitlabChildGitCredentialQuery,
    api: &dyn intent_core::WorkspaceApi,
) -> Option<crate::router::PreparedReply> {
    use intent_core::repository_request::RepositoryReadReplyKind;
    let result = api.gitlab_child_git_credential(query).await;
    if !req.id_present {
        return None;
    }
    let (frame, kind) = match result {
        Ok(result) => (
            success_frame(&req.id_echo, &serde_json::json!(result)),
            RepositoryReadReplyKind::Result,
        ),
        Err(error) => (
            crate::router::delivery_error(&req.id_echo, error),
            RepositoryReadReplyKind::ServiceError,
        ),
    };
    Some(crate::router::PreparedReply {
        frame,
        service: Some((kind, req.id_echo)),
    })
}

/// Render a [`SystemStatus`] to the `system.status` result JSON. `is_local`
/// reflects the serving transport (UDS ⇒ `local`, WSS ⇒ `remote`, §12.3).
///
/// The aggregate-budget fields (`agentMemoryBudgetBytes`,
/// `agentMemoryChargedBytes`, `queuedSpawns`; monorepo#2063) are
/// presence-detected: omitted when the budget is off, never null — unlike the
/// child-tree sample fields, which are always present and null until sampled.
pub(crate) fn status_json(status: &SystemStatus, is_local: bool) -> Value {
    let mut transports = Vec::new();
    if status.uds {
        transports.push("uds");
    }
    if status.tcp {
        transports.push("tcp");
    }
    let mut v = json!({
        "running": true,
        "listenMode": status.listen_mode,
        "transports": transports,
        "port": status.port,
        "clients": status.clients,
        "agents": status.agents,
        "maxAgents": status.max_agents,
        "version": status.version,
        "uptimeSeconds": status.uptime_seconds,
        "cpuPercent": status.cpu_percent,
        "memoryBytes": status.memory_bytes,
        "childProcesses": status.child_processes,
        "childMemoryBytes": status.child_memory_bytes,
        "childMemoryPeakBytes": status.child_memory_peak_bytes,
        "agentMemoryBytes": status.agent_memory_bytes,
        "agentProcessCount": status.agent_process_count,
        "fingerprint": status.fingerprint,
        "localIps": status.local_ips,
        "hostname": status.hostname,
        "prettyHostname": status.pretty_hostname,
        "protocolVersion": PROTOCOL_VERSION,
        "updateSupported": status.update_supported,
        "busyAgents": status.busy_agents,
        "idleUpdateCheck": {
            "enabled": status.idle_update_check.enabled,
            "supported": status.idle_update_check.supported,
            "lastRequestedAt": status.idle_update_check.last_requested_at,
            "nextEligibleAt": status.idle_update_check.next_eligible_at,
            "restartPending": status.idle_update_check.restart_pending,
            "runningScripts": status.idle_update_check.running_scripts,
            "restartDeferredUntil": status.idle_update_check.restart_deferred_until,
        },
        "host": {
            "os": status.os,
            "arch": status.arch,
            "hasDisplay": status.has_display,
            "locality": if is_local { "local" } else { "remote" },
        },
    });
    let obj = v.as_object_mut().expect("status_json literal is an object");
    let host = obj
        .get_mut("host")
        .and_then(Value::as_object_mut)
        .expect("status_json host literal is an object");
    if let Some(device_kind) = &status.device_kind {
        host.insert("deviceKind".into(), device_kind.clone().into());
    }
    if let Some(hardware_model) = &status.hardware_model {
        host.insert("hardwareModel".into(), hardware_model.clone().into());
    }
    if let Some(host_cpu) = status
        .host_cpu_percent
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|v| {
            let clamped = v.min(100.0);
            if clamped == 0.0 {
                0.0
            } else {
                clamped
            }
        })
    {
        obj.insert("hostCpuPercent".into(), host_cpu.into());
    }
    if let Some(load) = status
        .load_average
        .and_then(|l| LoadAverage::new(l.one, l.five, l.fifteen))
    {
        obj.insert(
            "loadAverage".into(),
            json!({
                "one": load.one,
                "five": load.five,
                "fifteen": load.fifteen,
            }),
        );
    }
    if let Some(tc) = &status.tc_address {
        obj.insert("tcAddress".into(), tc.clone().into());
    }
    if let Some(build_commit) = &status.build_commit {
        obj.insert("buildCommit".into(), build_commit.clone().into());
    }
    if let Some(budget) = status.agent_memory_budget_bytes {
        obj.insert("agentMemoryBudgetBytes".into(), budget.into());
    }
    if let Some(charged) = status.agent_memory_charged_bytes {
        obj.insert("agentMemoryChargedBytes".into(), charged.into());
    }
    if let Some(queued) = status.queued_spawns {
        obj.insert("queuedSpawns".into(), queued.into());
    }
    if let Some(avail) = status.workspaces_disk_available_bytes {
        obj.insert("workspacesDiskAvailableBytes".into(), avail.into());
    }
    if let Some(total) = status.workspaces_disk_total_bytes {
        obj.insert("workspacesDiskTotalBytes".into(), total.into());
    }
    if let Some(fw) = &status.file_watch {
        obj.insert(
            "fileWatch".into(),
            json!({
                "activeStreams": fw.active_streams,
                "totalRoots": fw.total_roots,
                "failedRoots": fw.failed_roots,
            }),
        );
    }
    if let Some(count) = status.fd_count {
        obj.insert("fdCount".into(), count.into());
    }
    if let Some(limit) = status.fd_limit {
        obj.insert("fdLimit".into(), limit.into());
    }
    if let Some(containment) = &status.workload_containment {
        obj.insert("workloadContainment".into(), json!(containment));
    }
    if let Some(links) = status.remote_links {
        obj.insert(
            "remoteLinks".into(),
            json!({ "backends": links.backends, "machines": links.machines }),
        );
    }
    if let Some(waits) = &status.runner_waits {
        obj.insert("runnerWaits".into(), json!(waits));
    }
    v
}

/// Top-level `system.status` fields a non-administrator (collaborator)
/// connection receives — the client boot / routing / host-identity subset the
/// guest FE reads, every one of which the invite envelope and
/// `server.pairingInfo` already disclosed (`transports` has no guest
/// consumer and is derivable from `listenMode`, so it is not served).
/// Default-deny: a field added to [`status_json`] stays administrator-only
/// until it is listed here.
const COLLABORATOR_STATUS_FIELDS: &[&str] = &[
    "running",
    "listenMode",
    "port",
    "version",
    "buildCommit",
    "protocolVersion",
    "fingerprint",
    "localIps",
    "tcAddress",
    "hostname",
    "prettyHostname",
    "host",
];

/// `host` sub-object fields served to a collaborator: OS / arch / locality
/// and the device identity `host.status` also serves. `hasDisplay` stays
/// administrator-only (the guest has no host-shell reach to gate on it).
const COLLABORATOR_STATUS_HOST_FIELDS: &[&str] =
    &["os", "arch", "locality", "deviceKind", "hardwareModel"];

/// Render the collaborator projection of `system.status` (multiplayer w3,
/// least privilege). Same values as [`status_json`] restricted to
/// [`COLLABORATOR_STATUS_FIELDS`] / [`COLLABORATOR_STATUS_HOST_FIELDS`]:
/// daemon-global counts (`clients`, `agents`, `busyAgents`, `maxAgents`),
/// process / disk / file-watch / fd telemetry, the agent-memory budget and
/// the update handshake (`updateSupported`, `idleUpdateCheck`) are omitted —
/// they aggregate activity outside the caller's member workspaces
/// (`agent.listActive` membership-filters the very set `busyAgents` counts),
/// and `system.requestUpdate` is refused for collaborators anyway. The
/// administrator's snapshot is unchanged.
pub(crate) fn collaborator_status_json(status: &SystemStatus, is_local: bool) -> Value {
    let mut v = status_json(status, is_local);
    let obj = v.as_object_mut().expect("status_json literal is an object");
    obj.retain(|key, _| COLLABORATOR_STATUS_FIELDS.contains(&key.as_str()));
    if let Some(host) = obj.get_mut("host").and_then(Value::as_object_mut) {
        host.retain(|key, _| COLLABORATOR_STATUS_HOST_FIELDS.contains(&key.as_str()));
    }
    v
}

/// The daemon-side scope gate for `system.gitCredential` (monorepo#884): only
/// `protocol=https` + `host=github.com` (case-insensitive, exact host) may
/// receive the credential. Mirrors the helper's own client-side gate.
pub(crate) fn git_credential_scope_ok(protocol: Option<&str>, host: Option<&str>) -> bool {
    protocol.is_some_and(|p| p.eq_ignore_ascii_case("https"))
        && host.is_some_and(|h| h.eq_ignore_ascii_case("github.com"))
}

/// Handle a classified `system.*` request: build the response frame (or `None`
/// for a notification, which gets no reply). `system.shutdown` triggers the
/// graceful teardown before acknowledging; like
/// `system.gitCredential` it is UDS-only, so remote (TCP/WSS) callers get
/// -32001 and remote shutdown notifications are ignored. `system.gitCredential`
/// returns `{ credential: { username, password } }` when a credential is
/// available and `{ credential: null }` otherwise (scope gate failed / setting
/// off / no token) — the distinction between those cases is never surfaced on
/// the wire. `system.requestUpdate` is served on BOTH transports (a remote
/// client is exactly who needs to trigger an update): success returns
/// `{ ok: true }`, and a daemon that is not sitter-supervised gets `-32603`
/// with the reason. `system.status` answers the full snapshot to an
/// administrator and the [`collaborator_status_json`] projection otherwise
/// (`is_administrator` is the negation of
/// `context::is_non_administrator_caller()`, resolved by the caller); the
/// other `system.*` methods never reach here for a collaborator — the
/// `COLLABORATOR_METHODS` gate in `conn.rs` refuses them first.
pub(crate) async fn handle(
    req: SystemRequest,
    control: &dyn SystemControl,
    is_local: bool,
    is_uds: bool,
    is_administrator: bool,
) -> Option<String> {
    let is_status = matches!(req.method, SystemMethod::Status);
    let result: Result<Value, (i32, String)> = match req.method {
        SystemMethod::Status if control.services() == SystemServices::StatusOnly => {
            let snapshot = control.metadata_status().await;
            if is_administrator {
                let mut status = status_json(&snapshot, is_local);
                // No updater is registered on a metadata-only composition.
                status["exactUpdateSupported"] = json!(false);
                Ok(status)
            } else {
                Ok(collaborator_status_json(&snapshot, is_local))
            }
        }
        SystemMethod::Status if !is_administrator => {
            Ok(collaborator_status_json(&control.status(), is_local))
        }
        SystemMethod::Status => {
            let mut status = status_json(&control.status(), is_local);
            status["exactUpdateSupported"] = json!(control.exact_update_supported());
            if let Some(update) = control.target_update_status() {
                status["targetUpdate"] = update;
            }
            Ok(status)
        }
        SystemMethod::Shutdown if !is_uds => Err((
            -32001,
            "system.shutdown is available over UDS only".to_string(),
        )),
        SystemMethod::Shutdown => {
            control.request_shutdown();
            Ok(json!({ "ok": true, "stopping": true }))
        }
        SystemMethod::RequestUpdate { target: Err(()) } => {
            Err((-32602, "expected optional targetVersion string".into()))
        }
        SystemMethod::RequestUpdate {
            target: Ok(Some(target)),
        } => match semver::Version::parse(&target) {
            Ok(version) if target.len() <= 128 && version.build.is_empty() => {
                if control.exact_update_supported() {
                    control
                        .request_exact_update(&target)
                        .map(|()| json!({ "ok": true, "targetVersion": target }))
                        .map_err(|message| (-32603, message))
                } else {
                    Err((-32603, "exact-version updates are not supported".into()))
                }
            }
            _ => Err((
                -32602,
                "targetVersion must be a release semver without prefix or build metadata".into(),
            )),
        },
        SystemMethod::RequestUpdate { target: Ok(None) } => control
            .request_update()
            .map(|()| json!({ "ok": true }))
            .map_err(|message| (-32603, message)),
        SystemMethod::GitCredential { .. } if !is_uds => Err((
            -32001,
            "system.gitCredential is available over UDS only".to_string(),
        )),
        SystemMethod::GitCredential {
            pid,
            protocol,
            host,
            ..
        } => {
            // Defense in depth (monorepo#884): the daemon re-checks the
            // helper's scope gate, so an arbitrary local UDS caller cannot
            // obtain the credential for anything but https://github.com. A
            // scope miss is indistinguishable from "no token" on the wire.
            if git_credential_scope_ok(protocol.as_deref(), host.as_deref()) {
                let credential = control.git_credential(pid).await.map(
                    |(username, password)| json!({ "username": username, "password": password }),
                );
                Ok(json!({ "credential": credential }))
            } else {
                tracing::debug!(
                    client_pid = pid,
                    "git credential request denied (scope is not https://github.com)"
                );
                Ok(json!({ "credential": Value::Null }))
            }
        }
    };
    if !req.id_present {
        return None;
    }
    Some(match result {
        Ok(mut value) => {
            if is_status {
                value["collaborationName"] = json!(control.collaboration_name());
            }
            success_frame(&req.id_echo, &value)
        }
        Err((code, message)) => error_frame(&req.id_echo, code, &message),
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod registration_tests {
    use super::*;
    #[test]
    fn typed_system_registration_preserves_classification() {
        for method in [
            "system.status",
            "system.shutdown",
            "system.requestUpdate",
            "system.gitCredential",
        ] {
            for id in [Some(json!(7)), None] {
                let mut frame = json!({"jsonrpc":"2.0","method":method,"params":{}});
                if let Some(id) = id {
                    frame["id"] = id;
                }
                let req = classify(&frame).unwrap();
                assert!(SystemServices::Full.admits(&req.method));
                assert_eq!(
                    SystemServices::StatusOnly.admits(&req.method),
                    method == "system.status"
                );
            }
        }
        assert!(classify(&json!({"method":"system.status"})).is_none());
    }
}
