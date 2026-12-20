//! Workload memory containment (intent-hq/intent#9809).
//!
//! Every process that runs user, agent or model code — agent CLIs, adapter
//! chains, MCP servers, `ws.script` runs, terminals, `host.exec` — is a
//! *workload*. On Linux with a usable cgroup v2 hierarchy the daemon builds
//!
//! ```text
//! <domain>/            the daemon's own cgroup (or `intentd-<key>` under root)
//! ├── supervisor/      the sitter that spawned the daemon, when it shared the cgroup
//! ├── daemon/          the daemon and its internal helpers (git, probes)
//! └── workloads/       memory.max = ceiling, no memory.high, no swap
//!     └── <kind>-<pid>-<seq>/   one leaf per workload
//! ```
//!
//! so a runaway workload is OOM-killed inside `workloads/` while the daemon
//! keeps its memory. Without a usable cgroup (not delegated, shared with
//! other processes, read-only) the daemon falls back to `oom_score_adj` on
//! workload roots, so the kernel still prefers them over the daemon. macOS
//! and Windows report [`ContainmentMode::None`].
//!
//! [`Workload`] is the one spawn helper. A `std` / `tokio` command joins its
//! leaf in a `pre_exec` hook (before the program runs, so nothing it forks can
//! escape, and a missing program still fails the spawn). A PTY command, which
//! has no `pre_exec`, runs through the `intentd cgroup-exec` shim
//! ([`dispatch_shim`]), which joins the leaf, sets the score and `exec`s.

#[cfg(not(target_os = "linux"))]
use std::path::Path;
#[cfg(target_os = "linux")]
use std::path::PathBuf;
use std::sync::OnceLock;

use serde::Serialize;

use crate::io_priority::AgentIoPriority;

#[cfg(target_os = "linux")]
mod cgroup;
#[cfg(target_os = "linux")]
mod leaf;
#[cfg(all(test, target_os = "linux"))]
mod tests;

#[cfg(target_os = "linux")]
pub use leaf::Leaf;

/// Placeholder leaf handle on platforms without cgroups; never constructed.
#[cfg(not(target_os = "linux"))]
#[derive(Clone, Debug)]
pub struct Leaf(std::convert::Infallible);

#[cfg(not(target_os = "linux"))]
impl Leaf {
    /// See the Linux implementation.
    #[must_use]
    pub fn path(&self) -> &Path {
        match self.0 {}
    }
    /// See the Linux implementation.
    #[must_use]
    pub fn oom_kills(&self) -> u64 {
        match self.0 {}
    }
    /// See the Linux implementation.
    pub fn kill(&self) {
        match self.0 {}
    }
    /// See the Linux implementation.
    pub fn pin(&self) {
        match self.0 {}
    }
}

/// The hidden subcommand the PTY shim runs as.
pub const SHIM_SUBCOMMAND: &str = "cgroup-exec";

/// What a workload is; sets its leaf name and its `oom_score_adj`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkloadKind {
    /// An agent provider CLI.
    Agent,
    /// A short-lived ACP adapter chain (model probes, quick actions).
    Adapter,
    /// An MCP server.
    Mcp,
    /// A local model server (Unsloth).
    ModelServer,
    /// A `ws.script` run.
    Script,
    /// An interactive terminal a person types into.
    Terminal,
    /// A terminal an agent opened over ACP (`terminal/create`).
    AgentTerminal,
    /// A `host.exec` call.
    HostExec,
    /// A repository's own archive script.
    Archive,
    /// A repository's own cache warm script, run in a fresh clone of the
    /// daemon's repo cache.
    CacheWarm,
}

/// `oom_score_adj` of agent-type workload roots.
pub const AGENT_OOM_SCORE_ADJ: i32 = 500;
/// `oom_score_adj` of scripts, terminals and `host.exec`: above agents, so
/// services and test runs die before the agent CLIs that drive them.
pub const TASK_OOM_SCORE_ADJ: i32 = 800;

impl WorkloadKind {
    #[cfg(target_os = "linux")]
    fn prefix(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Adapter => "adapter",
            Self::Mcp => "mcp",
            Self::ModelServer => "model",
            Self::Script => "script",
            Self::Terminal => "term",
            Self::AgentTerminal => "agent-term",
            Self::HostExec => "exec",
            Self::Archive => "archive",
            Self::CacheWarm => "cache-warm",
        }
    }

    /// The `oom_score_adj` the workload root starts with.
    #[must_use]
    pub fn oom_score_adj(self) -> i32 {
        match self {
            Self::Agent | Self::Adapter | Self::Mcp | Self::ModelServer => AGENT_OOM_SCORE_ADJ,
            Self::Script
            | Self::Terminal
            | Self::AgentTerminal
            | Self::HostExec
            | Self::Archive
            | Self::CacheWarm => TASK_OOM_SCORE_ADJ,
        }
    }

    /// Whether the workload starts at the agents' CPU and IO priority (daemon
    /// nice plus [`crate::priority::agent_nice`], IO per
    /// [`crate::io_priority::agent_io_priority`]) rather than the daemon's.
    /// Background work an agent or the daemon starts (scripts, `host.exec`
    /// and the hooks that call it, agent terminals) must never outrank the
    /// agent CLIs, or a busy host stops serving the agents. A terminal a
    /// person types into keeps the daemon's priority so it stays responsive.
    /// Agent CLIs and adapters are demoted at their own spawn sites
    /// (`intent_acp::AgentPriority`); MCP and model servers are left as they
    /// were.
    #[must_use]
    pub fn runs_at_agent_priority(self) -> bool {
        match self {
            Self::Script
            | Self::AgentTerminal
            | Self::HostExec
            | Self::Archive
            | Self::CacheWarm => true,
            Self::Agent | Self::Adapter | Self::Mcp | Self::ModelServer | Self::Terminal => false,
        }
    }

    /// The nice increment over the daemon this workload starts with (`0` =
    /// the daemon's priority); see [`Self::runs_at_agent_priority`].
    #[must_use]
    pub fn nice_increment(self) -> i32 {
        if self.runs_at_agent_priority() {
            crate::priority::configured_agent_nice()
        } else {
            0
        }
    }

    /// The IO priority this workload starts at ([`AgentIoPriority::Off`] =
    /// the daemon's); see [`Self::runs_at_agent_priority`].
    #[must_use]
    pub fn io_priority(self) -> AgentIoPriority {
        if self.runs_at_agent_priority() {
            crate::io_priority::agent_io_priority()
        } else {
            AgentIoPriority::Off
        }
    }

    /// Whether the workload starts below the daemon's CPU or IO priority.
    fn is_demoted(self) -> bool {
        self.nice_increment() > 0 || self.io_priority() != AgentIoPriority::Off
    }

    /// Whether an OOM kill in this workload is reported by a daemon log line
    /// rather than on a run result the daemon owns.
    #[must_use]
    pub fn is_agent_like(self) -> bool {
        self.oom_score_adj() == AGENT_OOM_SCORE_ADJ
    }
}

const MIB: u64 = 1024 * 1024;
/// Smallest daemon reserve. Measured daemon RSS was 438 MB on a busy host
/// (many workspaces, 16 h uptime); 768 MiB leaves room for the OS and the
/// daemon's page cache on a 4 GB machine.
pub const MIN_RESERVE_BYTES: u64 = 768 * MIB;
/// Largest daemon reserve.
pub const MAX_RESERVE_BYTES: u64 = 2048 * MIB;
/// Smallest ceiling ever written, so a tiny or misread box still runs work.
const MIN_CEILING_BYTES: u64 = 256 * MIB;

/// The memory kept outside the workloads box for the daemon and the OS:
/// `clamp(15 % of the box, 768 MiB, 2 GiB)`.
#[must_use]
pub fn reserve_bytes(box_total: u64) -> u64 {
    (box_total / 100 * 15).clamp(MIN_RESERVE_BYTES, MAX_RESERVE_BYTES)
}

/// The auto workloads ceiling for a box of `box_total` bytes (at least
/// 256 MiB).
#[must_use]
pub fn auto_ceiling_bytes(box_total: u64) -> u64 {
    box_total
        .saturating_sub(reserve_bytes(box_total))
        .max(MIN_CEILING_BYTES)
}

/// How workloads are contained on this host (`system.status`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ContainmentMode {
    /// Workloads run in a memory-limited cgroup.
    Cgroup,
    /// Workload roots only get a raised `oom_score_adj`.
    OomScoreAdj,
    /// No containment (macOS, Windows, or not initialised).
    None,
}

/// The `agents.workloadMemoryMaxMb` setting, resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ceiling {
    /// Absent key: total memory less the daemon reserve.
    Auto,
    /// `0`: no cgroup containment (the `oom_score_adj` fallback still applies).
    Off,
    /// An explicit ceiling in bytes.
    Bytes(u64),
}

/// Startup inputs for [`init`].
#[derive(Clone, Debug)]
pub struct ContainmentConfig {
    /// The resolved ceiling setting.
    pub ceiling: Ceiling,
    /// Stable per-daemon key (the data dir) naming the domain cgroup when the
    /// daemon starts in the root cgroup.
    pub instance_key: String,
}

/// A point-in-time containment report (`system.status.workloadContainment`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContainmentStatus {
    /// The active mode.
    pub mode: ContainmentMode,
    /// Why cgroup containment is not active (absent in cgroup mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The workloads cgroup's `memory.max`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_max_bytes: Option<u64>,
    /// The workloads cgroup's `memory.current`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_current_bytes: Option<u64>,
    /// OOM kills inside the workloads cgroup since it was created.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oom_kills: Option<u64>,
}

impl ContainmentStatus {
    fn without(mode: ContainmentMode, reason: impl Into<String>) -> Self {
        Self {
            mode,
            reason: Some(reason.into()),
            memory_max_bytes: None,
            memory_current_bytes: None,
            oom_kills: None,
        }
    }
}

/// The daemon-side state [`init`] installs.
#[derive(Debug)]
struct State {
    mode: ContainmentMode,
    reason: Option<String>,
    /// `workloads/` in cgroup mode.
    #[cfg(target_os = "linux")]
    workloads: Option<PathBuf>,
    memory_max_bytes: Option<u64>,
}

static STATE: OnceLock<State> = OnceLock::new();

/// Set up containment for this daemon process. Call once, before the first
/// workload spawn; later calls return the first result. Never fails: every
/// problem degrades to a weaker mode with a reason.
pub fn init(config: &ContainmentConfig) -> ContainmentStatus {
    STATE.get_or_init(|| init_state(config));
    status()
}

#[cfg(target_os = "linux")]
fn init_state(config: &ContainmentConfig) -> State {
    let fallback = |reason: String| State {
        mode: ContainmentMode::OomScoreAdj,
        reason: Some(reason),
        workloads: None,
        memory_max_bytes: None,
    };
    if config.ceiling == Ceiling::Off {
        return fallback("turned off by agents.workloadMemoryMaxMb = 0".into());
    }
    match cgroup::Host::current().and_then(|host| cgroup::setup(&host, config)) {
        Ok(layout) => {
            leaf::sweep(&layout.workloads);
            State {
                mode: ContainmentMode::Cgroup,
                reason: None,
                workloads: Some(layout.workloads),
                memory_max_bytes: Some(layout.memory_max_bytes),
            }
        }
        Err(reason) => fallback(reason),
    }
}

#[cfg(not(target_os = "linux"))]
fn init_state(_config: &ContainmentConfig) -> State {
    State {
        mode: ContainmentMode::None,
        reason: Some("memory containment needs Linux cgroup v2".into()),
        memory_max_bytes: None,
    }
}

/// The current containment report. Before [`init`] (tests, CLI commands) it
/// is [`ContainmentMode::None`].
#[must_use]
pub fn status() -> ContainmentStatus {
    let Some(state) = STATE.get() else {
        return ContainmentStatus::without(ContainmentMode::None, "not initialised");
    };
    #[cfg(target_os = "linux")]
    let (memory_current_bytes, oom_kills) = state.workloads.as_deref().map_or((None, None), |w| {
        (
            cgroup::read_u64(&w.join("memory.current")),
            cgroup::oom_kills(w),
        )
    });
    #[cfg(not(target_os = "linux"))]
    let (memory_current_bytes, oom_kills) = (None, None);
    ContainmentStatus {
        mode: state.mode,
        reason: state.reason.clone(),
        memory_max_bytes: state.memory_max_bytes,
        memory_current_bytes,
        oom_kills,
    }
}

/// The active mode ([`ContainmentMode::None`] before [`init`]).
#[must_use]
pub fn mode() -> ContainmentMode {
    STATE.get().map_or(ContainmentMode::None, |s| s.mode)
}

/// One workload about to be spawned.
#[derive(Clone, Debug)]
pub struct Workload {
    kind: WorkloadKind,
    #[cfg_attr(
        not(target_os = "linux"),
        expect(dead_code, reason = "leaves are Linux-only")
    )]
    label: String,
}

/// The program and argv a PTY spawn should use for a [`Workload`].
#[derive(Debug)]
pub struct PtyLaunch {
    /// Program to execute (the shim, or the original program).
    pub program: String,
    /// Arguments after the program.
    pub args: Vec<String>,
    /// The workload's leaf in cgroup mode.
    pub leaf: Option<Leaf>,
    /// The workload kind whose CPU and IO priority the spawner must still
    /// apply right after spawning (see [`Self::finish_spawn`]); `None` when
    /// the shim applies it or none is due.
    pub after_spawn: Option<WorkloadKind>,
}

impl PtyLaunch {
    /// Apply what the launch could not set before `exec`: lower the freshly
    /// spawned child `pid` to the [`Self::after_spawn`] kind's priority.
    /// Without the shim there is no hook before the program runs, so this is
    /// best effort: a process the child forks before this call keeps the
    /// daemon's priority. The IO side is Linux-only (macOS sets only its own
    /// IO policy), and Windows PTY children keep the daemon's priority class.
    pub fn finish_spawn(&self, pid: Option<u32>) {
        let (Some(kind), Some(pid)) = (self.after_spawn, pid) else {
            return;
        };
        #[cfg(unix)]
        crate::priority::raise_nice(libc::id_t::from(pid), kind.nice_increment());
        #[cfg(target_os = "linux")]
        if let Ok(pid) = i32::try_from(pid) {
            crate::io_priority::lower_io_priority(pid, kind.io_priority());
        }
        #[cfg(not(unix))]
        let _ = (kind, pid);
    }
}

impl Workload {
    /// A workload of `kind`; `label` names it in logs (e.g. `agent <id>`).
    #[must_use]
    pub fn new(kind: WorkloadKind, label: impl Into<String>) -> Self {
        Self {
            kind,
            label: label.into(),
        }
    }

    /// The workload's kind.
    #[must_use]
    pub fn kind(&self) -> WorkloadKind {
        self.kind
    }

    /// Configure `cmd` so its child joins this workload's leaf, takes its
    /// `oom_score_adj` and starts at its CPU and IO priority
    /// ([`WorkloadKind::nice_increment`], [`WorkloadKind::io_priority`])
    /// before it runs any code. Keep the
    /// returned leaf for as long as the workload's result matters
    /// (memory-limit reporting, stop); dropping it early is harmless. Never
    /// makes the spawn fail. On Windows the priority is a creation flag that
    /// replaces earlier ones: set any of your own afterwards, OR-ing in
    /// [`Self::priority_class_flags`].
    pub fn apply(&self, cmd: &mut std::process::Command) -> Option<Leaf> {
        crate::priority::apply_reduced_priority(cmd, self.kind.nice_increment());
        crate::io_priority::apply_reduced_io_priority(cmd, self.kind.io_priority());
        #[cfg(target_os = "linux")]
        {
            if mode() == ContainmentMode::None {
                return None;
            }
            let leaf = self.create_leaf();
            leaf::install_pre_exec(cmd, leaf.as_ref(), self.kind.oom_score_adj());
            leaf
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = cmd;
            None
        }
    }

    /// The priority-class creation flag [`Self::apply`] sets on Windows (`0`
    /// when the workload keeps the daemon's class).
    #[cfg(windows)]
    #[must_use]
    pub fn priority_class_flags(&self) -> u32 {
        crate::priority::reduced_priority_class(self.kind.nice_increment())
    }

    /// [`Self::apply`] for a `tokio` command.
    pub fn apply_tokio(&self, cmd: &mut tokio::process::Command) -> Option<Leaf> {
        self.apply(cmd.as_std_mut())
    }

    /// [`Self::apply_tokio`] for a site that does not keep the handle: the
    /// leaf stays registered (OOM-kill reporting, sweeping) until its
    /// processes have exited.
    pub fn apply_pinned(&self, cmd: &mut tokio::process::Command) {
        if let Some(leaf) = self.apply_tokio(cmd) {
            leaf.pin();
        }
    }

    /// The program and argv for a PTY spawn of `program args…`: the
    /// `cgroup-exec` shim around it on Linux once [`init`] ran (and, for a
    /// demoted workload, on other Unix hosts), unchanged elsewhere. Pass the
    /// spawned child to [`PtyLaunch::finish_spawn`].
    #[must_use]
    pub fn pty_launch(&self, program: &str, args: &[String]) -> PtyLaunch {
        let passthrough = || PtyLaunch {
            program: program.to_owned(),
            args: args.to_vec(),
            leaf: None,
            after_spawn: self.kind.is_demoted().then_some(self.kind),
        };
        #[cfg(target_os = "linux")]
        {
            if mode() == ContainmentMode::None {
                return passthrough();
            }
            let leaf = self.create_leaf();
            let mut shim = vec![SHIM_SUBCOMMAND.to_owned()];
            if let Some(leaf) = &leaf {
                shim.push("--leaf".into());
                shim.push(leaf.path().to_string_lossy().into_owned());
            }
            shim.push("--oom-score-adj".into());
            shim.push(self.kind.oom_score_adj().to_string());
            self.push_priority_args(&mut shim);
            shim.push("--".into());
            shim.push(program.to_owned());
            shim.extend(args.iter().cloned());
            PtyLaunch {
                program: "/proc/self/exe".into(),
                args: shim,
                leaf,
                after_spawn: None,
            }
        }
        // Elsewhere on Unix the shim only sets the priority, so a demoted
        // workload's first instruction already runs at it. Only a daemon
        // (which called `init` and dispatches the shim in `main`) uses it,
        // and only while its executable is still on disk.
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            let exe = std::env::current_exe().ok().filter(|exe| exe.is_file());
            match exe {
                Some(exe) if STATE.get().is_some() && self.kind.is_demoted() => {
                    let mut shim = vec![SHIM_SUBCOMMAND.to_owned()];
                    self.push_priority_args(&mut shim);
                    shim.push("--".into());
                    shim.push(program.to_owned());
                    shim.extend(args.iter().cloned());
                    PtyLaunch {
                        program: exe.to_string_lossy().into_owned(),
                        args: shim,
                        leaf: None,
                        after_spawn: None,
                    }
                }
                _ => passthrough(),
            }
        }
        #[cfg(not(unix))]
        passthrough()
    }

    /// The shim's `--nice-increment` / `--io-priority` arguments for this
    /// workload's kind (none when it keeps the daemon's priority).
    #[cfg(unix)]
    fn push_priority_args(&self, shim: &mut Vec<String>) {
        let nice_increment = self.kind.nice_increment();
        if nice_increment > 0 {
            shim.push("--nice-increment".into());
            shim.push(nice_increment.to_string());
        }
        let io = self.kind.io_priority();
        if io != AgentIoPriority::Off {
            shim.push("--io-priority".into());
            shim.push(io.as_str().into());
        }
    }

    #[cfg(target_os = "linux")]
    fn create_leaf(&self) -> Option<Leaf> {
        let workloads = STATE.get()?.workloads.as_deref()?;
        Leaf::create(workloads, self.kind, &self.label)
    }
}

/// An agent-type workload that lost a process to the memory limit since the
/// last [`poll_oom_kills`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OomKillReport {
    /// The workload's kind.
    pub kind: WorkloadKind,
    /// The workload's label.
    pub label: String,
    /// New OOM kills since the previous poll.
    pub new_kills: u64,
}

/// Collect new OOM kills in live leaves and remove empty leaves nobody holds.
/// Called by the daemon's memory sampler.
#[must_use]
pub fn poll_oom_kills() -> Vec<OomKillReport> {
    #[cfg(target_os = "linux")]
    {
        let Some(workloads) = STATE.get().and_then(|s| s.workloads.as_deref()) else {
            return Vec::new();
        };
        leaf::poll_then_sweep(workloads)
    }
    #[cfg(not(target_os = "linux"))]
    Vec::new()
}

/// Run the `cgroup-exec` shim when this process was started as one
/// (`<exe> cgroup-exec [--leaf DIR] [--oom-score-adj N] [--nice-increment N]
/// [--io-priority low|idle] -- program args…`).
/// Returns `None` for any other invocation; otherwise it only returns when
/// the `exec` failed.
#[must_use]
pub fn dispatch_shim() -> Option<std::process::ExitCode> {
    let mut args = std::env::args_os().skip(1);
    if args.next()? != SHIM_SUBCOMMAND {
        return None;
    }
    #[cfg(target_os = "linux")]
    {
        Some(leaf::run_shim(args.collect()))
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        Some(run_priority_shim(args))
    }
    #[cfg(not(unix))]
    {
        eprintln!("intentd {SHIM_SUBCOMMAND}: only supported on Unix");
        Some(std::process::ExitCode::from(127))
    }
}

/// Lower this (shim) process to the `--nice-increment` / `--io-priority`
/// values it was given, before it `exec`s the workload. Bad values are
/// ignored: priority never makes a spawn fail.
#[cfg(unix)]
fn apply_shim_priority(nice_increment: Option<&std::ffi::OsStr>, io: Option<&std::ffi::OsStr>) {
    if let Some(increment) = nice_increment.and_then(|n| n.to_str()?.parse::<i32>().ok()) {
        crate::priority::raise_nice(0, increment);
    }
    if let Some(want) = io
        .and_then(std::ffi::OsStr::to_str)
        .and_then(AgentIoPriority::parse)
    {
        crate::io_priority::lower_own_io_priority(want);
    }
}

/// The non-Linux shim: `cgroup-exec [--nice-increment N] [--io-priority
/// low|idle] -- program args…` (no cgroups or OOM score there).
#[cfg(all(unix, not(target_os = "linux")))]
fn run_priority_shim(mut rest: impl Iterator<Item = std::ffi::OsString>) -> std::process::ExitCode {
    use std::os::unix::process::CommandExt;
    let mut nice_increment = None;
    let mut io = None;
    loop {
        match rest.next() {
            Some(flag) if flag == "--nice-increment" => nice_increment = rest.next(),
            Some(flag) if flag == "--io-priority" => io = rest.next(),
            Some(flag) if flag == "--" => break,
            _ => {
                eprintln!("intentd {SHIM_SUBCOMMAND}: usage: {SHIM_SUBCOMMAND} [--nice-increment N] [--io-priority low|idle] -- program [args…]");
                return std::process::ExitCode::from(127);
            }
        }
    }
    let Some(program) = rest.next() else {
        eprintln!("intentd {SHIM_SUBCOMMAND}: missing program");
        return std::process::ExitCode::from(127);
    };
    apply_shim_priority(nice_increment.as_deref(), io.as_deref());
    let error = std::process::Command::new(&program).args(rest).exec();
    eprintln!(
        "intentd {SHIM_SUBCOMMAND}: {}: {error}",
        program.to_string_lossy()
    );
    std::process::ExitCode::from(127)
}
