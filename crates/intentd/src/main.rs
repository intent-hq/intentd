//! intentd — the Intent backend daemon and its own control client (§5.7).
//!
//! This binary is the composition root (§3.2 rule 5): it is the only place that
//! wires concrete implementations together (store → services → transport).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use clap::{Parser, Subcommand};
use intent_app::tenant::Admission as _;
use intent_app::StartupExt as _;
#[cfg(test)]
use intent_core::config::DEFAULT_STREAM_RETENTION_HOURS;
use intent_core::fd_limit;
use intent_core::{AgentId, Config, ServerControl, WorkspaceApi};
use intent_services::{
    agent_memory_budget_bytes, host_total_memory_bytes, init_adapter_slots, live_adapters,
    max_concurrent_adapters, recommended_memory_budget_bytes, AgentManager, AgentMemorySnapshot,
    EventBus, GitStatusRefresher, PermissionPolicy, ProcessSample, RemoteAgentMemory,
    RemoteAgentRoot, Services, TreeMemoryProbe, TreeSample, WatcherRegistry, WorkspaceSetupStates,
};
use intent_store::Store;
use intent_transport::{
    advertised_hosts, collect_local_ips, collect_local_ipv6s, detect_has_display,
    detect_host_environment, ensure_tls_certificate, get_or_create_token, local_hostname,
    pretty_hostname, AsyncTokenStore, CertStatus, FileTokenStore, HostEnvironment,
    PrimaryReverseRegistry, RpcLimiter, SystemControl, SystemStatus, TokenStore, WsApiServer,
    WsOptions,
};
use serde_json::{json, Value};

mod agents_cmd;
mod client;
mod cmdline_redact;
#[cfg(unix)]
mod command_evidence;
mod db_repair;
mod doctor_codex;
mod exact_update;
#[cfg(unix)]
mod executor;
mod git_credential;
#[cfg(unix)]
mod git_remote_intent;
mod machines_cmd;
mod plugin_exec;
mod rpc_profile;
mod shutdown;
mod startup;
mod store_backend;
mod suspend;
mod tunnel;
use client::rpc_call;

#[cfg(all(target_os = "linux", target_env = "musl"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Global guard for the file log writer thread. Must be kept alive for the
/// process lifetime to ensure file logging continues working.
static LOG_GUARD: OnceLock<tracing_appender::non_blocking::WorkerGuard> = OnceLock::new();

/// intentd — local-first JSON-RPC daemon for the Intent domain model.
#[derive(Debug, Parser)]
#[command(name = "intentd", version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run a bounded noninteractive command with durable OS exit evidence (Unix).
    /// An independent waiter survives this caller or daemon stopping; script.stop
    /// does not cancel it. Output goes to record-dir/invocation/*.log. The receipt
    /// covers the direct child, not escaped descendants. Query command-result
    /// after daemon loss; script.status remains lost. Never reuse an invocation ID.
    #[cfg(unix)]
    #[command(name = "command-run")]
    EvidenceRun(command_evidence::RunArgs),
    /// Read invocation-bound exit evidence; exit 0 = success, 1 = known failure,
    /// 2 = unknown (missing, incomplete or mismatched evidence). Does not use PIDs
    /// or test reports to infer success. Works without a running daemon (Unix).
    #[cfg(unix)]
    #[command(name = "command-result")]
    EvidenceResult(command_evidence::ResultArgs),
    /// Request stop from the invocation's waiter and wait up to five seconds for
    /// observed exit evidence. Missing evidence stays unknown; never signals a PID.
    #[cfg(unix)]
    #[command(name = "command-stop")]
    EvidenceStop(command_evidence::ResultArgs),
    /// Remove settled invocation evidence and logs; retain a tombstone preventing
    /// ID reuse. Refuses active/unknown invocations; export needed evidence first.
    #[cfg(unix)]
    #[command(name = "command-clean")]
    EvidenceClean(command_evidence::ResultArgs),
    #[cfg(unix)]
    #[command(hide = true)]
    #[command(name = "command-worker")]
    EvidenceWorker { directory: PathBuf },
    /// Start the daemon and serve JSON-RPC. The UDS listener always serves;
    /// the HTTPS+WSS listener (0.0.0.0, port from `server.wsApi.port` /
    /// `INTENTD_TCP_PORT`, default 5181) boot-starts iff the effective
    /// `server.wsApi.enabled` setting is true (config.toml or runtime toggle).
    /// The TCP listener binds exactly that port — no port walking. A WSS
    /// bind failure at boot is non-fatal (UDS keeps serving; toggle the
    /// setting to retry). `--insecure` (or `INTENTD_INSECURE=1`) always
    /// starts the TCP listener, serving plain `ws://` with no TLS and no
    /// bearer-token auth — dev only; its bind errors are fatal.
    Serve {
        /// Force connection locality (§5.14): `local` or `remote`. Overrides the
        /// transport default (UDS ⇒ local, TCP/WSS ⇒ remote) for `host.status`.
        /// Omit to infer from the transport.
        #[arg(long)]
        mode: Option<String>,
        /// Dev-only: serve plain `ws://` with no TLS and no bearer-token
        /// enforcement on the TCP path. Also enabled by `INTENTD_INSECURE=1`.
        #[arg(long)]
        insecure: bool,
        /// Headless deployment: automatically resume all interrupted agents at
        /// startup instead of waiting for `agent.resolveInterrupted` RPC.
        #[arg(long)]
        resume_all: bool,
        /// Replace the base specialist tier with this directory: the embedded
        /// bundle and the bundled `resources/specialists/` directory are
        /// excluded and only specialists present here (plus user/project
        /// overrides) exist. Also enabled by `INTENTD_SPECIALISTS_DIR`; the
        /// flag wins. Pins the `specialists.dir` setting for the process
        /// lifetime.
        #[arg(long)]
        specialists_dir: Option<std::path::PathBuf>,
        /// Node mode for this run: orchestration off (no workspaces, local
        /// agents, hooks, scripts, schedulers, PR or review monitors) and only
        /// the node-mode method list served; other methods are refused with
        /// `-32003` `node-mode`. The persisted `daemon.mode = "node"` setting
        /// does the same on every start; this flag does not change it.
        #[arg(long)]
        node: bool,
        /// Orchestrator mode for this run: workspaces and the app connect
        /// here, but every agent runs on an exposed machine or a cloud
        /// machine and no provider process starts on this daemon; local
        /// work is refused with `-32003` `orchestrator-mode`. The persisted
        /// `daemon.mode = "orchestrator"` setting does the same on every
        /// start; this flag does not change it.
        #[arg(long, conflicts_with = "node")]
        orchestrator: bool,
    },
    /// One-shot JSON-RPC call to a running daemon; prints the JSON result.
    Call {
        /// JSON-RPC method, e.g. `workspace.list`.
        method: String,
        /// Params as a JSON object string, e.g. `{"workspaceId":"ws-1"}`.
        #[arg(long)]
        params: Option<String>,
    },
    /// Probe daemon liveness and print live status (transports, port, clients,
    /// agents, cert fingerprint, host OS/arch + hasDisplay + locality, §5.7).
    Status,
    /// List the running agents (`agent.memoryUsage`, §5.5): one row each with
    /// name, workspace, provider and model, owner (this backend, or the
    /// backend a hosted agent runs for), memory and process count, then the
    /// total and sample time.
    Agents {
        /// Print the raw `agent.memoryUsage` JSON instead of the table.
        #[arg(long)]
        json: bool,
    },
    /// List and copy-transfer runners, cloud entries, runner order, and saved
    /// hosts to another connected machine.
    Machines {
        #[command(subcommand)]
        action: machines_cmd::MachinesAction,
    },
    /// Shut down gracefully and confirm exit; already stopped succeeds.
    /// Escalates within a bounded wait if needed (Unix signals or Windows
    /// process control). Uses the current data directory (§5.7).
    Stop,
    /// Diagnostics: data-dir writable, SQLite/migrations current, providers,
    /// ports free, cert validity, GitHub token, context engine, host caps (§5.7).
    Doctor {
        /// Compare fresh ACP and selected-runtime model catalogs. May download
        /// the managed npm package; uses existing file/environment authentication
        /// in isolated state, without prompts, login or token refresh. Each
        /// catalog allows 30 seconds, plus local inspection/startup/cleanup
        /// budgets. Missing models and partial failures remain advisory; catalog
        /// membership does not verify account entitlement. Without this flag,
        /// Codex reports the pinned launch and Node.js/npx prerequisites without
        /// resolving npm. Configured/PATH adapters and `CODEX_PATH` are ignored.
        /// Package metadata is meaningful only for an established selected
        /// entrypoint. On macOS, version and catalog process probes are unsupported,
        /// because descendant cleanup cannot be guaranteed. No npm resolution
        /// or diagnostic authentication capture occurs on macOS.
        #[arg(long)]
        codex_models: bool,
    },
    /// Offline repair of the derived search indexes (note and chat-message
    /// full-text search) that `intentd doctor` reports as damaged; a damaged
    /// index makes writes fail with a corruption error (code 267), and a copy
    /// or restore that left the message search tables out of step gives
    /// wrong search results. Requires intentd to be stopped. Checks the database
    /// read-only first and changes nothing when its schema version differs
    /// from this build, when the check finds damage outside the search
    /// indexes, or when no index is damaged. Otherwise copies the database and
    /// its WAL to a new directory under `<data dir>/backups/`, rebuilds the
    /// damaged indexes from the canonical tables (notes and messages are read,
    /// never changed) and checks again. Exits 0 when the database is healthy
    /// afterwards, 1 otherwise.
    RepairIndexes {
        /// Rebuild every derived index, even when none is reported damaged.
        /// Still refuses when the check finds damage outside the indexes.
        #[arg(long)]
        all: bool,
    },
    /// Read or change daemon settings (§5.12) on a running daemon. With no
    /// arguments, lists every setting with its type and current value
    /// (`settings.list`); with `<name>`, prints that setting (`settings.get`);
    /// with `<name> <value>`, validates the value against the setting's
    /// definition and applies it (`settings.update`). Values are coerced to
    /// the definition's type: booleans take `true`/`false`, numbers a numeric
    /// literal, enums one of the allowed strings, object/array settings a
    /// JSON document. Sensitive values arrive pre-redacted from the daemon.
    /// For `sensitive` settings, omitting the value prompts for it with input
    /// hidden (`read -s` style), and `--stdin` / a `-` value read it from
    /// stdin — both keep the plaintext out of shell history and `ps`.
    Settings {
        /// Dotted setting path, e.g. `agents.resumeInterruptedOnStart`.
        name: Option<String>,
        /// New value, parsed per the setting's type (booleans: `true`/`false`;
        /// numbers: a numeric literal; object/array settings: JSON). `-`
        /// reads the value from stdin (same as `--stdin`).
        /// `allow_hyphen_values`: a negative number (`-3`) must reach the
        /// coercion layer instead of being rejected as an unknown flag.
        #[arg(allow_hyphen_values = true)]
        value: Option<String>,
        /// Read the new value from stdin (to EOF, trimming exactly one
        /// trailing newline) so secrets never appear in argv, e.g.
        /// `op read op://vault/linear/token | intentd settings linear.token --stdin`.
        #[arg(long)]
        stdin: bool,
    },
    /// Start an Agent Plugins stdio MCP server in its working directory. Session
    /// MCP configs carry no cwd, so plugin servers launch through this.
    #[command(hide = true)]
    PluginExec {
        /// Working directory for the server.
        #[arg(long)]
        cwd: std::path::PathBuf,
        /// Server executable and its arguments, after `--`.
        #[arg(last = true, required = true)]
        command: Vec<std::ffi::OsString>,
    },
    /// stdio↔TCP MCP proxy referenced from a generated `--mcp-config`; forwards a
    /// spawned provider's MCP frames to the daemon's in-process server (§6.8).
    McpBridge {
        /// The per-agent MCP listener address to connect to (`host:port`).
        #[arg(long)]
        connect: String,
    },
    /// Print everything a client needs to pair with this daemon: the LAN
    /// pairing QR code, then labeled URL (`intent://pair?…` payload URI),
    /// bearer token, and TLS certificate fingerprint lines — each with a short
    /// usage note. Requires a running daemon: queries `pairing.getInfo` over
    /// UDS so all values come from the exact same host/fingerprint/token
    /// sources the daemon serves. When external connections (the WSS listener)
    /// are disabled, offers to enable them on the spot (persisting
    /// `server.wsApi.enabled = true` via `settings.update`, which also starts
    /// the listener) — interactively via a [Y/n] prompt, then a Tailcat
    /// tunnel prompt (default yes with `--tunnel` or a loopback-only bind,
    /// otherwise the saved choice), then a multi-select bind-address picker
    /// pre-checked with the saved addresses (persisted to
    /// `server.bindAddress`: a single IP as a string, several as a list), or
    /// unattended with `--yes` (the same defaults; the saved bind is kept,
    /// loopback on a fresh install); non-interactive runs without `--yes`
    /// refuse instead. `--host` names
    /// the address clients dial instead, which also pairs a loopback-only
    /// daemon (e.g. `--host localhost` for the Windows app and a daemon in
    /// WSL).
    Pair {
        /// Also write the QR code as a PNG image to this path.
        #[arg(long, value_name = "PATH")]
        png: Option<PathBuf>,
        /// Also write the QR code as an SVG document to this path.
        #[arg(long, value_name = "PATH")]
        svg: Option<PathBuf>,
        /// Enable external connections without prompting when they are
        /// disabled (persists `server.wsApi.enabled = true`) with the
        /// interactive defaults: the saved bind address (loopback on a fresh
        /// install), and the Tailcat tunnel on with `--tunnel` or a
        /// loopback-only bind, otherwise as saved.
        #[arg(long, short = 'y')]
        yes: bool,
        /// Re-run ONLY the endpoint selection: ask the Tailcat tunnel
        /// question (default: its current state), then show the bind-address
        /// multi-select pre-checked from the persisted `server.bindAddress`,
        /// persist the new set via `settings.update`, and report the
        /// effective posture. Never re-pairs (no new token, no QR); requires
        /// a running daemon. Reads one line per question from stdin, so it
        /// also works piped.
        #[arg(long, conflicts_with_all = ["png", "svg", "yes", "rotate", "host", "tunnel"])]
        select_endpoints: bool,
        /// Pair through the Tailcat tunnel: turn it on
        /// (`server.tunnel.enabled = true`) — enabled outright when the
        /// listener is already up, otherwise with the listener — then wait
        /// for its `tc` address so the link carries it. Node setup uses this.
        #[arg(long)]
        tunnel: bool,
        /// Mint and persist a NEW bearer token (replacing the old one) before
        /// printing, via `server.rotateToken` — only after the listener is
        /// confirmed up, so a declined enable prompt never invalidates
        /// existing tokens. Ignored with a stderr note when the daemon's
        /// token is fixed by its `INTENTD_AUTH_TOKEN` env var.
        #[arg(long)]
        rotate: bool,
        /// Host clients should dial — an IP or hostname — used in place of
        /// the addresses the daemon advertises. Prints the URL, token, and
        /// fingerprint even when the listener is bound to loopback only, for
        /// clients that reach this machine through a local forward on the
        /// same port: e.g. `--host localhost` when the Intent Windows app
        /// connects to an intentd running in WSL. Takes an IP address or a
        /// hostname only — the port always comes from the daemon. The value
        /// is not checked for reachability.
        #[arg(long, value_name = "HOST", value_parser = parse_pair_host)]
        host: Option<String>,
        /// Print a node link (`intent://node`) instead of the owner pairing
        /// link: a single-use, expiring invite that lets one other backend
        /// run agents on this machine and nothing else. The link carries no
        /// owner token. Works in full and node mode.
        #[arg(long, conflicts_with_all = ["rotate", "select_endpoints"])]
        node: bool,
        /// How long the node link stays valid: `30m`, `24h`, `7d`, or
        /// seconds (5 minutes to 7 days; default 24h).
        #[arg(long, value_name = "DURATION", requires = "node", value_parser = parse_invite_expiry)]
        expires: Option<u64>,
        /// A label for the node invite, shown in this machine's settings.
        #[arg(long, value_name = "TEXT", requires = "node")]
        label: Option<String>,
    },
    /// Daemon-backed git credential helper (monorepo#884): speaks the
    /// git-credential protocol on stdin/stdout and answers `get` for HTTPS
    /// github.com from the running daemon over UDS (`system.gitCredential`).
    /// Silent (exit 0, no output) on `store`/`erase`, other hosts, a
    /// stopped daemon, or when no credential is available, so git falls
    /// through to its remaining helpers. Wired up via git config as e.g.
    /// `credential.https://github.com.helper=!intentd git-credential`.
    #[command(hide = true)]
    GitCredential {
        /// The git-credential operation: `get`, `store`, or `erase`.
        operation: String,
        /// On a machine serving remote agents (nodeProtocol 15): answer
        /// `get` for HTTPS github.com with the backend's live token from
        /// the machine's intentd at `--socket`, else `$GH_TOKEN`.
        #[arg(long, requires = "socket")]
        node: bool,
        /// The machine's per-backend helper socket, with `--node`.
        #[arg(long, value_name = "PATH")]
        socket: Option<std::path::PathBuf>,
        /// With `--node` (nodeProtocol 24): the GitLab instance root this
        /// helper was configured for; the machine answers only while it
        /// holds the token for exactly that root.
        #[arg(long, value_name = "ROOT", requires = "node")]
        gitlab_root: Option<String>,
    },
    /// WSAPI-1 spike: evaluate an `(async () => { <code> })()` snippet in an
    /// isolated QuickJS context with a wall-clock timeout, and print the
    /// JSON-serialized result. Present only when built with `--features js-engine`.
    #[cfg(feature = "js-engine")]
    #[command(hide = true)]
    JsEval {
        /// JavaScript source; the body of an implicit `async () => { … }`.
        code: String,
        /// Wall-clock budget in milliseconds (default 30000, matching the FE tool).
        #[arg(long, default_value_t = 30_000)]
        timeout_ms: u64,
    },
}

fn main() -> ExitCode {
    intent_transport::init_build_commit(option_env!("INTENTD_EMBEDDED_BUILD_COMMIT"));
    // The PTY workload shim (#9809) runs before anything else: it joins a
    // leaf cgroup and execs the workload.
    if let Some(code) = intent_core::workload::dispatch_shim() {
        return code;
    }
    #[cfg(target_os = "linux")]
    if let Some(code) = intent_services::dispatch_diagnostic_owner() {
        return code;
    }
    #[cfg(unix)]
    if let Some(code) = git_remote_intent::dispatch_argv0() {
        return code;
    }
    // Freeze process restrictions before runtime/configuration consumers.
    // Ordinary settings cannot relax an opted-in private test profile.
    intent_core::process_policy::ProcessPolicy::current();
    // Capture-and-scrub the sitter's update-restart marker before the tokio
    // runtime starts (still single-threaded here, where `env::remove_var` is
    // sound): the daemon's environment is inherited by every subprocess it
    // spawns (agent tool shells, etc.), so a leaked marker would make a
    // nested `intentd serve` launched from such a subprocess falsely force
    // the resume sweep.
    UPDATE_RESTART.store(
        env_flag(UPDATE_RESTART_ENV),
        std::sync::atomic::Ordering::Relaxed,
    );
    std::env::remove_var(UPDATE_RESTART_ENV);
    // Same capture-and-scrub for the sitter's idle-restart handshake marker:
    // a leaked marker would make a nested daemon signal a non-sitter parent.
    SITTER_IDLE_RESTART.store(
        env_flag(SITTER_IDLE_RESTART_ENV),
        std::sync::atomic::Ordering::Relaxed,
    );
    std::env::remove_var(SITTER_IDLE_RESTART_ENV);
    // Strip macOS launchd's `XPC_FLAGS` while single-threaded so no daemon
    // subprocess (`npx`, provider CLIs, MCP servers, scripts, git/gh helpers)
    // inherits it and suffers `ENOTFOUND` DNS failures.
    std::env::remove_var(intent_acp::spawn::LAUNCHD_XPC_FLAGS_ENV);
    exact_update::capture_sitter_handshake();
    // Parse the CLI here too — before the tokio runtime — so `serve
    // --specialists-dir` can fold into INTENTD_SPECIALISTS_DIR while
    // `env::set_var` is still sound (the flag wins over an inherited env
    // value). The env var is the single seam `apply_startup_pins` and the
    // specialists service read.
    let cli = Cli::parse();
    if let Command::PluginExec { cwd, command } = &cli.command {
        return plugin_exec::run(cwd, command);
    }
    #[cfg(unix)]
    let cli = match cli.command {
        Command::EvidenceRun(args) => return command_evidence::run(args),
        Command::EvidenceResult(args) => return command_evidence::result(&args),
        Command::EvidenceStop(args) => return command_evidence::stop(&args),
        Command::EvidenceClean(args) => return command_evidence::clean(&args),
        Command::EvidenceWorker { directory } => return command_evidence::worker(&directory),
        command => Cli { command },
    };
    if let Command::Serve {
        specialists_dir: Some(dir),
        ..
    } = &cli.command
    {
        std::env::set_var("INTENTD_SPECIALISTS_DIR", dir);
    }
    // Postgres runs only in orchestrator mode. Decide the store before
    // anything writes to the data dir: tracing creates the log file, and
    // `serve` then takes the data-dir lock and the pidfile. Single-threaded
    // here, so the URL can leave the environment children inherit.
    let store_backend = match &cli.command {
        Command::Serve {
            node, orchestrator, ..
        } => match store_backend::choose_for_serve(mode_flag(*node, *orchestrator)) {
            Ok(backend) => Some(backend),
            Err(e) => {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
        },
        _ => None,
    };
    let serving = matches!(cli.command, Command::Serve { .. });
    let runtime = build_runtime();
    let result = runtime.block_on(async_main(cli, store_backend));
    if serving {
        shutdown::drop_runtime(runtime);
    } else {
        drop(runtime);
    }
    result
}

/// Stack size for the runtime's worker (and blocking) threads. Tokio's
/// default is the std thread default, 2 MiB. A debug build's nested `poll`
/// frames along the agent-turn / completion-delivery paths already sit
/// within a few hundred KB of that (`run_message_worker` alone is ~660 KB),
/// so the daemon reserves its worker stacks explicitly instead of aborting
/// with "has overflowed its stack" on the next few frames of growth. Thread
/// stacks are reserved virtual memory; only the pages a thread actually
/// touches are committed, so the larger reservation costs nothing at rest.
const WORKER_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;

/// The daemon's tokio runtime: multi-threaded, all drivers enabled, worker
/// stacks sized by [`WORKER_THREAD_STACK_BYTES`].
fn build_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(WORKER_THREAD_STACK_BYTES)
        .build()
        .expect("build tokio runtime")
}

async fn async_main(cli: Cli, store_backend: Option<store_backend::StoreBackend>) -> ExitCode {
    let command = cli.command;
    init_tracing(matches!(command, Command::Serve { .. }));
    install_panic_hook();
    // Rust starts with SIGPIPE ignored, so `println!` to a pipe whose reader
    // closed early (`intentd status | head`) gets EPIPE and panics — and the
    // panic hook logs an ERROR backtrace, making a routine shell pipeline
    // look like a daemon crash (monorepo#1827). Mark one-shot subcommands so
    // the panic hook turns that stdio broken-pipe panic into a quiet
    // SIGPIPE-style exit instead. SIGPIPE itself stays ignored process-wide:
    // socket writes (`call`/`status`/`stop`/`pair` RPC exchanges, the serving
    // daemon's clients, the MCP bridge) must keep surfacing EPIPE as plain
    // errors — e.g. `stop` falls back to SIGTERM/SIGKILL escalation when the
    // control RPC fails — rather than kill the process mid-write.
    if !matches!(command, Command::Serve { .. } | Command::McpBridge { .. }) {
        ONE_SHOT_CLI.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    // The composition root acts as the daemon: every service call made from
    // the main task (startup pins, resume, one-shot subcommands) is bound so
    // the capability gates never see an unbound request (fail-closed).
    intent_core::with_caller(intent_core::Caller::Daemon, async move {
        match command {
            #[cfg(unix)]
            Command::EvidenceRun(_)
            | Command::EvidenceResult(_)
            | Command::EvidenceStop(_)
            | Command::EvidenceClean(_)
            | Command::EvidenceWorker { .. } => {
                unreachable!("command evidence helpers run before the async runtime")
            }
            Command::Serve {
                mode,
                insecure,
                resume_all,
                // Folded into INTENTD_SPECIALISTS_DIR in `main()`, pre-runtime.
                specialists_dir: _,
                node,
                orchestrator,
            } => {
                // This measures the entire serve call, including startup and local
                // destruction on return; cleanup has its own shutdown-only timer.
                let serve = shutdown::Phase::start("serve_lifetime");
                let store_backend =
                    store_backend.expect("main chooses the store backend for every serve");
                match cmd_serve(
                    mode.as_deref(),
                    insecure,
                    resume_all,
                    mode_flag(node, orchestrator),
                    store_backend,
                )
                .await
                {
                    Ok(code) => {
                        serve.complete();
                        code
                    }
                    Err(e) => {
                        serve.failed();
                        eprintln!("error: {e}");
                        ExitCode::FAILURE
                    }
                }
            }
            Command::Call { method, params } => to_exit(cmd_call(&method, params.as_deref()).await),
            Command::Status => cmd_status().await,
            Command::Agents { json } => match resolve_config() {
                Ok(config) => agents_cmd::run(&config.socket_path, json).await,
                Err(e) => to_exit(Err(e)),
            },
            Command::Machines { action } => match resolve_config() {
                Ok(config) => machines_cmd::run(&config.socket_path, action).await,
                Err(e) => to_exit(Err(e)),
            },
            Command::Stop => cmd_stop().await,
            Command::Doctor { codex_models } => cmd_doctor(codex_models).await,
            Command::RepairIndexes { all } => db_repair::cmd_repair_indexes(all).await,
            Command::Settings { name, value, stdin } => {
                to_exit(cmd_settings(name.as_deref(), value.as_deref(), stdin).await)
            }
            Command::PluginExec { cwd, command } => plugin_exec::run(&cwd, &command),
            Command::McpBridge { connect } => {
                // The bridge reads stdin via `tokio::io::stdin()`, whose pending
                // blocking-pool read outlives `run_stdio_bridge`; returning
                // through the runtime drop would wait on it — i.e. until the
                // provider closes stdin — so an initial-connect give-up would
                // never actually exit (monorepo#908). Exit explicitly instead;
                // there is no bridge state to unwind and stdout is flushed per
                // line.
                match cmd_mcp_bridge(&connect).await {
                    Ok(()) => std::process::exit(0),
                    Err(e) => {
                        eprintln!("error: {e}");
                        std::process::exit(1);
                    }
                }
            }
            Command::Pair {
                png,
                svg,
                yes,
                select_endpoints,
                tunnel,
                rotate,
                host,
                node,
                expires,
                label,
            } => {
                if select_endpoints {
                    to_exit(cmd_pair_select_endpoints().await)
                } else if node {
                    to_exit(
                        cmd_pair_node(
                            png.as_deref(),
                            svg.as_deref(),
                            PairOptions {
                                yes,
                                tunnel,
                                rotate: false,
                            },
                            host.as_deref(),
                            NodeInviteOptions {
                                expires_in_secs: expires,
                                label,
                            },
                        )
                        .await,
                    )
                } else {
                    to_exit(
                        cmd_pair(
                            png.as_deref(),
                            svg.as_deref(),
                            PairOptions {
                                yes,
                                tunnel,
                                rotate,
                            },
                            host.as_deref(),
                        )
                        .await,
                    )
                }
            }
            Command::GitCredential {
                operation,
                node,
                socket,
                gitlab_root,
            } => match socket.filter(|_| node) {
                Some(socket) => {
                    git_credential::run_node(&operation, &socket, gitlab_root.as_deref()).await;
                    ExitCode::SUCCESS
                }
                None => cmd_git_credential(&operation).await,
            },
            #[cfg(feature = "js-engine")]
            Command::JsEval { code, timeout_ms } => to_exit(cmd_js_eval(&code, timeout_ms).await),
        }
    })
    .await
}

/// WSAPI-1 spike: run one JS snippet in a fresh QuickJS context, enforce a
/// wall-clock timeout, and print the resulting JSON to stdout. This is the
/// smoke test we point at from the PR write-up.
#[cfg(feature = "js-engine")]
async fn cmd_js_eval(code: &str, timeout_ms: u64) -> anyhow::Result<()> {
    let opts = intent_js::EvalOptions {
        timeout: Duration::from_millis(timeout_ms),
        ..intent_js::EvalOptions::default()
    };
    match intent_js::eval(code, &opts, None).await {
        Ok(v) => {
            println!("{}", serde_json::to_string(&v)?);
            Ok(())
        }
        Err(e) => Err(anyhow::Error::from(e)),
    }
}

/// True when a `pairing.getInfo` error frame means the TCP (WSS) listener is
/// not running — the one failure `intentd pair` can fix on the spot by
/// enabling `server.wsApi.enabled`. Prefers the machine-readable
/// `error.data.code == "listener-down"` discriminator (monorepo#1822); the
/// message-prose match stays as a fallback for older daemons that predate
/// the discriminator.
fn is_listener_down_error(error: &Value) -> bool {
    if error
        .pointer("/data/code")
        .and_then(Value::as_str)
        .is_some_and(|c| c == "listener-down")
    {
        return true;
    }
    error
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(|m| m.contains("TCP listener is not running"))
}

/// Extract the most useful human-readable text from a JSON-RPC error frame:
/// the router maps internal errors to a generic `message` ("Internal error")
/// and carries the friendly text in `data`, while transport-level errors put
/// it straight in `message`.
fn rpc_error_text(error: &Value) -> String {
    error
        .get("data")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| error.get("message").and_then(Value::as_str))
        .unwrap_or("unknown error")
        .to_string()
}

/// Ask the user on the terminal whether to enable external connections (the
/// WSS listener); default is yes (empty input). Returns an error when stdin is
/// not a TTY — an unattended run must pass `--yes` to opt in explicitly.
fn confirm_enable_wss() -> anyhow::Result<bool> {
    use std::io::{BufRead, IsTerminal, Write};
    if !std::io::stdin().is_terminal() {
        anyhow::bail!(
            "pairing lets other Intent apps — Intent on another computer or the \
             Intent mobile app — securely connect to this machine, but external \
             connections are currently disabled and this run cannot prompt \
             (stdin is not a terminal) — re-run with --yes to enable them \
             (persists server.wsApi.enabled = true), or enable them in config.toml"
        );
    }
    eprintln!(
        "Pairing lets other Intent apps — Intent on another computer or the \
         Intent mobile app — securely connect to this machine."
    );
    eprint!("External connections are currently disabled. Enable them now? [Y/n] ");
    std::io::stderr().flush()?;
    let mut line = String::new();
    // EOF (0 bytes read, e.g. Ctrl-D before any input) is not a response —
    // only an actual empty *line* (plain Enter) means the default yes.
    if std::io::stdin().lock().read_line(&mut line)? == 0 {
        return Ok(false);
    }
    let answer = line.trim().to_ascii_lowercase();
    Ok(answer.is_empty() || answer == "y" || answer == "yes")
}

/// The `settings.update` value for a bind-address selection: the single IP
/// as a plain string, several as a string array — matching the
/// string-or-array `server.bindAddress` shape (monorepo#3314). Pure so the
/// persisted shape is unit-testable.
fn bind_addresses_value(addrs: &[std::net::IpAddr]) -> serde_json::Value {
    if addrs.len() == 1 {
        json!(addrs[0].to_string())
    } else {
        json!(addrs
            .iter()
            .map(std::net::IpAddr::to_string)
            .collect::<Vec<_>>())
    }
}

/// Enable external connections via `settings.update` over UDS: persists
/// `server.wsApi.enabled = true` to config.toml and starts the WSS listener
/// through the server-control hooks — the same path the FE settings UI uses.
/// `extra_changes` carries the interactive picker's settings writes
/// (`server.bindAddress`, `server.tunnel.enabled`, `server.tunnel.only` — see
/// [`listen_selection_changes`]), persisted in the SAME batch; the hook
/// ordering applies value keys before the enable, so the listener starts on
/// the chosen address(es). Empty (unattended `--yes` / unchanged selection)
/// leaves the persisted values untouched.
async fn enable_wss_listener(
    socket: &Path,
    extra_changes: &[serde_json::Value],
) -> anyhow::Result<()> {
    let mut changes = extra_changes.to_vec();
    changes.push(json!({ "path": "server.wsApi.enabled", "value": true }));
    let response = rpc_call(socket, "settings.update", json!({ "changes": changes })).await?;
    if let Some(error) = response.get("error") {
        anyhow::bail!(
            "cannot enable external connections: {}",
            rpc_error_text(error)
        );
    }
    // Name the address(es) the listener now binds so an unattended run still
    // reports the effective posture (default: loopback) and how to widen it.
    // The list form (monorepo#3314) is reported in full, comma-separated.
    let batch_bind = extra_changes
        .iter()
        .find(|c| c["path"] == "server.bindAddress")
        .and_then(|c| bind_value_display(&c["value"]));
    let effective = match batch_bind {
        Some(display) => display,
        None => current_bind_addresses_display(socket)
            .await
            .unwrap_or_else(|| "127.0.0.1".to_string()),
    };
    eprintln!(
        "External connections enabled — other Intent apps can now pair with this \
         machine (server.wsApi.enabled = true persisted to config.toml; listening \
         on {effective} — change it via server.bindAddress in config.toml or the \
         settings UI)."
    );
    if extra_changes
        .iter()
        .any(|c| c["path"] == "server.tunnel.enabled" && c["value"] == json!(true))
    {
        eprintln!(
            "Tailcat tunnel enabled (server.tunnel.enabled = true) — the tc address \
             appears in pairing output once the tunnel is up."
        );
    }
    Ok(())
}

/// Display form of a `server.bindAddress` settings value: a string as-is,
/// the list form (monorepo#3314) joined with ", ". `None` for other shapes.
fn bind_value_display(value: &serde_json::Value) -> Option<String> {
    if let Some(raw) = value.as_str() {
        return Some(raw.to_string());
    }
    let entries: Vec<&str> = value
        .as_array()?
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    if entries.is_empty() {
        return None;
    }
    Some(entries.join(", "))
}

/// Read the raw effective `server.bindAddress` value over UDS; `None` when
/// the RPC fails (callers fall back to loopback).
async fn current_bind_address_value(socket: &Path) -> Option<serde_json::Value> {
    let response = rpc_call(
        socket,
        "settings.get",
        json!({ "path": "server.bindAddress" }),
    )
    .await
    .ok()?;
    let value = response["result"]["value"].clone();
    (!value.is_null()).then_some(value)
}

/// The effective `server.bindAddress` as a parsed address set: a string
/// value yields one entry, the list form (monorepo#3314) all of them, in
/// stored order. Entries are canonicalized (v4-mapped IPv6 → IPv4) to match
/// the daemon-side `BindAddress::resolve`, so a persisted `::ffff:x.y.z.w`
/// compares equal to its enumerated IPv4 twin instead of showing up as a
/// duplicate picker entry. Empty when the RPC fails or nothing parses
/// (callers treat that as "default: loopback").
async fn current_bind_addresses(socket: &Path) -> Vec<std::net::IpAddr> {
    let Some(value) = current_bind_address_value(socket).await else {
        return Vec::new();
    };
    let raw_entries: Vec<&str> = match &value {
        serde_json::Value::String(raw) => vec![raw.as_str()],
        serde_json::Value::Array(entries) => entries.iter().filter_map(|v| v.as_str()).collect(),
        _ => Vec::new(),
    };
    raw_entries
        .iter()
        .filter_map(|raw| raw.parse::<std::net::IpAddr>().ok())
        .map(|addr| addr.to_canonical())
        .collect()
}

/// Display form of the effective `server.bindAddress` for user-facing
/// output: a single IP as-is, the list form (monorepo#3314) joined with
/// ", " so every bound address is reported, not just the first.
async fn current_bind_addresses_display(socket: &Path) -> Option<String> {
    let value = current_bind_address_value(socket).await?;
    if let Some(raw) = value.as_str() {
        return Some(raw.to_string());
    }
    let entries: Vec<&str> = value
        .as_array()?
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    if entries.is_empty() {
        return None;
    }
    Some(entries.join(", "))
}

/// One selectable entry in the `intentd pair` bind-address picker.
struct BindChoice {
    label: String,
    addr: std::net::IpAddr,
}

/// The loopback guarantee: the WSS listener always binds `127.0.0.1` in
/// addition to the configured `server.bindAddress` set — local clients and
/// the tailcat sidecar (which forwards tunnel traffic to `127.0.0.1`) must
/// reach the daemon no matter which endpoints were selected. Appends the
/// IPv4 loopback unless the set already carries it or an unspecified
/// address (`0.0.0.0` / `::` — the `::` listener is bound dual-stack, so it
/// covers `127.0.0.1` too). Applied at listener composition time only (boot
/// and `start_ws_listener`); the persisted setting is left untouched. Pure
/// so the matrix is unit-testable.
fn ensure_loopback_bind(addrs: &mut Vec<std::net::IpAddr>) {
    let loopback = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
    if !addrs.iter().any(|a| a.is_unspecified() || *a == loopback) {
        addrs.push(loopback);
    }
}

/// Build the picker entries from the enumerated `(interface, IPv4)` pairs:
/// the non-loopback addresses (per
/// [`intent_transport::collect_bind_interfaces`]), then an explicit
/// all-interfaces `0.0.0.0` entry carrying its exposure warning. Loopback is
/// NOT offered: the daemon binds `127.0.0.1` unconditionally
/// ([`ensure_loopback_bind`]), so the picker chooses only the ADDITIONAL
/// endpoints — and with nothing pre-checked for an empty/loopback-only
/// persisted set ([`listen_default_indices`]), the default is never the
/// wide bind. Pure over its input so the list shape is unit-testable.
fn build_bind_choices(interfaces: &[(String, std::net::Ipv4Addr)]) -> Vec<BindChoice> {
    let mut choices: Vec<BindChoice> = interfaces
        .iter()
        .filter(|(_, ip)| !ip.is_loopback())
        .map(|(name, ip)| BindChoice {
            label: format!("{ip} ({name})"),
            addr: std::net::IpAddr::V4(*ip),
        })
        .collect();
    choices.push(BindChoice {
        label: "0.0.0.0 — ALL interfaces; exposed to every network this machine is on, \
                including the internet"
            .to_string(),
        addr: std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
    });
    choices
}

/// Insert persisted `server.bindAddress` entries that match no enumerated
/// choice (e.g. a tailnet IP whose interface was not discovered, or an IPv6
/// address) ahead of the all-interfaces entry, labeled as currently
/// configured — so the multi-select can always pre-check the persisted set
/// faithfully. Exactly `127.0.0.1` is skipped: that is the one address the
/// daemon binds unconditionally ([`ensure_loopback_bind`]), so an explicit
/// selection persisted by older versions never resurrects its row. Other
/// loopback addresses (`::1`, `127.0.0.2`) are NOT covered by the guarantee
/// and keep their currently-configured rows — dropping them from the picker
/// would make Enter rewrite the setting and silently remove their
/// listeners. Pure so the merged list shape is unit-testable.
fn merge_current_into_bind_choices(
    mut choices: Vec<BindChoice>,
    current: &[std::net::IpAddr],
) -> Vec<BindChoice> {
    let unconditional = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
    for addr in current {
        if *addr == unconditional || choices.iter().any(|c| c.addr == *addr) {
            continue;
        }
        // Keep the exclusive all-interfaces entry last.
        let insert_at = choices
            .iter()
            .position(|c| c.addr.is_unspecified())
            .unwrap_or(choices.len());
        choices.insert(
            insert_at,
            BindChoice {
                label: format!("{addr} (currently configured)"),
                addr: *addr,
            },
        );
    }
    choices
}

/// Parse one line of multi-select picker input into 0-based choice indices:
/// empty (plain Enter) keeps `default_set`; `none` (case-insensitive, alone)
/// is the explicit empty selection — no additional endpoints, loopback-only
/// bind; otherwise 1-based numbers separated by commas and/or whitespace,
/// deduplicated in input order. `Err` carries the re-prompt message (bad
/// token / out of range / empty selection).
fn parse_bind_multi_selection(
    input: &str,
    count: usize,
    default_set: &[usize],
) -> Result<Vec<usize>, String> {
    let t = input.trim();
    if t.is_empty() {
        return Ok(default_set.to_vec());
    }
    if t.eq_ignore_ascii_case("none") {
        return Ok(Vec::new());
    }
    let mut indices = Vec::new();
    for token in t.split(|c: char| c == ',' || c.is_whitespace()) {
        if token.is_empty() {
            continue;
        }
        match token.parse::<usize>() {
            Ok(n) if (1..=count).contains(&n) => {
                if !indices.contains(&(n - 1)) {
                    indices.push(n - 1);
                }
            }
            _ => {
                return Err(format!(
                    "enter numbers between 1 and {count}, separated by commas, \
                     or 'none' (got {token:?})"
                ))
            }
        }
    }
    if indices.is_empty() {
        return Err("select at least one number, or 'none' for loopback only".to_string());
    }
    Ok(indices)
}

/// Map selected picker indices to their addresses, enforcing the exclusive
/// all-interfaces semantics: an unspecified address (`0.0.0.0`) cannot be
/// combined with specific IPs — matching the `server.bindAddress` validation
/// (monorepo#3314). `Err` carries the re-prompt message.
fn resolve_bind_selection(
    choices: &[BindChoice],
    indices: &[usize],
) -> Result<Vec<std::net::IpAddr>, String> {
    let addrs: Vec<std::net::IpAddr> = indices.iter().map(|&i| choices[i].addr).collect();
    if addrs.len() > 1 {
        if let Some(wide) = addrs.iter().find(|a| a.is_unspecified()) {
            return Err(format!(
                "{wide} (all interfaces) already covers every address — select it alone"
            ));
        }
    }
    Ok(addrs)
}

/// Order-insensitive equality of two address sets (both deduplicated by
/// construction: picker selections are deduped, persisted sets are validated
/// duplicate-free).
fn same_addr_set(a: &[std::net::IpAddr], b: &[std::net::IpAddr]) -> bool {
    a.len() == b.len() && a.iter().all(|addr| b.contains(addr))
}

/// The `intentd pair` prompts' result: the chosen bind address set plus
/// whether the tailcat tunnel was turned on.
struct ListenSelection {
    addresses: Vec<std::net::IpAddr>,
    tailcat: bool,
}

/// What the tailcat tunnel provides plus the upstream project URL, printed
/// above the tunnel question.
const TAILCAT_CHOICE_NOTE: &str =
    "Secure, encrypted traffic between your devices — https://github.com/tailscale/tailcat";

/// Parse a yes/no answer: empty (plain Enter) takes `default`; `y`/`yes`
/// and `n`/`no` in any case. `Err` carries the re-prompt message.
fn parse_yes_no(input: &str, default: bool) -> Result<bool, String> {
    match input.trim().to_ascii_lowercase().as_str() {
        "" => Ok(default),
        "y" | "yes" => Ok(true),
        "n" | "no" => Ok(false),
        other => Err(format!("answer y or n (got {other:?})")),
    }
}

/// Map the picker selection to the `settings.update` changes it implies,
/// diffed against the current state so unchanged values are not rewritten:
/// - the chosen addresses → `server.bindAddress` (a tailcat-only selection
///   pins loopback explicitly, so a later `server.tunnel.only = false` never
///   resurrects a stale wide bind); a persisted `127.0.0.1` — whose picker
///   row is gone (always bound) — is carried forward into any selection it
///   can legally join, so Enter on a mixed set never rewrites the setting;
/// - tailcat selected ⇔ `server.tunnel.enabled`;
/// - ONLY tailcat selected ⇔ `server.tunnel.only`.
///
/// Value keys precede `server.tunnel.enabled` so the daemon-side apply hooks
/// see them first; the caller ([`enable_wss_listener`]) appends
/// `server.wsApi.enabled` last. Pure so the mapping is unit-testable.
fn listen_selection_changes(
    selection: &ListenSelection,
    current_addrs: &[std::net::IpAddr],
    tunnel_enabled: bool,
    tunnel_only: bool,
) -> Vec<serde_json::Value> {
    let mut changes = Vec::new();
    let loopback = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
    let mut effective_addrs = selection.addresses.clone();
    // The picker no longer surfaces the unconditionally bound 127.0.0.1, so
    // a persisted entry (mixed sets like [127.0.0.1, lan] written by older
    // versions) is carried forward — otherwise Enter would diff non-empty,
    // rewrite the setting, and restart the listener. Skipped for the
    // exclusive all-interfaces selection, which cannot combine with specific
    // IPs (the server.bindAddress validation).
    if current_addrs.contains(&loopback)
        && !effective_addrs.contains(&loopback)
        && !effective_addrs.iter().any(std::net::IpAddr::is_unspecified)
    {
        effective_addrs.push(loopback);
    }
    // `none` / tunnel-only: no additional endpoints — pin loopback alone.
    if effective_addrs.is_empty() {
        effective_addrs.push(loopback);
    }
    if !same_addr_set(&effective_addrs, current_addrs) {
        changes.push(json!({
            "path": "server.bindAddress",
            "value": bind_addresses_value(&effective_addrs),
        }));
    }
    // With the loopback row gone, an empty-addresses + tailcat selection is
    // ambiguous: it is the tunnel-only posture, but ALSO the picker default
    // for a "127.0.0.1 bind + tunnel enabled" state (whose loopback address
    // pre-checks nothing). When the selection merely re-states the current
    // state — same effective addresses, same tunnel switch — keep the
    // current flag, so Enter never silently flips server.tunnel.only; an
    // actual change of addresses or tunnel still infers it.
    let unchanged =
        same_addr_set(&effective_addrs, current_addrs) && selection.tailcat == tunnel_enabled;
    let only_new = if unchanged {
        tunnel_only
    } else {
        selection.tailcat && selection.addresses.is_empty()
    };
    if only_new != tunnel_only {
        changes.push(json!({ "path": "server.tunnel.only", "value": only_new }));
    }
    if selection.tailcat != tunnel_enabled {
        changes.push(json!({ "path": "server.tunnel.enabled", "value": selection.tailcat }));
    }
    changes
}

/// Read a boolean setting's effective value over UDS, propagating RPC
/// failures so a failed read never masquerades as `false` — a wrong `false`
/// baseline would corrupt the picker's diff (e.g. a persisted
/// `server.tunnel.only = true` misread as `false` makes the CLI report state
/// changes the daemon never applies).
async fn current_bool_setting(socket: &Path, path: &str) -> anyhow::Result<bool> {
    let response = rpc_call(socket, "settings.get", json!({ "path": path })).await?;
    if let Some(error) = response.get("error") {
        anyhow::bail!("settings.get {path} failed: {}", rpc_error_text(error));
    }
    Ok(response["result"]["value"].as_bool().unwrap_or(false))
}

/// Default (pre-checked) address indices for [`prompt_listen_targets`]: the
/// `precheck` addresses in display order. With the tunnel kept on in
/// tunnel-only mode nothing is pre-checked — the loopback bind is that
/// posture, and pre-checking a saved (ignored) address would make Enter
/// ("keep current selection") write `server.tunnel.only = false` and restart
/// the listener. A persisted `127.0.0.1` matches no choice (its row is gone —
/// always bound), so an empty or `127.0.0.1`-only set pre-checks nothing and
/// Enter round-trips to the unchanged loopback bind; other persisted loopback
/// addresses (`::1`) keep merged rows and pre-check normally. Pure so the
/// round-trip is unit-testable.
fn listen_default_indices(
    choices: &[BindChoice],
    precheck: &[std::net::IpAddr],
    tunnel_only: bool,
) -> Vec<usize> {
    if tunnel_only {
        return Vec::new();
    }
    (0..choices.len())
        .filter(|&i| precheck.contains(&choices[i].addr))
        .collect()
}

/// Ask whether to turn the tailcat tunnel on, defaulting to `default`.
/// Reads one line from stdin (re-asking on an answer it cannot read), so a
/// piped run works without a TTY.
fn prompt_tunnel(default: bool) -> anyhow::Result<bool> {
    use std::io::{BufRead, Write};
    eprintln!(
        "The Tailcat tunnel gives this machine a stable tc… address that your other \
         devices reach from any network (server.tunnel.*)."
    );
    eprintln!("  {TAILCAT_CHOICE_NOTE}");
    let hint = if default { "Y/n" } else { "y/N" };
    loop {
        eprint!("Turn on the Tailcat tunnel? [{hint}] ");
        std::io::stderr().flush()?;
        let mut line = String::new();
        if std::io::stdin().lock().read_line(&mut line)? == 0 {
            anyhow::bail!("no tunnel choice made (EOF before an answer)");
        }
        match parse_yes_no(&line, default) {
            Ok(answer) => return Ok(answer),
            Err(msg) => eprintln!("{msg}"),
        }
    }
}

/// The interactive listen-target prompts: first whether to turn the tailcat
/// tunnel on ([`prompt_tunnel`], defaulting to `tunnel_default`), then a
/// multi-select of this machine's non-loopback interfaces plus the explicit
/// all-interfaces option (and any `precheck` address matching no enumerated
/// entry), pre-checked per [`listen_default_indices`]. Loopback is not
/// offered — it is always bound ([`ensure_loopback_bind`]) and the header
/// says so; `none` selects no additional endpoint (loopback-only bind), which
/// with the tunnel on turns on tunnel-only mode. An all-interfaces address
/// stays exclusive. Reads one line per prompt from stdin, so a piped run
/// works without a TTY.
fn prompt_listen_targets(
    precheck: &[std::net::IpAddr],
    tunnel_default: bool,
    tunnel_only: bool,
) -> anyhow::Result<ListenSelection> {
    use std::io::{BufRead, Write};
    let tailcat = prompt_tunnel(tunnel_default)?;
    let choices = merge_current_into_bind_choices(
        build_bind_choices(&intent_transport::collect_bind_interfaces()),
        precheck,
    );
    let count = choices.len();
    let default_set = listen_default_indices(&choices, precheck, tailcat && tunnel_only);
    eprintln!("Where should the daemon accept connections?");
    eprintln!(
        "Loopback (127.0.0.1) is always enabled — clients on this machine reach the \
         daemon regardless of this selection."
    );
    for (i, choice) in choices.iter().enumerate() {
        let mark = if default_set.contains(&i) { "x" } else { " " };
        eprintln!("  {}) [{mark}] {}", i + 1, choice.label);
    }
    let none_note = if tailcat {
        " (with the tunnel on, that accepts tunnel traffic only)"
    } else {
        ""
    };
    eprintln!(
        "Enter numbers separated by commas (e.g. 1,3), 'none' for loopback only{none_note}, \
         or press Enter to keep the pre-checked selection; an all-interfaces address \
         (0.0.0.0 / ::) must be selected alone."
    );
    let default_display = if default_set.is_empty() {
        "none".to_string()
    } else {
        default_set
            .iter()
            .map(|i| (i + 1).to_string())
            .collect::<Vec<_>>()
            .join(",")
    };
    loop {
        eprint!("Selection [{default_display}]: ");
        std::io::stderr().flush()?;
        let mut line = String::new();
        if std::io::stdin().lock().read_line(&mut line)? == 0 {
            anyhow::bail!("no listen target selected (EOF before a choice was made)");
        }
        let selection = parse_bind_multi_selection(&line, count, &default_set)
            .and_then(|indices| resolve_bind_selection(&choices, &indices));
        match selection {
            Ok(addresses) => return Ok(ListenSelection { addresses, tailcat }),
            Err(msg) => eprintln!("{msg}"),
        }
    }
}

/// Rotate the pairing bearer token via `server.rotateToken` over UDS — the
/// daemon-side path, so the daemon's in-process token cache and live WSS auth
/// layer pick up the new token immediately (a direct secrets-file write from
/// this process would leave the daemon serving the stale cached token until
/// its cache TTL expires). The daemon is the authority on whether rotation is
/// possible: this process's own `INTENTD_AUTH_TOKEN` is irrelevant (it may
/// differ from the daemon's environment). When the *daemon's* token is fixed
/// by `INTENTD_AUTH_TOKEN`, `server.rotateToken` rejects; that becomes a
/// stderr note and the fixed token is printed unchanged.
async fn rotate_pairing_token(socket: &Path) -> anyhow::Result<()> {
    let response = rpc_call(socket, "server.rotateToken", json!({})).await?;
    if let Some(error) = response.get("error") {
        let text = rpc_error_text(error);
        if text.contains("INTENTD_AUTH_TOKEN") {
            eprintln!(
                "note: the daemon's token is fixed by the INTENTD_AUTH_TOKEN env var and cannot be rotated"
            );
            return Ok(());
        }
        anyhow::bail!("cannot rotate the pairing token: {text}");
    }
    Ok(())
}

/// `intentd pair --select-endpoints`: re-run ONLY the listen-target
/// multi-select — pre-checked from the persisted `server.bindAddress` and
/// `server.tunnel.enabled` — and persist the changed values via
/// `settings.update`, without re-pairing (no token mint or rotation, no QR).
/// Also persists `server.wsApi.enabled = true` (idempotent when already
/// enabled; [`enable_wss_listener`] batch), so the listener (re-)binds onto
/// the chosen set immediately — an unchanged selection with the listener
/// already enabled writes nothing and says so, while an unchanged selection
/// with it disabled still enables (keeping the stored values untouched).
/// Requires a running daemon; reads the selection from stdin (one line), so
/// a piped run works without a TTY.
async fn cmd_pair_select_endpoints() -> anyhow::Result<()> {
    let config = resolve_config()?;
    // Fail early (daemon down / socket missing) before showing the picker.
    let response = rpc_call(&config.socket_path, "system.status", json!({})).await?;
    if let Some(error) = response.get("error") {
        anyhow::bail!("cannot reach the daemon: {}", rpc_error_text(error));
    }
    let listener_enabled =
        current_bool_setting(&config.socket_path, "server.wsApi.enabled").await?;
    let tunnel_enabled = current_bool_setting(&config.socket_path, "server.tunnel.enabled").await?;
    let tunnel_only = current_bool_setting(&config.socket_path, "server.tunnel.only").await?;
    let current = current_bind_addresses(&config.socket_path).await;
    let selection = prompt_listen_targets(&current, tunnel_enabled, tunnel_only)?;
    let changes = listen_selection_changes(&selection, &current, tunnel_enabled, tunnel_only);
    if changes.is_empty() && listener_enabled {
        eprintln!("Selection unchanged — settings not modified.");
        return Ok(());
    }
    enable_wss_listener(&config.socket_path, &changes).await?;
    Ok(())
}

/// Validate an `intentd pair --host` value: a bare IP literal (IPv6 without
/// brackets, as `pairing.getInfo` advertises it) or a DNS hostname (ASCII
/// letters, digits, `-`, dot-separated non-empty labels). Everything else is
/// rejected up front because it would build a payload clients cannot dial: a
/// comma splits the comma-separated `host=` list, and `host:port`, `[::1]`,
/// or a URL would be combined with the payload's own `port=`.
fn parse_pair_host(value: &str) -> Result<String, String> {
    if value.is_empty() {
        return Err("host must not be empty".to_string());
    }
    if value.parse::<std::net::IpAddr>().is_ok() {
        return Ok(value.to_string());
    }
    if value.contains(',') {
        return Err("host must be a single host (no commas)".to_string());
    }
    if value.chars().any(char::is_whitespace) {
        return Err("host must not contain whitespace".to_string());
    }
    let valid_hostname = value.trim_end_matches('.').split('.').all(|label| {
        !label.is_empty()
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    });
    if !valid_hostname {
        return Err(
            "host must be an IP address or a hostname, without a port, brackets, or scheme \
             (the port comes from the daemon)"
                .to_string(),
        );
    }
    Ok(value.to_string())
}

/// True for hosts only the pairing machine itself (or its local forwards,
/// e.g. Windows → WSL) can dial: `localhost` and loopback IP literals.
fn is_loopback_pair_host(host: &str) -> bool {
    host.trim_end_matches('.').eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// The pairing material `intentd pair` prints, from either source:
/// `pairing.getInfo` (daemon-advertised hosts) or `server.pairingInfo` plus
/// an operator-chosen `--host`.
struct PairingPayload {
    uri: String,
    token: String,
    fingerprint: String,
    tc_address: Option<String>,
    /// `Some((host, port))` only for `--host`, which prints them as their own
    /// lines for the desktop app's manual host/port/token form.
    host_port: Option<(String, u16)>,
}

/// The `intentd pair` switches shared by both payload sources.
#[derive(Clone, Copy)]
struct PairOptions {
    yes: bool,
    tunnel: bool,
    rotate: bool,
}

/// How long `intentd pair` waits for an enabled tunnel to report its `tc`
/// address (a daemon that just started brings the tunnel up in the
/// background).
const PAIR_TUNNEL_WAIT: Duration = Duration::from_secs(60);

/// Turn the tunnel on with the listener already up, in its own
/// `settings.update`, so a tunnel that cannot start is a warning: pairing
/// still goes ahead over the LAN hosts, if any.
async fn enable_tunnel_for_pairing(socket: &Path) -> anyhow::Result<()> {
    let changes = json!([{ "path": "server.tunnel.enabled", "value": true }]);
    let response = rpc_call(socket, "settings.update", json!({ "changes": changes })).await?;
    match response.get("error") {
        Some(error) => eprintln!(
            "note: could not turn the Tailcat tunnel on: {} — pairing continues without it",
            rpc_error_text(error)
        ),
        None => eprintln!("Tailcat tunnel enabled (server.tunnel.enabled = true)."),
    }
    Ok(())
}

/// Whether turning remote access on for pairing should also turn the tunnel
/// on (the default answer of the tunnel question, and what `--yes` does):
/// `--tunnel` always does — the installers pass it on a first install; so
/// does a listener bound to loopback only, which offers no route another
/// device could dial. A saved LAN bind keeps its saved tunnel choice, so a
/// re-install defaults to what was set on the machine before.
fn pair_wants_tunnel(tunnel_flag: bool, tunnel_enabled: bool, loopback_only: bool) -> bool {
    tunnel_enabled || tunnel_flag || loopback_only
}

/// Enable external connections for pairing when the listener is down.
/// `--yes` (or an unattended run) keeps the saved `server.bindAddress`
/// (default: loopback) and turns the tunnel on per [`pair_wants_tunnel`];
/// otherwise a consent prompt, then the tunnel question (defaulting the same
/// way) and the address picker pre-checked with the saved addresses.
async fn enable_listener_for_pairing(socket: &Path, opts: PairOptions) -> anyhow::Result<()> {
    let tunnel_enabled = current_bool_setting(socket, "server.tunnel.enabled").await?;
    let current = current_bind_addresses(socket).await;
    let loopback_only = current.iter().all(std::net::IpAddr::is_loopback);
    let wants_tunnel = pair_wants_tunnel(opts.tunnel, tunnel_enabled, loopback_only);
    if opts.yes {
        enable_wss_listener(socket, &[]).await?;
        if wants_tunnel && !tunnel_enabled {
            enable_tunnel_for_pairing(socket).await?;
        }
        return Ok(());
    }
    if !confirm_enable_wss()? {
        anyhow::bail!(
            "pairing requires external connections to be enabled — enable them \
             later with `intentd pair --yes` or via server.wsApi.enabled in \
             config.toml"
        );
    }
    // Pre-checked from the saved state; an unchanged selection writes
    // nothing so the stored shapes stay untouched.
    let tunnel_only = current_bool_setting(socket, "server.tunnel.only").await?;
    let selection = prompt_listen_targets(&current, wants_tunnel, tunnel_only)?;
    let changes = listen_selection_changes(&selection, &current, tunnel_enabled, tunnel_only);
    enable_wss_listener(socket, &changes).await
}

/// With the listener already up no picker runs, so turn the tunnel on
/// directly when [`pair_wants_tunnel`] says so: `--tunnel`, or — for an
/// unattended `--yes` — a loopback-only bind with no other route to pair
/// over. With the listener down the enable flow handles it.
async fn enable_requested_tunnel(socket: &Path, opts: PairOptions) -> anyhow::Result<()> {
    if !current_bool_setting(socket, "server.wsApi.enabled").await?
        || current_bool_setting(socket, "server.tunnel.enabled").await?
    {
        return Ok(());
    }
    let loopback_only = current_bind_addresses(socket)
        .await
        .iter()
        .all(std::net::IpAddr::is_loopback);
    if opts.tunnel || (opts.yes && loopback_only) {
        enable_tunnel_for_pairing(socket).await?;
    }
    Ok(())
}

/// Whether a pairing response already carries the tunnel route.
fn has_tunnel_route(response: &Value) -> bool {
    response
        .pointer("/result/tcAddress")
        .and_then(Value::as_str)
        .is_some_and(|tc| !tc.is_empty())
}

/// `--tunnel`, or a run that just turned the tunnel on: while the tunnel is
/// enabled but has not reported its `tc`
/// address yet, query `method` again (bounded by [`PAIR_TUNNEL_WAIT`]). A
/// fresh tunnel-only daemon answers "no dialable route" until then, so this
/// is what lets an unattended node install print a link. Returns the last
/// response; the caller reports any remaining error.
async fn await_tunnel_route(
    socket: &Path,
    method: &str,
    mut response: Value,
    listener_down: fn(&Value) -> bool,
) -> anyhow::Result<Value> {
    if has_tunnel_route(&response)
        || listener_down(&response)
        || !current_bool_setting(socket, "server.tunnel.enabled").await?
    {
        return Ok(response);
    }
    eprintln!("Waiting for the Tailcat tunnel to come up...");
    let deadline = tokio::time::Instant::now() + PAIR_TUNNEL_WAIT;
    while tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        response = rpc_call(socket, method, json!({})).await?;
        if has_tunnel_route(&response) || listener_down(&response) {
            return Ok(response);
        }
    }
    eprintln!(
        "note: the Tailcat tunnel is not up after {}s — the link has no tunnel route \
         (check it with `intentd status`).",
        PAIR_TUNNEL_WAIT.as_secs()
    );
    Ok(response)
}

/// The one fetch sequence both `intentd pair` sources share, so their
/// ordering cannot drift: query `method`; when `listener_down` says the WSS
/// listener is off, run the enable flow and query again; fail on an error
/// or a listener that is STILL down; only then rotate (so a failed enable
/// never invalidates existing clients' tokens) and re-query so the result
/// carries the new token. Returns the `result` object.
async fn fetch_pairing_result(
    socket: &Path,
    method: &str,
    opts: PairOptions,
    listener_down: fn(&Value) -> bool,
) -> anyhow::Result<Value> {
    if opts.tunnel || opts.yes {
        enable_requested_tunnel(socket, opts).await?;
    }
    let mut response = rpc_call(socket, method, json!({})).await?;
    if listener_down(&response) {
        enable_listener_for_pairing(socket, opts).await?;
        response = rpc_call(socket, method, json!({})).await?;
    }
    // Always: a saved tunnel may still be coming up after a restart (a
    // re-install pairs right after restarting the daemon); this returns at
    // once when the tunnel is off or its route is already there.
    response = await_tunnel_route(socket, method, response, listener_down).await?;
    if let Some(error) = response.get("error") {
        anyhow::bail!("{method} failed: {}", rpc_error_text(error));
    }
    if listener_down(&response) {
        anyhow::bail!("{method} failed: the external-connection listener is not running");
    }
    if opts.rotate {
        rotate_pairing_token(socket).await?;
        response = rpc_call(socket, method, json!({})).await?;
        if let Some(error) = response.get("error") {
            anyhow::bail!("{method} failed: {}", rpc_error_text(error));
        }
    }
    Ok(response["result"].clone())
}

/// A required string field of a pairing result, or a "malformed" error
/// naming the method.
fn pairing_str_field(result: &Value, method: &str, name: &str) -> anyhow::Result<String> {
    result[name]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("malformed {method} result: missing `{name}`"))
}

/// Default `intentd pair`: the daemon's `pairing.getInfo` payload, whose
/// hosts are the daemon-advertised dialable set (loopback never included).
async fn pairing_payload_from_get_info(
    socket: &Path,
    opts: PairOptions,
) -> anyhow::Result<PairingPayload> {
    const METHOD: &str = "pairing.getInfo";
    let result = fetch_pairing_result(socket, METHOD, opts, |response| {
        response.get("error").is_some_and(is_listener_down_error)
    })
    .await?;
    Ok(PairingPayload {
        uri: pairing_str_field(&result, METHOD, "uri")?,
        token: pairing_str_field(&result, METHOD, "token")?,
        fingerprint: pairing_str_field(&result, METHOD, "fingerprint")?,
        tc_address: result["tcAddress"].as_str().map(str::to_string),
        host_port: None,
    })
}

/// Whether the running daemon reports `daemonMode: "node"` in `host.status`
/// (for the `--host` link's `mode=node` hint). An older daemon or a failed
/// read counts as a full daemon: the hint is optional.
async fn daemon_reports_node_mode(socket: &Path) -> bool {
    rpc_call(socket, "host.status", json!({}))
        .await
        .is_ok_and(|response| response.pointer("/result/daemonMode") == Some(&json!("node")))
}

/// `intentd pair --host <HOST>` (intent-hq/intent#7243): pair through an
/// operator-chosen host instead of the daemon-advertised set, so a
/// loopback-only daemon reached through a local forward (the Windows app →
/// an intentd in WSL via `localhost`) can be paired. Reads
/// `server.pairingInfo` — local-only, the same token/fingerprint/port sources
/// as `pairing.getInfo`, but no dialable-route check — whose `port: null` is
/// the listener-down signal. The payload is built with the daemon's own
/// [`intent_transport::pairing::build_pairing_uri`].
async fn pairing_payload_for_host(
    socket: &Path,
    host: &str,
    opts: PairOptions,
) -> anyhow::Result<PairingPayload> {
    const METHOD: &str = "server.pairingInfo";
    let result = fetch_pairing_result(socket, METHOD, opts, |response| {
        response.get("error").is_none() && response["result"]["port"].is_null()
    })
    .await?;
    let port = result["port"]
        .as_u64()
        .and_then(|p| u16::try_from(p).ok())
        .ok_or_else(|| anyhow::anyhow!("malformed {METHOD} result: invalid `port`"))?;
    let token = pairing_str_field(&result, METHOD, "token")?;
    let fingerprint = pairing_str_field(&result, METHOD, "certFingerprint")?;
    let tc_address = result["tcAddress"].as_str().map(str::to_string);
    let uri = intent_transport::pairing::build_pairing_uri(
        &[host.to_string()],
        port,
        &fingerprint,
        &token,
        daemon_reports_node_mode(socket).await,
        tc_address.as_deref(),
    );
    Ok(PairingPayload {
        uri,
        token,
        fingerprint,
        tc_address,
        host_port: Some((host.to_string(), port)),
    })
}

/// Print the full pairing credentials (§5.2/§5.3): the pairing QR code, then
/// labeled URL / Token / Fingerprint lines, each with a one-line usage note,
/// and renders the `intent://pair?…` payload URI as a QR code in half-height
/// unicode blocks. Without `host` it queries `pairing.getInfo` over UDS, so
/// the hosts are the daemon-advertised dialable set; with `host` it reads
/// `server.pairingInfo` and builds the payload for that host
/// ([`pairing_payload_for_host`]), so a loopback-only daemon can be paired —
/// either way token/fingerprint/port come from the sources the daemon serves.
/// Both go through [`fetch_pairing_result`]: when external connections (the
/// WSS listener) are disabled, it offers to enable them (prompt, or
/// unattended via `yes`) through `settings.update` and retries the query —
/// the interactive path also asks WHERE to listen ([`prompt_listen_targets`]:
/// a multi-select over interfaces plus an exclusive all-interfaces 0.0.0.0
/// entry and the tailcat tunnel, persisted to `server.bindAddress` /
/// `server.tunnel.*` in the same batch), while `--yes`/unattended keeps the
/// persisted values (default: loopback, tunnel off). `rotate` mints a new
/// token via [`rotate_pairing_token`] — only AFTER the listener is confirmed
/// up, so a declined enable prompt (or a non-TTY run without `--yes`) never
/// invalidates existing clients' tokens while exiting without a usable
/// payload. The token is never logged via `tracing`; all credential lines go
/// to stdout.
async fn cmd_pair(
    png: Option<&Path>,
    svg: Option<&Path>,
    opts: PairOptions,
    host: Option<&str>,
) -> anyhow::Result<()> {
    let config = resolve_config()?;
    let payload = match host {
        None => pairing_payload_from_get_info(&config.socket_path, opts).await?,
        Some(host) => pairing_payload_for_host(&config.socket_path, host, opts).await?,
    };
    let PairingPayload {
        uri,
        token,
        fingerprint,
        tc_address,
        host_port,
    } = payload;

    let code = qrcode::QrCode::new(uri.as_bytes())
        .map_err(|e| anyhow::anyhow!("cannot encode pairing payload as a QR code: {e}"))?;
    let art = code
        .render::<qrcode::render::unicode::Dense1x2>()
        .quiet_zone(true)
        .build();
    println!("{art}");
    println!();
    match &host_port {
        // A loopback host is only dialable from this machine and its local
        // forwards (e.g. the Windows app → WSL), never from a phone.
        Some((host, _)) if is_loopback_pair_host(host) => println!(
            "  {host} only works for clients on this machine or reaching it through a \
             local forward (e.g. Windows → WSL) — not for the Intent iOS app."
        ),
        _ => println!("  Scan with the Intent iOS app to pair this device automatically."),
    }
    println!();
    println!("URL:         {uri}");
    println!("             Same payload as the QR code — paste it into a client that can't scan.");
    if let Some((host, port)) = &host_port {
        println!("Host:        {host}");
        println!("Port:        {port}");
        println!(
            "             Host and port to enter in the desktop app's remote-connection dialog."
        );
    }
    println!("Token:       {token}");
    println!("             Bearer token — enter it (with host + port) in the desktop app's remote-connection dialog.");
    println!("Fingerprint: {fingerprint}");
    println!("             TLS certificate fingerprint — confirm the client shows this exact value before trusting the connection.");
    if let Some(tc) = &tc_address {
        println!("Tunnel:      {tc}");
        println!("             Tailcat tunnel address — reachable from other networks; embedded in the QR payload as tc=.");
    }

    write_qr_exports(&code, png, svg)
}

/// Write `code` as a PNG and/or SVG with owner-only permissions.
fn write_qr_exports(
    code: &qrcode::QrCode,
    png: Option<&Path>,
    svg: Option<&Path>,
) -> anyhow::Result<()> {
    if let Some(path) = png {
        let img = code.render::<image::Luma<u8>>().build();
        // Always encode PNG regardless of the path's extension: extension-based
        // format inference would fail confusingly otherwise.
        let mut buf = std::io::Cursor::new(Vec::new());
        img.write_to(&mut buf, image::ImageFormat::Png)
            .map_err(|e| anyhow::anyhow!("cannot encode PNG: {e}"))?;
        write_secret_file(path, &buf.into_inner())
            .map_err(|e| anyhow::anyhow!("cannot write PNG to {}: {e}", path.display()))?;
        eprintln!("wrote {}", path.display());
    }
    if let Some(path) = svg {
        let doc = code.render::<qrcode::render::svg::Color>().build();
        write_secret_file(path, doc.as_bytes())
            .map_err(|e| anyhow::anyhow!("cannot write SVG to {}: {e}", path.display()))?;
        eprintln!("wrote {}", path.display());
    }
    Ok(())
}

/// `intentd pair --node` options for the invite itself.
struct NodeInviteOptions {
    expires_in_secs: Option<u64>,
    label: Option<String>,
}

/// Parse `--expires`: `<n>s`, `<n>m`, `<n>h`, `<n>d` or bare seconds, from
/// 5 minutes to 7 days.
fn parse_invite_expiry(value: &str) -> Result<u64, String> {
    use intent_core::node_invite::{MAX_EXPIRES_SECS, MIN_EXPIRES_SECS};
    let value = value.trim();
    let (digits, unit) = match value.char_indices().last() {
        Some((at, c)) if c.is_ascii_alphabetic() => (&value[..at], c),
        _ => (value, 's'),
    };
    let scale = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3_600,
        'd' => 86_400,
        _ => return Err("use a number with s, m, h or d, for example 24h".into()),
    };
    let secs = digits
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .ok_or_else(|| "use a number with s, m, h or d, for example 24h".to_owned())?;
    if !(MIN_EXPIRES_SECS..=MAX_EXPIRES_SECS).contains(&secs) {
        return Err("the expiry must be from 5m to 7d".into());
    }
    Ok(secs)
}

/// Print a node link (monorepo `docs/protocol/methods/nodes.md`, "Node
/// invites and claim"): turn external connections and the tunnel on as
/// [`cmd_pair`] does, then mint a node invite with `executor.invite.create`
/// over UDS and print its QR code and `intent://node` link. The owner token
/// is never printed.
async fn cmd_pair_node(
    png: Option<&Path>,
    svg: Option<&Path>,
    opts: PairOptions,
    host: Option<&str>,
    invite: NodeInviteOptions,
) -> anyhow::Result<()> {
    let config = resolve_config()?;
    // Only for its side effects: the listener (and tunnel) is on and has a
    // dialable route, or this fails with the same guidance as `pair`.
    let _ = match host {
        None => pairing_payload_from_get_info(&config.socket_path, opts).await?,
        Some(host) => pairing_payload_for_host(&config.socket_path, host, opts).await?,
    };
    let mut params = json!({});
    if let Some(host) = host {
        params["host"] = json!(host);
    }
    if let Some(secs) = invite.expires_in_secs {
        params["expiresInSecs"] = json!(secs);
    }
    if let Some(label) = &invite.label {
        params["label"] = json!(label);
    }
    let response = rpc_call(&config.socket_path, "executor.invite.create", params).await?;
    if let Some(error) = response.get("error") {
        let message = error["message"].as_str().unwrap_or("unknown error");
        anyhow::bail!("cannot create a node invite: {message}");
    }
    let result = &response["result"];
    let uri = result["uri"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("malformed executor.invite.create result: no `uri`"))?;
    let expires_at = result["invite"]["expiresAt"].as_str().unwrap_or("later");

    let code = qrcode::QrCode::new(uri.as_bytes())
        .map_err(|e| anyhow::anyhow!("cannot encode the node link as a QR code: {e}"))?;
    let art = code
        .render::<qrcode::render::unicode::Dense1x2>()
        .quiet_zone(true)
        .build();
    println!("{art}");
    println!();
    println!("  Open this link in Intent on the computer that should run agents here.");
    println!();
    println!("URL:         {uri}");
    println!("             Same link as the QR code — it lets one backend run agents on this machine, nothing else.");
    println!();
    println!(
        "This link works once and expires at {expires_at}. Run `intentd pair --node` to make another."
    );
    write_qr_exports(&code, png, svg)
}

/// Run the daemon-backed git credential helper (monorepo#884). ALWAYS exits 0:
/// git interprets a non-zero helper exit as a hard error and aborts the whole
/// credential search, whereas a silent zero-exit lets it fall through to the
/// remaining helpers/prompt rules. Even a config-resolution failure is silent.
async fn cmd_git_credential(operation: &str) -> ExitCode {
    if let Ok(config) = resolve_config() {
        let _ = git_credential::run(operation, &config.socket_path).await;
    }
    ExitCode::SUCCESS
}

/// Write an exported pairing image with owner-only permissions (0600 on unix,
/// owner-only DACL on Windows) via [`intent_core::write_private`]: the QR code
/// embeds the bearer token, so it deserves the same treatment as the secrets
/// file. The helper creates the file fresh (`create_new`) so the restrictive
/// permissions apply BEFORE the sensitive bytes are written — never exposed
/// under the umask. Any pre-existing file (or symlink) is removed first —
/// deliberately replacing a symlink with a regular file rather than writing
/// through it — so overwriting an existing export still works. Two deliberate
/// deltas from the old truncate flow: a planted symlink can no longer
/// redirect the token-bearing bytes, and removal needs parent-dir write
/// permission, so an existing writable file in a read-only directory now
/// fails instead of being truncated in place (fail-closed in exactly the
/// shared-directory case the hardening targets). The exported image stays
/// visible on Windows (no hidden attribute) — the user asked for it by path.
fn write_secret_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    intent_core::write_private(path, bytes)
}

async fn cmd_mcp_bridge(connect: &str) -> anyhow::Result<()> {
    intent_acp::run_stdio_bridge(connect)
        .await
        .map_err(|e| anyhow::anyhow!("mcp bridge: {e}"))
}

fn to_exit(result: anyhow::Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn init_tracing(serving: bool) {
    use std::io::IsTerminal;
    use tracing_subscriber::{
        fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer,
    };

    // Resolve the log file path: INTENTD_DATA_DIR/intentd.log
    let log_dir = match std::env::var_os("INTENTD_DATA_DIR") {
        Some(p) => std::path::PathBuf::from(p),
        None => {
            if let Some(proj) = directories::ProjectDirs::from("", "", "intentd") {
                proj.data_dir().to_path_buf()
            } else {
                // Fallback to current directory if platform dirs unavailable
                std::path::PathBuf::from(".")
            }
        }
    };

    // Create the data directory if it doesn't exist
    if let Err(e) = std::fs::create_dir_all(&log_dir) {
        eprintln!(
            "WARN: failed to create log directory {}: {e}",
            log_dir.display()
        );
    }

    // Set up file appender with rotation: keep ~5 files, rotate daily
    // Note: tracing-appender's max_log_files works with time-based rotation
    // (DAILY/HOURLY/etc), not size-based rotation. We use daily rotation
    // to prevent unbounded growth on long-running daemons.
    let file_appender = match tracing_appender::rolling::RollingFileAppender::builder()
        .rotation(tracing_appender::rolling::Rotation::DAILY)
        .max_log_files(5)
        .filename_prefix("intentd")
        .filename_suffix("log")
        .build(log_dir)
    {
        Ok(appender) => Some(appender),
        Err(e) => {
            eprintln!(
                "WARN: failed to create log file appender: {e}, continuing with stderr-only logging"
            );
            None
        }
    };

    // The env filter is applied per output layer (not globally) so the RPC
    // profiling layer below can always observe INFO-level `rpc_dispatch` spans
    // independently of `RUST_LOG` (e.g. `RUST_LOG=warn`). SQL statements are
    // counted zero-alloc via `intent-store`'s `sqlite3_trace_v2` hook, so
    // `sqlx::query` stays disabled unless explicitly requested in `RUST_LOG`.
    let output_filter =
        || EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    // Store::close is also used by offline CLI commands. Keep all lifecycle
    // timing output scoped to serve, independently of the user's RUST_LOG.
    // The WebSocket library's trace output prints node-link upgrade requests
    // with their lease token, so it never reaches an output.
    let timing_filter = || {
        tracing_subscriber::filter::filter_fn(move |meta| {
            (serving || !shutdown::is_timing_target(meta.target()))
                && !intent_transport::node_link::is_wire_trace(meta.target(), meta.level())
        })
    };

    // Set up dual output: stderr (for interactive use) and optionally file (for diagnostics)
    let mut stderr_layer = fmt::layer().with_writer(std::io::stderr);
    // Preserve fmt's NO_COLOR policy on terminals, but never emit ANSI to
    // redirected diagnostics (including ordinary SQLx warnings).
    if !std::io::stderr().is_terminal() {
        stderr_layer = stderr_layer.with_ansi(false);
    }
    let stderr_layer = stderr_layer
        .with_filter(output_filter())
        .with_filter(timing_filter());

    // Per-RPC statement-count / duration WARN profiling (expensive-RPC
    // guardrail); its warns flow through the output layers above.
    let profile_layer =
        rpc_profile::RpcProfileLayer::from_env().with_filter(rpc_profile::profile_filter());

    let subscriber = tracing_subscriber::registry()
        .with(profile_layer)
        .with(stderr_layer);

    if let Some(appender) = file_appender {
        let direct = shutdown::SharedAppender::new(appender);
        let (queued, guard) = tracing_appender::non_blocking(direct.clone());
        let file_layer = fmt::layer()
            .with_writer(shutdown::FileWriter { direct, queued })
            .with_ansi(false)
            .with_filter(output_filter())
            .with_filter(timing_filter());
        match subscriber.with(file_layer).try_init() {
            Ok(()) => {
                // Store the guard in a static to keep it alive for the process lifetime.
                // Dropping it would stop the background file writer thread.
                let _ = LOG_GUARD.set(guard);
            }
            Err(e) => eprintln!("WARN: failed to initialize tracing (already initialized?): {e}"),
        }
    } else {
        match subscriber.try_init() {
            Ok(()) => {}
            Err(e) => eprintln!("WARN: failed to initialize tracing (already initialized?): {e}"),
        }
    }
}

/// Set for every subcommand except `serve` and `mcp-bridge`: the panic hook
/// downgrades a stdio broken-pipe panic to a quiet exit for one-shot CLI
/// invocations only (monorepo#1827).
static ONE_SHOT_CLI: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Env var the sitter sets on the child when a respawn is update-triggered
/// (see `intentd_sitter::supervisor::UPDATE_RESTART_ENV`). Captured into
/// [`UPDATE_RESTART`] and scrubbed from the environment in `main()` so it
/// never leaks into subprocesses the daemon spawns.
const UPDATE_RESTART_ENV: &str = "INTENTD_UPDATE_RESTART";

/// Whether this start is an update-triggered respawn: the value of
/// [`UPDATE_RESTART_ENV`] captured in `main()` before the env var is
/// scrubbed. Read by `cmd_serve` for the startup resume decision.
static UPDATE_RESTART: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Env var the sitter sets on a supervised `serve` child to advertise the
/// idle-mode restart handshake (see
/// `intentd_sitter::supervisor::IDLE_RESTART_ENV`): the daemon may send the
/// sitter SIGUSR2 to stage an update, and receives SIGUSR2 back once a newer
/// version is staged. Captured into [`SITTER_IDLE_RESTART`] and scrubbed in
/// `main()` like [`UPDATE_RESTART_ENV`].
const SITTER_IDLE_RESTART_ENV: &str = "INTENTD_SITTER_IDLE_RESTART";

/// Whether the supervising sitter advertised the idle-mode restart handshake:
/// the value of [`SITTER_IDLE_RESTART_ENV`] captured in `main()`. Gates the
/// idle update requester and the SIGUSR2 exit-when-idle path — an older
/// sitter has no SIGUSR2 handler, and the default disposition would kill it.
static SITTER_IDLE_RESTART: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Exit code by which a supervised daemon asks the sitter to respawn it on
/// the staged version once idle (its answer to SIGUSR2). Mirrors
/// `intentd_sitter::supervisor::RESTART_FOR_UPDATE_EXIT_CODE`; keep both in
/// sync.
#[cfg(unix)]
const RESTART_FOR_UPDATE_EXIT_CODE: u8 = 75;

/// Cadence of the idle update requester tick.
#[cfg(unix)]
const IDLE_UPDATE_TICK: Duration = Duration::from_secs(30);

/// Cadence at which a pending staged restart re-checks for an idle daemon.
#[cfg(unix)]
const STAGED_RESTART_POLL: Duration = Duration::from_secs(1);

/// Upper bound on how long a pending staged restart waits for running
/// command-mode scripts (the 2026-10-19 burn-down lost 20–60 min Rust test
/// runs to idle-mode restarts that ignored them). Measured from the first
/// poll at which scripts alone hold the restart (no turn in flight), so time
/// spent waiting on turns never uses up the script budget; past it the
/// restart proceeds and stops the scripts, so a stuck script cannot pin an
/// old daemon forever. In-flight agent turns are still waited for without a
/// cap.
#[cfg(unix)]
const STAGED_RESTART_SCRIPT_WAIT_CAP: Duration = Duration::from_secs(90 * 60);

/// Probe for command-mode script run activity
/// (`Services::command_script_activity`); injected so the handshake state
/// stays testable without a script registry.
type CommandScriptsProbe = Arc<dyn Fn() -> intent_services::CommandScriptActivity + Send + Sync>;

/// Probe for provider background-worker activity
/// (`Services::background_worker_activity`); injected like
/// [`CommandScriptsProbe`].
#[cfg(unix)]
type BackgroundWorkersProbe =
    Arc<dyn Fn() -> intent_services::BackgroundWorkerActivity + Send + Sync>;

/// Probe for other backends' work on this machine
/// (`executor::ExecutorSlot::work`); injected like [`CommandScriptsProbe`].
#[cfg(unix)]
type RemoteWorkProbe = Arc<dyn Fn() -> executor::RemoteWork + Send + Sync>;

/// Exit status mirroring a default-disposition SIGPIPE death (128 + 13), the
/// code shells report for standard Unix tools whose output pipe closes early.
const SIGPIPE_EXIT_CODE: i32 = 141;

/// Install a panic hook that logs the panic message and backtrace to the
/// tracing log. This ensures panic details are written to the rotating log
/// file (`INTENTD_DATA_DIR/intentd.log`) for post-mortem diagnosis of unexpected
/// daemon deaths. Chains the default panic hook to preserve standard Rust
/// panic formatting (thread name, etc.). The process will panic/unwind/abort
/// according to Rust's standard behavior after both hooks run.
fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic_info| {
        let backtrace = std::backtrace::Backtrace::force_capture();

        let location = panic_info.location().map_or_else(
            || "unknown location".to_string(),
            |l| format!("{}:{}:{}", l.file(), l.line(), l.column()),
        );

        let message = if let Some(s) = panic_info.payload().downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = panic_info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "unknown panic payload".to_string()
        };

        // One-shot CLI subcommands piped into an early-closing consumer
        // (`intentd status | head`) panic inside `std::io::stdio::_print`
        // with EPIPE because Rust ignores SIGPIPE. Exit quietly like a
        // SIG_DFL SIGPIPE death instead of logging a scary ERROR backtrace
        // (monorepo#1827). Matches std's stable stdio panic message
        // ("failed printing to stdout/stderr: Broken pipe (os error 32)").
        // Never taken for `serve`/`mcp-bridge` (flag unset).
        if ONE_SHOT_CLI.load(std::sync::atomic::Ordering::Relaxed)
            && message.starts_with("failed printing to")
            && message.contains("Broken pipe")
        {
            std::process::exit(SIGPIPE_EXIT_CODE);
        }

        tracing::error!(
            location = %location,
            message = %message,
            backtrace = %backtrace,
            "PANIC: daemon panicked"
        );

        // Also write to stderr so it's visible in immediate context. Ignore
        // write errors: `eprintln!` panics on a closed stderr pipe, and a
        // panic inside the panic hook aborts the whole daemon
        // (intent-hq/intent#7119).
        {
            use std::io::Write as _;
            let mut stderr = std::io::stderr().lock();
            let _ = writeln!(stderr, "PANIC at {location}: {message}");
            let _ = writeln!(stderr, "Backtrace:\n{backtrace}");
        }

        // Chain the default hook to preserve standard Rust panic formatting
        default_hook(panic_info);
    }));
}

fn resolve_config() -> anyhow::Result<Config> {
    Config::resolve().map_err(|e| anyhow::anyhow!(e.to_string()))
}

/// Build-commit value for the serve startup banner (monorepo#3649): the
/// embedded commit when present, "unknown" for builds without one — the same
/// `Option` `system.info` maps into its `build_commit` field.
fn banner_build_commit(build_commit: Option<&str>) -> &str {
    build_commit.unwrap_or("unknown")
}

/// Runs the daemon to completion. `Ok` carries the process exit code:
/// success after a plain graceful shutdown, [`RESTART_FOR_UPDATE_EXIT_CODE`]
/// when the shutdown was the sitter's staged-update handshake firing once
/// idle.
async fn cmd_serve(
    mode: Option<&str>,
    insecure: bool,
    resume_all: bool,
    node: Option<intent_core::settings_file::DaemonMode>,
    store_backend: store_backend::StoreBackend,
) -> anyhow::Result<ExitCode> {
    // Build-identity banner on entering serve so every startup records
    // which build produced it (monorepo#3649). Same identity
    // values `system.info` and the hello handshake expose.
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        build_commit = banner_build_commit(intent_transport::build_commit()),
        protocol = intent_transport::PROTOCOL_VERSION,
        "intentd starting"
    );
    // Raise the soft descriptor limit before anything opens fds in earnest
    // (store pool, listeners, agent subprocesses): the macOS default soft limit
    // is 256, which the daemon exhausts under load (intent-hq/intent#4390).
    // Never fatal — a failed raise leaves the limit untouched and is logged.
    fd_limit::raise_at_startup();
    // Insecure dev mode: `--insecure` OR `INTENTD_INSECURE=1` disables TLS and
    // bearer-token enforcement on the TCP path (plain `ws://`), and skips cert
    // provisioning entirely. Dev-only; loudly warned at startup.
    let insecure = insecure || env_flag("INTENTD_INSECURE");
    if insecure && intent_core::process_policy::ProcessPolicy::current().private_test_profile() {
        anyhow::bail!("INTENTD_PRIVATE_TEST_PROFILE forbids --insecure / INTENTD_INSECURE");
    }
    // Resolve the optional locality override (§5.14): `--mode local|remote`
    // forces the value reported over `host.status` regardless of transport;
    // absent ⇒ infer from the transport (UDS local, TCP/WSS remote).
    let locality_override = parse_locality_mode(mode)?;
    let config = resolve_config()?;
    std::fs::create_dir_all(&config.data_dir)?;
    // CoW startup probe: probe the workspaces root once at daemon startup
    // so the result is cached for future cow_probe calls. This runs before the
    // store/services are initialized so the cache is ready when CoW workspace
    // checkouts need it. The probe result is also reported by `intentd doctor`.
    probe_cow_at_startup(&config);
    // Prewarm the login-shell PATH capture (`$SHELL -ilc`, ~5-10s cold: an
    // interactive-shell attempt plus a non-interactive fallback, each up to
    // 5s) off the async runtime so it races startup instead of blocking the
    // first `host.providerDiscovery` / `host.findBinary` / `host.toolAvailability`
    // RPC. `spawn_blocking` fires-and-forgets: the shared `OnceLock` behind it
    // (`intent_core::path_utils::login_shell_dirs`) makes the eventual
    // on-demand caller either reuse this warm result or, if it runs first,
    // perform the one real capture itself — either way the shell spawns at
    // most once per process.
    tokio::task::spawn_blocking(intent_core::prewarm_login_shell_path);
    // OS-level single-instance backstop (§5.6): hold an exclusive advisory lock
    // on `data_dir/intentd.lock` for the whole process. Acquired before the
    // socket/pidfile guard so the strongest, configuration-independent guard
    // fires first; released automatically when the held fd closes on drop.
    let datadir_lock = acquire_data_dir_lock(&config)?;
    // Single-instance guard (§5.6): refuse to start if a live daemon owns the
    // UDS or a live pid holds the pidfile; clean a stale socket/pidfile whose
    // owner is gone. The returned guard removes our pidfile on shutdown.
    let _pidfile = acquire_single_instance(&config, Some(&datadir_lock)).await?;
    // The store open. `main` chose Postgres only in orchestrator mode. When
    // the open is wired, `cmd_serve_owned` must run in that mode
    // (`PostgresBackend::mode`) rather than resolve `config.toml` again.
    let prepared = match store_backend {
        store_backend::StoreBackend::Sqlite => Store::prepare_for_daemon(&config.db_path)
            .map_err(|e| anyhow::anyhow!(e.to_string()))?,
        store_backend::StoreBackend::Postgres(postgres) => return Err(postgres.unavailable()),
    };
    let mut bootstrap = startup::Bootstrap::new(&config);
    // A frozen sitter can send a staged-update signal as soon as our protected
    // liveness endpoint appears. Reserve its receiver before exposing that
    // endpoint, retaining pending signals until normal startup completes.
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let kind = SignalKind::user_defined2();
        // Exercise the real registration error before protected startup endpoints exist.
        #[cfg(debug_assertions)]
        let kind = if std::env::var_os("INTENTD_TEST_STAGED_RESTART_SIGNAL_ERROR").is_some() {
            SignalKind::from_raw(-1)
        } else {
            kind
        };
        bootstrap.staged_restart_signal = Some(
            signal(kind)
                .map_err(|e| anyhow::anyhow!("failed to install the SIGUSR2 handler: {e}"))?,
        );
    }
    let dispatch = bootstrap.dispatch.clone();
    let cancellation = bootstrap.cancellation.clone();
    let result = {
        let serve = cmd_serve_owned(
            config,
            insecure,
            resume_all,
            node,
            locality_override,
            prepared,
            &mut bootstrap,
        );
        tokio::pin!(serve);
        tokio::select! {
            result = &mut serve => result,
            () = shutdown_signal() => {
                cancellation.request_stop();
                dispatch.status().fail();
                if cancellation.services_owned() {
                    // Retain initialization and every background owner until
                    // cooperative stop reaches the canonical teardown below.
                    serve.await
                } else {
                    // Preparation owns no service work. SQLite callbacks
                    // retain physical ownership until their work settles.
                    Ok(ExitCode::SUCCESS)
                }
            },
        }
    };
    bootstrap.stop().await;
    result
}

async fn cmd_serve_owned(
    config: Config,
    insecure: bool,
    resume_all: bool,
    mode_flag: Option<intent_core::settings_file::DaemonMode>,
    locality_override: Option<bool>,
    prepared: intent_store::PreparedDaemonStore,
    bootstrap: &mut startup::Bootstrap,
) -> anyhow::Result<ExitCode> {
    // Layered `config.toml` registry backing the TOML-backed `settings.*` keys
    // (defaults < file < startup pins). `Config::resolve()` above already
    // parsed the file strictly (malformed file → startup error), so a load
    // failure here is unexpected and equally fatal.
    let settings_registry = Arc::new(
        intent_services::SettingsRegistry::load(&config.config_path)
            .map_err(|e| anyhow::anyhow!(e.to_string()))?,
    );
    // Validate the test-only resume seam before any startup work: a typo must
    // fail loudly, not fall back to the display-dependent `auto` default.
    let resume_test_default = parse_resume_test_default(std::env::var_os(
        intent_core::settings_file::RESUME_ON_START_TEST_DEFAULT_ENV,
    ))?;
    let provider_discovery_prewarm_test_override = parse_provider_discovery_prewarm_test_override(
        std::env::var_os(intent_services::PROVIDER_DISCOVERY_PREWARM_TEST_ENV),
    )?;
    // Startup flag/env pins (§9.8 precedence: defaults < config.toml < pins):
    // pinned keys take the flag value, report origin `flag` on the wire,
    // reject `settings.update`, and ignore the file value on live-reload. An
    // invalid pin value (e.g. out-of-range INTENTD_TCP_PORT) refuses startup.
    apply_startup_pins(&settings_registry, insecure)?;
    // Snapshot of the effective boot settings for the boot-time reads below
    // (agents.maxConcurrent, server.wsApi.enabled).
    let boot_settings = settings_registry.snapshot();
    // Node mode is fixed for the process lifetime: `--node` or the persisted
    // `daemon.mode` read here, once (a later change applies at next start).
    let daemon_mode = resolve_daemon_mode(mode_flag, boot_settings.effective.daemon.mode);
    let node_mode = daemon_mode == intent_core::settings_file::DaemonMode::Node;
    let sandbox_idle_ttl =
        intent_core::sandbox_idle::enable_from_env().map_err(|error| anyhow::anyhow!(error))?;
    let orchestrator_mode = daemon_mode == intent_core::settings_file::DaemonMode::Orchestrator;
    if node_mode {
        tracing::info!(
            flag = mode_flag.is_some(),
            "node mode: orchestration off, serving the node-mode method list"
        );
    }
    let orchestrator_allow_head_execution = if orchestrator_mode {
        intent_core::parse_orchestrator_allow_head_execution(
            std::env::var(intent_core::ORCHESTRATOR_ALLOW_HEAD_EXECUTION_ENV)
                .ok()
                .as_deref(),
        )
        .map_err(anyhow::Error::msg)?
    } else {
        false
    };
    let egress_allowlist = if orchestrator_mode {
        intent_core::EgressAllowlist::parse(
            std::env::var(intent_core::EGRESS_ALLOWLIST_ENV)
                .ok()
                .as_deref(),
        )
        .map_err(anyhow::Error::msg)?
    } else {
        intent_core::EgressAllowlist::default()
    };
    let egress_policy = intent_core::EgressPolicy::for_daemon(
        intent_core::TenantKind::SelfHosted,
        orchestrator_mode,
        &egress_allowlist,
    );
    if orchestrator_mode {
        tracing::info!(
            flag = mode_flag.is_some(),
            allow_head_execution = orchestrator_allow_head_execution,
            egress_allowlist_entries = egress_allowlist.len(),
            "orchestrator mode: agents run only on other machines"
        );
    }
    // Prepare runtime control for the HTTPS+WSS listener (§5.12). Build the
    // construction args ALWAYS so settings can toggle the listener on/off at
    // runtime. Boot-time auto-start of the listener (see [`boot_ws_listener`]):
    // `--insecure` → the plain-ws TCP listener always starts (dev posture);
    // otherwise the WSS listener starts ONLY if the effective
    // server.wsApi.enabled is true (config.toml / persisted toggle state
    // honored across relaunches). Env (INTENTD_TCP_PORT) takes precedence
    // over persisted settings for the port.
    let mut ws_options = ws_options_from_env();
    ws_options.head_execution = intent_core::HeadExecutionPolicy::from_allowed(
        intent_core::HostIsolationPolicy::for_daemon_with_head_execution(
            intent_core::TenantKind::SelfHosted,
            orchestrator_mode,
            orchestrator_allow_head_execution,
        )
        .allow_head_execution,
    );
    ws_options.locality_override = locality_override;
    // Preserve the configured bind set. Invalid settings fail startup rather
    // than substituting a different endpoint for the protected bootstrap.
    ws_options.bind_addresses = boot_settings
        .effective
        .server
        .bind_address
        .resolve()
        .map_err(|e| anyhow::anyhow!("invalid server.bindAddress: {e}"))?;
    // Tunnel-only mode (server.tunnel.only): the listener accepts
    // tunnel-forwarded traffic only, so bind loopback regardless of
    // server.bindAddress. The runtime start path (`start_ws_listener`)
    // applies the same override from the persisted setting.
    if boot_settings.effective.server.tunnel.only {
        let loopback = vec![std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)];
        if ws_options.bind_addresses != loopback {
            tracing::info!(
                "server.tunnel.only=true: WSS listener binding loopback only \
                 (server.bindAddress ignored while tunnel-only is on)"
            );
            ws_options.bind_addresses = loopback;
        }
    }
    // The loopback guarantee ([`ensure_loopback_bind`]): 127.0.0.1 is always
    // bound alongside the configured set — local clients and the tailcat
    // sidecar must reach the daemon whatever endpoints were selected. The
    // runtime start path (`start_ws_listener`) applies the same guarantee.
    ensure_loopback_bind(&mut ws_options.bind_addresses);
    // Loud upgrade-path warning (monorepo#2900): the old config template wrote
    // an uncommented `bindAddress = "0.0.0.0"`, so existing installs carry a
    // file-origin wide bind that predates the loopback default. When that wide
    // bind will actually be served (listener enabled), say so prominently.
    // Fires only when the effective set contains an unspecified address —
    // which the settings validation constrains to being the sole entry.
    if ws_options
        .bind_addresses
        .iter()
        .any(std::net::IpAddr::is_unspecified)
        && boot_settings.effective.server.ws_api.enabled
        && !insecure
    {
        tracing::warn!(
            "server.bindAddress = \"{}\" exposes the WSS listener on EVERY interface, \
             including untrusted networks and possibly the internet. If this is not \
             intentional, set bindAddress = \"127.0.0.1\" under [server] in config.toml \
             (or re-run `intentd pair` and pick an interface)",
            boot_settings.effective.server.bind_address
        );
    }
    // Guest connection caps (`sharing.maxGuestConnections` /
    // `sharing.maxConnectionsPerGuest`, 0 = unlimited): ONE live cell built
    // here (like `rpc_limiter`) and carried by every listener the runtime
    // toggle builds later, so a toggle keeps the current values. The follower
    // task applies `settings.update` / config.toml live-reload changes to the
    // cell; they reach the next guest upgrade without a listener restart and
    // never evict an admitted connection.
    let guest_limits =
        intent_transport::SharedGuestLimits::new(intent_transport::GuestConnectionLimits {
            max_guest_connections: boot_settings.effective.sharing.max_guest_connections,
            max_connections_per_guest: boot_settings.effective.sharing.max_connections_per_guest,
        });
    let guest_limits_task = guest_limits.follow(settings_registry.clone());
    ws_options.guest_limits = guest_limits;

    // TLS + bearer auth: provision the cert (lazy; cert stays on disk) + build
    // the token store for auth layers (§5.2/§5.3). Always provision for runtime
    // toggle, even when the listener is not boot-started (it can be started
    // later via settings).
    let (tls_cert, token_store) = if insecure {
        tracing::warn!(
            "intentd INSECURE dev mode: TLS disabled, bearer-token auth disabled, plain ws:// on {}:{} — do NOT use outside local dev",
            ws_options
                .bind_addresses
                .iter()
                .map(std::string::ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
            ws_options.base_port
        );
        (None, None)
    } else {
        let tls =
            ensure_tls_certificate(&config.data_dir).map_err(|e| anyhow::anyhow!(e.to_string()))?;
        let async_token_store = Arc::new(AsyncTokenStore::new(resolve_token_store()));
        get_or_create_token(&async_token_store)
            .await
            .map_err(|e| anyhow::anyhow!(e.to_string()))?;
        (Some(tls), Some(async_token_store))
    };

    {
        let registry = settings_registry.clone();
        let path = config.config_path.clone();
        assert!(bootstrap.dispatch.set_policy_check(Arc::new(move || {
            startup::admission_unchanged(&registry, &path, insecure)
        })));
    }
    // Ownership, effective file settings, TLS and the normal owner token are
    // resolved before binding. No database-dependent principal can enter yet.
    let boot_listener = boot_ws_listener(insecure, boot_settings.effective.server.ws_api.enabled);
    // The executor link (`/node/*`) is served by every WSS listener this
    // daemon starts; the executor service behind it is installed once the
    // store is ready, and until then the link is refused as disabled.
    #[cfg(unix)]
    let executor_slot = Arc::new(executor::ExecutorSlot::default());
    #[cfg(unix)]
    let executor_links = intent_transport::node_link::ExecutorLinks::new(executor_slot.clone());
    let local = intent_transport::listener::StartupLocalListener::bind(&config.socket_path)?;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    bootstrap.stop_local = Some(stop);
    let dispatch = bootstrap.dispatch.clone();
    bootstrap.local = Some(intent_core::spawn_daemon(local.serve(dispatch, async {
        let _ = stopped.await;
    })));
    if boot_listener != BootWsListener::None {
        let snapshot = settings_registry.snapshot();
        let desired = resolve_ws_listener_port(
            std::env::var("INTENTD_TCP_PORT").ok().as_deref(),
            Some(snapshot.effective.server.ws_api.port),
            ws_options.base_port,
        );
        ws_options.base_port = desired;
        #[cfg_attr(
            not(unix),
            expect(unused_mut, reason = "the executor link is installed on Unix only")
        )]
        let mut server = WsApiServer::new_startup(
            bootstrap.dispatch.clone(),
            tls_cert.as_ref(),
            token_store.as_ref(),
            ws_options.clone(),
        )
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
        #[cfg(unix)]
        server.install_executor_links(executor_links.clone());
        bootstrap.ws = Some(server.clone());
        let assign = !insecure
            && desired != 0
            && snapshot.ws_api_port_policy() == intent_services::WsApiPortPolicy::Unassigned;
        let port = if assign {
            let registry = settings_registry.clone();
            server
                .start_with_port_assignment(move |port| {
                    registry
                        .persist_selected_ws_api_port(&snapshot, port)
                        .map_err(|e| std::io::Error::other(e.to_string()))
                })
                .await?
        } else {
            server.start().await?
        };
        bootstrap.port = Some(port);
        if boot_settings.effective.server.tunnel.enabled {
            let relay = boot_settings
                .effective
                .server
                .tunnel
                .derp_url
                .clone()
                .filter(|v| !v.is_empty());
            match bootstrap.tunnel.start(port, relay, &egress_policy).await {
                Ok(_) => tracing::info!("saved Tailcat route serving protected startup status"),
                Err(e) => {
                    tracing::warn!(error=%e,"Tailcat startup failed; configured route unavailable");
                }
            }
        }
    }
    #[cfg(all(unix, debug_assertions))]
    startup::preparing_test_gate().await?;
    let store = prepared
        .open_observed(Some(bootstrap.dispatch.status().clone()))
        .await
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    bootstrap.cancellation.own_services();
    bootstrap
        .dispatch
        .status()
        .finalizing(intent_core::startup::FinalizingStep::Services);
    // One-time auto_vacuum activation (monorepo#720 finding 1): a legacy
    // database created before the `auto_vacuum = INCREMENTAL` pragma stays in
    // NONE mode until a full VACUUM rebuilds the file, leaving the retention
    // loop's bounded incremental_vacuum a no-op. Run it now — before any
    // application listener serves — protected startup status remains available and no
    // transaction is open on the write connection (a VACUUM requirement).
    // Failure is non-fatal: the daemon runs degraded exactly as before
    // (freelist pages are simply never returned to the filesystem).
    match store.activate_incremental_vacuum().await {
        Ok(intent_store::AutoVacuumActivation::Activated {
            duration,
            pages_before,
            pages_after,
        }) => tracing::info!(
            duration_ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
            pages_before,
            pages_after,
            "auto_vacuum activated: one-time VACUUM converted the database to incremental mode"
        ),
        Ok(intent_store::AutoVacuumActivation::AlreadyIncremental) => {}
        Err(e) => tracing::warn!(
            error = %e,
            "auto_vacuum activation failed; continuing without incremental vacuum"
        ),
    }
    // Spawn the periodic WAL checkpoint task (every 60s) to prevent unbounded
    // WAL growth when continuous readers hold long-lived transactions. Aborted
    // during shutdown before Store::close().
    let checkpoint_handle = store.spawn_periodic_wal_checkpoint();
    // The event bus shares the store with the services surface so subscribers
    // see the same durable event log that future mutations will publish to.
    let bus = EventBus::new(store.clone());
    let workspace_setup_states = WorkspaceSetupStates::default();
    // Hold a store handle for the §10.2 retention sweep before the store is
    // moved into the services surface below.
    let retention_store = store.clone();
    // Hold a store handle for the §5.4 idempotency reaper (same lifecycle root
    // as the retention sweep) before the store is moved into the services below.
    let idempotency_store = store.clone();
    // Hold a store handle for the retired note paging cleanup (#7515).
    let note_paging_cleanup_store = store.clone();
    // Hold a store handle for the graceful close at shutdown.
    let shutdown_store = store.clone();
    // REV-1: build the shared first-client-sticky reverse-dispatch registry
    // BEFORE the services surface + listeners so both sides observe the same
    // live-client set. Every accepted UDS/WSS connection registers its
    // per-connection `ReverseChannel` here; agent-initiated `browser.exec`
    // routes through the same registry via `Services::with_reverse_dispatch`.
    let reverse_registry = Arc::new(PrimaryReverseRegistry::new());
    let mut startup_error =
        intent_services::run_boot_settings_migrations(&settings_registry, &store)
            .await
            .err()
            .map(|e| anyhow::anyhow!(e.to_string()));
    // Workload memory containment (#9809), before the first workload spawn:
    // agents, scripts, terminals and host.exec run in a memory-limited
    // cgroup, or with a raised oom_score_adj when no cgroup is usable.
    // Applies on restart, like `agents.maxConcurrent`.
    let containment = intent_core::workload::init(&intent_core::workload::ContainmentConfig {
        ceiling: intent_services::workload_memory_ceiling(&boot_settings.effective),
        instance_key: config.data_dir.display().to_string(),
    });
    match containment.mode {
        intent_core::workload::ContainmentMode::Cgroup => tracing::info!(
            memory_max_bytes = containment.memory_max_bytes,
            "workload memory containment on"
        ),
        mode => tracing::warn!(
            ?mode,
            reason = containment.reason.as_deref().unwrap_or(""),
            "workload memory containment unavailable"
        ),
    }
    // Resolve the concurrent agent cap: positive effective value → explicit
    // override; 0 (the schema default) → auto (RAM-based default_process_cap).
    // The setting applies on daemon restart (§9.8 agents.maxConcurrent).
    let process_cap = intent_app::agents::process_cap(&boot_settings.effective);
    // Install the daemon-wide ephemeral-adapter bound before anything can
    // spawn one. One-shot completions and model probes hold no agent slot, so
    // this — not `process_cap` — is what stops a quick-action fan-out from
    // running the host out of memory (monorepo#2062). Applies on restart, like
    // `agents.maxConcurrent`.
    let adapter_cap = max_concurrent_adapters(&boot_settings.effective);
    if !init_adapter_slots(adapter_cap) {
        tracing::warn!(
            limit = adapter_cap,
            "ephemeral adapter bound was already installed; keeping the existing one"
        );
    }
    // The services surface publishes CRUD change events onto the same bus that
    // transport subscriptions read, so a mutation on one connection streams to
    // subscribers on another (§10).
    let assets_root = config.data_dir.join("assets");

    // Suspend/wake detector (clock-skew): infers host sleep/resume with no OS
    // integration and exposes a shared tracker. Spawned in the common serve
    // path (covers UDS/WSS/insecure/headless); skipped entirely when
    // wakeResume.enabled is false. The tracker feeds two consumers: Task C
    // enrollment (injected into `Services` as the `SuspendOverlapQuery` below)
    // and the Task D wake-triggered resume orchestrator (subscribes to its
    // resume-event stream further down).
    let suspend_tracker: Option<Arc<suspend::SuspendTracker>> =
        config.wake_resume_enabled.then(|| {
            suspend::spawn_suspend_detector(Duration::from_secs(u64::from(
                config.wake_resume_threshold_seconds,
            )))
        });

    // One chief-cwd dir (`<data_dir>/chief-cwd`) is both the Assistant
    // workspace's `file.*` root and its provider children's spawn cwd.
    let chief_cwd_root = intent_core::chief_cwd_root(&config.data_dir);
    // Composition root: register the feature crates on the core services.
    let services = intent_app::compose(Services::new(store))
        .with_assets_root(assets_root)
        .with_chief_cwd_root(chief_cwd_root.clone())
        // Persist the per-provider models.list cache in the data dir (§5.30).
        .with_models_cache_dir(&config.data_dir.clone())
        // Named provider profile metadata lives next to config.toml (§5.54).
        .with_provider_profiles_dir(&config.data_dir)
        .with_apps_dir(&config.data_dir)
        // Script output logs, one file per run (`<data_dir>/script-output`).
        .with_script_output_dir(&config.data_dir)
        // Isolated orchestrators keep bundled skills under `<data_dir>/bundled-skills`
        // rather than `$HOME/.intent/bundled-skills` (ignored on desktop `HostLocal`).
        .with_bundled_skills_dir(config.data_dir.join("bundled-skills"))
        .with_event_bus(bus.clone())
        .with_workspace_setup_states(workspace_setup_states.clone())
        .with_reverse_dispatch(reverse_registry.clone())
        .with_settings_registry(settings_registry.clone())
        .with_hooks_max_per_agent(config.hooks_max_per_agent)
        .with_node_mode(node_mode)
        .with_orchestrator_mode(orchestrator_mode)
        .with_orchestrator_allow_head_execution(orchestrator_allow_head_execution)
        .with_egress_allowlist(egress_allowlist);
    if !services.host_isolation_policy().allow_head_execution {
        services.mcp_hub().refuse_stdio();
    }
    intent_services::skills::follow_settings(&settings_registry);
    // Terminal ids stay unique across restarts, so clients never graft an
    // earlier boot's output onto a new terminal that reuses its id.
    if let Err(err) = services.pty().persist_ids_in(&config.data_dir) {
        tracing::warn!(%err, "pty ids not persisted; a restart may reuse terminal ids");
    }
    // Remove secrets journaled by an interrupted profile create/delete.
    services.sweep_provider_profile_secrets().await;
    services.migrate_remote_choices().await;
    #[cfg(feature = "repository-test-fixtures")]
    let fixture_installed = match initialize_gitlab_test_transports(&services).await {
        Ok(installed) => installed,
        Err(error) => {
            startup_error.get_or_insert(error);
            false
        }
    };
    #[cfg(not(feature = "repository-test-fixtures"))]
    let fixture_installed = false;
    if !fixture_installed && startup_error.is_none() && !bootstrap.cancellation.stopping() {
        if let Err(error) = services.initialize_gitlab_repository_binding().await {
            tracing::debug!(%error, "repository GitLab binding remains unavailable at startup");
        }
    }
    // Inject the suspend-overlap query so Task C can recognize sleep-induced
    // turn failures and enroll them for wake-resume. Left unset when wakeResume
    // is disabled, keeping today's terminal behavior for transient disconnects.
    //
    // §13.1 E2E seam: `INTENTD_TEST_FORCE_SUSPEND_OVERLAP_SECS` swaps in a
    // `ForcedSuspendOverlap` query (any transient disconnect counts as
    // suspend-overlapping) so the WSS e2e can drive enrollment + the
    // self-heal resume deterministically without a real host sleep. The real
    // tracker still drives the wake orchestrator; it simply never records a
    // suspend, so the enrolled row recovers via the self-heal, not a broadcast.
    let suspend_overlap_query: Option<Arc<dyn intent_services::SuspendOverlapQuery>> =
        match std::env::var("INTENTD_TEST_FORCE_SUSPEND_OVERLAP_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|secs| *secs > 0 && config.wake_resume_enabled)
        {
            Some(secs) => Some(Arc::new(suspend::ForcedSuspendOverlap::new(
                Duration::from_secs(secs),
            ))),
            None => suspend_tracker
                .clone()
                .map(|t| t as Arc<dyn intent_services::SuspendOverlapQuery>),
        };
    let services = match suspend_overlap_query {
        Some(query) => services.with_suspend_tracker(query),
        None => services,
    };
    // The AgentManager multiplexes spawned agent processes over the ACP client
    // (§6.8). Its concrete EventSink bridges the client-served fs/permission
    // events (M3.5) onto the same bus, and `run_turn` drives the streaming
    // router (M3.4); a global process cap + LRU registry bound concurrency.
    // The default permission policy is the live `agents.permissionPolicy`
    // setting (default `allow`, parity with the TS acp-provider: the manager
    // tries `session/set_mode bypassPermissions` where advertised and then
    // auto-approves any prompt). `interactive` surfaces each prompt over
    // `agent.pendingPermissions` / `agent.respondPermission`; `auto` / `deny`
    // serve headless-with-guardrails deployments (§6.7/M3.5). A chat's
    // `agent.update { permissionPolicy }` overrides the default, and a set
    // `INTENTD_PERMISSION_POLICY` overrides the setting daemon-wide.
    let permission_policy = resolve_permission_policy();
    tracing::info!(?permission_policy, "agent permission policy env override");
    // Descendant-tree memory sample shared by `system.status` (intentd#1139) and
    // the optional aggregate spawn budget below (monorepo#2063). Constructed
    // here because the budget is installed on the registry right after the
    // manager exists, while the sampler task that fills it needs that manager.
    let child_usage = Arc::new(ChildTreeUsage::default());
    // Built and attached by the shared builder the orchestrator also uses
    // (`intent_app::agents`), so the `agent.*` RPC handlers drive the live
    // spawn/turn/MCP loop: logs, generated configs, temp folders and the
    // chief cwd under the data dir, each swept first.
    let manager = intent_app::agents::start_agent_manager(
        &services,
        &bus,
        intent_app::agents::AgentManagerSetup {
            data_dir: &config.data_dir,
            chief_cwd_root,
            process_cap,
            policy_override: permission_policy,
        },
    );
    manager.start_unsloth_idle_reaper();
    // Read-only tree probe for `agent.diagnostics` per-agent subtree memory
    // attribution (monorepo#2063 A2): installed unconditionally, unlike the
    // budget below, which only exists when the budget resolves positive.
    manager.set_tree_probe(child_usage.clone());
    // Aggregate child-tree memory budget (monorepo#2063): an absent key means
    // auto (resolves to the recommended budget derived from system RAM), an
    // explicit 0 means off, and a positive value is an explicit MB budget.
    // `process_cap` bounds agent *slots*, which is not a memory bound: a single
    // agent's subtree was measured from 436 MB idle to 9.6 GB running a test
    // suite. When installed, the budget reads the same descendant-tree sampler
    // `system.status` reports (intentd#1139) and gates new spawns only — see
    // [`ProcessRegistry::acquire`]. The RAM reading is the one the settings
    // catalog derives `agents.memoryBudgetMb`'s `max` / `defaultValue` from, so
    // what `settings.get` advertises as auto is what gets installed here.
    let total_memory_bytes = host_total_memory_bytes().unwrap_or(0);
    let recommended_bytes = recommended_memory_budget_bytes(total_memory_bytes);
    let budget_enabled = if let Some(budget_bytes) =
        agent_memory_budget_bytes(&boot_settings.effective, total_memory_bytes)
    {
        manager
            .registry()
            .set_memory_budget(budget_bytes, child_usage.clone());
        tracing::info!(
            budget_bytes,
            recommended_bytes,
            "aggregate agent memory budget enabled"
        );
        true
    } else {
        tracing::debug!("aggregate agent memory budget disabled (agents.memoryBudgetMb=0)");
        false
    };
    tracing::info!(
        process_cap = manager.registry().cap(),
        "agent manager ready"
    );
    // Wave B: unconditionally reset all is_active=1 rows (ACP sessions cannot
    // survive a daemon restart — they are process-local). Any is_active=1 flag
    // after boot is stale. This runs BEFORE heal_stale_agent_sessions so the
    // stale-status heal sees is_active=0 rows across the board.
    if startup_error.is_none() && !bootstrap.cancellation.stopping() {
        match services.store().reset_all_active_flags().await {
            Ok(0) => {}
            Ok(reset) => tracing::warn!(reset, "reset stale is_active=1 flags on startup"),
            Err(e) => tracing::warn!(error = %e, "is_active reset failed"),
        }
        // Heal stale in-flight conversations from any prior crash BEFORE the chat
        // subscription path can observe them (iter#1c). Sessions left in an
        // active status (`Active`/`Processing`/`Waiting`) without a live worker
        // would otherwise drive the FE's `isActiveAgentThread` selector and
        // surface a phantom "Thinking" indicator. Best-effort: a failure is
        // logged but never aborts startup.
        match services.heal_stale_agent_sessions().await {
            Ok(0) => {}
            Ok(healed) => {
                tracing::info!(healed, "healed stale in-flight agent sessions on startup");
            }
            Err(e) => tracing::warn!(error = %e, "stale agent session heal sweep failed"),
        }
        // Usage-stats activity counters (§5.36) start at this daemon's first
        // start: stamp the tracked-since date when absent. Best-effort.
        services.ensure_usage_activity_tracked_since().await;
    }

    // Exposed machines (daemon-to-daemon remote agents) are dialed on
    // demand; hand the feature the tailcat binary for their tailcat routes.
    // Node mode never starts a connector. Set before the pending-delete
    // sweep below, whose deletes send home and remote-agent final stops.
    services.configure_remote_machines(Some(tunnel::resolve_tailcat_bin()));
    // A regular daemon gives isolated agents their own checkout on this
    // computer through a local runner under its data dir (nodes.md "Local
    // runners"); an orchestrator runs nothing here and a node has no machines.
    if !services.node_mode() && !services.orchestrator_mode() {
        services.configure_local_runner(&config.data_dir);
    }
    // The hook that checks machines' git pushes into agent refs, installed
    // fresh under the data dir; without it every such push is refused.
    if let Err(error) = intent_git::node_git::configure_receive_hooks(&config.data_dir) {
        tracing::error!(%error, "remote machines: could not install the git receive hook; machine pushes will be refused");
    }
    // Finish workspace and agent deletes a previous run stopped part-way
    // (Postgres `delete_purge` records; none on SQLite) through the full
    // service delete, one at a time, BEFORE every restore below (queues,
    // stop redeliveries, resume candidates, completion watches, event
    // subscriptions, scripts, hooks, PR monitors): the restores then only
    // see finished deletes. Startup waits for it, however long the
    // remaining purge takes (progress is logged); this only happens after a
    // crash mid-delete. A failed delete keeps its record for the next start
    // and is restored like any live workspace; a daemon stop ends the sweep
    // between records. Daemon orchestration only (closed in node mode);
    // best-effort.
    if startup_error.is_none() && !bootstrap.cancellation.stopping() && !node_mode {
        if let Err(error) = services
            .finish_pending_deletes(|| bootstrap.cancellation.stopping())
            .await
        {
            tracing::warn!(%error, "pending delete sweep failed");
        }
        // Re-arm the delete grace deadlines a previous process stored
        // (Postgres only; SQLite drops pending deletes on restart by
        // design), so a delete still in its undo window commits once at its
        // deadline instead of being lost with that process's timer.
        match services.rearm_delete_graces().await {
            Ok(0) => {}
            Ok(count) => tracing::info!(count, "re-armed stored delete deadlines"),
            Err(error) => tracing::warn!(%error, "re-arming stored delete deadlines failed"),
        }
    }
    // Rehydrate persisted agent send queues (write-through `agent_queue`
    // table) into the in-memory map before any listener serves RPCs, so
    // messages queued at the previous shutdown survive the restart. This only
    // restores state — it never starts a turn; queued messages sit until an
    // explicit kick (resume, sendMessage, queueMessage, retry). Any recovery
    // error is fatal before listeners start: a new queue mutation must never
    // replace durable entries from an unreconciled, empty in-memory map.
    let rehydrated = if startup_error.is_none() && !bootstrap.cancellation.stopping() {
        match intent_app::agents::restore_startup_queues(&services).await {
            Ok(count) => count,
            Err(error) => {
                startup_error.get_or_insert(error.into());
                0
            }
        }
    } else {
        0
    };
    let startup_work =
        startup::WorkAdmission::new(startup_error.is_none(), bootstrap.cancellation.clone());
    // The daemon's own orchestration (agents, workspaces, hooks, scripts,
    // schedulers, PR monitors): closed in node mode, so none of it is
    // restored or started while the shutdown join graph stays the same.
    let orchestration = startup::WorkAdmission::new(
        startup_error.is_none() && !node_mode,
        bootstrap.cancellation.clone(),
    );
    if !startup_work.allowed() {
        bootstrap.dispatch.status().fail();
    }
    if rehydrated > 0 {
        tracing::info!(rehydrated, "rehydrated persisted agent queue messages");
    }
    // Rehydrate persisted zero-output stop-redelivery payloads (write-through
    // `agent_stop_redelivery` mirror, intent-hq/monorepo#1899) so a stop armed
    // before the restart still redelivers the stopped message on the next
    // turn. Restore-only, like the queue rehydration above: it never starts a
    // turn. Best-effort: a failure is logged but never aborts startup.
    if orchestration.allowed() {
        match manager.rehydrate_stop_redeliveries().await {
            Ok(0) => {}
            Ok(rehydrated) => tracing::info!(
                rehydrated,
                "rehydrated persisted stop-redelivery payloads on startup"
            ),
            Err(e) => tracing::warn!(error = %e, "stop-redelivery rehydration failed"),
        }
    }

    // Reserve the boot-time candidates before exposing any listener. Only the
    // bounded candidate read gates startup; per-agent service work runs below
    // in an owned background sweep. Reservations prevent a manual-dialog flash.
    // --resume-all and update-triggered restarts still override the setting.
    let (resume_setting, test_default_applied) = resolve_resume_setting(
        boot_settings.effective.agents.resume_interrupted_on_start,
        resume_test_default,
    );
    let has_display = detect_has_display();
    // Captured in `main()` before the env var was scrubbed from the
    // environment (so it never leaks into daemon-spawned subprocesses).
    let update_restart = UPDATE_RESTART.load(std::sync::atomic::Ordering::Relaxed);
    let resume_on_start =
        should_resume_on_start(resume_all, update_restart, resume_setting, has_display);
    tracing::info!(
        resume_all,
        update_restart,
        setting = resume_setting.as_str(),
        test_default_applied,
        has_display,
        resume = resume_on_start,
        "startup interrupted-agent resume decision"
    );
    #[cfg(unix)]
    if resume_on_start
        && orchestration.allowed()
        && std::env::var_os("INTENTD_TEST_STARTUP_RESUME_GATE").is_some()
    {
        services.hold_startup_resume_gate();
    }

    // Restore groups before watches, without reconciling or waking agents.
    // Live requests must see the complete registries as soon as listeners open;
    // `seed_startup_jobs_with_resume` seeds the `completion.group`,
    // `completion.child`, and `agent.resume` recovery jobs below.
    if orchestration.allowed() {
        let _ = services.prepare_startup_completion_recovery().await;
    }
    intent_app::tenant::restore_registries(&services, &orchestration).await;
    intent_app::tenant::seed_startup_jobs_with_resume(&services, &orchestration, resume_on_start)
        .await;
    let mut tenant_background = intent_app::tenant::start_background(
        &services,
        &config.data_dir,
        &startup_work,
        &orchestration,
    );
    // Background jobs (`intent_services::jobs`), the same as an orchestrator
    // tenant's shared jobs: the attachment idempotency-key sweep (7-day
    // retention, intent-hq/intent#4691; daily, the first 30 s after its job
    // row is first seeded) and the token-usage reconciliation scan
    // (§5.23/§19.1; every 300 s, the first 300 s after its job row is first
    // seeded). The rows keep their due times across restarts. The drain
    // (`close_admission`) cancels a run in flight (it records nothing and is
    // due again at its retry time) and the runner is joined before the loops
    // stop, long before the store closes. Node mode runs only the attachment
    // sweep.
    let job_runner = intent_app::tenant::JobRunnerSlot::new(
        intent_app::tenant::start_daemon_job_runner(
            &services,
            &startup_work,
            &orchestration,
            intent_services::retention::TenantSweepTiming::default(),
        ),
        &intent_services::jobs::JobLimits::default(),
    );
    // Idle agent reaping (§5.6/§6.7): periodically evict agents idle past the
    // configured TTL, killing each one's whole process group — and, when an
    // aggregate memory budget is installed (monorepo#2063), drain idle agents
    // largest-first while over budget without waiting for the TTL. Disabled
    // entirely when `agents.idleReapMinutes == 0` AND no budget is installed.
    let reap_task = if startup_work.allowed() {
        intent_app::agents::spawn_idle_reap_loop(
            manager.clone(),
            config.idle_reap_minutes,
            budget_enabled,
        )
    } else {
        None
    };
    // Event retention/compaction (§10.2 / finding F4): periodically delete
    // high-volume ephemeral events (`agent:stream:*`, `file:*`, `terminal:data`,
    // `host:exec:*`, `script:output`, plus the high-churn state-notification
    // families — see `Store::delete_ephemeral_events_before`) older than the
    // configured TTL, preserving lifecycle/tool/note/task events. The event
    // sweep is disabled when `events.streamRetentionHours == 0`, but the loop
    // still ticks so the tool-payload retention sweep (read live from
    // `agents.toolPayloadRetentionDays`) can run.
    let retention_task = startup_work.spawn(|| {
        spawn_stream_retention_loop(
            retention_store,
            config.stream_retention_hours,
            settings_registry.clone(),
        )
    });
    // Retired note paging cleanup (intent-hq/intent#7515): migration 0164
    // left the two large paging tables in place so startup stays fast; delete
    // them in short paced batches once the daemon is up, then drop them.
    // Resumes on the next start if interrupted. Aborted on clean shutdown.
    let note_paging_cleanup_task =
        startup_work.spawn(|| spawn_retired_note_paging_cleanup(note_paging_cleanup_store));
    // Idempotency-key reaper (§5.4): hourly sweep deleting dedupe rows older than
    // 24h so the `idempotency_key` table stays bounded. The same cadence prunes
    // per-agent stderr capture files older than 7 days (STAB-53); the first tick
    // fires immediately so both sweeps run on startup. Aborted on clean shutdown.
    let idempotency_reap_task = startup_work.spawn(|| {
        spawn_idempotency_reap_loop(
            idempotency_store,
            intent_core::agent_logs_root(&config.data_dir),
        )
    });
    // Repo cache upkeep: hourly, delete cached repos no live workspace uses
    // and re-clone + warm (`cacheWarmScript`) the rest every
    // `workspace.repoCacheRefreshHours`. Started here, never in the shared
    // tenant startup, so the orchestrator binary (and its stateless replicas)
    // never runs it; a finished no-op in orchestrator mode. Closed in node
    // mode. Aborted on clean shutdown.
    let repo_cache_upkeep_task = orchestration.spawn(|| {
        use intent_app::RuntimeServicesExt as _;
        services.spawn_repo_cache_upkeep_loop()
    });
    let storage_monitor_task = orchestration.spawn(|| services.spawn_storage_monitor_loop());
    // External MCP servers (§18.3): the health monitor (periodic ping +
    // auto-restart pushing `mcp.servers:status-changed`) starts immediately;
    // starting the enabled servers themselves is deferred to the background
    // init below because each handshake can take seconds. The hub is reaped on
    // shutdown so no orphan server processes remain (PTY-host reaping parity).
    let mcp_hub = services.mcp_hub();
    let mcp_monitor = orchestration.spawn(|| mcp_hub.spawn_health_monitor());

    // Build api Arc early so it can be cloned for runtime control (§5.12).
    // ServerControl is attached after DaemonControl is built via the OnceLock seam.
    let api_services = Arc::new(services.clone());
    if startup_work.allowed() {
        if let Err(error) = api_services.initialize_repository_wire().await {
            tracing::debug!(%error, "native repository context remains unavailable at startup");
        }
    }

    let api: Arc<dyn WorkspaceApi> = api_services;
    // Bridge `file:*` → debounced `changes:git-status` (monorepo#1397): external
    // file edits refresh the FE Changes panel without any in-app git action.
    // Arc'd so the watcher registry's `.git` metadata watches feed the same
    // debounced trigger path. Held for the lifetime of `serve` and torn down
    // on return.
    let git_status_refresher = Arc::new(GitStatusRefresher::start_with_presence(
        bus.clone(),
        api.clone(),
        services.git_status_cache(),
        services.worktree_presence(),
    ));
    // Slow initializations run in the background so the listeners below bind —
    // and `system.status` answers — without waiting on them (monorepo#1581):
    // enabled MCP servers (started serially, each handshake up to a multi-second
    // timeout) and the watcher registry (serial FSEvents registrations, which on
    // a loaded macOS `fseventsd` cost seconds each). Shutdown stops new work
    // cooperatively and joins the current operation before closing the store.
    let mcp_start_task = orchestration.spawn(|| {
        let services = services.clone();
        intent_core::spawn_daemon(async move { services.start_enabled_mcp_servers().await })
    });
    // Watch-health handle created BEFORE the backgrounded registry start so
    // DaemonControl can hold it now; it snapshots `None` (fileWatch absent
    // from system.status) until the registry attaches the shared hub. The hub
    // itself is created here too so the config.toml live-reload watcher below
    // shares its OS stream instead of costing a second inotify instance
    // (intent-hq/intent#4953).
    let watch_health = intent_services::WatchHealth::default();
    let watch_hub = intent_services::SharedWatchHub::new();
    let (stop_watchers, watcher_shutdown) = tokio::sync::oneshot::channel();
    let watcher_init_task = orchestration.spawn(|| {
        spawn_watcher_registry_init(
            Arc::clone(&watch_hub),
            bus.clone(),
            api.clone(),
            Arc::clone(&git_status_refresher),
            watch_health.clone(),
            services.worktree_presence(),
            watcher_shutdown,
        )
    });

    // ONE daemon-wide outstanding-slow-path-RPC cap (`server.maxOutstandingRpcs`,
    // 0 = unlimited) shared by the UDS and WSS listeners so the limit is global,
    // not per-connection or per-transport.
    let host_exec_runtime = services.host_exec_runtime();
    let rpc_limiter = RpcLimiter::new(config.server_max_outstanding_rpcs)
        .with_host_exec(host_exec_runtime.clone());
    if config.server_max_outstanding_rpcs == 0 {
        tracing::warn!(
            "outstanding-RPC overload cap disabled (server.maxOutstandingRpcs = 0): \
             slow-path RPC concurrency is unlimited"
        );
    }
    ws_options.rpc_limiter = rpc_limiter.clone();
    // Build runtime control struct (always, regardless of boot listener state)
    let runtime = Arc::new(WsRuntimeControl {
        api: api.clone(),
        settings_registry: settings_registry.clone(),
        bus: bus.clone(),
        tls_cert: tls_cert.clone(),
        token_store: token_store.clone(),
        ws_options: ws_options.clone(),
        reverse_registry: reverse_registry.clone(),
        data_dir: config.data_dir.clone(),
        #[cfg(unix)]
        executor_links: Some(executor_links.clone()),
        #[cfg(not(unix))]
        executor_links: None,
        state: tokio::sync::Mutex::new(WsRuntimeState {
            ws_server: bootstrap.ws.clone(),
            port: bootstrap.port,
            bind_addresses: bootstrap.port.map(|_| ws_options.bind_addresses.clone()),
        }),
        control: std::sync::OnceLock::new(),
        start_gate: tokio::sync::Mutex::new(()),
        stop_generation: std::sync::atomic::AtomicU64::new(0),
    });

    // System control surface (§5.7 + §5.12): exposes `system.status` /
    // `system.shutdown` to local UDS clients plus runtime WSS listener control.
    // The `Notify` lets the `system.shutdown` RPC trigger the same graceful
    // teardown as an OS signal, so `stop` can ask politely before escalating.
    // Must be built BEFORE the WSS server so it can be passed to the constructor.
    let shutdown_notify = Arc::new(tokio::sync::Notify::new());
    let proc_usage = spawn_proc_usage_sampler();
    #[cfg(unix)]
    let remote_roots: RemoteRoots = {
        let slot = executor_slot.clone();
        Arc::new(move || slot.agent_roots())
    };
    #[cfg(not(unix))]
    let remote_roots: RemoteRoots = Arc::new(Vec::new);
    spawn_child_tree_sampler(manager.clone(), remote_roots, &child_usage.clone());
    let route_info = spawn_route_info_sampler();
    // Workspaces-root disk sampler: report the volume `workspace.create`
    // actually provisions under, resolved with the same precedence as the
    // create path (`resolve_workspaces_parent`) — the startup-pinned
    // `workspaces.root` (`INTENTD_WORKSPACES_DIR`, pinned above) wins, then a
    // non-empty `workspace.worktreesLocation`, then the default root. Resolved
    // once at boot from the boot snapshot; a `worktreesLocation` change
    // applies to the sampler on restart. The non-panicking resolver returns
    // `None` under the hermetic test guard with no workspaces dir; the fields
    // then stay absent.
    let workspaces_disk_root = if node_mode {
        #[cfg(windows)]
        let home_raw = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
        #[cfg(not(windows))]
        let home_raw = std::env::var_os("HOME");
        let home = home_raw.map(std::path::PathBuf::from);
        intent_services::try_runner_work_dir(&boot_settings, home.as_deref())
    } else {
        let workspaces_root_pinned =
            boot_settings.origin("workspaces.root") == Some(intent_services::SettingOrigin::Flag);
        let worktrees_location = boot_settings
            .effective
            .workspace
            .worktrees_location
            .clone()
            .unwrap_or_default();
        intent_services::try_workspaces_provisioning_parent(
            workspaces_root_pinned,
            &worktrees_location,
        )
    };
    let workspaces_disk = match workspaces_disk_root {
        Some(root) => spawn_workspaces_disk_sampler(root),
        None => Arc::new(WorkspacesDiskUsage::default()),
    };

    let tunnel_supervisor = bootstrap.tunnel.clone();
    // A daemon killed before it stopped its tailcat (intent-hq/intent#11804)
    // leaves it holding the tunnel key; stop it even if the tunnel stays off.
    drop(intent_core::spawn_daemon({
        let tunnel = tunnel_supervisor.clone();
        async move { tunnel.stop_leftovers().await }
    }));
    // A resumed VM (paused E2B sandbox) or woken host keeps a tailcat that
    // no dial reaches; restart it on each resume. Needs the clock-skew
    // detector, so `wakeResume.enabled = false` turns this off too.
    let tunnel_recycler = suspend_tracker
        .as_ref()
        .map(|tracker| tunnel::recycle_on_resume(tunnel_supervisor.clone(), tracker.subscribe()));

    // Command-script activity probe. It is created on every platform because
    // `DaemonControl.command_scripts` (read by `system.status` on non-unix)
    // needs it everywhere; do not gate it on unix.
    //
    // On unix the probe is also handed to the sitter idle-update handshake
    // state below. That state is created before the control surface so
    // `system.status` can report it, and the idle-update requester and the
    // staged-restart watcher share the same state.
    let command_scripts: CommandScriptsProbe = {
        let services = services.clone();
        Arc::new(move || services.command_script_activity())
    };
    #[cfg(unix)]
    let background_workers: BackgroundWorkersProbe = {
        let services = services.clone();
        Arc::new(move || services.background_worker_activity())
    };
    #[cfg(unix)]
    let idle_update_state = Arc::new(IdleUpdateState::with_probes(
        SITTER_IDLE_RESTART.load(std::sync::atomic::Ordering::Relaxed),
        command_scripts.clone(),
        background_workers,
        {
            let slot = executor_slot.clone();
            Arc::new(move || slot.work())
        },
    ));

    let remote_links: Arc<dyn Fn() -> intent_transport::RemoteLinks + Send + Sync> = {
        #[cfg(unix)]
        let slot = executor_slot.clone();
        let services = services.clone();
        Arc::new(move || {
            use intent_app::remote::RemoteServicesExt as _;
            intent_transport::RemoteLinks {
                #[cfg(unix)]
                backends: slot.linked_backends(),
                #[cfg(not(unix))]
                backends: 0,
                machines: services
                    .remote_feature()
                    .map_or(0, intent_app::remote::RemoteFeature::connected_machines),
            }
        })
    };
    let runner_waits: Arc<dyn Fn() -> Option<Vec<intent_transport::RunnerWaits>> + Send + Sync> = {
        #[cfg(unix)]
        let slot = executor_slot.clone();
        #[cfg(unix)]
        let waits = Arc::new(move || slot.runner_waits());
        #[cfg(not(unix))]
        let waits = Arc::new(|| None);
        waits
    };
    let control = Arc::new(DaemonControl {
        startup: Some(bootstrap.dispatch.status().clone()),
        remote_links,
        runner_waits,
        manager: manager.clone(),
        shutdown: shutdown_notify.clone(),
        ws_runtime: runtime.clone(),
        start_time: std::time::Instant::now(),
        proc_usage,
        child_usage,
        route_info: route_info.clone(),
        workspaces_disk,
        watch_health,
        settings_registry: settings_registry.clone(),
        secret_source: services.secret_source(),
        sitter_pid_path: config.data_dir.join("sitter").join("sitter.pid"),
        exact_update: exact_update::ExactUpdate::default(),
        tunnel: tunnel_supervisor.clone(),
        egress_policy: egress_policy.clone(),
        command_scripts,
        #[cfg(unix)]
        idle_update_state: idle_update_state.clone(),
    });

    // Populate the runtime control OnceLock so runtime-toggled WSS listeners can
    // serve system.status (§5.7). This breaks the circular Arc dependency between
    // DaemonControl and WsRuntimeControl.
    assert!(
        runtime.control.set(control.clone()).is_ok(),
        "control OnceLock should only be set once"
    );

    // Sitter idle-update handshake (unix only): the requester asks the sitter
    // for an idle-mode update check (SIGUSR2) while no turn is in flight and
    // no command script runs, and the staged-restart watcher answers the
    // sitter's SIGUSR2 ("a newer version is staged") by exiting with
    // RESTART_FOR_UPDATE_EXIT_CODE the moment `list_busy()` drains and the
    // command scripts finish (bounded by STAGED_RESTART_SCRIPT_WAIT_CAP). Both are gated on the sitter having
    // advertised the handshake via INTENTD_SITTER_IDLE_RESTART.
    #[cfg(unix)]
    let staged_restart_watcher = spawn_staged_restart_watcher(
        manager.clone(),
        idle_update_state.clone(),
        shutdown_notify.clone(),
        bootstrap
            .staged_restart_signal
            .take()
            .expect("SIGUSR2 receiver reserved before listeners"),
        bootstrap.dispatch.clone(),
        bootstrap.cancellation.clone(),
    );
    #[cfg(unix)]
    let idle_update_requester = spawn_idle_update_requester(
        manager.clone(),
        settings_registry.clone(),
        control.sitter_pid_path.clone(),
        idle_update_state.clone(),
    );

    // Wire ServerControl to Services for settings-driven runtime control (§5.12).
    // The control is attached after the api Arc is built via the `OnceLock` seam.
    let server_control: Arc<dyn intent_core::ServerControl> = control.clone();
    services.attach_server_control(server_control);

    // Build pairing info provider for `server.pairingInfo` / `server.rotateToken` (§5.2).
    // Only built when there's a token store (secure mode); `None` in insecure mode.
    // Available to UDS clients even when TCP is disabled (they can still call the RPCs).
    let pairing_info: Option<Arc<dyn intent_transport::ServerPairingInfo>> =
        if let Some(ref ts) = token_store {
            // Share the same AsyncTokenStore instance as the WSS listener
            // so rotations propagate to the live auth layer.
            Some(Arc::new(DaemonPairingInfo {
                data_dir: config.data_dir.clone(),
                token_store: ts.clone(),
                ws_runtime: runtime.clone(),
                tunnel: tunnel_supervisor.clone(),
                route_info: route_info.clone(),
            }))
        } else {
            None
        };
    // Let `workspace.invite.list` stamp each open invite with its `url`
    // (multiplayer w4): the same envelope the create fast path resolves.
    if let Some(provider) = pairing_info.clone() {
        services.attach_invite_link_builder(Arc::new(intent_transport::InviteLinkResolver::new(
            provider.clone(),
        )));
        // `executor.mint` reports the same listener routes and fingerprint.
        services.attach_machine_routes(Arc::new(intent_transport::MachineRoutesResolver::new(
            provider,
        )));
    }
    // Run backends' remote agents in this daemon (only backends holding an
    // executor credential the owner minted are admitted), sharing the
    // process registry's limits.
    #[cfg(unix)]
    let executor_service = executor::start_in_daemon(executor::DaemonParts {
        slot: &executor_slot,
        services: &services,
        manager: &manager,
        settings: &settings_registry,
        data_dir: &config.data_dir,
        routes: pairing_info
            .clone()
            .map(|p| Arc::new(intent_transport::MachineRoutesResolver::new(p)) as _),
    })
    .await;

    // Live-reload of config.toml (§9.8): watch the file's parent directory
    // (survives editor rename/atomic-save), debounce, and strictly re-parse.
    // Valid external edits update the registry, run the same server runtime
    // hooks as `settings.update`, and emit `settings:changed`; invalid edits
    // keep last-good values. The watch rides the shared hub (whose registrar
    // performs the OS call off-thread, monorepo#1581) with the guard held by a
    // background task for the lifetime of `serve`; shutdown stops recurrence
    // and joins the admitted callback before listener teardown.
    let (stop_config, config_shutdown) = tokio::sync::oneshot::channel();
    let config_watcher_task = {
        let dispatch = bootstrap.dispatch.clone();
        let registry = settings_registry.clone();
        let services = services.clone();
        intent_core::spawn_daemon(async move {
            let mut config_shutdown = config_shutdown;
            tokio::select! {
                () = dispatch.retired() => {},
                _ = &mut config_shutdown => return,
            }
            let _ = spawn_config_watcher_init(watch_hub, registry, services, config_shutdown).await;
        })
    };

    // Enabled secure WSS is a startup requirement. Preserve the error through
    // the canonical teardown below, without ever publishing UDS readiness.
    let boot_error = if startup_error.is_some() {
        startup_error
    } else if boot_listener == BootWsListener::SecureWss {
        // The early listener remains owned by Bootstrap/runtime state. Cancelling
        // its idempotent readiness check leaves canonical stop with that handle.
        tokio::select! {
            biased;
            () = bootstrap.dispatch.status().cancelled() => Some(anyhow::anyhow!("startup cancelled")),
            result = control.start_ws_listener() => match result {
                Ok(port) => {
                    tracing::info!(port, "WSS listener auto-started at boot");
                    None
                }
                Err(e) => Some(anyhow::anyhow!("secure WSS startup failed: {e}")),
            },
        }
    } else {
        None
    };

    let (startup_stop, startup_stopping) =
        tokio::sync::watch::channel(boot_error.is_some() || bootstrap.cancellation.stopping());
    let shutdown = {
        let manager = manager.clone();
        let rpc_limiter = rpc_limiter.clone();
        let host_exec_runtime = host_exec_runtime.clone();
        let reverse_registry = reverse_registry.clone();
        let startup_stop = startup_stop.clone();
        let mcp_hub = mcp_hub.clone();
        let notify = shutdown_notify.clone();
        let cancellation = bootstrap.cancellation.clone();
        #[cfg(unix)]
        let idle_update_state = idle_update_state.clone();
        async move {
            tokio::select! {
                () = cancellation.stopped() => {}
                () = notify.notified() => tracing::info!("shutdown requested via system.shutdown"),
            }
            rpc_limiter.begin_shutdown();
            manager.begin_shutdown();
            host_exec_runtime.begin_shutdown();
            intent_services::host_exec_stream::registry().begin_shutdown();
            intent_services::begin_discovery_shutdown();
            reverse_registry.begin_shutdown();
            let _ = startup_stop.send(true);
            mcp_hub.begin_background_shutdown();
            // Latch the cause at the decision point, before any teardown
            // await: a staged restart that fires later must not overwrite a
            // requested stop. The compare-and-set loses (correctly) when the
            // staged-restart watcher latched `RestartForUpdate` before
            // notifying, or `system.shutdown` already latched `Stop`.
            #[cfg(unix)]
            if idle_update_state.latch_shutdown_cause(ShutdownCause::Stop) {
                tracing::info!("shutdown cause latched: requested stop");
            }
        }
    };

    if let Some(ttl) = sandbox_idle_ttl {
        intent_core::spawn_daemon(stop_when_sandbox_idle(
            ttl,
            manager.clone(),
            shutdown_notify.clone(),
        ));
    }

    // Wake-triggered auto-resume (sleep-resume Task D). When wakeResume is
    // enabled, subscribe to the suspend detector's resume-event stream and, on
    // each host wake, resume the turns Task C enrolled as
    // `system_suspend`-interrupted (only those). A burst of wake ticks (sleep
    // flaps) is debounced into a single sweep, and the per-row atomic claim in
    // `resume_interrupted_agent` dedupes against a concurrent
    // `agent.resolveInterrupted` / `--resume-all`. Skipped entirely when
    // wakeResume is disabled (no tracker exists), honoring the config gate.
    let wake_resume = if let Some(tracker) = suspend_tracker.clone().filter(|_| !node_mode) {
        // Coalesce wake events landing within this window into one sweep.
        const WAKE_RESUME_DEBOUNCE: Duration = Duration::from_secs(2);
        let services_clone = services.clone();
        let mut resume_rx = tracker.subscribe();
        let mut stopping = startup_stopping.clone();
        Some(intent_core::spawn_daemon(async move {
            use tokio::sync::broadcast::error::RecvError;
            loop {
                let event = tokio::select! {
                    biased;
                    _ = stopping.wait_for(|stop| *stop) => break,
                    event = resume_rx.recv() => event,
                };
                match event {
                    Ok(ev) => {
                        tracing::info!(
                            suspended_for_secs = ev.suspended_for.as_secs(),
                            "wake-resume: host wake detected; scheduling resume sweep"
                        );
                        // Debounce flaps: drain any further wake events that
                        // arrive within the window before running one sweep.
                        loop {
                            tokio::select! {
                                biased;
                                _ = stopping.wait_for(|stop| *stop) => return,
                                () = tokio::time::sleep(WAKE_RESUME_DEBOUNCE) => break,
                                drained = resume_rx.recv() => match drained {
                                    Ok(_) | Err(RecvError::Lagged(_)) => {},
                                    Err(RecvError::Closed) => break,
                                },
                            }
                        }
                        services_clone.resume_suspend_interrupted_agents().await;
                    }
                    // A lag means we dropped some wake events; the sweep is
                    // idempotent (it re-enumerates pending rows), so run a
                    // catch-up sweep rather than missing a wake.
                    Err(RecvError::Lagged(skipped)) => {
                        tracing::warn!(
                            skipped,
                            "wake-resume: resume stream lagged; running a catch-up sweep"
                        );
                        services_clone.resume_suspend_interrupted_agents().await;
                    }
                    Err(RecvError::Closed) => {
                        tracing::debug!("wake-resume: resume stream closed; orchestrator exiting");
                        break;
                    }
                }
            }
        }))
    } else {
        None
    };

    // UDS always serves — it is the local control transport every deployment
    // relies on (status/stop/doctor, FE sidecar, pairing RPCs).
    tracing::info!(socket = %config.socket_path.display(), "starting intentd");
    let system_control: Arc<dyn SystemControl> = control.clone();
    // The Assistant's `ws.rpc` runs calls over an in-process connection with
    // the UDS semantics, so it sees exactly what the desktop app sees.
    services.attach_agent_rpc(Arc::new(
        intent_transport::LoopbackAgentRpc::new(
            &api,
            bus.clone(),
            Some(system_control.clone()),
            pairing_info.clone(),
            rpc_limiter.clone(),
            env!("CARGO_PKG_VERSION"),
        )
        .with_reverse_registry(reverse_registry.clone()),
    ));
    // Best-effort work waits for application readiness, not the early status
    // socket. Failed/stopped attempts never launch resume or metadata work.
    let repository_metadata_prewarm = {
        let services = services.clone();
        let dispatch = bootstrap.dispatch.clone();
        intent_core::spawn_daemon(async move {
            dispatch.retired().await;
            services.prewarm_repository_metadata().await;
        })
    };
    let provider_discovery_prewarm = spawn_provider_discovery_prewarm(
        daemon_mode,
        provider_discovery_prewarm_test_override,
        services.clone(),
        bootstrap.dispatch.clone(),
        startup_stopping.clone(),
    );
    #[cfg(unix)]
    let startup_recovery = {
        let services = services.clone();
        let dispatch = bootstrap.dispatch.clone();
        let resume_gate_enabled = resume_on_start && orchestration.allowed();
        intent_core::spawn_daemon(async move {
            let mut stopping = startup_stopping;
            tokio::select! {
                biased;
                _ = stopping.wait_for(|stop| *stop) => return,
                () = dispatch.retired() => {},
            }
            if let Some(path) = std::env::var_os("INTENTD_TEST_STARTUP_COMPLETION_GATE") {
                use tokio::io::AsyncReadExt;
                tokio::select! {
                    biased;
                    _ = stopping.wait_for(|stop| *stop) => return,
                    () = async {
                        let mut gate = tokio::net::UnixStream::connect(path).await.expect("completion test gate");
                        let _ = gate.read_u8().await;
                    } => {},
                }
                services.seed_startup_completion_jobs().await;
            }
            if resume_gate_enabled {
                if let Some(path) = std::env::var_os("INTENTD_TEST_STARTUP_RESUME_GATE") {
                    use tokio::io::AsyncReadExt;
                    tokio::select! {
                        biased;
                        _ = stopping.wait_for(|stop| *stop) => return,
                        () = async {
                            let mut gate = tokio::net::UnixStream::connect(path).await.expect("resume test gate");
                            let _ = gate.read_u8().await;
                        } => {},
                    }
                    services.release_startup_resume_gate();
                }
            }
        })
    };
    #[cfg(not(unix))]
    let startup_recovery = {
        let _ = startup_stopping;
        intent_core::spawn_daemon(async {})
    };
    #[cfg(all(unix, debug_assertions))]
    if let Some(path) = std::env::var_os("INTENTD_TEST_SETTINGS_RESPONSE_GATE") {
        let mcp_config = std::env::var("INTENTD_TEST_MCP_ENABLE_CONFIG").ok();
        if mcp_config.is_some() {
            // Keep boot discovery distinct from this controlled direct owner.
            while !mcp_start_task.is_finished() {
                tokio::task::yield_now().await;
            }
        }
        let services = services.clone();
        let dispatch = bootstrap.dispatch.clone();
        let cancellation = bootstrap.cancellation.clone();
        intent_core::spawn_daemon(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            // This fixture models an admitted application request. Starting it
            // before handoff can change admission settings during bootstrap.
            tokio::select! {
                biased;
                () = cancellation.stopped() => return,
                () = dispatch.retired() => {},
            }
            let mut gate = tokio::net::UnixStream::connect(path)
                .await
                .expect("settings response test gate");
            {
                let request = if let Some(config) = mcp_config {
                    let config: serde_json::Value =
                        serde_json::from_str(&config).expect("MCP enable test config");
                    let expected = config["env"]["INTENTD_SECRETS_FILE"]
                        .as_str()
                        .expect("isolated MCP test secrets path");
                    assert_eq!(
                        std::env::var("INTENTD_SECRETS_FILE")
                            .expect("isolated daemon secrets override"),
                        expected
                    );
                    assert_eq!(
                        intent_core::FileSecretStore::new().path(),
                        std::path::Path::new(expected)
                    );
                    let id = config["id"].as_str().expect("test server id").to_string();
                    services
                        .mcp_servers_create(config)
                        .await
                        .expect("seed disabled MCP server");
                    services.mcp_servers_toggle(id, true, None)
                } else {
                    services.settings_update(serde_json::json!([
                        {"path":"server.wsApi.enabled","value":true}
                    ]))
                };
                tokio::pin!(request);
                tokio::select! {
                    result = &mut request => panic!("test settings request finished before cancellation: {result:?}"),
                    _ = gate.read_u8() => {},
                }
            }
            // Acknowledge only after the response future has been dropped.
            gate.write_u8(1)
                .await
                .expect("acknowledge response cancellation");
        });
    }
    let serve_result = if bootstrap.cancellation.stopping() {
        Ok(())
    } else if let Some(error) = boot_error {
        Err(error)
    } else if !startup::admission_unchanged(&settings_registry, &config.config_path, insecure) {
        Err(anyhow::anyhow!(
            "startup admission settings changed; restart required"
        ))
    } else if !bootstrap
        .dispatch
        .install(intent_transport::startup::ReadyServices {
            api,
            bus: bus.clone(),
            rpc_limiter: rpc_limiter.clone(),
            control: Some(system_control),
            server_pairing_info: pairing_info,
            reverse_registry: reverse_registry.clone(),
        })
    {
        Err(anyhow::anyhow!("startup handoff refused"))
    } else {
        let mut local = bootstrap.local.take().expect("bound local listener");
        let joined = tokio::select! {
            result = &mut local => result,
            () = shutdown => {
                if let Some(stop) = bootstrap.stop_local.take() { let _ = stop.send(()); }
                local.await
            }
        };
        joined
            .map_err(anyhow::Error::from)
            .and_then(|result| result.map_err(anyhow::Error::from))
    };
    if serve_result.is_err() || bootstrap.cancellation.stopping() {
        bootstrap.dispatch.status().fail();
    }
    bootstrap.stop_local_listener().await;
    let cleanup = shutdown::Phase::start("cleanup");
    // Also covers listener startup failure, where the signal future did not run.
    rpc_limiter.begin_shutdown();
    intent_services::begin_discovery_shutdown();
    intent_app::shutdown::close_admission(
        &services,
        &manager,
        Some(intent_services::host_exec_stream::registry()),
    );
    reverse_registry.begin_shutdown();
    repository_metadata_prewarm.abort();
    let _ = repository_metadata_prewarm.await;
    // The shutdown cause is latched by now; retire the sitter handshake tasks
    // FIRST, before any teardown await (the tunnel stop below can block for
    // its whole address timeout), so no idle-update SIGUSR2 goes out to the
    // sitter mid-teardown and the exit-when-idle cannot even attempt to
    // contest a requested stop. The write-once latch is the correctness
    // guarantee; this ordering keeps the window empty in practice.
    #[cfg(unix)]
    {
        idle_update_requester.abort();
        let _ = idle_update_requester.await;
        staged_restart_watcher.abort();
        let _ = staged_restart_watcher.await;
    }
    // Also stop on a UDS bind error. Never detach or abort an admitted wake/resume:
    // let the current service operation commit/reset its claim, skip later
    // candidates, then let manager.shutdown capture any admitted turns.
    let _ = startup_stop.send(true);
    if let Some(provider_discovery_prewarm) = provider_discovery_prewarm {
        let _ = provider_discovery_prewarm.await;
    }
    mcp_hub.begin_background_shutdown();
    {
        use intent_app::remote::RemoteServicesExt as _;
        services.stop_local_runner();
    }
    // A config reload can restart a listener. Finish its admitted hook before
    // the final listener teardown, while request admission is already fenced.
    let _ = stop_config.send(());
    let _ = config_watcher_task.await;
    // PTY admission must close before waiting for RPC owners: script.run and
    // terminal.waitForExit may have no timeout. Their durable finalizers remain
    // owned through the later service writer drain.
    let phase = shutdown::Phase::start("pty_shutdown");
    let (scripts_stopped, ptys_killed) = services.shutdown_pty_sessions().await;
    phase.complete();
    if scripts_stopped > 0 || ptys_killed > 0 {
        tracing::info!(
            scripts = scripts_stopped,
            ptys = ptys_killed,
            "graceful shutdown: reaped daemon-owned PTY sessions"
        );
    }

    let phase = shutdown::Phase::start("request_drain");
    rpc_limiter.drain().await;
    intent_app::shutdown::stop_host_commands(
        &services,
        Some(intent_services::host_exec_stream::registry()),
    )
    .await;
    phase.complete();
    // Cancelled response futures do not own settings runtime hooks. Join their
    // separate owners before the final tunnel/listener stops below.
    if let Some(wake_resume) = wake_resume {
        let _ = wake_resume.await;
    }
    if let Some(tunnel_recycler) = tunnel_recycler {
        tunnel_recycler.abort();
    }
    let mut phase: Option<shutdown::Phase> = None;
    intent_app::shutdown::checkpoint_agents(&services, &manager, |next| {
        if let Some(done) = phase.take() {
            done.complete();
        }
        phase = next.map(shutdown::Phase::start);
    })
    .await;
    let phase = shutdown::Phase::start("startup_recovery_join");
    match startup_recovery.await {
        Ok(()) => phase.complete(),
        Err(error) => {
            phase.failed();
            tracing::error!(%error, "startup recovery worker failed");
        }
    }
    // Clean shutdown: stop the tailcat tunnel sidecar (kill the child), stop
    // the WSS listener (graceful close + port release), stop the PR refresh
    // loop, then kill every spawned agent child and clear the registry (§6.8
    // teardown). Idle reaping during the run is the M5 `reap_idle` hook. Stop
    // via ServerControl so we stop the runtime listener
    // (ws_runtime.state.ws_server), not the stale boot-time ws_server variable.
    // Stop the remote agents this machine runs while its links to their
    // backends are still up: each one's last work is pushed over them, and
    // stopping the tunnel or the WSS listener closes them
    // (intent-hq/intent#8437).
    #[cfg(unix)]
    if let Some(service) = &executor_service {
        let phase = shutdown::Phase::start("executor_shutdown");
        service.shutdown().await;
        phase.complete();
    }
    let phase = shutdown::Phase::start("tunnel_stop");
    intent_core::ServerControl::stop_tunnel(control.as_ref()).await;
    phase.complete();
    let phase = shutdown::Phase::start("wss_stop");
    control.stop_ws_listener().await;
    phase.complete();
    // Only stop recurrence here. Each admitted refresh, monitor publication,
    // tally write, or Git commit retains its finite service writer owner.
    // The drain already stopped the job runner; this joins it (and frees
    // its job leases) before the loops stop.
    job_runner.stop(&services).await;
    tenant_background.stop_loops().await;
    if let Some(reap_task) = reap_task {
        reap_task.abort();
        let _ = reap_task.await;
    }
    retention_task.abort();
    let _ = retention_task.await;
    note_paging_cleanup_task.abort();
    let _ = note_paging_cleanup_task.await;
    idempotency_reap_task.abort();
    let _ = idempotency_reap_task.await;
    repo_cache_upkeep_task.abort();
    let _ = repo_cache_upkeep_task.await;
    storage_monitor_task.abort();
    let _ = storage_monitor_task.await;
    // Stop watcher lifecycle admission and flush its finite publishers, then
    // finish any admitted git-status branch reconciliation.
    let _ = stop_watchers.send(());
    let _ = watcher_init_task.await;
    git_status_refresher.shutdown().await;
    guest_limits_task.abort();
    let _ = guest_limits_task.await;
    settle_mcp_background(mcp_start_task, mcp_monitor).await;
    let phase = shutdown::Phase::start("mcp_shutdown");
    mcp_hub.shutdown().await;
    phase.complete();
    let phase = shutdown::Phase::start("remote_links_close");
    intent_app::shutdown::close_machine_links(&services).await;
    phase.complete();
    let phase = shutdown::Phase::start("agent_shutdown");
    let native_shutdown = manager.shutdown_with_native_outcome().await;
    match &native_shutdown {
        Ok(()) => phase.complete(),
        Err(error) => {
            phase.failed();
            tracing::error!(%error, "native retirement failed during shutdown");
        }
    }

    // Stop the periodic WAL checkpoint task before closing the store.
    checkpoint_handle.abort();
    let _ = checkpoint_handle.await;

    let phase = shutdown::Phase::start("writer_drain");
    services.shutdown_store_writers().await;
    if let Err(error) = reverse_registry.shutdown_publisher().await {
        tracing::error!(%error, "client event publisher failed during shutdown");
    }
    if let Err(error) = bus.shutdown().await {
        tracing::error!(%error, "event writer failed during shutdown");
    }
    phase.complete();

    // Close the store pool gracefully, checkpointing the WAL so persisted data
    // is visible to the next daemon instance.
    let phase = shutdown::Phase::start("store_close");
    shutdown_store.close().await;
    phase.complete();
    cleanup.complete();
    native_shutdown?;
    serve_result?;

    #[cfg(unix)]
    if idle_update_state.restart_exit_fired() {
        tracing::info!(
            exit_code = RESTART_FOR_UPDATE_EXIT_CODE,
            "exiting for staged update restart"
        );
        return Ok(ExitCode::from(RESTART_FOR_UPDATE_EXIT_CODE));
    }
    Ok(ExitCode::SUCCESS)
}

/// Live daemon control surface backing `system.status` and `system.shutdown`
/// (§5.7) plus runtime WSS listener control (§5.12). Built post-bind so the
/// resolved WSS `port`/`fingerprint` are real (not guessed); `client_count`/agent
/// count are read live on each status call. The runtime fields (`ws_server`,
/// `ws_runtime`) allow settings-driven start/stop without daemon restart.
struct DaemonControl {
    startup: Option<intent_core::startup::StartupStatus>,
    /// Live daemon-to-daemon link counts for `system.status.remoteLinks`.
    remote_links: Arc<dyn Fn() -> intent_transport::RemoteLinks + Send + Sync>,
    /// What each backend's runner here waits on, for
    /// `system.status.runnerWaits`.
    runner_waits: Arc<dyn Fn() -> Option<Vec<intent_transport::RunnerWaits>> + Send + Sync>,
    manager: Arc<AgentManager>,
    shutdown: Arc<tokio::sync::Notify>,
    /// Runtime state for settings-driven listener control (§5.12). Holds the
    /// `WsApiServer` construction args so `start_ws_listener` can build a fresh
    /// server when toggled on. Always present so the runtime toggle works
    /// whether or not the listener was boot-started.
    ws_runtime: Arc<WsRuntimeControl>,
    /// Daemon start time (Instant) for uptime calculation.
    start_time: std::time::Instant,
    /// Latest own-process CPU/memory sample from the background sampler.
    proc_usage: Arc<ProcUsage>,
    /// Latest descendant-tree memory sample (agent child processes and
    /// everything they spawn) from the background sampler.
    child_usage: Arc<ChildTreeUsage>,
    /// Cached route-discovery snapshot (`localIps` + `hostname` +
    /// `prettyHostname`) from the background sampler, so `status()` never
    /// enumerates interfaces inline.
    route_info: Arc<RouteInfo>,
    /// Latest workspaces-root disk sample (available/total bytes) from the
    /// background sampler, so `status()` never calls `statfs(2)` inline.
    workspaces_disk: Arc<WorkspacesDiskUsage>,
    /// Watch-coverage handle for `system.status` (intent-hq/intent#3708);
    /// snapshots `None` until the backgrounded watcher registry attaches.
    watch_health: intent_services::WatchHealth,
    /// Settings registry backing the `system.gitCredential` gate + token
    /// source (monorepo#884).
    settings_registry: Arc<intent_services::SettingsRegistry>,
    /// The daemon's secrets (`Services::secret_source`) the
    /// `system.gitCredential` token chain reads.
    secret_source: intent_core::SharedSecretStore,
    /// `<data_dir>/sitter/sitter.pid` — the supervising sitter's pidfile,
    /// read by `system.requestUpdate` to find the process to SIGUSR1.
    sitter_pid_path: PathBuf,
    exact_update: exact_update::ExactUpdate,
    /// Tailcat tunnel sidecar supervisor (`server.tunnel.*`). Always present
    /// so the runtime toggle works whether or not the tunnel was boot-started.
    tunnel: Arc<tunnel::TunnelSupervisor>,
    /// Outbound SSRF egress policy applied to self-hosted relay checks in
    /// standalone orchestrator mode.
    egress_policy: intent_core::EgressPolicy,
    /// Command-mode script activity for `system.status` →
    /// `idleUpdateCheck.runningScripts` (every platform).
    #[cfg_attr(
        unix,
        expect(dead_code, reason = "unix reads it through idle_update_state")
    )]
    command_scripts: CommandScriptsProbe,
    /// Sitter idle-update handshake state, reported as `system.status` →
    /// `idleUpdateCheck`; shared with the requester and staged-restart watcher.
    #[cfg(unix)]
    idle_update_state: Arc<IdleUpdateState>,
}

/// Latest own-process resource sample for `system.status`, written by the
/// background sampler task (~1s tick) and read lock-free from `status()`.
/// `cpu_percent` follows the raw `sysinfo` convention (100 = one full core,
/// may exceed 100 on multi-core hosts); `memory_bytes` is resident memory;
/// `fd_count` is the open-descriptor count (intent-hq/intent#4390), `0` while
/// unsampled/unavailable — a live process always holds at least its stdio.
#[derive(Default)]
struct ProcUsage {
    /// `f32` CPU percent stored as raw bits (`f32::to_bits`).
    cpu_bits: std::sync::atomic::AtomicU32,
    memory_bytes: std::sync::atomic::AtomicU64,
    fd_count: std::sync::atomic::AtomicU64,
    host_cpu_percent: std::sync::RwLock<Option<f32>>,
    load_average: std::sync::RwLock<Option<intent_transport::LoadAverage>>,
}

impl ProcUsage {
    fn store(&self, cpu_percent: f32, memory_bytes: u64) {
        use std::sync::atomic::Ordering;
        self.cpu_bits
            .store(cpu_percent.to_bits(), Ordering::Relaxed);
        self.memory_bytes.store(memory_bytes, Ordering::Relaxed);
    }

    fn load(&self) -> (f32, u64) {
        use std::sync::atomic::Ordering;
        (
            f32::from_bits(self.cpu_bits.load(Ordering::Relaxed)),
            self.memory_bytes.load(Ordering::Relaxed),
        )
    }

    fn store_fd_count(&self, count: u64) {
        self.fd_count
            .store(count, std::sync::atomic::Ordering::Relaxed);
    }

    /// `None` until the first descriptor sample lands or where counting is
    /// unsupported, so the wire field stays presence-detected.
    fn fd_count(&self) -> Option<u64> {
        let n = self.fd_count.load(std::sync::atomic::Ordering::Relaxed);
        (n > 0).then_some(n)
    }

    fn store_host_cpu_percent(&self, percent: Option<f32>) {
        *self
            .host_cpu_percent
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = percent;
    }

    fn host_cpu_percent(&self) -> Option<f32> {
        *self
            .host_cpu_percent
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn store_load_average(&self, load: Option<intent_transport::LoadAverage>) {
        *self
            .load_average
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = load;
    }

    fn load_average(&self) -> Option<intent_transport::LoadAverage> {
        *self
            .load_average
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Count the daemon's own open file descriptors: entries of the per-process
/// fd table (`/proc/self/fd` on Linux, `/dev/fd` on macOS), minus the handle
/// the read itself holds. `Unsupported` where no such table exists; note the
/// read needs a descriptor of its own, so at exhaustion it fails with EMFILE.
fn count_open_fds() -> std::io::Result<u64> {
    let table = if cfg!(target_os = "linux") {
        "/proc/self/fd"
    } else if cfg!(target_os = "macos") {
        "/dev/fd"
    } else {
        return Err(std::io::ErrorKind::Unsupported.into());
    };
    let entries = std::fs::read_dir(table)?.count() as u64;
    Ok(entries.saturating_sub(1))
}

/// Whether a failed fd-table read means the table itself is full.
#[cfg(unix)]
fn is_fd_exhaustion(err: &std::io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
}

#[cfg(not(unix))]
fn is_fd_exhaustion(_err: &std::io::Error) -> bool {
    false
}

/// Resolve one fd-table read into the count to publish and feed to the
/// pressure gate. The gauge must not go blind exactly at exhaustion: when the
/// read itself fails with EMFILE/ENFILE the table is saturated, so the count
/// is the soft `limit` itself (the WARN fires). Any other failure yields
/// `None` — logged at debug, except the expected `Unsupported` off Linux/macOS.
fn resolve_fd_count(read: std::io::Result<u64>, limit: Option<u64>) -> Option<u64> {
    match read {
        Ok(count) => Some(count),
        Err(e) if is_fd_exhaustion(&e) => limit,
        Err(e) => {
            if e.kind() != std::io::ErrorKind::Unsupported {
                tracing::debug!(error = %e, "cannot read the open fd table");
            }
            None
        }
    }
}

/// Descriptor-pressure log gate (intent-hq/intent#4390): WARN once the open
/// count reaches 80 % of the soft limit, re-warn at most once a minute while
/// it stays there, and INFO once when it recovers below 60 %. The band in
/// between is hysteresis — no log either way — so a count hovering around the
/// threshold cannot flap. Pure state machine; the sampler feeds it.
struct FdPressure {
    high: bool,
    last_warn: Option<std::time::Instant>,
}

#[derive(Debug, PartialEq, Eq)]
enum FdPressureEvent {
    Warn,
    Recovered,
}

impl FdPressure {
    const ENTER_PERCENT: u64 = 80;
    const EXIT_PERCENT: u64 = 60;
    const WARN_INTERVAL: Duration = Duration::from_secs(60);

    const fn new() -> Self {
        Self {
            high: false,
            last_warn: None,
        }
    }

    fn observe(
        &mut self,
        count: u64,
        limit: u64,
        now: std::time::Instant,
    ) -> Option<FdPressureEvent> {
        // No usable limit: never warn (`above` would be trivially true).
        if limit == 0 {
            return None;
        }
        // Integer arithmetic: `count * 100 >= limit * 80` ⇔ count ≥ 80 % of limit.
        let above = |percent: u64| count.saturating_mul(100) >= limit.saturating_mul(percent);
        if above(Self::ENTER_PERCENT) {
            let due = self
                .last_warn
                .is_none_or(|t| now.duration_since(t) >= Self::WARN_INTERVAL);
            self.high = true;
            if due {
                self.last_warn = Some(now);
                return Some(FdPressureEvent::Warn);
            }
        } else if self.high && !above(Self::EXIT_PERCENT) {
            self.high = false;
            self.last_warn = None;
            return Some(FdPressureEvent::Recovered);
        }
        None
    }
}

/// Cached route-discovery snapshot (raw local IPv4/IPv6 enumerations +
/// `hostname` + `prettyHostname`) for `system.status` (§5.7), written by the
/// background sampler task and read from `status()` without touching the OS.
/// The enumerations are invalidated by external network activity, so per the
/// derived-field ladder they are refreshed off the read path (TTL cache)
/// rather than computed inline on read. `status()` filters the cached lists
/// through [`advertised_hosts`] against the live listener bind set, so
/// `localIps` only names addresses the daemon actually listens on (same
/// semantics as `server.pairingInfo`) and follows a runtime bind change
/// immediately.
struct RouteInfo {
    inner: std::sync::RwLock<(Vec<String>, Vec<String>, HostEnvironment)>,
}

impl RouteInfo {
    fn load(&self) -> (Vec<String>, Vec<String>, HostEnvironment) {
        self.inner.read().expect("route info lock poisoned").clone()
    }
}

/// Spawn the route-info sampler backing `system.status` (§5.7). Takes one
/// synchronous sample first so `localIps`/`hostname` are populated before the
/// listeners come up, then refreshes on a slow tick — the interface list only
/// changes with external network state, so a short-TTL cache keeps the status
/// read path free of `getifaddrs(3)`/hostname syscalls.
fn spawn_route_info_sampler() -> Arc<RouteInfo> {
    let detected = detect_host_environment();
    let sample = move || {
        let mut host = detected.clone();
        host.hostname = local_hostname();
        host.pretty_hostname = pretty_hostname();
        (collect_local_ips(), collect_local_ipv6s(), host)
    };
    let info = Arc::new(RouteInfo {
        inner: std::sync::RwLock::new(sample()),
    });
    let task_info = info.clone();
    intent_core::spawn_daemon(async move {
        let period = Duration::from_secs(15);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            *task_info.inner.write().expect("route info lock poisoned") = sample();
        }
    });
    info
}

/// Spawn the own-process CPU/memory/descriptor sampler backing `system.status`
/// (§5.7). Takes one synchronous sample first so `memoryBytes` is populated
/// before the listeners come up (the first CPU reading may legitimately be 0 —
/// sysinfo needs two refreshes to compute a delta), then refreshes on a ~1s
/// tick. Refreshes are scoped to the daemon's own PID — never a full-system
/// scan. Each tick also counts the daemon's open descriptors and feeds the
/// [`FdPressure`] gate against the startup-sampled soft limit.
fn spawn_proc_usage_sampler() -> Arc<ProcUsage> {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};

    let usage = Arc::new(ProcUsage::default());
    let mut pressure = FdPressure::new();
    let mut sample_fds = move |usage: &ProcUsage| {
        let limit = fd_limit::soft_limit();
        let Some(count) = resolve_fd_count(count_open_fds(), limit) else {
            return;
        };
        usage.store_fd_count(count);
        let Some(limit) = limit else {
            return;
        };
        match pressure.observe(count, limit, std::time::Instant::now()) {
            Some(FdPressureEvent::Warn) => tracing::warn!(
                fd_count = count,
                fd_limit = limit,
                "open file descriptors near the soft limit"
            ),
            Some(FdPressureEvent::Recovered) => tracing::info!(
                fd_count = count,
                fd_limit = limit,
                "open file descriptors back below the pressure threshold"
            ),
            None => {}
        }
    };
    sample_fds(&usage);
    let sample_load = |usage: &ProcUsage| {
        usage.store_load_average(
            intent_services::host_resources::sample_load_average().and_then(
                |(one, five, fifteen)| intent_transport::LoadAverage::new(one, five, fifteen),
            ),
        );
    };
    sample_load(&usage);
    let mut host_cpu = intent_services::host_resources::HostCpuSampler::new();
    // Establish the first global CPU baseline synchronously; the first 1 s tick
    // publishes the initial delta as `hostCpuPercent`.
    usage.store_host_cpu_percent(host_cpu.sample());

    // Descriptor sampling does not need the pid, so a pid lookup failure only
    // disables the cpu/memory half of the tick.
    let mut cpu_mem = match sysinfo::get_current_pid().and_then(|pid| Ok((pid, System::new()?))) {
        Ok((pid, mut sys)) => {
            let refresh_kind = ProcessRefreshKind::nothing().with_cpu().with_memory();
            let sample = move |sys: &mut System, usage: &ProcUsage| {
                sys.refresh_processes_specifics(
                    ProcessesToUpdate::Some(&[pid]),
                    true,
                    refresh_kind,
                );
                if let Some(proc) = sys.process(pid) {
                    usage.store(proc.cpu_usage(), proc.memory());
                }
            };
            sample(&mut sys, &usage);
            Some((sys, sample))
        }
        Err(e) => {
            tracing::warn!(error = %e, "cannot sample own process; cpu/memory sampling disabled");
            None
        }
    };

    let task_usage = usage.clone();
    intent_core::spawn_daemon(async move {
        // Start one period out: `interval`'s first tick fires immediately,
        // which would re-refresh right after the startup sample — under
        // sysinfo's MINIMUM_CPU_UPDATE_INTERVAL, yielding an unreliable delta.
        let period = Duration::from_secs(1);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Some((sys, sample)) = cpu_mem.as_mut() {
                sample(sys, &task_usage);
            }
            task_usage.store_host_cpu_percent(host_cpu.sample());
            sample_fds(&task_usage);
            sample_load(&task_usage);
        }
    });
    usage
}

/// Latest workspaces-root disk sample (`available`, `total` bytes of the
/// volume containing the resolved workspaces root) for `system.status` (§5.7),
/// written by the background sampler task and read from `status()` without
/// touching the OS. `None` until the first sample lands or when no mounted
/// volume matches the root, so the wire fields stay presence-detected —
/// absent, never a misleading 0.
#[derive(Default)]
struct WorkspacesDiskUsage {
    inner: std::sync::RwLock<Option<(u64, u64)>>,
}

impl WorkspacesDiskUsage {
    fn load(&self) -> Option<(u64, u64)> {
        *self
            .inner
            .read()
            .expect("workspaces disk usage lock poisoned")
    }
}

/// Resolve `(available, total)` bytes of the mounted volume containing
/// `root`: the disk whose mount point is the longest path-prefix of the
/// canonicalized root (canonicalization resolves symlinks so e.g. a macOS
/// `/tmp` root matches its real `/private/tmp` volume; a not-yet-created root
/// falls back to prefix-matching the raw path). `None` when no mount matches.
fn workspaces_disk_sample(root: &Path) -> Option<(u64, u64)> {
    let target = intent_core::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let disks = sysinfo::Disks::new_with_refreshed_list().ok()?;
    disks
        .iter()
        .filter(|d| target.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len())
        .map(|d| (d.available_space(), d.total_space()))
}

/// Spawn the workspaces-root disk sampler backing `system.status` (§5.7).
/// Takes one synchronous sample first so the fields are populated before the
/// listeners come up, then refreshes on a slow tick — free space moves slowly
/// at the granularity clients care about (disk-pressure warnings), so a
/// short-TTL cache keeps the status read path free of `statfs(2)` calls, per
/// the derived-field ladder. The root is the provisioning parent resolved once
/// at boot with `workspace.create` precedence
/// (`intent_services::try_workspaces_provisioning_parent`); a
/// `workspace.worktreesLocation` change applies to the sampler on restart.
fn spawn_workspaces_disk_sampler(root: PathBuf) -> Arc<WorkspacesDiskUsage> {
    let usage = Arc::new(WorkspacesDiskUsage::default());
    let sample = move |usage: &WorkspacesDiskUsage| {
        let sampled = workspaces_disk_sample(&root);
        *usage
            .inner
            .write()
            .expect("workspaces disk usage lock poisoned") = sampled;
    };
    sample(&usage);

    let task_usage = usage.clone();
    intent_core::spawn_daemon(async move {
        let period = Duration::from_secs(30);
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            sample(&task_usage);
        }
    });
    usage
}

/// Latest descendant-process-tree sample for `system.status`, written by the
/// background sampler task and read lock-free from `status()`. `memory_bytes`
/// is the aggregate resident memory of every process descended from the
/// daemon — agent provider CLIs dominate it, so the daemon's own
/// `memoryBytes` badly understates what the daemon costs the machine.
/// `has_sample` stays false until the first walk lands, so a status read that
/// beats the sampler reports `null` rather than a misleading zero.
///
/// `peak_memory_bytes` is a high-water mark since daemon start. The
/// instantaneous pair alone is close to useless for the case this telemetry
/// exists to serve: by the time anyone captures a debug bundle the overshoot
/// is minutes in the past and the tree has drained back to baseline. The peak
/// survives it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ChildTreeSample {
    count: usize,
    memory_bytes: u64,
    peak_memory_bytes: u64,
    /// Resident bytes bucketed by registered agent root (monorepo#2063 Phase
    /// A): each descendant's RSS credited to its nearest registered agent root,
    /// from the same sweep as `memory_bytes` so the buckets and the aggregate
    /// describe one tree. Descendants under no registered root (one-shot
    /// adapter chains, `host.exec` children) appear only in the aggregate.
    /// Measurement only today — nothing enforces per-agent limits with it.
    /// Behind an `Arc` so `load()` stays a cheap clone.
    agent_bytes: std::sync::Arc<HashMap<AgentId, u64>>,
    /// The processes behind each `agent_bytes` bucket, from the same walk: a
    /// bucket's rows sum to its total by construction. Collected only on
    /// published sweeps — burst sweeps pass no agent roots and produce none.
    agent_processes: std::sync::Arc<HashMap<AgentId, Vec<ProcessSample>>>,
    /// The agents this machine runs for other backends (the executor), with
    /// their processes from the same walk. Kept apart from the local buckets:
    /// the spawn budget's per-agent reads and eviction see local agents only.
    remote_agents: std::sync::Arc<Vec<RemoteAgentMemory>>,
    /// Host memory available for new allocations (`sysinfo::System::
    /// available_memory`, Linux `MemAvailable`), refreshed in the same sweep
    /// as `memory_bytes` so the spawn budget compares a tree total and the
    /// host headroom from one instant. `None` when the reading was zero
    /// (sysinfo's "unknown" on unsupported platforms), which the budget treats
    /// as "not measured".
    available_memory_bytes: Option<u64>,
    /// Sweep counter, incremented on every store. Carried inside the sample for
    /// the same reason the other three fields are published together: the spawn
    /// budget (monorepo#2063) uses it to tell a re-measured reading from the one
    /// it has already corrected for, and pairing a sequence number from one
    /// sweep with a byte total from the next would make it discard a correction
    /// it should keep, or keep one it should discard.
    seq: u64,
    /// RFC-3339 UTC time the sweep was stored, for `agent.memoryUsage`'s
    /// `sampledAt` (§5.5) — the sample a client reads is up to one
    /// [`CHILD_TREE_BASE_PERIOD`] old, and the stamp lets it say so.
    sampled_at: String,
}

/// The three fields are published together under one lock rather than as
/// separate atomics: they are only meaningful as a set, and a reader that
/// paired a count from one sweep with a byte total from the next would report
/// a tree that never existed. Same shape as [`RouteInfo`] above, and the
/// contention is nil — one writer every [`CHILD_TREE_BASE_PERIOD`] (plus the
/// peak-only writer of [`Self::observe_burst`] during a burst), readers only on
/// a `system.status` call.
#[derive(Default)]
struct ChildTreeUsage {
    inner: std::sync::RwLock<Option<ChildTreeSample>>,
}

impl ChildTreeSample {
    /// `agentMemoryBytes`: every attributed agent's bytes, local and
    /// executor-run, so it equals `agent.memoryUsage`'s `totalBytes`.
    fn agent_memory_bytes(&self) -> u64 {
        let local: u64 = self.agent_bytes.values().sum();
        let remote: u64 = self
            .remote_agents
            .iter()
            .flat_map(|agent| agent.processes.iter().map(|p| p.memory_bytes))
            .sum();
        local.saturating_add(remote)
    }

    /// `agentProcessCount`: the attributed agents, local and executor-run.
    fn agent_process_count(&self) -> usize {
        self.agent_bytes.len() + self.remote_agents.len()
    }
}

impl ChildTreeUsage {
    /// [`Self::store_with_remote`] with no executor-run agents.
    #[cfg(test)]
    fn store(&self, walk: TreeWalk, available_memory_bytes: Option<u64>) {
        self.store_with_remote(walk, Vec::new(), available_memory_bytes);
    }

    fn store_with_remote(
        &self,
        walk: TreeWalk,
        remote_agents: Vec<RemoteAgentMemory>,
        available_memory_bytes: Option<u64>,
    ) {
        let TreeWalk {
            count,
            bytes: memory_bytes,
            agent_bytes,
            agent_processes,
        } = walk;
        let mut guard = self.inner.write().expect("child tree usage lock poisoned");
        let peak_memory_bytes = guard.as_ref().map_or(memory_bytes, |prev| {
            prev.peak_memory_bytes.max(memory_bytes)
        });
        let seq = guard.as_ref().map_or(1, |prev| prev.seq.wrapping_add(1));
        *guard = Some(ChildTreeSample {
            count,
            memory_bytes,
            peak_memory_bytes,
            agent_bytes: std::sync::Arc::new(agent_bytes),
            agent_processes: std::sync::Arc::new(agent_processes),
            remote_agents: std::sync::Arc::new(remote_agents),
            available_memory_bytes,
            seq,
            sampled_at: intent_core::now_iso(),
        });
    }

    /// Raise the high-water mark from a burst-cadence reading, without
    /// publishing it as the current sample (monorepo#2107).
    ///
    /// Only `peak_memory_bytes` moves. `count` / `memory_bytes` / `seq` keep the
    /// [`CHILD_TREE_BASE_PERIOD`] cadence they have always had, because `seq` is
    /// the spawn budget's "this reading is new" signal: seeing it change is what
    /// makes [`intent_services::ProcessRegistry`] drop the provisional charge it
    /// holds for spawns admitted since the last sample (monorepo#2063). At
    /// sub-second cadence that correction would be cleared before an admitted
    /// spawn is resident in the tree at all, and a whole burst would be admitted
    /// against one stale total — a bound that was just validated, silently
    /// loosened in the name of a telemetry field. The peak has no such consumer:
    /// it is a max over every reading ever taken, so extra readings can only
    /// make it more true.
    ///
    /// A no-op before the first full sample lands: there is no tree reading to
    /// raise yet, and seeding one here would publish a peak while
    /// `childProcesses` / `childMemoryBytes` are still `null`, breaking the
    /// all-null-or-all-present contract §5.7 gives the three fields. The
    /// sampler's first sweep is always a full one, so the window is the first
    /// few hundred milliseconds of daemon life.
    fn observe_burst(&self, memory_bytes: u64) {
        let mut guard = self.inner.write().expect("child tree usage lock poisoned");
        if let Some(sample) = guard.as_mut() {
            sample.peak_memory_bytes = sample.peak_memory_bytes.max(memory_bytes);
        }
    }

    fn load(&self) -> Option<ChildTreeSample> {
        self.inner
            .read()
            .expect("child tree usage lock poisoned")
            .clone()
    }
}

impl TreeMemoryProbe for ChildTreeUsage {
    fn sample(&self) -> Option<TreeSample> {
        // One `load()` of the whole sample: the bytes, the sequence number
        // that identifies them and the host headroom come from the same sweep
        // by construction — a `store()` cannot land between them.
        self.load().map(|s| TreeSample {
            memory_bytes: s.memory_bytes,
            seq: s.seq,
            available_memory: s.available_memory_bytes,
        })
    }

    fn agent_samples(&self) -> HashMap<AgentId, u64> {
        // The per-agent buckets from the same sweep as `sample` (monorepo#2063
        // A2): cheap clone off the Arc'd map, empty before the first sweep.
        self.load()
            .map(|s| s.agent_bytes.as_ref().clone())
            .unwrap_or_default()
    }

    fn agent_memory_snapshot(&self) -> Option<AgentMemorySnapshot> {
        // One `load()` for the stamp and the rows: `agent.memoryUsage` reports
        // a `sampledAt` that describes exactly the processes beside it, even
        // when a `store()` lands while the request is being served.
        self.load().map(|s| AgentMemorySnapshot {
            sampled_at: Some(s.sampled_at),
            processes: s.agent_processes.as_ref().clone(),
            remote: s.remote_agents.as_ref().clone(),
        })
    }
}

/// Baseline sweep interval for the descendant-tree sampler — the cadence at
/// which the published sample (`childProcesses` / `childMemoryBytes`) is
/// refreshed, to the [`CHILD_TREE_BURST_PERIOD`] granularity the loop polls at.
/// Slower than the ~1s own-process tick because this one needs a full-system
/// process refresh to reconstruct the parent/child links: ~10 ms on a
/// 1008-process macOS host (intentd#1139), re-measured at 12.5 ms median /
/// 19.9 ms p95 on a 1105-process one, i.e. ~0.25% of one core at this cadence.
const CHILD_TREE_BASE_PERIOD: Duration = Duration::from_secs(5);

/// Sweep interval while an ephemeral adapter chain is live, and the cadence at
/// which the sampler checks whether one is (monorepo#2107).
///
/// The baseline is too coarse for the case `childMemoryPeakBytes` exists to
/// serve. Every `agent.completeOnce` / `agent.enhancePrompt` quick action and
/// every model probe spawns an adapter chain that lives for **seconds**, and
/// those bursts are large and sharp: measured, 16 concurrent one-shots reached
/// 6.97 GB and were spawned and fully reaped inside 3.3 s, entirely between two
/// baseline ticks. The sampler saw `childProcesses: 0` throughout and the peak
/// never moved — a 99% under-report of a burst that a 1 Hz `ps` walk had no
/// trouble seeing, and low enough that the same burst *unbounded* read cheaper
/// than it did under the `agents.maxConcurrentAdapters` bound.
///
/// 500 ms is half the cadence that was already shown sufficient (the `ps` walk
/// the field was validated against ran at 1 Hz), which leaves margin for a
/// chain whose ramp is sharper than the ones measured. It is not free: at
/// 12.5 ms a sweep, sweeping this fast costs ~2.5% of one core, measured in
/// situ as daemon CPU going from 1.65% to 3.84% mean across the same 16-chain
/// burst. So it is spent only while chains are actually live — with none live
/// the poll is one atomic read of the adapter bound and no sweep happens at
/// all, leaving an idle or steadily-working daemon exactly as cheap as before.
///
/// The cadence holds for as long as chains are live, so a one-shot that sits
/// there until its own timeout pays it for its whole life: measured over a 25 s
/// chain, 3.2% of one core against 0.6% idle — one core of sixteen, for the
/// duration of a call that is already the pathological case.
///
/// Two residual blind spots, worth stating rather than leaving for the next
/// person to measure their way to (which is how monorepo#2107 was found):
///
/// 1. A chain born *and* reaped inside one 500 ms poll gap. Nothing observed
///    comes close — the shortest measured chain lived 2.5 s.
/// 2. Everything in the tree that never takes a slot in the adapter bound is
///    still sampled at [`CHILD_TREE_BASE_PERIOD`] only. The fast cadence keys
///    off [`intent_services::live_adapters`], so it covers the two
///    [`intent_services`] paths that go through the bound — the one-shot ACP
///    runner and the model probe — and nothing else. The auggie route of the
///    same quick actions spawns its CLI directly and takes no slot; so do
///    `host.exec` children, PTY sessions, MCP bridge servers, the Unsloth
///    server, and the tool children a long-lived agent runs. Those are mostly
///    long-lived enough for the baseline to see (an agent subtree lives for
///    minutes to hours), but a short, sharp excursion from one of them can
///    still be missed the way an adapter burst used to be.
const CHILD_TREE_BURST_PERIOD: Duration = Duration::from_millis(500);

/// Fraction of total system RAM the descendant tree may occupy before each
/// sample logs a WARN. Agents are budgeted ~1 GB each by
/// [`intent_services::compute_process_cap`], and the process cap lets that
/// reach most of RAM on a large machine, so crossing half of total RAM means
/// the daemon's children are a first-order contributor to system memory
/// pressure and the log should say so before the OS starts swapping.
const CHILD_TREE_WARN_FRACTION: f64 = 0.5;

/// Absolute WARN threshold used when total system RAM cannot be determined.
const CHILD_TREE_WARN_FALLBACK_BYTES: u64 = 8 * 1024 * 1024 * 1024;

/// The agents this machine runs for other backends, read by the sampler on
/// each published sweep.
type RemoteRoots = Arc<dyn Fn() -> Vec<RemoteAgentRoot> + Send + Sync>;

/// One pass of [`walk_descendants`]: the aggregate, the per-agent buckets and
/// the rows behind them, all from the same traversal.
#[derive(Debug)]
struct TreeWalk<K = AgentId> {
    /// Descendant processes found (the root excluded).
    count: usize,
    /// Aggregate resident bytes of those descendants.
    bytes: u64,
    /// Resident bytes credited to each registered agent root.
    agent_bytes: HashMap<K, u64>,
    /// The processes credited to each agent; a bucket's rows sum to its
    /// `agent_bytes` entry. Empty when `agent_roots` is empty.
    agent_processes: HashMap<K, Vec<ProcessSample>>,
}

impl<K: Eq + std::hash::Hash> PartialEq for TreeWalk<K> {
    fn eq(&self, other: &Self) -> bool {
        self.count == other.count
            && self.bytes == other.bytes
            && self.agent_bytes == other.agent_bytes
            && self.agent_processes == other.agent_processes
    }
}

impl<K: Eq + std::hash::Hash> Eq for TreeWalk<K> {}

impl<K> Default for TreeWalk<K> {
    fn default() -> Self {
        Self {
            count: 0,
            bytes: 0,
            agent_bytes: HashMap::new(),
            agent_processes: HashMap::new(),
        }
    }
}

/// Whose bucket a registered root opens in the sampler's walk: a local
/// agent's, or the agent at this index of the executor's roots.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum MemoryRoot {
    Local(AgentId),
    Remote(usize),
}

/// Split a sampler walk into the local buckets and the executor-run agents'
/// rows. An executor root with no process in the walk (it exited between
/// the roots snapshot and the refresh) has no row, as a local one has none.
fn split_walk(
    walk: TreeWalk<MemoryRoot>,
    remote_roots: Vec<RemoteAgentRoot>,
) -> (TreeWalk, Vec<RemoteAgentMemory>) {
    let TreeWalk {
        count,
        bytes,
        agent_bytes,
        mut agent_processes,
    } = walk;
    let local = TreeWalk {
        count,
        bytes,
        agent_bytes: agent_bytes
            .into_iter()
            .filter_map(|(root, bytes)| match root {
                MemoryRoot::Local(agent) => Some((agent, bytes)),
                MemoryRoot::Remote(_) => None,
            })
            .collect(),
        agent_processes: agent_processes
            .iter()
            .filter_map(|(root, rows)| match root {
                MemoryRoot::Local(agent) => Some((agent.clone(), rows.clone())),
                MemoryRoot::Remote(_) => None,
            })
            .collect(),
    };
    let remote = remote_roots
        .into_iter()
        .enumerate()
        .filter_map(|(index, agent)| {
            agent_processes
                .remove(&MemoryRoot::Remote(index))
                .map(|processes| RemoteAgentMemory { agent, processes })
        })
        .collect();
    (local, remote)
}

/// Aggregate process count and resident bytes, plus per-agent buckets and
/// rows, of every pid reachable from `root` through the `pid -> children`
/// adjacency, excluding `root` itself — the root is already reported as
/// `memoryBytes`, and counting it twice would inflate every bundle's tree
/// total.
///
/// `agent_roots` maps each registered agent's spawned child pid to its agent
/// id. During the walk, every descendant is additionally credited to the
/// nearest such root at or above it (an agent root is credited to its own
/// bucket, a nested agent root starts a new bucket for its own subtree), so
/// the buckets are a partition of the subset of the tree that sits under a
/// registered agent. Descendants under no registered root count only toward
/// the aggregate. One pass, O(processes) — attribution rides the existing
/// traversal instead of re-walking per agent.
///
/// `describe` yields a descendant's `(name, cmdline)` and is called only for
/// pids that land in a bucket, so a walk with no `agent_roots` — the burst
/// sweep — never pays for the strings.
///
/// Split from [`descendant_tree_usage`] so the traversal is testable without a
/// live process table. The walk is iterative and visited-guarded: a pid table
/// sampled while processes exit and get reparented can contain a cycle, and
/// recursion over a deep chain could blow the stack.
fn walk_descendants<K: Clone + Eq + std::hash::Hash>(
    children: &HashMap<sysinfo::Pid, Vec<sysinfo::Pid>>,
    memory_of: &dyn Fn(sysinfo::Pid) -> Option<u64>,
    describe: &dyn Fn(sysinfo::Pid) -> (String, String),
    root: sysinfo::Pid,
    agent_roots: &HashMap<sysinfo::Pid, K>,
) -> TreeWalk<K> {
    let mut walk = TreeWalk::default();
    let mut seen: HashSet<sysinfo::Pid> = HashSet::from([root]);
    // Each frame carries the bucket its subtree inherits: the nearest
    // registered agent root at or above it (`None` outside any agent subtree).
    let mut stack: Vec<(sysinfo::Pid, Option<&K>)> = vec![(root, None)];
    while let Some((pid, bucket)) = stack.pop() {
        for child in children.get(&pid).into_iter().flatten() {
            if !seen.insert(*child) {
                continue;
            }
            // A registered agent root opens its own bucket — including when
            // nested under another agent's subtree, so a sub-agent's usage is
            // credited to the sub-agent, not its ancestor.
            let child_bucket = agent_roots.get(child).or(bucket);
            if let Some(memory) = memory_of(*child) {
                walk.count += 1;
                walk.bytes = walk.bytes.saturating_add(memory);
                if let Some(agent) = child_bucket {
                    let slot = walk.agent_bytes.entry(agent.clone()).or_insert(0);
                    *slot = slot.saturating_add(memory);
                    let (name, cmdline) = describe(*child);
                    walk.agent_processes
                        .entry(agent.clone())
                        .or_default()
                        .push(ProcessSample {
                            pid: child.as_u32(),
                            parent_pid: pid.as_u32(),
                            name,
                            cmdline,
                            memory_bytes: memory,
                        });
                }
            }
            stack.push((*child, child_bucket));
        }
    }
    walk
}

/// Walk `root`'s descendants in the refreshed process table.
///
/// Thread rows are excluded from both the adjacency and the sums: on Linux,
/// sysinfo lists threads (`/proc/<pid>/task` entries) as `Process` rows whose
/// `memory()` is the WHOLE process's RSS and whose `parent()` is the owning
/// process, so counting them charged an N-threaded child N+1 times — up to
/// 219x inflation of `childMemoryBytes` (monorepo#2342). macOS never lists
/// thread rows, so `thread_kind()` is `None` there and nothing changes.
fn descendant_tree_usage<K: Clone + Eq + std::hash::Hash>(
    sys: &sysinfo::System,
    root: sysinfo::Pid,
    agent_roots: &HashMap<sysinfo::Pid, K>,
) -> TreeWalk<K> {
    let mut children: HashMap<sysinfo::Pid, Vec<sysinfo::Pid>> = HashMap::new();
    for (pid, proc) in sys.processes() {
        if proc.thread_kind().is_some() {
            continue;
        }
        if let Some(parent) = proc.parent() {
            children.entry(parent).or_default().push(*pid);
        }
    }
    walk_descendants(
        &children,
        &|pid| {
            sys.process(pid)
                .filter(|p| p.thread_kind().is_none())
                .map(sysinfo::Process::memory)
        },
        &|pid| {
            sys.process(pid).map_or_else(Default::default, |p| {
                // Secrets in an agent's argv (its MCP bridge token, env
                // values) never leave the sampler.
                let cmdline = cmdline_redact::redact_args(
                    p.cmd().iter().map(|arg| arg.to_string_lossy().into_owned()),
                );
                (p.name().to_string_lossy().into_owned(), cmdline)
            })
        },
        root,
        agent_roots,
    )
}

/// What one poll of the descendant-tree sampler should do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChildTreeSweep {
    /// Nothing worth the process-table refresh: no ephemeral chain is live and
    /// the baseline sample is not due yet.
    Skip,
    /// Walk the tree and fold the reading into the high-water mark only.
    Peak,
    /// Walk the tree and publish it as the current sample.
    Full,
}

/// Decide a poll (monorepo#2107). A due baseline sample always wins — the
/// published sample keeps its cadence whether or not a burst is in flight, so
/// `childProcesses` / `childMemoryBytes` / the budget's sample sequence behave
/// exactly as they did before the burst cadence existed.
fn child_tree_sweep(live_chains: usize, since_full: Duration) -> ChildTreeSweep {
    if since_full >= CHILD_TREE_BASE_PERIOD {
        ChildTreeSweep::Full
    } else if live_chains > 0 {
        ChildTreeSweep::Peak
    } else {
        ChildTreeSweep::Skip
    }
}

/// Result of one blocking sweep of the child-tree sampler, carrying the same
/// `sysinfo::System` instance back to the async loop so `UpdateKind::OnlyIfNotSet`
/// cmdline caching is preserved across ticks.
struct ChildTreeTickOutput {
    sys: sysinfo::System,
    walk: TreeWalk,
    remote: Vec<RemoteAgentMemory>,
    available_memory: Option<u64>,
    oom_kills: Vec<intent_core::workload::OomKillReport>,
}

/// Run one blocking child-tree sampler sweep on Tokio's blocking pool, moving
/// the persistent `sysinfo::System` instance in and returning it when done.
async fn run_child_tree_tick<R, L>(
    mut sys: sysinfo::System,
    pid: sysinfo::Pid,
    publish: bool,
    refresh_kind: sysinfo::ProcessRefreshKind,
    publish_refresh_kind: sysinfo::ProcessRefreshKind,
    get_remote_roots: R,
    get_local_roots: L,
) -> std::result::Result<ChildTreeTickOutput, tokio::task::JoinError>
where
    R: FnOnce() -> Vec<RemoteAgentRoot> + Send + 'static,
    L: FnOnce() -> HashMap<u32, AgentId> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        use sysinfo::ProcessesToUpdate;

        sys.refresh_processes_specifics(
            ProcessesToUpdate::All,
            true,
            if publish {
                publish_refresh_kind
            } else {
                refresh_kind
            },
        );
        // Snapshot of registered agent root pids, taken alongside the
        // process-table refresh so the buckets describe the same instant
        // as the tree they partition. Burst (peak-only) sweeps skip it:
        // `observe_burst` consumes only the aggregate bytes, so paying
        // the handles lock + per-descendant bucketing and row building
        // at sub-second cadence would buy nothing — an empty map keeps
        // the walk on its aggregate-only fast path.
        // Executor-run agents (run here for other backends) are credited
        // the same way, to buckets of their own.
        let remote = if publish {
            get_remote_roots()
        } else {
            Vec::new()
        };
        let agent_roots: HashMap<sysinfo::Pid, MemoryRoot> = if publish {
            remote
                .iter()
                .enumerate()
                .map(|(index, agent)| {
                    (
                        sysinfo::Pid::from_u32(agent.root_pid),
                        MemoryRoot::Remote(index),
                    )
                })
                .chain(get_local_roots().into_iter().map(|(root_pid, agent)| {
                    (sysinfo::Pid::from_u32(root_pid), MemoryRoot::Local(agent))
                }))
                .collect()
        } else {
            HashMap::new()
        };
        let (walk, remote) = split_walk(descendant_tree_usage(&sys, pid, &agent_roots), remote);
        let (available_memory, oom_kills) = if publish {
            // Host headroom is read only on published sweeps: it is the
            // spawn budget's second input, and the budget only consumes
            // published samples.
            sys.refresh_memory();
            let available = match sys.available_memory() {
                0 => None,
                bytes => Some(bytes),
            };
            // The daemon cannot relabel an agent's own tool results, so
            // an OOM kill inside an agent's leaf is reported here (#9809).
            let oom_kills = intent_core::workload::poll_oom_kills();
            (available, oom_kills)
        } else {
            (None, Vec::new())
        };
        ChildTreeTickOutput {
            sys,
            walk,
            remote,
            available_memory,
            oom_kills,
        }
    })
    .await
}

/// Stop a development sandbox nobody uses any more
/// (`intent_core::sandbox_idle`). A turn still running gets to finish, for at
/// most one more idle limit; no new background work starts meanwhile.
async fn stop_when_sandbox_idle(
    ttl: Duration,
    manager: Arc<AgentManager>,
    shutdown: Arc<tokio::sync::Notify>,
) {
    let mut expired_at: Option<std::time::Instant> = None;
    loop {
        let left = intent_core::sandbox_idle::remaining().unwrap_or(ttl);
        if left.is_zero() {
            let waited = expired_at
                .get_or_insert_with(std::time::Instant::now)
                .elapsed();
            if waited >= ttl || manager.list_busy().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        } else {
            expired_at = None;
            tokio::time::sleep(left).await;
        }
    }
    tracing::warn!(
        idle_limit_secs = ttl.as_secs(),
        "sandbox daemon unused past its idle limit; shutting down"
    );
    shutdown.notify_one();
}

/// Spawn the descendant-tree memory sampler backing `system.status`'s
/// `childProcesses` / `childMemoryBytes`. The daemon's own RSS
/// is a poor proxy for what it costs the machine: a single claude-code agent
/// subtree measures ~650–750 MB resident, so N live agents dwarf the ~230 MB
/// daemon. Sampling the tree is what lets a debug bundle attribute system-wide
/// memory pressure to agents instead of inferring it.
///
/// Each sample refreshes the whole process table (needed for the parent links)
/// with memory only — no CPU, no disk, no env — and logs a WARN when the tree
/// crosses [`CHILD_TREE_WARN_FRACTION`] of total RAM. The WARN is edge-
/// triggered: it fires on the crossing and re-arms only after the tree falls
/// back under the threshold, so a sustained overshoot costs one line, not one
/// per tick. Burst sweeps are checked against the threshold too — the same
/// edge-trigger, so still one line per crossing — which is how a transient
/// overshoot leaves a trace even though it never becomes the published sample.
///
/// The loop polls at [`CHILD_TREE_BURST_PERIOD`] and [`child_tree_sweep`]
/// decides what each poll costs: a full sweep every [`CHILD_TREE_BASE_PERIOD`],
/// a peak-only sweep in between while an ephemeral adapter chain is live, and
/// nothing at all otherwise. Each blocking sweep runs via
/// [`tokio::task::spawn_blocking`] (moving the same `System` in and back out)
/// so full process-table scans never stall Tokio async workers.
fn spawn_child_tree_sampler(
    manager: Arc<AgentManager>,
    remote_roots: RemoteRoots,
    usage: &Arc<ChildTreeUsage>,
) {
    use sysinfo::{ProcessRefreshKind, System, UpdateKind};

    let Ok(pid) = sysinfo::get_current_pid() else {
        tracing::warn!("cannot resolve own pid; child-process memory sampling disabled");
        return;
    };
    let mut sys = match System::new() {
        Ok(sys) => sys,
        Err(e) => {
            tracing::warn!(error = %e, "child-process memory sampling disabled");
            return;
        }
    };
    let warn_threshold = {
        sys.refresh_memory();
        match sys.total_memory() {
            0 => CHILD_TREE_WARN_FALLBACK_BYTES,
            // RAM sizes are far below 2^53 (loss-free in f64); the fraction
            // is in (0, 1) and the float→int cast saturates anyway.
            #[expect(
                clippy::cast_precision_loss,
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss
            )]
            total => (total as f64 * CHILD_TREE_WARN_FRACTION) as u64,
        }
    };

    let task_usage = usage.clone();
    intent_core::spawn_daemon(async move {
        // `without_tasks()`: on Linux, `nothing()` still enumerates every
        // `/proc/<pid>/task` directory and lists each thread as a process
        // row (monorepo#2342). The walk filters thread rows defensively,
        // but not fetching them at all keeps the sweep cheap.
        let refresh_kind = ProcessRefreshKind::nothing().with_memory().without_tasks();
        // Published sweeps also fetch each process's command line for the
        // per-agent rows — once per process (`OnlyIfNotSet`: one
        // `/proc/<pid>/cmdline` read when it first appears), and never on a
        // burst sweep, which consumes only the aggregate.
        let publish_refresh_kind = refresh_kind.with_cmd(UpdateKind::OnlyIfNotSet);
        let mut warned = false;
        let mut tick = tokio::time::interval(CHILD_TREE_BURST_PERIOD);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // `None` reads as "the baseline sample is due", so the first poll —
        // which `interval` fires immediately — always publishes a full sample.
        let mut last_full: Option<std::time::Instant> = None;
        let mut sys = Some(sys);
        loop {
            let polled_at = tick.tick().await.into_std();
            let since_full = last_full.map_or(CHILD_TREE_BASE_PERIOD, |at: std::time::Instant| {
                polled_at.saturating_duration_since(at)
            });
            let publish = match child_tree_sweep(live_adapters(), since_full) {
                ChildTreeSweep::Skip => continue,
                ChildTreeSweep::Full => true,
                ChildTreeSweep::Peak => false,
            };
            let current_sys = sys.take().expect("sys returned after each tick");
            let tick_remote_roots = remote_roots.clone();
            let tick_manager = manager.clone();
            let output = match run_child_tree_tick(
                current_sys,
                pid,
                publish,
                refresh_kind,
                publish_refresh_kind,
                move || tick_remote_roots(),
                move || tick_manager.agent_root_pids(),
            )
            .await
            {
                Ok(output) => output,
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "child-tree memory sampler tick failed; stopping sampler"
                    );
                    break;
                }
            };
            sys = Some(output.sys);
            let (count, bytes) = (output.walk.count, output.walk.bytes);
            if publish {
                task_usage.store_with_remote(output.walk, output.remote, output.available_memory);
                // Stamped from the poll instant, not from here: dating the
                // baseline from when the sweep *finished* would add its own
                // ~12 ms to every period and let the published cadence drift.
                last_full = Some(polled_at);
                for report in output.oom_kills {
                    tracing::warn!(
                        workload = %report.label,
                        oom_kills = report.new_kills,
                        "workload memory limit killed a process in this agent's tree"
                    );
                }
            } else {
                task_usage.observe_burst(bytes);
            }
            if bytes >= warn_threshold && !warned {
                warned = true;
                tracing::warn!(
                    child_processes = count,
                    child_memory_bytes = bytes,
                    warn_threshold_bytes = warn_threshold,
                    agents = manager.registry().size(),
                    max_agents = manager.registry().cap(),
                    "daemon child processes are a first-order source of system memory pressure"
                );
            } else if bytes < warn_threshold {
                warned = false;
            }
        }
    });
}

/// Runtime control for the WSS listener, shared between `DaemonControl` and
/// the lifecycle hooks (§5.12). Holds `WsApiServer` construction args plus mutable
/// state guarded by a Mutex so settings.update can start/stop the listener.
struct WsRuntimeControl {
    start_gate: tokio::sync::Mutex<()>,
    stop_generation: std::sync::atomic::AtomicU64,
    api: Arc<dyn WorkspaceApi>,
    /// Direct access to daemon-local effective settings for listener startup.
    /// Runtime hooks execute while `settings.update` holds the settings revision
    /// write gate, so calling back through `WorkspaceApi::settings_get` here
    /// would deadlock trying to acquire that gate for a read.
    settings_registry: Arc<intent_services::SettingsRegistry>,
    bus: EventBus,
    tls_cert: Option<intent_transport::TlsCertificate>,
    token_store: Option<Arc<AsyncTokenStore>>,
    ws_options: WsOptions,
    reverse_registry: Arc<PrimaryReverseRegistry>,
    /// Data directory for building pairing info provider (§5.2) in `start_ws_listener`.
    data_dir: PathBuf,
    /// The executor link every started listener serves on `/node/*`.
    executor_links: Option<Arc<intent_transport::node_link::ExecutorLinks>>,
    /// Mutable runtime state: the live `WsApiServer` (when started).
    state: tokio::sync::Mutex<WsRuntimeState>,
    /// System control surface (§5.7) for system.status/shutdown over WSS. Set via
    /// `OnceLock` after `DaemonControl` construction to break circular Arc dependency.
    control: std::sync::OnceLock<Arc<dyn SystemControl>>,
}

struct WsRuntimeState {
    ws_server: Option<WsApiServer>,
    /// Cached port for sync system.status access
    port: Option<u16>,
    /// Address set the running listener is bound to (`server.bindAddress`;
    /// one listener per address) so pairing surfaces advertise the reachable
    /// host(s), not all local IPs.
    bind_addresses: Option<Vec<std::net::IpAddr>>,
}

/// The bind set pairing and status surfaces advertise: the addresses the
/// running listener serves (without one that is not up yet, like Tailscale
/// before it connects), else the configured set.
fn advertised_bind_set(state: &WsRuntimeState) -> Option<Vec<std::net::IpAddr>> {
    match state
        .ws_server
        .as_ref()
        .map(intent_transport::WsApiServer::bound_addresses)
    {
        Some(bound) if !bound.is_empty() => Some(bound),
        _ => state.bind_addresses.clone(),
    }
}

/// Atomically check cancellation and publish the in-flight transport handle.
/// Stop either finds this handle or its generation bump prevents publication.
async fn publish_starting_ws_server(
    state: &tokio::sync::Mutex<WsRuntimeState>,
    stop_generation: &std::sync::atomic::AtomicU64,
    generation: u64,
    server: WsApiServer,
) -> intent_core::Result<()> {
    let mut state = state.lock().await;
    if stop_generation.load(std::sync::atomic::Ordering::SeqCst) != generation {
        return Err(intent_core::Error::Internal(
            "WSS start cancelled by stop".into(),
        ));
    }
    state.ws_server = Some(server);
    Ok(())
}

/// Pairing info provider for `server.pairingInfo` / `server.rotateToken` (§5.2).
/// Implemented by the daemon composition root and wired to UDS and WSS listeners.
struct DaemonPairingInfo {
    data_dir: PathBuf,
    token_store: Arc<AsyncTokenStore>,
    /// Runtime control reference to read the current bound port. Always present
    /// (`WsRuntimeControl` is always constructed; the WSS listener boot-starts
    /// only when server.wsApi.enabled is true, but can be started at runtime
    /// via settings regardless).
    ws_runtime: Arc<WsRuntimeControl>,
    /// Tunnel supervisor reference so pairing surfaces advertise the live
    /// `tc...` address (`tcAddress` / the URI's `tc=` param) while it runs.
    tunnel: Arc<tunnel::TunnelSupervisor>,
    /// Background-refreshed host identity shared with `system.status`.
    route_info: Arc<RouteInfo>,
}

impl intent_transport::ServerPairingInfo for DaemonPairingInfo {
    fn pairing_snapshot(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = intent_transport::PairingSnapshot> + Send + '_>,
    > {
        Box::pin(async move {
            let tc_address = self.tunnel.address().await;
            let state = self.ws_runtime.state.lock().await;
            intent_transport::PairingSnapshot {
                port: state.port,
                bind_addresses: advertised_bind_set(&state),
                tc_address,
            }
        })
    }

    fn host_environment(&self) -> HostEnvironment {
        self.route_info.load().2
    }

    fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }

    fn token_store(&self) -> &AsyncTokenStore {
        &self.token_store
    }

    fn node_mode(&self) -> bool {
        self.ws_runtime.api.node_mode()
    }

    fn daemon_mode(&self) -> intent_core::settings_file::DaemonMode {
        self.ws_runtime.api.daemon_mode()
    }
}

impl SystemControl for DaemonControl {
    fn daemon_version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }
    fn startup_status(&self) -> Option<intent_core::startup::StartupStatus> {
        self.startup.clone()
    }
    fn collaboration_name(&self) -> Option<String> {
        self.settings_registry
            .snapshot()
            .effective
            .sharing
            .collaboration_name()
            .map(str::to_owned)
    }

    fn status(&self) -> SystemStatus {
        // Read live port/fingerprint/client count/bind set from runtime state
        // (§5.12 fix). Use try_lock to avoid blocking; if locked, report as
        // unavailable.
        let (port, fingerprint, clients, bind_addresses) =
            if let Ok(state) = self.ws_runtime.state.try_lock() {
                let port = state.port;
                let fingerprint = state
                    .ws_server
                    .as_ref()
                    .and_then(|s| s.fingerprint().map(str::to_string));
                let clients = state
                    .ws_server
                    .as_ref()
                    .map_or(0, intent_transport::WsApiServer::client_count);
                (port, fingerprint, clients, advertised_bind_set(&state))
            } else {
                (None, None, 0, None)
            };

        let (cpu_percent, memory_bytes) = self.proc_usage.load();
        // `None` until the slower descendant-tree sampler lands its first walk.
        let child_tree = self.child_usage.load();
        // Alternative routes for remote clients: same sources and bind-set
        // semantics as `server.pairingInfo`, so a remote caller can refresh
        // its stored host list from `system.status` alone — and only learns
        // addresses the listener is actually bound to. Enumerations come from
        // the background sampler's TTL cache — never collected inline on the
        // read path; only the cheap bind-set filter runs here. With no live
        // TCP listener (UDS-only daemon, failed/stopped WSS — or the
        // try_lock contention above, matching its transient `uds` posture)
        // there are no dialable TCP routes at all, so `localIps` is empty
        // rather than the historical full enumeration.
        let (local_v4, local_v6, host_environment) = self.route_info.load();
        let local_ips = if port.is_some() {
            advertised_hosts(bind_addresses.as_deref(), &local_v4, &local_v6)
        } else {
            Vec::new()
        };
        // Live tunnel route, same availability semantics as pairing surfaces:
        // present while the sidecar runs, absent otherwise. try_lock like the
        // port/fingerprint reads above — never blocks the status path.
        let tc_address = self.tunnel.address_now();
        // Derived transport surface: UDS always serves; `tcp`/`listenMode`
        // reflect the live TCP listener state (runtime toggles included), so
        // `listenMode` is `both` while the listener is up and `uds` otherwise.
        // Under try_lock contention above `port` reads `None`, so a status
        // call racing a listener start/stop may transiently report `uds` —
        // matching the port/fingerprint/clients fallback, and self-correcting
        // on the next call.
        let tcp = port.is_some();
        // Aggregate-budget visibility (monorepo#2063): absent when the budget
        // is off, so the wire fields stay presence-detected.
        let budget = self.manager.registry().budget_status();
        // Workspaces-volume disk space from the background sampler: `None`
        // (absent on the wire) until the first sample lands or when no
        // mounted volume matches the root.
        let workspaces_disk = self.workspaces_disk.load();
        // One supervision probe serves both `updateSupported` and
        // `idleUpdateCheck.supported`.
        let update_supported = sitter_update_supported(&self.sitter_pid_path);
        let idle_update_check = self.idle_update_check(update_supported);
        SystemStatus {
            listen_mode: if tcp { "both" } else { "uds" }.to_string(),
            uds: true,
            tcp,
            port,
            clients,
            agents: self.manager.registry().size(),
            fingerprint,
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            has_display: detect_has_display(),
            max_agents: self.manager.registry().cap(),
            version: self.daemon_version().to_string(),
            build_commit: intent_transport::build_commit().map(str::to_string),
            uptime_seconds: self.start_time.elapsed().as_secs(),
            local_ips,
            tc_address,
            hostname: host_environment.hostname,
            pretty_hostname: host_environment.pretty_hostname,
            device_kind: host_environment.device_kind,
            hardware_model: host_environment.hardware_model,
            cpu_percent,
            host_cpu_percent: self.proc_usage.host_cpu_percent(),
            load_average: self.proc_usage.load_average(),
            memory_bytes,
            child_processes: child_tree.as_ref().map(|s| s.count),
            child_memory_bytes: child_tree.as_ref().map(|s| s.memory_bytes),
            child_memory_peak_bytes: child_tree.as_ref().map(|s| s.peak_memory_bytes),
            agent_memory_bytes: child_tree.as_ref().map(ChildTreeSample::agent_memory_bytes),
            agent_process_count: child_tree
                .as_ref()
                .map(ChildTreeSample::agent_process_count),
            agent_memory_budget_bytes: budget.map(|(bytes, _, _)| bytes),
            agent_memory_charged_bytes: budget.and_then(|(_, charged, _)| charged),
            queued_spawns: budget.map(|(_, _, queued)| queued),
            workspaces_disk_available_bytes: workspaces_disk.map(|(avail, _)| avail),
            workspaces_disk_total_bytes: workspaces_disk.map(|(_, total)| total),
            // Snapshot cost is O(watched roots) under one in-process mutex —
            // no filesystem or OS calls — and `None` (field absent) until the
            // backgrounded watcher registry has attached the hub.
            file_watch: self
                .watch_health
                .snapshot()
                .map(|s| intent_transport::FileWatchStatus {
                    active_streams: s.active_streams,
                    total_roots: s.total_roots,
                    failed_roots: s.failed_roots,
                }),
            // Descriptor gauge (intent-hq/intent#4390): count from the ~1s
            // own-process sampler, limit sampled once at startup — both
            // atomic/OnceLock reads, nothing touches the OS here.
            fd_count: self.proc_usage.fd_count(),
            fd_limit: fd_limit::soft_limit(),
            // Signal-free supervision probe (intent-hq/intent#3875): one
            // pidfile read + one single-process sysinfo refresh, never a
            // signal, so status stays cheap and side-effect free.
            update_supported,
            // In-flight turns: one lock read of the manager's busy set.
            busy_agents: self.manager.list_busy().len(),
            idle_update_check,
            // Two in-memory reads: the executor's open inbound links and the
            // exposed-machine connectors' link state.
            remote_links: Some((self.remote_links)()),
            runner_waits: (self.runner_waits)(),
            // Two small sysfs reads in cgroup mode (memory.current,
            // memory.events), none otherwise.
            workload_containment: Some(intent_core::workload::status()),
        }
    }

    fn host_environment(&self) -> HostEnvironment {
        self.route_info.load().2
    }

    fn request_shutdown(&self) {
        // Decide the cause before waking the serve loop, or before the stop
        // travels through the sitter and back, so a staged restart draining
        // to idle in between cannot claim the exit code.
        #[cfg(unix)]
        if self
            .idle_update_state
            .latch_shutdown_cause(ShutdownCause::Stop)
        {
            tracing::info!("shutdown cause latched: requested stop");
        }
        // The sitter forwards SIGTERM back to this daemon and then exits.
        #[cfg(unix)]
        if signal_sitter_stop_with_parent(
            &self.sitter_pid_path,
            std::os::unix::process::parent_id(),
        )
        .is_ok()
        {
            return;
        }
        // `notify_one` stores a permit if the serve loop is not yet awaiting, so
        // the shutdown is never lost to a race with a freshly-arrived RPC.
        self.shutdown.notify_one();
    }

    fn request_update(&self) -> Result<(), String> {
        if self.exact_update.active() {
            return Err("an exact-version update is already in progress".into());
        }
        signal_sitter_update(&self.sitter_pid_path)
    }

    fn exact_update_supported(&self) -> bool {
        exact_update::supported(&self.sitter_pid_path)
    }

    fn target_update_status(&self) -> Option<Value> {
        self.exact_update.status()
    }

    fn request_exact_update(&self, target: &str) -> Result<(), String> {
        self.exact_update.start(&self.sitter_pid_path, target)
    }

    fn git_credential(
        &self,
        client_pid: Option<u64>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<(String, String)>> + Send + '_>>
    {
        Box::pin(async move {
            let credential = intent_services::github_git_credential(
                Some(&self.settings_registry),
                &self.secret_source,
            )
            .await;
            // Audit trail (monorepo#884): record every grant/denial with the
            // helper's self-reported pid. The token value is never logged.
            match &credential {
                Some(_) => {
                    tracing::info!(client_pid, "git credential granted to helper over UDS");
                }
                None => {
                    tracing::debug!(
                        client_pid,
                        "git credential request denied (gate off or no token)"
                    );
                }
            }
            credential
        })
    }
}

impl intent_core::ServerControl for DaemonControl {
    fn start_ws_listener(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = intent_core::Result<u16>> + Send + '_>>
    {
        Box::pin(async move {
            if intent_core::process_policy::ProcessPolicy::current().private_test_profile() {
                return Err(intent_core::Error::InvalidParams(
                    "INTENTD_PRIVATE_TEST_PROFILE forbids the WS API listener".into(),
                ));
            }
            #[cfg(all(unix, debug_assertions))]
            if let Some(path) = std::env::var_os("INTENTD_TEST_SETTINGS_WS_START_GATE") {
                use tokio::io::AsyncReadExt;
                let mut gate = tokio::net::UnixStream::connect(path)
                    .await
                    .expect("settings start test gate");
                let _ = gate.read_u8().await;
            }
            let runtime = &self.ws_runtime;
            let generation = runtime
                .stop_generation
                .load(std::sync::atomic::Ordering::SeqCst);
            let _start = runtime.start_gate.lock().await;
            if runtime
                .stop_generation
                .load(std::sync::atomic::Ordering::SeqCst)
                != generation
            {
                return Err(intent_core::Error::Internal(
                    "WSS start cancelled by stop".into(),
                ));
            }

            // A cancelled caller can leave an in-flight transport handle.
            // Drain an unpublished start before replacing it. Also consult the
            // transport: a concurrent stop may already have cleared its port.
            let (existing_server, published_port) = {
                let state = runtime.state.lock().await;
                (state.ws_server.clone(), state.port)
            };
            if let Some(server) = existing_server {
                if published_port.is_some() {
                    if let Some(port) = server.bound_port().await {
                        return Ok(port);
                    }
                }
                server.stop().await;
                let mut state = runtime.state.lock().await;
                state.ws_server = None;
                state.port = None;
                state.bind_addresses = None;
            }

            // Read the persisted port from settings, then resolve against the
            // env seam (see `resolve_ws_listener_port` for the precedence).
            let settings = runtime.settings_registry.snapshot();
            let settings_port = settings
                .get("server.wsApi.port")
                .and_then(|value| value.as_f64())
                // Settings schema bounds the port to u16 range; the
                // float→int cast saturates anyway.
                .map(|p| {
                    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                    let p = p as u16;
                    p
                });
            let desired_port = resolve_ws_listener_port(
                std::env::var("INTENTD_TCP_PORT").ok().as_deref(),
                settings_port,
                runtime.ws_options.base_port,
            );

            let assign_port = runtime.tls_cert.is_some()
                && desired_port != 0
                && settings.ws_api_port_policy() == intent_services::WsApiPortPolicy::Unassigned;

            // Read the persisted bind address set (server.bindAddress — a
            // single IP string or a list of IP strings; monorepo#3314) so a
            // value changed since boot applies on the next listener start. An
            // invalid value is a hard error naming the setting — never
            // silently bind a different address set than the user configured.
            let bind_addresses = match settings.get("server.bindAddress") {
                Some(raw @ (serde_json::Value::String(_) | serde_json::Value::Array(_))) => {
                    let parsed: intent_core::settings_file::BindAddress =
                        serde_json::from_value(raw.clone()).map_err(|_| {
                            intent_core::Error::InvalidParams(format!(
                                "server.bindAddress {raw} is not an IP string or an array of \
                                     IP strings — fix it in config.toml ([server] bindAddress) \
                                     or via settings"
                            ))
                        })?;
                    Some(parsed.resolve().map_err(|msg| {
                        intent_core::Error::InvalidParams(format!(
                            "server.bindAddress {raw}: {msg} — fix it in config.toml \
                                 ([server] bindAddress) or via settings"
                        ))
                    })?)
                }
                _ => None,
            }
            .unwrap_or_else(|| runtime.ws_options.bind_addresses.clone());

            // Tunnel-only mode (server.tunnel.only): accept tunnel-forwarded
            // traffic only — bind loopback regardless of server.bindAddress,
            // so direct LAN connects are refused while tailcat (a local
            // process) still reaches the listener. The registry snapshot is
            // infallible and includes the schema default when the key is unset.
            let tunnel_only = settings
                .get("server.tunnel.only")
                .and_then(|value| value.as_bool())
                .unwrap_or(false);
            let mut bind_addresses = if tunnel_only {
                let loopback = vec![std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)];
                if bind_addresses != loopback {
                    tracing::info!(
                        "server.tunnel.only=true: WSS listener binding loopback only \
                         (server.bindAddress ignored while tunnel-only is on)"
                    );
                }
                loopback
            } else {
                bind_addresses
            };
            // The loopback guarantee ([`ensure_loopback_bind`]), mirroring
            // the boot path: 127.0.0.1 is always bound alongside the
            // configured set.
            ensure_loopback_bind(&mut bind_addresses);
            let bind_addresses = bind_addresses;

            // Clone ws_options and override the port + bind address set
            let mut ws_options = runtime.ws_options.clone();
            ws_options.base_port = desired_port;
            ws_options.bind_addresses = bind_addresses.clone();

            // Build a fresh WsApiServer and start it. The control is populated via
            // OnceLock after DaemonControl construction (breaking the circular Arc).
            let system_control: Option<Arc<dyn SystemControl>> = runtime.control.get().cloned();
            let mut server = if let Some(ref tls) = runtime.tls_cert {
                // Secure mode
                let token_store = runtime
                    .token_store
                    .as_ref()
                    .ok_or_else(|| {
                        intent_core::Error::Internal(
                            "token_store missing in secure mode".to_string(),
                        )
                    })?
                    .clone();
                WsApiServer::new_with_reverse(
                    runtime.api.clone(),
                    runtime.bus.clone(),
                    tls,
                    &token_store,
                    ws_options,
                    runtime.reverse_registry.clone(),
                    system_control.clone(),
                )
                .map_err(|e| intent_core::Error::Internal(e.to_string()))?
            } else {
                // Insecure mode
                WsApiServer::new_insecure_with_reverse(
                    runtime.api.clone(),
                    runtime.bus.clone(),
                    ws_options,
                    runtime.reverse_registry.clone(),
                    system_control.clone(),
                )
            };

            if let Some(links) = &runtime.executor_links {
                server.install_executor_links(links.clone());
            }
            // Install pairing info provider (§5.2) on runtime-started servers
            if let Some(ref ts) = runtime.token_store {
                let pairing_provider = Arc::new(DaemonPairingInfo {
                    data_dir: runtime.data_dir.clone(),
                    token_store: ts.clone(),
                    ws_runtime: self.ws_runtime.clone(),
                    tunnel: self.tunnel.clone(),
                    route_info: self.route_info.clone(),
                })
                    as Arc<dyn intent_transport::ServerPairingInfo>;
                server.install_pairing_info(pairing_provider);
            }

            // Publish only the handle, never readiness, so stop can cancel an
            // in-flight scan. start_gate prevents duplicate server construction.
            publish_starting_ws_server(
                &runtime.state,
                &runtime.stop_generation,
                generation,
                server.clone(),
            )
            .await?;
            let start_result = if assign_port {
                let runtime = runtime.clone();
                let cancellation = runtime.clone();
                server
                    .start_with_cancellable_port_assignment(
                        move |port| {
                            if runtime
                                .stop_generation
                                .load(std::sync::atomic::Ordering::SeqCst)
                                != generation
                            {
                                return Err(std::io::Error::new(
                                    std::io::ErrorKind::Interrupted,
                                    "WSS start cancelled by stop",
                                ));
                            }
                            runtime
                                .settings_registry
                                .persist_selected_ws_api_port(&settings, port)
                                .map_err(|e| {
                                    std::io::Error::other(format!(
                                        "could not save selected WSS port {port}: {e}"
                                    ))
                                })
                        },
                        move || {
                            cancellation
                                .stop_generation
                                .load(std::sync::atomic::Ordering::SeqCst)
                                != generation
                        },
                    )
                    .await
            } else {
                server.start().await
            };
            if start_result.is_err()
                || runtime
                    .stop_generation
                    .load(std::sync::atomic::Ordering::SeqCst)
                    != generation
            {
                server.stop().await;
                runtime.state.lock().await.ws_server = None;
            }
            let port = start_result.map_err(|e| {
                // Map bind failures to friendly, actionable error messages.
                // The bind is all-or-nothing across the configured set, and
                // the transport error names the failing address:port — keep
                // it so a partial multi-bind failure (or a port-0 run) stays
                // diagnosable, and add the actionable guidance.
                let error_msg = if e.kind() == std::io::ErrorKind::AddrInUse {
                    format!(
                        "Address already in use ({e}) — choose a different port or stop the process using it"
                    )
                } else {
                    // Other bind errors: name the setting (server.bindAddress)
                    // and include the OS error text (which carries the
                    // failing address:port).
                    format!("failed to bind (server.bindAddress): {e}")
                };
                intent_core::Error::Internal(error_msg)
            })?;

            if runtime
                .stop_generation
                .load(std::sync::atomic::Ordering::SeqCst)
                != generation
            {
                return Err(intent_core::Error::Internal(
                    "WSS start cancelled by stop".into(),
                ));
            }
            // Store server + port (acquire lock only after all awaits done)
            {
                let mut state = runtime.state.lock().await;
                if runtime
                    .stop_generation
                    .load(std::sync::atomic::Ordering::SeqCst)
                    != generation
                {
                    drop(state);
                    server.stop().await;
                    return Err(intent_core::Error::Internal(
                        "WSS start cancelled by stop".into(),
                    ));
                }
                state.ws_server = Some(server);
                state.port = Some(port);
                state.bind_addresses = Some(bind_addresses);
            }

            Ok(port)
        })
    }

    fn stop_ws_listener(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let runtime = &self.ws_runtime;
            runtime
                .stop_generation
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // Cancel a scan before waiting for the serialized start to unwind.
            let starting = runtime.state.lock().await.ws_server.clone();
            if let Some(server) = starting {
                server.stop().await;
            }
            let _start = runtime.start_gate.lock().await;
            let server = {
                let mut state = runtime.state.lock().await;
                state.port = None;
                state.bind_addresses = None;
                state.ws_server.take()
            };
            if let Some(server) = server {
                server.stop().await;
            }
        })
    }

    fn ws_listener_port(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<u16>> + Send + '_>> {
        Box::pin(async move {
            let runtime = &self.ws_runtime;
            // Extract server without holding lock across await
            let server = {
                let state = runtime.state.lock().await;
                state.ws_server.clone()
            };
            if let Some(ref s) = server {
                s.bound_port().await
            } else {
                None
            }
        })
    }

    fn is_tcp_connection(&self) -> bool {
        // Read from task-local connection context set by the transport layer.
        // Returns true for TCP (WSS) connections, false for UDS or when called
        // outside a request context.
        intent_transport::is_tcp_connection()
    }

    fn start_tunnel(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = intent_core::Result<String>> + Send + '_>>
    {
        Box::pin(async move {
            if intent_core::process_policy::ProcessPolicy::current().private_test_profile() {
                return Err(intent_core::Error::InvalidParams(
                    "INTENTD_PRIVATE_TEST_PROFILE forbids tunnels".into(),
                ));
            }
            // The tunnel forwards to the WSS port, so the listener must be up
            // (clear, actionable error otherwise — the settings hook surfaces it).
            let Some(port) = self.ws_listener_port().await else {
                return Err(intent_core::Error::InvalidParams(
                    "tunnel requires the WSS listener: enable server.wsApi.enabled first"
                        .to_string(),
                ));
            };
            // Optional self-hosted DERP relay (server.tunnel.derpUrl).
            let derp_url = self
                .settings_registry
                .get("server.tunnel.derpUrl")
                .and_then(|v| v.as_str().map(str::to_string))
                .filter(|s| !s.is_empty());
            self.tunnel.start(port, derp_url, &self.egress_policy).await
        })
    }

    fn stop_tunnel(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move { self.tunnel.stop().await })
    }

    fn tunnel_address(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + Send + '_>> {
        Box::pin(async move { self.tunnel.address().await })
    }
}

/// Fixed-token [`TokenStore`] selected only when `INTENTD_AUTH_TOKEN` is set.
/// TEST-ONLY SEAM (§13.1 E2E): lets the E2E suite authenticate a real `intentd
/// serve` daemon (WSS listener enabled) hermetically, without touching the
/// shared secrets file. Production always uses [`FileTokenStore`].
struct EnvTokenStore(String);

impl TokenStore for EnvTokenStore {
    fn load_token(&self) -> Option<String> {
        Some(self.0.clone())
    }
    fn store_token(&self, _token: &str) -> intent_core::Result<()> {
        Ok(())
    }
}

/// Select the WSS token store: a fixed env token when `INTENTD_AUTH_TOKEN` is
/// set (test-only hermetic seam, §13.1), otherwise the file-backed secrets
/// store.
fn resolve_token_store() -> Arc<dyn TokenStore> {
    match std::env::var("INTENTD_AUTH_TOKEN") {
        Ok(t) if !t.is_empty() => Arc::new(EnvTokenStore(t)),
        _ => Arc::new(FileTokenStore::default()),
    }
}

/// Pin `SettingsRegistry` keys from startup flags/env vars (§9.8 precedence:
/// defaults < config.toml < pins). A pinned key takes the flag value for the
/// process lifetime: the wire reports origin `flag`, `settings.update` /
/// `settings.reset` reject with `-32602` naming the flag, and live-reload
/// ignores the file value while pinned. An invalid pin value (e.g.
/// out-of-range `INTENTD_TCP_PORT`) refuses startup. `INTENTD_TCP_PORT=0` is
/// the E2E ephemeral-port seam, not a real port — it stays unpinned, exactly
/// like an unparseable value (matching [`ws_options_from_env`]).
fn apply_startup_pins(
    registry: &intent_services::SettingsRegistry,
    insecure: bool,
) -> anyhow::Result<()> {
    let pin = |path: &str, value: Value, flag: &str| {
        registry
            .pin(path, value, flag)
            .map_err(|e| anyhow::anyhow!("invalid startup override {flag}: {e}"))
    };
    if intent_core::process_policy::ProcessPolicy::current().private_test_profile() {
        for (path, value) in [
            ("server.bindAddress", json!("127.0.0.1")),
            ("server.wsApi.enabled", json!(false)),
            ("server.tunnel.enabled", json!(false)),
            ("server.tls.enabled", json!(true)),
            ("server.auth.enabled", json!(true)),
            ("updates.checkOnIdle", json!(false)),
            (
                "sourceControl.github.exposeGitCredentialToChildren",
                json!(false),
            ),
        ] {
            pin(
                path,
                value,
                intent_core::process_policy::PRIVATE_TEST_PROFILE_ENV,
            )?;
        }
    }
    if insecure {
        // Dev mode hard-disables TLS + bearer auth for the process lifetime.
        pin("server.tls.enabled", json!(false), "--insecure")?;
        pin("server.auth.enabled", json!(false), "--insecure")?;
    }
    if let Some(port) = std::env::var("INTENTD_TCP_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .filter(|p| *p != 0)
    {
        pin("server.wsApi.port", json!(port), "INTENTD_TCP_PORT")?;
    }
    for (env, path) in [
        ("INTENTD_IDLE_REAP_MINUTES", "agents.idleReapMinutes"),
        (
            "INTENTD_STREAM_RETENTION_HOURS",
            "events.streamRetentionHours",
        ),
    ] {
        // Unset/unparseable falls through to the file value — the same
        // semantics `Config::resolve` applies to these two knobs.
        if let Some(v) = std::env::var(env)
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
        {
            pin(path, json!(v), env)?;
        }
    }
    if let Some(dir) = std::env::var_os("INTENTD_DATA_DIR") {
        pin(
            "storage.dataDir",
            json!(dir.to_string_lossy()),
            "INTENTD_DATA_DIR",
        )?;
    }
    if let Some(dir) = std::env::var_os("INTENTD_WORKSPACES_DIR") {
        pin(
            "workspaces.root",
            json!(dir.to_string_lossy()),
            "INTENTD_WORKSPACES_DIR",
        )?;
    }
    // The base-tier replacement directory (also settable via
    // `--specialists-dir`, which `main()` folds into the env var pre-runtime).
    // The empty string counts as unset, matching the specialists service's
    // own read of the var.
    if let Some(dir) =
        std::env::var_os("INTENTD_SPECIALISTS_DIR").filter(|d| !d.as_os_str().is_empty())
    {
        pin(
            "specialists.dir",
            json!(dir.to_string_lossy()),
            "INTENTD_SPECIALISTS_DIR",
        )?;
    }
    if let Some(dir) = std::env::var_os("INTENTD_EXECUTOR_WORK_DIR")
        .filter(|d| !d.to_string_lossy().trim().is_empty())
    {
        pin(
            "remoteAgents.workDir",
            json!(dir.to_string_lossy()),
            "INTENTD_EXECUTOR_WORK_DIR",
        )?;
    }
    Ok(())
}

/// The boot-time TCP listener decision for `serve` (UDS always serves).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BootWsListener {
    /// No TCP listener at boot; the WSS listener may still be started later
    /// via the `server.wsApi.enabled` runtime toggle.
    None,
    /// `--insecure`: plain-ws TCP listener, no TLS, no bearer auth (dev only).
    InsecurePlainWs,
    /// Effective `server.wsApi.enabled` is true: secure HTTPS+WSS listener.
    SecureWss,
}

/// Resolve the boot-time TCP listener decision: `--insecure` always starts the
/// plain-ws listener (dev posture, overrides the setting); otherwise the
/// secure WSS listener boot-starts iff the effective `server.wsApi.enabled`
/// is true.
fn boot_ws_listener(insecure: bool, ws_api_enabled: bool) -> BootWsListener {
    if insecure {
        BootWsListener::InsecurePlainWs
    } else if ws_api_enabled {
        BootWsListener::SecureWss
    } else {
        BootWsListener::None
    }
}

/// Resolve the port [`start_ws_listener`](DaemonControl) binds. Precedence:
///
/// 1. `INTENTD_TCP_PORT=0` — the E2E ephemeral-port seam (the same seam
///    [`apply_startup_pins`] leaves unpinned): an OS-assigned bind (port 0)
///    wins over any settings value, so a test daemon never races another
///    process for a pre-reserved port (monorepo#1051).
/// 2. The persisted `server.wsApi.port` settings value (a nonzero
///    `INTENTD_TCP_PORT` is already pinned into settings by
///    [`apply_startup_pins`], so settings-first keeps flag > file).
/// 3. A parseable nonzero `INTENTD_TCP_PORT` when settings has no value.
/// 4. The `fallback` default (5181).
fn resolve_ws_listener_port(
    env_port: Option<&str>,
    settings_port: Option<u16>,
    fallback: u16,
) -> u16 {
    let env_port = env_port.and_then(|v| v.trim().parse::<u16>().ok());
    if env_port == Some(0) {
        return 0;
    }
    settings_port.or(env_port).unwrap_or(fallback)
}

/// Build [`WsOptions`] from the production defaults plus an optional env seam:
/// an explicit base port (`INTENTD_TCP_PORT`, `0` = OS-assigned ephemeral).
/// A §13.1 E2E seam: keeps the suite hermetic (no fixed-5180 contention).
fn ws_options_from_env() -> WsOptions {
    let mut opts = WsOptions::default();
    if let Some(port) = std::env::var("INTENTD_TCP_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
    {
        opts.base_port = port;
    }
    opts
}

/// The mode a `serve` flag selects: `--node` or `--orchestrator` (clap
/// refuses both together), else none.
fn mode_flag(node: bool, orchestrator: bool) -> Option<intent_core::settings_file::DaemonMode> {
    use intent_core::settings_file::DaemonMode;
    if node {
        Some(DaemonMode::Node)
    } else if orchestrator {
        Some(DaemonMode::Orchestrator)
    } else {
        None
    }
}

/// The mode for this run: the `serve` flag, else the persisted
/// `daemon.mode` setting. The flag never changes the setting.
fn resolve_daemon_mode(
    flag: Option<intent_core::settings_file::DaemonMode>,
    setting: intent_core::settings_file::DaemonMode,
) -> intent_core::settings_file::DaemonMode {
    flag.unwrap_or(setting)
}

/// Parse the optional `--mode` locality override (§5.14) into the transport
/// override flag: `local` ⇒ `Some(true)`, `remote` ⇒ `Some(false)`, absent ⇒
/// `None` (infer from the transport). Any other value is a hard CLI error. The
/// override is applied to the TCP/WSS listener (`host.status`); the local
/// UDS control path is always `local`.
fn parse_locality_mode(mode: Option<&str>) -> anyhow::Result<Option<bool>> {
    match mode {
        None => Ok(None),
        Some("local") => Ok(Some(true)),
        Some("remote") => Ok(Some(false)),
        Some(other) => anyhow::bail!("unsupported --mode '{other}'; expected local|remote"),
    }
}

/// Parse a boolean-ish env flag (`1`/`true`/`yes`, case-insensitive).
fn env_flag(name: &str) -> bool {
    matches!(
        std::env::var(name)
            .ok()
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref(),
        Some("1" | "true" | "yes")
    )
}

/// Map the `INTENTD_PERMISSION_POLICY` value to a [`PermissionPolicy`]
/// (`interactive`|`auto`|`allow`|`deny`, case-insensitive). Absent, blank or
/// unrecognized returns `None`: the `agents.permissionPolicy` setting (default
/// `allow`, parity with the TS acp-provider's unconditional auto-approve)
/// applies instead. A set value overrides that setting daemon-wide.
fn parse_permission_policy(raw: Option<&str>) -> Option<PermissionPolicy> {
    raw.and_then(PermissionPolicy::from_wire)
}

/// The `INTENTD_PERMISSION_POLICY` override, if set (see
/// [`parse_permission_policy`]).
fn resolve_permission_policy() -> Option<PermissionPolicy> {
    parse_permission_policy(std::env::var("INTENTD_PERMISSION_POLICY").ok().as_deref())
}

/// RAII single-instance pidfile: removes the file on drop, but only if it still
/// holds our pid (so a racing replacement is never clobbered).
struct PidFile {
    path: PathBuf,
}

impl Drop for PidFile {
    fn drop(&mut self) {
        if read_pid(&self.path) == Some(std::process::id()) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Read a pid from a pidfile, returning `None` when absent/unparseable.
fn read_pid(path: &Path) -> Option<u32> {
    std::fs::read_to_string(path)
        .ok()?
        .trim()
        .parse::<u32>()
        .ok()
}

/// Whether a process with `pid` is currently alive (signal-0 probe).
#[cfg(unix)]
fn pid_is_alive(pid: u32) -> bool {
    use nix::sys::signal::kill;
    use nix::unistd::Pid;
    // `EPERM` means the process exists but we may not signal it — still alive.
    matches!(
        kill(Pid::from_raw(pid.cast_signed()), None),
        Ok(()) | Err(nix::errno::Errno::EPERM)
    )
}

/// Whether the process at `pid` is the supervising sitter: true exactly when
/// BOTH signals hold — `pid` equals the daemon's parent pid AND the process
/// at that pid carries a sitter binary name. SIGUSR1's default disposition
/// terminates, so an unrelated process must never be a signal target, and
/// neither signal is safe alone:
///
/// - Parent equality alone proves direction, not identity: a daemon launched
///   without a sitter (shell, service manager) next to a stale pidfile whose
///   recycled pid happens to equal that parent would signal the unrelated
///   parent. The serve-mode sitter always spawns the daemon directly (see
///   intentd-sitter's supervisor), so requiring parenthood is still the
///   pid-recycling guard — `getppid` always names a live process.
/// - The name alone identifies nothing: `intentd-sitter` is only the
///   dev-build name — packaging renames the sitter binary to `intentd` at
///   release time (see intentd-sitter's crate docs, packaging/homebrew,
///   scripts/install.sh, scripts/build-deb.sh), the exact basename the
///   daemon and one-shot sitter commands also run under, so a recycled
///   pidfile pid pointing at another `intentd` process would pass a pure
///   name check.
#[cfg(unix)]
fn pid_is_sitter(pid: u32, expected_parent: u32) -> bool {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
    if pid != expected_parent {
        return false;
    }
    let pid = sysinfo::Pid::from_u32(pid);
    let Ok(mut sys) = System::new() else {
        return false;
    };
    sys.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing(),
    );
    sys.process(pid).is_some_and(|p| {
        p.name() == std::ffi::OsStr::new("intentd-sitter")
            || p.name() == std::ffi::OsStr::new("intentd")
    })
}

/// `system.requestUpdate` (§5.7): find the supervising sitter via its pidfile
/// (`<data_dir>/sitter/sitter.pid`), verify the recorded pid is the
/// supervising sitter — the daemon's direct parent AND named
/// `intentd-sitter` (dev build) or `intentd` (packaged rename; see
/// `pid_is_sitter`) — and send it SIGUSR1, the sitter's "check for updates
/// now" signal. `Err` carries the reason when the daemon is not
/// sitter-supervised (missing/unparsable/stale/recycled pidfile) or the
/// signal cannot be delivered. The pid range is clamped to `1..=i32::MAX`
/// like `lock_holder_detail`: 0 probes our own process group and larger
/// values go negative in the `i32` cast (`4294967295` → `-1`, the
/// signal-every-process-we-can broadcast target).
#[cfg(unix)]
fn signal_sitter_update(pid_path: &Path) -> Result<(), String> {
    signal_sitter_update_with_parent(pid_path, std::os::unix::process::parent_id())
}

/// Body of [`signal_sitter_update`] with the daemon's parent pid injected,
/// so unit tests can exercise the parent-pid acceptance path without the
/// test harness as the actual parent.
#[cfg(unix)]
fn signal_sitter_update_with_parent(pid_path: &Path, expected_parent: u32) -> Result<(), String> {
    let pid =
        signal_supervising_sitter(pid_path, expected_parent, nix::sys::signal::Signal::SIGUSR1)?;
    tracing::info!(
        sitter_pid = pid,
        "sent SIGUSR1 to intentd-sitter (update check requested)"
    );
    Ok(())
}

/// Send `signal` to the verified supervising sitter (see
/// [`supervising_sitter_pid`]) and return its pid.
#[cfg(unix)]
fn signal_supervising_sitter(
    pid_path: &Path,
    expected_parent: u32,
    signal: nix::sys::signal::Signal,
) -> Result<u32, String> {
    let pid = supervising_sitter_pid(pid_path, expected_parent).ok_or_else(|| {
        format!(
            "daemon is not supervised by intentd-sitter (pid in {} is not the daemon's parent)",
            pid_path.display()
        )
    })?;
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid.cast_signed()), signal)
        .map_err(|e| format!("failed to signal intentd-sitter (pid {pid}): {e}"))?;
    Ok(pid)
}

/// `system.shutdown` under a sitter: the sitter respawns a daemon that exits
/// on its own, so stop the sitter instead. It forwards SIGTERM back to this
/// daemon and exits once the daemon has.
#[cfg(unix)]
fn signal_sitter_stop_with_parent(pid_path: &Path, expected_parent: u32) -> Result<(), String> {
    let pid =
        signal_supervising_sitter(pid_path, expected_parent, nix::sys::signal::Signal::SIGTERM)?;
    tracing::info!(
        sitter_pid = pid,
        "sent SIGTERM to intentd-sitter (stop requested)"
    );
    Ok(())
}

#[cfg(not(unix))]
fn signal_sitter_update(_pid_path: &Path) -> Result<(), String> {
    Err("system.requestUpdate is not supported on this platform (no unix signals)".to_string())
}

/// Signal-free core of the supervision check shared by `system.requestUpdate`
/// and the `system.status` → `updateSupported` probe: the verified sitter pid
/// from `pid_path` when the daemon is currently sitter-supervised — pidfile
/// read, range clamp to `1..=i32::MAX` (see [`signal_sitter_update`]), and
/// [`pid_is_sitter`] parent + name verification — else `None`. Sends no
/// signals; the only OS work is one single-process sysinfo refresh inside
/// `pid_is_sitter`.
#[cfg(unix)]
fn supervising_sitter_pid(pid_path: &Path, expected_parent: u32) -> Option<u32> {
    read_pid(pid_path)
        .filter(|pid| (1..=i32::MAX as u32).contains(pid) && pid_is_sitter(*pid, expected_parent))
}

/// `system.status` → `updateSupported` (§5.7, intent-hq/intent#3875): whether
/// `system.requestUpdate` would find a supervising sitter right now.
#[cfg(unix)]
fn sitter_update_supported(pid_path: &Path) -> bool {
    supervising_sitter_pid(pid_path, std::os::unix::process::parent_id()).is_some()
}

/// Non-unix hosts have no sitter supervision (`system.requestUpdate` is
/// unsupported there), so `updateSupported` is constantly `false`.
#[cfg(not(unix))]
fn sitter_update_supported(_pid_path: &Path) -> bool {
    false
}

/// Idle-mode counterpart of [`signal_sitter_update_with_parent`]: the same
/// supervision check, but SIGUSR2 — the sitter's "check for updates and only
/// STAGE what you find" signal (it answers with SIGUSR2 to the daemon once a
/// newer version is staged; see `spawn_staged_restart_watcher`). Callers must
/// hold the [`SITTER_IDLE_RESTART`] gate: an older sitter has no SIGUSR2
/// handler and the default disposition would terminate it.
#[cfg(unix)]
fn signal_sitter_idle_update_with_parent(
    pid_path: &Path,
    expected_parent: u32,
) -> Result<(), String> {
    let pid =
        signal_supervising_sitter(pid_path, expected_parent, nix::sys::signal::Signal::SIGUSR2)?;
    tracing::info!(
        sitter_pid = pid,
        "sent SIGUSR2 to intentd-sitter (idle update check)"
    );
    Ok(())
}

/// Shared state of the sitter idle-update handshake: written by the idle
/// update requester (`timing`), the SIGUSR2 staged-restart watcher
/// (`restart_pending`, `shutdown_cause`) and the two requested-stop paths
/// (`shutdown_cause`), read by the serve loop's exit-code decision and
/// available to `system.status` reporters.
#[cfg(unix)]
struct IdleUpdateState {
    /// The sitter advertised the handshake at boot ([`SITTER_IDLE_RESTART`]).
    advertised: bool,
    /// Process start; the first idle request interval counts from here.
    boot_at: std::time::Instant,
    /// The sitter announced a staged version: the daemon exits with
    /// [`RESTART_FOR_UPDATE_EXIT_CODE`] as soon as it is idle. Suppresses
    /// further idle update requests meanwhile.
    restart_pending: std::sync::atomic::AtomicBool,
    /// Running command-mode scripts count as busy for the handshake.
    command_scripts: CommandScriptsProbe,
    /// Running provider background workers count as busy for the handshake
    /// (intent-hq/intent#10942).
    background_workers: BackgroundWorkersProbe,
    /// Other backends' remote turns, machine script runs and background
    /// workers count as busy too (intent-hq/intent#10372, #10942).
    remote_work: RemoteWorkProbe,
    /// When remote work was last seen running. The probe is sampled, so this
    /// stands in for the settle edge local runs record.
    remote_busy_at: std::sync::Mutex<Option<std::time::Instant>>,
    /// When a pending staged restart stops waiting for running command
    /// scripts ([`STAGED_RESTART_SCRIPT_WAIT_CAP`] after scripts first held
    /// it alone); `None` until then.
    script_wait_deadline: std::sync::Mutex<Option<std::time::Instant>>,
    /// Why the serve loop is shutting down, as a [`ShutdownCause`]
    /// discriminant. Latched WRITE-ONCE (compare-and-set from `Undecided`)
    /// at the moment the shutdown decision is made — before any teardown
    /// await — so a requested stop (SIGTERM / Ctrl-C / `system.shutdown`)
    /// can never be overwritten by a staged restart that lands during
    /// teardown, and vice versa. Distinct from `restart_pending`: a pending
    /// restart only becomes the exit cause if the exit-when-idle wins the
    /// latch.
    shutdown_cause: std::sync::atomic::AtomicU8,
    /// Requester bookkeeping, refreshed on every tick.
    timing: std::sync::Mutex<IdleUpdateTiming>,
}

/// The serve loop's shutdown cause (see [`IdleUpdateState::shutdown_cause`]).
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum ShutdownCause {
    /// No shutdown decision has been made yet.
    Undecided = 0,
    /// A requested stop: SIGTERM / Ctrl-C or `system.shutdown`. Exits 0.
    Stop = 1,
    /// The staged-restart exit-when-idle fired. Exits with
    /// [`RESTART_FOR_UPDATE_EXIT_CODE`] so the sitter respawns the staged
    /// version.
    RestartForUpdate = 2,
}

#[cfg(unix)]
impl ShutdownCause {
    fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::Stop,
            2 => Self::RestartForUpdate,
            _ => Self::Undecided,
        }
    }
}

/// Idle update requester bookkeeping (see [`IdleUpdateState::timing`]).
#[cfg(unix)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct IdleUpdateTiming {
    /// Start of the current continuous-idle stretch as of the last tick
    /// (`AgentManager::idle_since` combined with [`scripts_idle_since`]);
    /// `None` while a turn or a command-mode script run is in flight.
    idle_since: Option<std::time::Instant>,
    /// When SIGUSR2 was last sent (or last failed to send).
    last_request_at: Option<std::time::Instant>,
    /// Earliest instant the interval rule allows another request (the later
    /// of boot and the last request, plus the interval); `None` while the
    /// requester is disabled (handshake not advertised or `checkOnIdle` off).
    next_eligible_at: Option<std::time::Instant>,
}

#[cfg(unix)]
impl IdleUpdateState {
    /// Test constructor: no script registry, so no script ever counts.
    #[cfg(test)]
    fn new(advertised: bool) -> Self {
        Self::with_command_scripts(advertised, Arc::new(Default::default))
    }

    /// Test constructor: no remote work or background workers.
    #[cfg(test)]
    fn with_command_scripts(advertised: bool, command_scripts: CommandScriptsProbe) -> Self {
        Self::with_probes(
            advertised,
            command_scripts,
            Arc::new(Default::default),
            Arc::new(Default::default),
        )
    }

    fn with_probes(
        advertised: bool,
        command_scripts: CommandScriptsProbe,
        background_workers: BackgroundWorkersProbe,
        remote_work: RemoteWorkProbe,
    ) -> Self {
        Self {
            advertised,
            boot_at: std::time::Instant::now(),
            restart_pending: std::sync::atomic::AtomicBool::new(false),
            command_scripts,
            background_workers,
            remote_work,
            remote_busy_at: std::sync::Mutex::new(None),
            script_wait_deadline: std::sync::Mutex::new(None),
            shutdown_cause: std::sync::atomic::AtomicU8::new(ShutdownCause::Undecided as u8),
            timing: std::sync::Mutex::new(IdleUpdateTiming::default()),
        }
    }

    fn is_restart_pending(&self) -> bool {
        self.restart_pending
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn shutdown_cause(&self) -> ShutdownCause {
        ShutdownCause::from_u8(
            self.shutdown_cause
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    /// Latch the shutdown cause if none has been decided yet. Returns whether
    /// THIS call decided it; a `false` means an earlier decision stands (read
    /// it back with [`Self::shutdown_cause`]). `Undecided` is never latched.
    fn latch_shutdown_cause(&self, cause: ShutdownCause) -> bool {
        cause != ShutdownCause::Undecided
            && self
                .shutdown_cause
                .compare_exchange(
                    ShutdownCause::Undecided as u8,
                    cause as u8,
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                )
                .is_ok()
    }

    /// The exit-when-idle won the shutdown decision, so the serve loop must
    /// exit with [`RESTART_FOR_UPDATE_EXIT_CODE`].
    fn restart_exit_fired(&self) -> bool {
        self.shutdown_cause() == ShutdownCause::RestartForUpdate
    }

    /// Command runs in flight: this daemon's and other backends' machine
    /// script runs. A remote run's settle is when remote work was last
    /// seen.
    fn command_scripts(&self) -> intent_services::CommandScriptActivity {
        let local = (self.command_scripts)();
        let remote = self.remote_work();
        intent_services::CommandScriptActivity {
            in_flight: local.in_flight + remote.scripts,
            last_settled_at: local.last_settled_at.max(self.remote_busy_at()),
        }
    }

    /// Provider background workers in flight: this daemon's (local and remote
    /// agents) plus other backends' remote agents running on this machine.
    fn background_workers(&self) -> intent_services::BackgroundWorkerActivity {
        let local = (self.background_workers)();
        let remote = self.remote_work();
        intent_services::BackgroundWorkerActivity {
            in_flight: local.in_flight + remote.workers,
            last_settled_at: local.last_settled_at.max(self.remote_busy_at()),
        }
    }

    /// Turns in flight: `local` plus other backends' remote turns.
    fn busy_turns(&self, local: usize) -> usize {
        local + self.remote_work().turns
    }

    /// The local turns' idle start (`AgentManager::idle_since`), or `None`
    /// while a remote turn runs.
    fn turns_idle_since(&self, local: Option<std::time::Instant>) -> Option<std::time::Instant> {
        local.filter(|_| self.busy_turns(0) == 0)
    }

    /// Remote non-turn operations in flight on this machine: starting agents
    /// (and setup retries), workspace home opens/setups/pushes/stops/calls,
    /// and remote quick actions (`oneShot`).
    fn remote_operations_in_flight(&self) -> usize {
        self.remote_work().operations()
    }

    /// Start of the current stretch with no remote non-turn operation in
    /// flight: `None` while one is, otherwise the later of boot and the last
    /// remote work seen.
    fn remote_operations_idle_since(&self) -> Option<std::time::Instant> {
        let in_flight = self.remote_operations_in_flight();
        (in_flight == 0).then(|| {
            self.remote_busy_at()
                .map_or(self.boot_at, |t| t.max(self.boot_at))
        })
    }

    /// Combined continuous-idle start across turns, command scripts, provider
    /// background workers, and remote operations.
    fn idle_since(&self, local_turns: Option<std::time::Instant>) -> Option<std::time::Instant> {
        combined_idle_since(
            combined_idle_since(
                combined_idle_since(
                    self.turns_idle_since(local_turns),
                    scripts_idle_since(self.command_scripts(), self.boot_at),
                ),
                workers_idle_since(self.background_workers(), self.boot_at),
            ),
            self.remote_operations_idle_since(),
        )
    }

    fn remote_work(&self) -> executor::RemoteWork {
        let work = (self.remote_work)();
        if work.is_busy() {
            *self
                .remote_busy_at
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some(std::time::Instant::now());
        }
        work
    }

    fn remote_busy_at(&self) -> Option<std::time::Instant> {
        *self
            .remote_busy_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn script_wait_deadline(&self) -> Option<std::time::Instant> {
        *self
            .script_wait_deadline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_script_wait_deadline(&self, deadline: Option<std::time::Instant>) {
        *self
            .script_wait_deadline
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = deadline;
    }

    fn timing(&self) -> IdleUpdateTiming {
        *self
            .timing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_timing(&self, timing: IdleUpdateTiming) {
        *self
            .timing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = timing;
    }

    /// The `system.status` → `idleUpdateCheck` projection. `supervised` is the
    /// caller's already-evaluated supervision probe (`updateSupported`), so
    /// `supported` reads "idle checks will actually be sent": handshake
    /// advertised AND a live supervising sitter right now.
    fn status(
        &self,
        enabled: bool,
        supervised: bool,
        busy_turns: usize,
    ) -> intent_transport::IdleUpdateCheckStatus {
        let timing = self.timing();
        let now = std::time::Instant::now();
        let now_sys = std::time::SystemTime::now();
        let running_scripts = self.command_scripts().in_flight;
        let running_workers = self.background_workers().in_flight;
        let remote_ops = self.remote_operations_in_flight();
        let restart_pending = self.is_restart_pending();
        let restart_deferred_until = restart_deferred_until(
            restart_pending,
            busy_turns,
            running_scripts + running_workers + remote_ops,
            self.script_wait_deadline(),
            now,
        )
        .map(|at| instant_to_iso(at, now, now_sys));
        intent_transport::IdleUpdateCheckStatus {
            enabled,
            supported: self.advertised && supervised,
            last_requested_at: timing
                .last_request_at
                .map(|at| instant_to_iso(at, now, now_sys)),
            next_eligible_at: timing
                .next_eligible_at
                .map(|at| instant_to_iso(at, now, now_sys)),
            restart_pending,
            running_scripts,
            restart_deferred_until,
        }
    }
}

/// `idleUpdateCheck.restartDeferredUntil`: the script-wait deadline, only
/// while it actually governs the restart — a staged restart is pending, no
/// turn is in flight (turns are waited for uncapped), running command
/// scripts hold it, and the deadline has not passed.
#[cfg(unix)]
fn restart_deferred_until(
    restart_pending: bool,
    busy_turns: usize,
    running_scripts: usize,
    deadline: Option<std::time::Instant>,
    now: std::time::Instant,
) -> Option<std::time::Instant> {
    deadline.filter(|at| restart_pending && busy_turns == 0 && running_scripts > 0 && now < *at)
}

/// Project a monotonic `Instant` onto the wall clock as an RFC 3339 UTC
/// string, given one shared `(now, now_sys)` reading. Works for instants on
/// either side of `now`: `Instant::elapsed` saturates at zero for a future
/// instant (`next_eligible_at`), so the offset is taken in whichever
/// direction is non-zero.
#[cfg(unix)]
fn instant_to_iso(
    at: std::time::Instant,
    now: std::time::Instant,
    now_sys: std::time::SystemTime,
) -> String {
    let wall = if at >= now {
        now_sys.checked_add(at.saturating_duration_since(now))
    } else {
        now_sys.checked_sub(now.saturating_duration_since(at))
    };
    let secs = wall
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .and_then(|d| i64::try_from(d.as_secs()).ok())
        .unwrap_or_default();
    intent_core::iso_from_unix_secs(secs)
}

impl DaemonControl {
    /// `system.status` → `idleUpdateCheck`: `enabled` follows the live
    /// `updates.checkOnIdle` setting; the rest comes from the shared
    /// handshake state (unix) or reads as the all-off default where sitter
    /// supervision cannot exist (`runningScripts` is still reported).
    #[cfg(unix)]
    fn idle_update_check(&self, supervised: bool) -> intent_transport::IdleUpdateCheckStatus {
        let enabled = self
            .settings_registry
            .snapshot()
            .effective
            .updates
            .check_on_idle;
        let busy_turns = self
            .idle_update_state
            .busy_turns(self.manager.list_busy().len());
        self.idle_update_state
            .status(enabled, supervised, busy_turns)
    }

    #[cfg(not(unix))]
    fn idle_update_check(&self, _supervised: bool) -> intent_transport::IdleUpdateCheckStatus {
        intent_transport::IdleUpdateCheckStatus {
            enabled: self
                .settings_registry
                .snapshot()
                .effective
                .updates
                .check_on_idle,
            running_scripts: (self.command_scripts)().in_flight,
            ..intent_transport::IdleUpdateCheckStatus::default()
        }
    }
}

/// Inputs to the idle update requester decision (see
/// [`should_request_idle_update`]); the `updates.*` fields are re-read from
/// the live settings on every tick.
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IdleUpdatePolicy {
    /// The sitter advertised the handshake at boot ([`SITTER_IDLE_RESTART`]).
    advertised: bool,
    /// `updates.checkOnIdle`.
    check_on_idle: bool,
    /// `updates.idleCheckIntervalMinutes` (clamped), as a duration.
    interval: Duration,
    /// `updates.idleGraceSeconds` (clamped), as a duration.
    grace: Duration,
}

#[cfg(unix)]
impl IdleUpdatePolicy {
    fn from_settings(
        advertised: bool,
        updates: &intent_core::settings_file::UpdatesSettings,
    ) -> Self {
        Self {
            advertised,
            check_on_idle: updates.check_on_idle,
            interval: Duration::from_secs(
                u64::from(updates.effective_idle_check_interval_minutes()) * 60,
            ),
            grace: Duration::from_secs(u64::from(updates.effective_idle_grace_seconds())),
        }
    }
}

/// Pure decision for one idle update requester tick: send SIGUSR2 to the
/// sitter now exactly when the handshake is advertised, `checkOnIdle` is on,
/// no staged restart is pending, the daemon has been continuously idle
/// (`idle_since`, `None` while a turn or command script run is in flight)
/// for at least the grace,
/// and at least the interval has elapsed since the later of process start
/// and the last request (sent or failed).
#[cfg(unix)]
fn should_request_idle_update(
    now: std::time::Instant,
    boot_at: std::time::Instant,
    idle_since: Option<std::time::Instant>,
    last_request_at: Option<std::time::Instant>,
    restart_pending: bool,
    policy: &IdleUpdatePolicy,
) -> bool {
    if !policy.advertised || !policy.check_on_idle || restart_pending {
        return false;
    }
    let Some(idle_since) = idle_since else {
        return false;
    };
    if now.saturating_duration_since(idle_since) < policy.grace {
        return false;
    }
    let interval_from = last_request_at.map_or(boot_at, |last| last.max(boot_at));
    now.saturating_duration_since(interval_from) >= policy.interval
}

/// [`IdleUpdateTiming::next_eligible_at`] for one tick: the later of boot and
/// the last request plus the interval, or `None` while the requester is
/// disabled by the policy.
#[cfg(unix)]
fn next_eligible_at(
    boot_at: std::time::Instant,
    last_request_at: Option<std::time::Instant>,
    policy: &IdleUpdatePolicy,
) -> Option<std::time::Instant> {
    if !policy.advertised || !policy.check_on_idle {
        return None;
    }
    let interval_from = last_request_at.map_or(boot_at, |last| last.max(boot_at));
    interval_from.checked_add(policy.interval)
}

/// Start of the current stretch with no command-mode script run in flight:
/// `None` while one is, otherwise the later of boot and the last run's
/// settlement. Edge-stamped by the registry, so a run that starts and ends
/// between two requester ticks still restarts the grace.
#[cfg(unix)]
fn scripts_idle_since(
    activity: intent_services::CommandScriptActivity,
    boot_at: std::time::Instant,
) -> Option<std::time::Instant> {
    (activity.in_flight == 0).then(|| activity.last_settled_at.map_or(boot_at, |t| t.max(boot_at)))
}

/// Start of the current stretch with no provider background worker in flight:
/// `None` while one is, otherwise the later of boot and the last worker's
/// settlement.
#[cfg(unix)]
fn workers_idle_since(
    activity: intent_services::BackgroundWorkerActivity,
    boot_at: std::time::Instant,
) -> Option<std::time::Instant> {
    (activity.in_flight == 0).then(|| activity.last_settled_at.map_or(boot_at, |t| t.max(boot_at)))
}

/// The daemon's continuous-idle start for the requester: idle only while
/// both no turn is in flight and no command script runs, from the later of
/// the two stretches.
#[cfg(unix)]
fn combined_idle_since(
    turns_idle_since: Option<std::time::Instant>,
    scripts_idle_since: Option<std::time::Instant>,
) -> Option<std::time::Instant> {
    Some(turns_idle_since?.max(scripts_idle_since?))
}

/// What a pending staged restart does on one watcher poll (see
/// [`staged_restart_wait`]).
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StagedRestartWait {
    /// A turn is in flight: keep waiting, uncapped.
    Turns,
    /// Command scripts are running and the cap has not passed: keep waiting.
    Scripts,
    /// Scripts are still running but the cap passed: restart anyway.
    ScriptCapReached,
    /// Idle: restart now.
    Proceed,
}

/// Pure decision for one staged-restart poll. Turns win over scripts so a
/// capped script wait never restarts under an in-flight turn. The script
/// deadline is started lazily by the caller the first time scripts alone
/// hold the restart; `None` (not started yet) never counts as reached.
#[cfg(unix)]
fn staged_restart_wait(
    busy_turns: usize,
    running_scripts: usize,
    now: std::time::Instant,
    script_deadline: Option<std::time::Instant>,
) -> StagedRestartWait {
    if busy_turns > 0 {
        StagedRestartWait::Turns
    } else if running_scripts == 0 {
        StagedRestartWait::Proceed
    } else if script_deadline.is_none_or(|deadline| now < deadline) {
        StagedRestartWait::Scripts
    } else {
        StagedRestartWait::ScriptCapReached
    }
}

/// Spawn the idle update requester: every [`IDLE_UPDATE_TICK`] it reads the
/// start of the current continuous-idle stretch from
/// `AgentManager::idle_since` (maintained on the in-flight-turn edges under
/// the busy lock, so a turn that starts and ends between two ticks still
/// resets the grace; hooks, PR monitors, subscriptions, queued messages and
/// idle agents never count) combined with the running command-mode scripts
/// ([`scripts_idle_since`]), and when [`should_request_idle_update`] holds
/// and the daemon is sitter-supervised, sends the sitter SIGUSR2. A failed
/// signal is logged and still counts for the interval; an unsupervised tick
/// does not. Each tick publishes its bookkeeping to
/// [`IdleUpdateState::timing`].
#[cfg(unix)]
fn spawn_idle_update_requester(
    manager: Arc<AgentManager>,
    settings_registry: Arc<intent_services::SettingsRegistry>,
    sitter_pid_path: PathBuf,
    state: Arc<IdleUpdateState>,
) -> tokio::task::JoinHandle<()> {
    if !state.advertised {
        tracing::debug!(
            "sitter did not advertise the idle-restart handshake; idle update requests disabled"
        );
    }
    intent_core::spawn_daemon(async move {
        let mut ticker = tokio::time::interval(IDLE_UPDATE_TICK);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let now = std::time::Instant::now();
            let mut timing = state.timing();
            timing.idle_since = state.idle_since(manager.idle_since());
            let policy = IdleUpdatePolicy::from_settings(
                state.advertised,
                &settings_registry.snapshot().effective.updates,
            );
            let restart_pending = state.is_restart_pending();
            let request = should_request_idle_update(
                now,
                state.boot_at,
                timing.idle_since,
                timing.last_request_at,
                restart_pending,
                &policy,
            );
            let parent = std::os::unix::process::parent_id();
            let supervised = request && supervising_sitter_pid(&sitter_pid_path, parent).is_some();
            if supervised {
                timing.last_request_at = Some(now);
            }
            timing.next_eligible_at =
                next_eligible_at(state.boot_at, timing.last_request_at, &policy);
            state.set_timing(timing);
            if !request {
                tracing::debug!(
                    idle_secs = timing
                        .idle_since
                        .map(|t| now.saturating_duration_since(t).as_secs()),
                    restart_pending,
                    check_on_idle = policy.check_on_idle,
                    "idle update requester: tick skipped"
                );
                continue;
            }
            if !supervised {
                tracing::debug!("idle update requester: daemon is not sitter-supervised; skipped");
                continue;
            }
            if let Err(e) = signal_sitter_idle_update_with_parent(&sitter_pid_path, parent) {
                tracing::warn!(error = %e, "idle update requester: failed to signal intentd-sitter");
            }
        }
    })
}

/// Spawn the staged-restart watcher using the reserved SIGUSR2 receiver (the
/// sitter's "a newer version is staged; exit when idle"), and on receipt
/// marks the restart pending and triggers the graceful shutdown as soon as
/// `list_busy()` is empty and no command-mode script is running —
/// immediately if already idle, otherwise polled every
/// [`STAGED_RESTART_POLL`]. The turn wait has no cap (the sitter's periodic
/// check is the forced fallback); the script wait is capped at
/// [`STAGED_RESTART_SCRIPT_WAIT_CAP`] ([`staged_restart_wait`]). The serve loop then exits with
/// [`RESTART_FOR_UPDATE_EXIT_CODE`]. Installed even when the handshake was
/// not advertised so a stray SIGUSR2 cannot kill the daemon via the default
/// disposition; it is then logged and ignored. Signals received before readiness
/// remain pending until startup commits and all required services are ready.
///
/// The exit-when-idle competes for the write-once
/// [`IdleUpdateState::shutdown_cause`] latch: once a requested stop has
/// been decided (SIGTERM / `system.shutdown`), a SIGUSR2 arriving during
/// teardown is ignored and a pending restart that drains to idle mid-teardown
/// does not flip the exit code — the sitter must never respawn a daemon the
/// user explicitly stopped.
#[cfg(unix)]
fn spawn_staged_restart_watcher(
    manager: Arc<AgentManager>,
    state: Arc<IdleUpdateState>,
    shutdown: Arc<tokio::sync::Notify>,
    mut usr2: tokio::signal::unix::Signal,
    dispatch: intent_transport::startup::StartupDispatch,
    cancellation: startup::Cancellation,
) -> tokio::task::JoinHandle<()> {
    intent_core::spawn_daemon(async move {
        // Hold consumption of the bootstrap receiver while the regression proves
        // operational readiness and queues a signal before this task proceeds.
        #[cfg(debug_assertions)]
        if let Some(path) = std::env::var_os("INTENTD_TEST_STAGED_RESTART_WATCHER_GATE") {
            use tokio::io::AsyncReadExt;
            let mut gate = tokio::net::UnixStream::connect(path)
                .await
                .expect("staged restart watcher test gate");
            gate.read_u8().await.expect("release restart watcher");
        }
        // A staged update may wait through indexing, but must never interrupt
        // initialization or outrank a stop already latched during startup.
        tokio::select! {
            biased;
            () = cancellation.stopped() => return,
            () = dispatch.retired() => {},
        }
        loop {
            if usr2.recv().await.is_none() {
                return;
            }
            if !state.advertised {
                tracing::warn!(
                    "SIGUSR2 received but the supervisor did not advertise the idle-restart handshake; ignored"
                );
                continue;
            }
            if cancellation.stopping() || state.shutdown_cause() != ShutdownCause::Undecided {
                tracing::info!("SIGUSR2 received after shutdown was already decided; ignored");
                continue;
            }
            if state.is_restart_pending() {
                tracing::debug!(
                    "SIGUSR2 received while a staged update restart is already pending"
                );
                continue;
            }
            let mut script_deadline = None;
            state.set_script_wait_deadline(None);
            state
                .restart_pending
                .store(true, std::sync::atomic::Ordering::Relaxed);
            tracing::info!(
                "staged update restart accepted; exiting once no turn is in flight and no command script is running"
            );
            let mut announced_script_wait = false;
            loop {
                if cancellation.stopping() || state.shutdown_cause() != ShutdownCause::Undecided {
                    tracing::info!(
                        "shutdown already in progress; staged update restart not applied"
                    );
                    return;
                }
                let busy = state.busy_turns(manager.list_busy().len());
                let scripts = state.command_scripts().in_flight;
                let workers = state.background_workers().in_flight;
                let remote_ops = state.remote_operations_in_flight();
                let background = scripts + workers + remote_ops;
                let now = std::time::Instant::now();
                if busy == 0 && background > 0 && script_deadline.is_none() {
                    script_deadline = Some(now + STAGED_RESTART_SCRIPT_WAIT_CAP);
                    state.set_script_wait_deadline(script_deadline);
                }
                match staged_restart_wait(busy, background, now, script_deadline) {
                    StagedRestartWait::Proceed => break,
                    StagedRestartWait::ScriptCapReached => {
                        tracing::warn!(
                            scripts,
                            workers,
                            remote_ops,
                            cap_minutes = STAGED_RESTART_SCRIPT_WAIT_CAP.as_secs() / 60,
                            "staged update restart stopped waiting for running scripts/workers/remote ops; restarting anyway"
                        );
                        break;
                    }
                    StagedRestartWait::Turns => {
                        tracing::debug!(busy, "staged update restart waiting for in-flight turns");
                    }
                    StagedRestartWait::Scripts if !announced_script_wait => {
                        announced_script_wait = true;
                        tracing::info!(
                            scripts,
                            workers,
                            remote_ops,
                            cap_minutes = STAGED_RESTART_SCRIPT_WAIT_CAP.as_secs() / 60,
                            "staged update restart waiting for running scripts/workers/remote ops"
                        );
                    }
                    StagedRestartWait::Scripts => {
                        tracing::debug!(
                            scripts,
                            workers,
                            remote_ops,
                            "staged update restart waiting for running scripts/workers/remote ops"
                        );
                    }
                }
                tokio::time::sleep(STAGED_RESTART_POLL).await;
            }
            // Latch BEFORE notifying so the serve loop's own `Stop` latch on
            // wake loses to this decision; a lost race means a requested
            // stop already won and the restart must not hijack it.
            if !state.latch_shutdown_cause(ShutdownCause::RestartForUpdate) {
                tracing::info!("shutdown already in progress; staged update restart not applied");
                return;
            }
            tracing::info!(
                exit_code = RESTART_FOR_UPDATE_EXIT_CODE,
                "daemon idle; exiting for staged update restart"
            );
            shutdown.notify_one();
            return;
        }
    })
}

/// Local-transport liveness probe: a successful connect means a daemon is
/// listening. Probes the UDS on Unix and the derived named pipe on Windows.
#[cfg(unix)]
async fn uds_is_live(socket_path: &Path) -> bool {
    tokio::net::UnixStream::connect(socket_path).await.is_ok()
}

#[cfg(windows)]
#[expect(clippy::unused_async)] // signature parity with the unix UDS probe; pipe open is sync
async fn uds_is_live(socket_path: &Path) -> bool {
    use tokio::net::windows::named_pipe::ClientOptions;
    const ERROR_PIPE_BUSY: i32 = 231;
    let Ok(pipe) = intent_transport::pipe_name_for_socket_path(socket_path) else {
        return false;
    };
    match ClientOptions::new().open(&pipe) {
        Ok(_) => true,
        // Every instance momentarily taken still means a live daemon owns it.
        Err(e) => e.raw_os_error() == Some(ERROR_PIPE_BUSY),
    }
}

#[cfg(not(any(unix, windows)))]
async fn uds_is_live(_socket_path: &Path) -> bool {
    false
}

/// Enforce single-instance startup (§5.6). Refuses to start when a live daemon
/// owns the UDS or a live pid holds the pidfile; otherwise removes a stale
/// socket/pidfile whose owner is gone and claims the pidfile with our pid.
/// `data_dir_lock` proves this process holds the exclusive data-dir lock. On
/// Unix that lock dies with its holder, so while we hold it no other intentd
/// can own this data dir: a pidfile naming a live process is then stale (its
/// pid was reused after an unclean shutdown) rather than a running daemon.
async fn acquire_single_instance(
    config: &Config,
    data_dir_lock: Option<&DataDirLock>,
) -> anyhow::Result<PidFile> {
    // On Unix a leftover socket file marks a candidate daemon: probe it, and
    // remove it when its owner is gone. On Windows named pipes are per-boot
    // kernel objects with no filesystem entry, so probe the pipe directly —
    // there is nothing stale to remove.
    #[cfg(windows)]
    if uds_is_live(&config.socket_path).await {
        anyhow::bail!(
            "intentd is already running on {} — refusing to start a second instance",
            config.socket_path.display()
        );
    }
    #[cfg(not(windows))]
    if config.socket_path.exists() {
        if uds_is_live(&config.socket_path).await {
            anyhow::bail!(
                "intentd is already running on {} — refusing to start a second instance",
                config.socket_path.display()
            );
        }
        tracing::warn!(socket = %config.socket_path.display(), "removing stale socket (owner gone)");
        let _ = std::fs::remove_file(&config.socket_path);
    }

    if let Some(pid) = read_pid(&config.pid_path) {
        #[cfg(windows)]
        let holder_is_alive =
            intentd_sitter::windows::Process::open(pid, false).is_ok_and(|process| {
                process.matches_record(&config.pid_path, pid) && !process.exited().unwrap_or(false)
            });
        #[cfg(unix)]
        let holder_is_alive = pid_is_alive(pid) && data_dir_lock.is_none();
        #[cfg(windows)]
        let _ = data_dir_lock;
        if pid != std::process::id() && holder_is_alive {
            anyhow::bail!(
                "intentd is already running (pid {pid}, pidfile {}) — refusing to start a second instance",
                config.pid_path.display()
            );
        }
        tracing::warn!(pid, pidfile = %config.pid_path.display(), "removing stale pidfile (owner gone)");
        let _ = std::fs::remove_file(&config.pid_path);
    }

    #[cfg(windows)]
    intentd_sitter::windows::publish_identity(&config.pid_path)?;
    std::fs::write(&config.pid_path, std::process::id().to_string())
        .map_err(|e| anyhow::anyhow!("write pidfile {}: {e}", config.pid_path.display()))?;
    Ok(PidFile {
        path: config.pid_path.clone(),
    })
}

/// RAII exclusive `flock` on `data_dir/intentd.lock`, held for the daemon's
/// lifetime as an OS-level single-instance backstop (§5.6) independent of the
/// socket/pidfile. The kernel releases the advisory lock when the held file
/// descriptor closes on drop. The lockfile itself is intentionally NOT removed
/// on shutdown: a stale lockfile is harmless (only a live holder's lock blocks a
/// second instance), and removing it would race a concurrent acquirer.
#[cfg(unix)]
struct DataDirLock {
    _lock: nix::fcntl::Flock<std::fs::File>,
}

#[cfg(windows)]
struct DataDirLock {
    _lock: std::fs::File,
}

/// Acquire the data-dir lock (§5.6): open/create `data_dir/intentd.lock` and take
/// a non-blocking exclusive advisory `flock`. On contention another live instance
/// already holds the lock, so refuse to start — naming the probable holder (from
/// the pidfile) so logs and support bundles are actionable.
#[cfg(unix)]
fn acquire_data_dir_lock(config: &Config) -> anyhow::Result<DataDirLock> {
    use nix::fcntl::{Flock, FlockArg};
    let lock_path = config.data_dir.join("intentd.lock");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|e| anyhow::anyhow!("open data-dir lockfile {}: {e}", lock_path.display()))?;
    match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
        Ok(lock) => Ok(DataDirLock { _lock: lock }),
        Err((_, errno)) => anyhow::bail!(
            "intentd data dir {} is locked by another running instance ({}) — refusing to start a second instance",
            config.data_dir.display(),
            lock_holder_detail(&config.pid_path, errno)
        ),
    }
}

/// Describe the probable holder of a contended data-dir lock for the error
/// message above: the pidfile's pid plus a signal-0 liveness verdict (e.g.
/// `pid 12345, alive`). Falls back to the raw errno when the pidfile does not
/// implicate a holder — the flock holder and the pidfile owner are the same
/// live daemon in the normal contention case, but the pidfile is only a
/// best-effort hint, never load-bearing for the locking semantics.
///
/// Only contention (`EAGAIN`/`EWOULDBLOCK`) is attributed to the pidfile
/// owner; any other errno is a real flock failure (e.g. `ENOLCK`) and stays
/// visible as-is. Pids outside `1..=i32::MAX` are ignored: `kill(0, 0)`
/// probes our own process group and larger values go negative in the
/// `i32` cast, so a malformed pidfile would falsely read as `alive`.
#[cfg(unix)]
fn lock_holder_detail(pid_path: &Path, errno: nix::errno::Errno) -> String {
    use nix::errno::Errno;
    if errno != Errno::EAGAIN && errno != Errno::EWOULDBLOCK {
        return errno.to_string();
    }
    match read_pid(pid_path).filter(|pid| (1..=i32::MAX as u32).contains(pid)) {
        Some(pid) if pid_is_alive(pid) => format!("pid {pid}, alive"),
        // A contended flock is by definition held by a live process, so a
        // dead pidfile pid cannot be the holder — say what is actually known
        // instead of the self-contradictory "running instance (pid N, not
        // running)".
        Some(pid) => format!("stale pidfile names pid {pid} (not running); holder unknown"),
        None => errno.to_string(),
    }
}

/// Exclusive Windows handle protects startup even before the pipe is bound.
#[cfg(windows)]
fn acquire_data_dir_lock(config: &Config) -> anyhow::Result<DataDirLock> {
    use std::os::windows::fs::OpenOptionsExt;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .share_mode(0)
        .open(config.data_dir.join("intentd.lock"))?;
    Ok(DataDirLock { _lock: lock })
}

/// Spawn the periodic retention/compaction sweep (§10.2 / finding F4). When
/// `stream_retention_hours > 0` each tick deletes high-volume ephemeral
/// events (`agent:stream:*`, `file:*`, `terminal:data`, `host:exec:*`,
/// `script:output`, plus the high-churn state-notification families — see
/// `Store::delete_ephemeral_events_before`) older than the TTL, plus
/// `agent:tool:call` events older than
/// [`intent_services::retention::TOOL_CALL_RETENTION_HOURS`], while
/// preserving lifecycle/note/task events; `0` disables the event sweeps but
/// NOT the loop. Every tick also reads `agents.toolPayloadRetentionDays`
/// LIVE from the settings registry and, when it is `> 0`, compacts full
/// tool bodies older than that window into replay previews
/// (`Store::compact_tool_payloads_before`, at the live
/// `agents.historyReplayToolContentChars` cap) — so a value set later from
/// the Settings UI takes effect on the next tick without a restart. The
/// sweeps themselves are [`intent_services::retention::run_retention_tick`]
/// (testable in isolation with a fixed `now`); this loop owns only the timer
/// and the pool maintenance. The first tick waits
/// [`RETENTION_LOOP_START_DELAY`] so a short-lived daemon never starts a
/// vacuum chunk its shutdown would have to wait for. After
/// the sweeps each tick runs a time-paced freelist drain
/// ([`intent_services::retention::run_incremental_vacuum_drain`]): short
/// `PRAGMA incremental_vacuum` chunks that each hold the single write
/// connection for ≈250 ms at most, with pauses between them so queued writes
/// run, for up to 1/6 of the tick interval (intent-hq/intent#7448; effective
/// on incremental-auto-vacuum databases, a no-op otherwise — see
/// `intent_store::connect_write` for the activation story), then
/// `PRAGMA optimize` to keep planner statistics current. The sweep
/// interval is derived from the event TTL (≈4×/TTL), clamped so long TTLs
/// still sweep periodically and short ones do not busy-loop; with the event
/// sweep disabled it is the hourly ceiling. A failed sweep is logged and
/// retried on the next tick (never aborts the loop).
fn spawn_stream_retention_loop(
    store: Store,
    stream_retention_hours: u32,
    settings_registry: Arc<intent_services::SettingsRegistry>,
) -> tokio::task::JoinHandle<()> {
    let max_interval = Duration::from_secs(3600);
    let interval = if stream_retention_hours == 0 {
        tracing::info!(
            interval_secs = max_interval.as_secs(),
            "event retention sweep disabled (events.streamRetentionHours = 0); retention loop still ticks for the tool-payload sweep"
        );
        max_interval
    } else {
        let ttl = Duration::from_secs(u64::from(stream_retention_hours) * 3600);
        let interval = (ttl / 4).clamp(Duration::from_secs(300), max_interval);
        tracing::info!(
            ttl_hours = stream_retention_hours,
            tool_call_ttl_hours = intent_services::retention::TOOL_CALL_RETENTION_HOURS,
            interval_secs = interval.as_secs(),
            "event retention sweep enabled (agent:stream:*, file:*, terminal:data, host:exec:*, script:output, state-notification churn families, agent:tool:call)"
        );
        interval
    };
    let vacuum_policy = intent_services::retention::VacuumDrainPolicy::for_tick_interval(interval);
    intent_core::spawn_daemon(async move {
        let mut ticker = retention_ticker(interval);
        loop {
            ticker.tick().await;
            // Both tool-payload knobs are read live from the registry per tick.
            let settings = settings_registry.snapshot();
            intent_services::retention::run_retention_tick(
                &store,
                stream_retention_hours,
                &settings.effective,
            )
            .await;
            let drain =
                intent_services::retention::run_incremental_vacuum_drain(&store, vacuum_policy)
                    .await;
            log_incremental_vacuum_drain(&store, &drain).await;
            if let Err(e) = store.optimize().await {
                tracing::warn!(error = %e, "PRAGMA optimize failed");
            }
        }
    })
}

/// Delay before the retention loop's first tick. A vacuum chunk that is
/// already running keeps going on the sqlx worker after the loop is aborted,
/// so the final `wal_checkpoint(TRUNCATE)` in `Store::close` waits for it
/// (seconds on a loaded runner). Deferring the first sweep and drain means
/// short-lived daemons (e2e tests, quick restarts) never start one, and keeps
/// them clear of the startup burst, like [`NOTE_PAGING_CLEANUP_START_DELAY`].
const RETENTION_LOOP_START_DELAY: Duration = Duration::from_secs(30);

/// The retention loop's timer: first tick after [`RETENTION_LOOP_START_DELAY`],
/// then every `interval`.
fn retention_ticker(interval: Duration) -> tokio::time::Interval {
    let mut ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + RETENTION_LOOP_START_DELAY,
        interval,
    );
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker
}

/// Delay before the retired note paging cleanup starts, so it stays clear of
/// the startup burst of reads and writes.
const NOTE_PAGING_CLEANUP_START_DELAY: Duration = Duration::from_secs(30);

/// Spawn the one-shot retired note paging cleanup
/// ([`Store::run_retired_note_paging_cleanup`]): short batches that each hold
/// the single write connection for about 100 ms at most, with pauses between
/// them so queued writes run first. Freed pages are released later by the
/// retention loop's incremental vacuum drain. A no-op once both tables are gone.
fn spawn_retired_note_paging_cleanup(store: Store) -> tokio::task::JoinHandle<()> {
    intent_core::spawn_daemon(async move {
        tokio::time::sleep(NOTE_PAGING_CLEANUP_START_DELAY).await;
        store
            .run_retired_note_paging_cleanup(
                intent_store::note_paging_cleanup::NotePagingCleanupPolicy::default(),
            )
            .await;
    })
}

/// Log one retention tick's freelist drain: freed pages, chunk pacing, and
/// the remaining backlog with a ticks-to-drain estimate, so a large
/// freelist (intent-hq/intent#7448: 15.9 GB) is visible in the daemon log.
/// A backlog the drain cannot touch (`NothingFreed`: the database is still
/// in `auto_vacuum = NONE`, e.g. after a failed activation VACUUM) is logged
/// too. Silent when the freelist was already empty or the first chunk failed
/// (the drain warns about failures itself).
async fn log_incremental_vacuum_drain(
    store: &Store,
    drain: &intent_services::retention::VacuumDrainOutcome,
) {
    let remaining = drain.freelist_remaining.unwrap_or(0);
    if drain.pages_freed == 0 && remaining == 0 {
        return;
    }
    let page_size = store
        .page_size()
        .await
        .unwrap_or(4096)
        .max(0)
        .cast_unsigned();
    let freelist_bytes = remaining.saturating_mul(page_size);
    if drain.stop == intent_services::retention::VacuumDrainStop::NothingFreed {
        tracing::info!(
            freelist_pages = remaining,
            freelist_bytes,
            "incremental vacuum freed nothing; freelist backlog is not reclaimable (auto_vacuum not INCREMENTAL?)"
        );
        return;
    }
    tracing::info!(
        pages_freed = drain.pages_freed,
        chunks = drain.chunks,
        active_ms = drain.active.as_millis(),
        max_chunk_ms = drain.max_chunk.as_millis(),
        ms_per_page = drain.ms_per_page.map(|ms| format!("{ms:.3}")),
        freelist_pages = remaining,
        freelist_bytes,
        ticks_to_drain = drain.ticks_to_drain(),
        stop = ?drain.stop,
        "incremental vacuum released freelist pages"
    );
}

/// Spawn the periodic idempotency-key reaper (design note TB-0 §5.4). Runs
/// ~hourly: deletes `idempotency_key` rows whose `created_at` is older than 24h
/// (via `idx_idempotency_created`), bounding the dedupe store. The same tick
/// prunes per-agent stderr capture files older than 7 days under
/// `agent_log_root` (STAB-53). The first tick fires immediately so a long-lived
/// daemon trims on startup; a failed sweep is logged and retried on the next
/// tick (never aborts the loop).
fn spawn_idempotency_reap_loop(
    store: Store,
    agent_log_root: std::path::PathBuf,
) -> tokio::task::JoinHandle<()> {
    const RETENTION_HOURS: i64 = 24;
    let interval = Duration::from_secs(3600);
    tracing::info!(
        retention_hours = RETENTION_HOURS,
        interval_secs = interval.as_secs(),
        "idempotency reaper enabled"
    );
    intent_core::spawn_daemon(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let cutoff = intent_core::iso_minutes_ago(RETENTION_HOURS * 60);
            match store.reap_idempotent(&cutoff).await {
                Ok(removed) if removed > 0 => {
                    tracing::info!(removed, cutoff, "idempotency reaper trimmed dedupe keys");
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "idempotency reaper sweep failed"),
            }
            // Same cadence caps the per-minute token-rate history (§5.39) at
            // 24h — at most 1440 minute rows survive a sweep.
            match store.delete_usage_rate_before(&cutoff).await {
                Ok(removed) if removed > 0 => {
                    tracing::info!(removed, cutoff, "usage-rate reaper trimmed minute buckets");
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "usage-rate reaper sweep failed"),
            }
            let sweep_result = tokio::task::spawn_blocking({
                let root = agent_log_root.clone();
                move || {
                    intent_core::sweep_agent_logs(
                        &root,
                        Duration::from_secs(intent_core::AGENT_LOG_RETENTION_DAYS * 86_400),
                    )
                }
            })
            .await;

            match sweep_result {
                Ok(Ok(removed)) if removed > 0 => {
                    tracing::info!(removed, "agent stderr log sweep pruned old capture files");
                }
                Ok(Ok(_)) => {}
                Ok(Err(e)) => tracing::warn!(error = %e, "agent stderr log sweep failed"),
                Err(e) => tracing::warn!(error = %e, "agent stderr log sweep task failed"),
            }
        }
    })
}

/// Test hook: a gate file the watcher registry start blocks on — the thread,
/// not the task — until it exists, standing in for a macOS `fseventsd` that
/// takes seconds per `FSEventStreamStart` registration. Lets e2e tests prove
/// the listeners bind off the watcher-init critical path (monorepo#1581)
/// while init is provably still held, with no clock. NOTE: this seam is
/// compiled into release binaries too (release-mode e2e runs need it); it is
/// inert unless the namespaced env var names a path.
const TEST_WATCHER_INIT_GATE_ENV: &str = "INTENTD_TEST_WATCHER_INIT_GATE";

/// How often the watcher-init gate hook looks for its file.
const TEST_WATCHER_INIT_GATE_POLL: Duration = Duration::from_millis(20);

/// Join admitted MCP startup and health work before the final hub reap.
async fn settle_mcp_background(
    mcp_start_task: tokio::task::JoinHandle<()>,
    mcp_monitor: tokio::task::JoinHandle<()>,
) {
    // Stop was signaled at the admission fence. Each current handshake,
    // refresh/restart and process reap retains its normal completion path.
    let phase = shutdown::Phase::start("mcp_start_join");
    if mcp_start_task.await.is_ok() {
        phase.complete();
    } else {
        phase.failed();
    }
    let phase = shutdown::Phase::start("mcp_monitor_join");
    if mcp_monitor.await.is_ok() {
        phase.complete();
    } else {
        phase.failed();
    }
}

/// Parse the watcher-init gate path; anything unset or blank disables the
/// hook.
fn test_watcher_init_gate(raw: Option<&str>) -> Option<PathBuf> {
    raw.map(str::trim)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
}

/// Start the watcher registry (#611) in the background and hold it for the
/// task's lifetime: a filesystem watcher per active workspace (debounced
/// `file:*` events), a narrow `.git` metadata watch per git workspace
/// (external git operations → git-status refresh, monorepo#1397), the skills
/// watcher (`skills:changed`), and the specialists watcher
/// (`specialists:changed`), then workspace lifecycle following so workspaces
/// created/opened after boot gain watching and deleted/closed workspaces are
/// torn down without a restart.
///
/// Spawned rather than awaited inline because each `FSEvents` registration is a
/// synchronous IPC to `fseventsd` that can take seconds on a loaded machine,
/// which would otherwise delay the UDS bind past the FE sidecar's probe window
/// (monorepo#1581), and run under `block_in_place` so the blocking registration
/// cannot starve the worker driving `cmd_serve` either. The task parks after
/// startup so it owns the registry; shutdown joins its pending publishers.
fn spawn_watcher_registry_init(
    hub: Arc<intent_services::SharedWatchHub>,
    bus: EventBus,
    api: Arc<dyn WorkspaceApi>,
    refresher: Arc<GitStatusRefresher>,
    watch_health: intent_services::WatchHealth,
    presence: intent_services::worktree_presence::WorktreePresence,
    shutdown: tokio::sync::oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    intent_core::spawn_daemon(async move {
        // `block_in_place`, not a bare `spawn`: the registrations inside are
        // synchronous `fseventsd` IPC that block the calling *thread*, so
        // spawning alone would only move them onto another Tokio worker — on a
        // saturated (or single-worker) runtime that can still be the worker
        // driving `cmd_serve` toward the UDS bind. `block_in_place` hands this
        // worker's remaining tasks to another thread for the duration.
        let registry = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                if let Some(gate) = test_watcher_init_gate(
                    std::env::var(TEST_WATCHER_INIT_GATE_ENV).ok().as_deref(),
                ) {
                    tracing::warn!(
                        gate = %gate.display(),
                        "watcher registry startup: waiting for the gate file (test seam)"
                    );
                    // A *blocking* wait, standing in for the synchronous
                    // FSEvents call: a yielding `tokio::time::sleep` would not
                    // exercise worker starvation at all.
                    while !gate.exists() {
                        std::thread::sleep(TEST_WATCHER_INIT_GATE_POLL);
                    }
                }
                WatcherRegistry::start_with_health(
                    &hub,
                    bus,
                    api,
                    refresher,
                    &watch_health,
                    presence,
                )
                .await
            })
        });
        tracing::info!("watcher registry ready");
        let _ = shutdown.await;
        registry.shutdown().await;
    })
}

/// Start the `config.toml` live-reload watcher (§9.8) over the shared `hub`
/// and hold it for the task's lifetime.
///
/// The OS registration runs on the hub's registrar thread, so `start` itself
/// never blocks on `fseventsd` IPC (monorepo#1581). The task parks after
/// startup so it owns the watcher guard; shutdown joins the admitted callback.
fn spawn_config_watcher_init(
    hub: Arc<intent_services::SharedWatchHub>,
    registry: Arc<intent_services::SettingsRegistry>,
    services: Services,
    shutdown: tokio::sync::oneshot::Receiver<()>,
) -> tokio::task::JoinHandle<()> {
    intent_core::spawn_daemon(async move {
        let watcher_services = services.clone();
        let started = intent_services::ConfigWatcher::start_prepared_reload(
            &hub,
            registry,
            watcher_services.settings_revision_gate(),
            move |text, expected, admission| {
                let services = watcher_services.clone();
                async move {
                    services
                        .apply_prepared_settings_reload(text, expected, admission)
                        .await
                }
            },
        );
        let mut watcher = match started {
            Ok(watcher) => watcher,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "config.toml live-reload watcher failed to start; \
                     external edits will require a daemon restart"
                );
                return;
            }
        };
        // `start` only enqueues the directory registration on the hub's
        // registrar thread; the readiness marker below is what
        // `e2e_wss_settings_live_reload` gates its external edits on, so it
        // must not be logged until that watch is actually live.
        if watcher.ready().await {
            tracing::info!("config.toml live-reload watcher ready");
        } else {
            // Still park below rather than drop: the watcher re-subscribes
            // with capped backoff until the directory watch goes live.
            tracing::warn!(
                "config.toml live-reload watcher failed to start: the config directory \
                 watch did not go live; retrying in the background"
            );
        }
        let _ = shutdown.await;
        watcher.shutdown().await;
    })
}

async fn cmd_call(method: &str, params: Option<&str>) -> anyhow::Result<()> {
    let config = resolve_config()?;
    let params: Value = match params {
        Some(s) => {
            serde_json::from_str(s).map_err(|e| anyhow::anyhow!("invalid --params JSON: {e}"))?
        }
        None => json!({}),
    };
    let response = rpc_call(&config.socket_path, method, params.clone()).await?;
    if let Some(error) = response.get("error") {
        // Only a valid correlated error envelope may become CLI liveness.
        // In particular, never accept an ambiguous result-plus-error reply.
        if response["jsonrpc"] != "2.0"
            || response.get("result").is_some()
            || error["message"].as_str().is_none()
        {
            anyhow::bail!("invalid response from daemon");
        }
        if let Some(liveness) = client::startup_liveness_result(method, &params, error) {
            println!("{}", serde_json::to_string_pretty(&liveness)?);
            return Ok(());
        }
        eprintln!("{}", serde_json::to_string_pretty(error)?);
        anyhow::bail!("rpc error");
    }
    let result = response.get("result").cloned().unwrap_or(Value::Null);
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

/// `intentd settings` dispatcher: list (no args) / get (`<name>`) / set
/// (`<name> <value>`, `<name> --stdin`, `<name> -`, or — for sensitive
/// settings — a hidden interactive prompt), all against a running daemon
/// over the local socket.
async fn cmd_settings(
    name: Option<&str>,
    value: Option<&str>,
    use_stdin: bool,
) -> anyhow::Result<()> {
    let config = resolve_config()?;
    let Some(name) = name else {
        if use_stdin {
            anyhow::bail!("--stdin requires a setting name");
        }
        return cmd_settings_list(&config).await;
    };
    // Fetch the definition first: an unknown name fails here with the
    // daemon's own message, `sensitive` picks the input path before any
    // value is read, and the type drives the coercion.
    let response = settings_rpc(&config, "settings.get", json!({ "path": name })).await?;
    if let Some(error) = response.get("error") {
        anyhow::bail!("{}", rpc_error_text(error));
    }
    let result = response.get("result").cloned().unwrap_or(Value::Null);
    let definition = result.get("definition").cloned().unwrap_or(Value::Null);
    let sensitive = definition
        .get("sensitive")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let raw = match settings_value_source(value, use_stdin, sensitive)? {
        SettingsValueSource::Get => return print_setting_get(name, &result),
        SettingsValueSource::Stdin => read_value_from_stdin()?,
        SettingsValueSource::Prompt => prompt_sensitive_value(name)?,
        SettingsValueSource::Argv { value, warn } => {
            if warn {
                eprintln!(
                    "warning: {name} is sensitive; passing the value as a command-line \
                     argument exposes it to shell history and process listings — prefer \
                     `intentd settings {name}` (hidden prompt) or `--stdin`"
                );
            }
            value
        }
    };
    cmd_settings_set(&config, name, &definition, &raw).await
}

/// Where the value for `intentd settings <name> …` comes from. Pure decision
/// over the parsed args + the definition's `sensitive` flag, so the matrix is
/// unit-testable without a TTY or a daemon.
#[derive(Debug, PartialEq)]
enum SettingsValueSource {
    /// No value anywhere → print the setting (`settings.get`).
    Get,
    /// Explicit argv value; `warn` when the definition is sensitive (the
    /// plaintext already leaked to shell history / `ps`, but still applies).
    Argv { value: String, warn: bool },
    /// `--stdin` or a literal `-` value: read the value from stdin to EOF.
    Stdin,
    /// Sensitive setting with no value on a TTY: hidden interactive prompt.
    Prompt,
}

fn settings_value_source(
    value: Option<&str>,
    use_stdin: bool,
    sensitive: bool,
) -> anyhow::Result<SettingsValueSource> {
    let stdin_sentinel = value == Some("-");
    if use_stdin && value.is_some() && !stdin_sentinel {
        anyhow::bail!("cannot combine --stdin with a value argument");
    }
    if use_stdin || stdin_sentinel {
        return Ok(SettingsValueSource::Stdin);
    }
    match value {
        Some(v) => Ok(SettingsValueSource::Argv {
            value: v.to_string(),
            warn: sensitive,
        }),
        None if sensitive => Ok(SettingsValueSource::Prompt),
        None => Ok(SettingsValueSource::Get),
    }
}

/// Read a `--stdin` / `-` value: the whole of stdin to EOF, minus exactly
/// one trailing newline (`pipe`-friendly: `op read … | intentd settings
/// linear.token --stdin`). Never logs or echoes the value. Empty input is
/// rejected — same as the hidden prompt — so a failed upstream producer
/// (e.g. `op read` exiting with empty stdout) never silently blanks a
/// stored secret.
fn read_value_from_stdin() -> anyhow::Result<String> {
    use std::io::Read;
    let mut buf = String::new();
    std::io::stdin()
        .read_to_string(&mut buf)
        .map_err(|e| anyhow::anyhow!("failed to read value from stdin: {e}"))?;
    let value = trim_one_trailing_newline(buf);
    if value.is_empty() {
        anyhow::bail!("no value provided on stdin; nothing changed");
    }
    Ok(value)
}

/// Trim exactly one trailing newline (`\n` or `\r\n`); anything else —
/// including a second newline — is part of the value.
fn trim_one_trailing_newline(mut s: String) -> String {
    if s.ends_with('\n') {
        s.pop();
        if s.ends_with('\r') {
            s.pop();
        }
    }
    s
}

/// Prompt for a sensitive value with terminal echo disabled (`read -s`
/// style). Errors — instead of hanging — when stdin is not a TTY.
fn prompt_sensitive_value(name: &str) -> anyhow::Result<String> {
    use std::io::{IsTerminal, Write};
    if !std::io::stdin().is_terminal() {
        return Err(non_tty_sensitive_error(name));
    }
    eprint!("Enter value for {name} (input hidden): ");
    std::io::stderr().flush()?;
    let value = trim_one_trailing_newline(read_line_no_echo()?);
    if value.is_empty() {
        anyhow::bail!("no value entered; nothing changed");
    }
    Ok(value)
}

/// The non-interactive guidance for a sensitive setting with no value:
/// point at `--stdin` for scripts instead of hanging on a prompt that can
/// never be answered.
fn non_tty_sensitive_error(name: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "{name} is sensitive and no value was given; pipe the value via `--stdin` \
         (e.g. `op read op://vault/item/field | intentd settings {name} --stdin`) \
         or run interactively for a hidden prompt"
    )
}

/// Whether a hidden read is in flight, i.e. whether [`HIDDEN_READ_ORIG`]
/// holds valid terminal attributes for [`restore_echo_on_signal`] to restore.
#[cfg(unix)]
static HIDDEN_READ_ACTIVE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The original termios saved across a hidden read so the signal handler can
/// restore echo. `static mut` accessed only via raw pointers: written once by
/// [`read_line_no_echo`] (single-threaded CLI code) before handlers are
/// installed, read by the async-signal handler.
#[cfg(unix)]
static mut HIDDEN_READ_ORIG: std::mem::MaybeUninit<libc::termios> = std::mem::MaybeUninit::uninit();

/// Signal handler installed for the duration of a hidden read: terminal
/// attributes are device state, so a `Ctrl-C` / `Ctrl-Z` / kill arriving
/// while echo is disabled would otherwise hand the shell back a terminal
/// that no longer echoes. Restore the saved attributes (`tcsetattr` is
/// async-signal-safe), then re-raise with the default disposition so the
/// signal's outcome (terminate / stop) is unchanged.
#[cfg(unix)]
extern "C" fn restore_echo_on_signal(sig: libc::c_int) {
    unsafe {
        if HIDDEN_READ_ACTIVE.load(std::sync::atomic::Ordering::SeqCst) {
            libc::tcsetattr(
                libc::STDIN_FILENO,
                libc::TCSAFLUSH,
                (&raw const HIDDEN_READ_ORIG).cast(),
            );
        }
        libc::signal(sig, libc::SIG_DFL);
        libc::raise(sig);
    }
}

/// Read one line from the TTY with echo suppressed via termios; echo is
/// restored on every return path AND on cancellation: while it is disabled,
/// SIGINT/SIGTERM/SIGQUIT/SIGHUP/SIGTSTP run [`restore_echo_on_signal`],
/// which puts the terminal back before the default disposition fires (after
/// a `Ctrl-Z` + resume the read continues with echo visible — safe, just no
/// longer hidden). The newline the user types is swallowed by the suppressed
/// echo, so print one to keep output aligned.
#[cfg(unix)]
fn read_line_no_echo() -> anyhow::Result<String> {
    // Publish the saved attrs and install the restoring handlers BEFORE
    // disabling echo, so no window exists where a signal skips the restore.
    const SIGNALS: [libc::c_int; 5] = [
        libc::SIGINT,
        libc::SIGTERM,
        libc::SIGQUIT,
        libc::SIGHUP,
        libc::SIGTSTP,
    ];
    use std::io::BufRead;
    use std::sync::atomic::Ordering;
    let fd = libc::STDIN_FILENO;
    let mut orig = std::mem::MaybeUninit::<libc::termios>::uninit();
    if unsafe { libc::tcgetattr(fd, orig.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let orig = unsafe { orig.assume_init() };

    unsafe { (&raw mut HIDDEN_READ_ORIG).write(std::mem::MaybeUninit::new(orig)) };
    HIDDEN_READ_ACTIVE.store(true, Ordering::SeqCst);
    let handler = restore_echo_on_signal as extern "C" fn(libc::c_int) as libc::sighandler_t;
    let previous = SIGNALS.map(|sig| unsafe { libc::signal(sig, handler) });

    let mut noecho = orig;
    noecho.c_lflag &= !libc::ECHO;
    let result = if unsafe { libc::tcsetattr(fd, libc::TCSAFLUSH, &raw const noecho) } != 0 {
        Err(anyhow::Error::from(std::io::Error::last_os_error()))
    } else {
        let mut line = String::new();
        let read = std::io::stdin().lock().read_line(&mut line);
        let restore = unsafe { libc::tcsetattr(fd, libc::TCSAFLUSH, &raw const orig) };
        eprintln!();
        match read {
            Err(e) => Err(e.into()),
            Ok(_) if restore != 0 => Err(std::io::Error::last_os_error().into()),
            Ok(_) => Ok(line),
        }
    };

    for (sig, prev) in SIGNALS.iter().zip(previous) {
        if prev != libc::SIG_ERR {
            unsafe { libc::signal(*sig, prev) };
        }
    }
    HIDDEN_READ_ACTIVE.store(false, Ordering::SeqCst);
    result
}

/// Non-unix has no termios; keep secrets off the screen by pointing at the
/// stdin path instead of echoing a "hidden" prompt that is not.
#[cfg(not(unix))]
fn read_line_no_echo() -> anyhow::Result<String> {
    anyhow::bail!(
        "hidden input is not supported on this platform; pipe the value via `--stdin` instead"
    )
}

/// `rpc_call` wrapper for the `settings` subcommand: a connection failure
/// gains guidance to start the daemon instead of a bare socket error.
async fn settings_rpc(config: &Config, method: &str, params: Value) -> anyhow::Result<Value> {
    rpc_call(&config.socket_path, method, params)
        .await
        .map_err(|e| {
            let msg = e.to_string();
            if msg.starts_with("cannot connect to daemon") {
                anyhow::anyhow!(
                    "{msg}\nintentd does not appear to be running — start it with \
                     `intentd serve` or via the installed service"
                )
            } else {
                e
            }
        })
}

async fn cmd_settings_list(config: &Config) -> anyhow::Result<()> {
    let response = settings_rpc(config, "settings.list", json!({})).await?;
    if let Some(error) = response.get("error") {
        anyhow::bail!("{}", rpc_error_text(error));
    }
    let settings = response
        .pointer("/result/settings")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let rows: Vec<(String, String, String)> = settings
        .iter()
        .map(|s| {
            (
                s.get("path")
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_string(),
                s.get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_string(),
                display_setting_value(s.get("value").unwrap_or(&Value::Null)),
            )
        })
        .collect();
    let path_w = rows.iter().map(|r| r.0.len()).max().unwrap_or(4).max(4);
    let type_w = rows.iter().map(|r| r.1.len()).max().unwrap_or(4).max(4);
    println!("{:<path_w$}  {:<type_w$}  VALUE", "PATH", "TYPE");
    for (path, ty, value) in rows {
        println!("{path:<path_w$}  {ty:<type_w$}  {value}");
    }
    Ok(())
}

/// Print one setting (`settings.get` output shape) from the already-fetched
/// `settings.get` result: value, type, default, origin, description.
#[expect(clippy::unnecessary_wraps)] // keeps the uniform Result shape of the print_setting_* family
fn print_setting_get(name: &str, result: &Value) -> anyhow::Result<()> {
    let value = display_setting_value(result.get("value").unwrap_or(&Value::Null));
    println!("{name} = {value}");
    let definition = result.get("definition").cloned().unwrap_or(Value::Null);
    println!("  type: {}", display_setting_type(&definition));
    if let Some(default) = definition.get("defaultValue") {
        println!("  default: {}", display_setting_value(default));
    }
    if let Some(origin) = result.get("origin").and_then(Value::as_str) {
        println!("  origin: {origin}");
    }
    if let Some(description) = definition
        .get("description")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        println!("  {description}");
    }
    Ok(())
}

/// Apply one setting change: coerce `raw` against the pre-fetched
/// `definition` (from the dispatcher's `settings.get`), send
/// `settings.update`, and print the applied value (sensitive values are
/// echoed pre-redacted by the daemon — never the caller's plaintext).
async fn cmd_settings_set(
    config: &Config,
    name: &str,
    definition: &Value,
    raw: &str,
) -> anyhow::Result<()> {
    // Defense-in-depth: every sensitive definition is a string today, so
    // coercion cannot fail on one — but if a sensitive setting were ever
    // boolean/number-typed, the coercion error's `got \`{raw}\`` detail
    // would print the prompt/stdin-supplied plaintext to stderr. Strip the
    // raw value from the message for sensitive definitions.
    let sensitive = definition
        .get("sensitive")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let value = coerce_setting_value(definition, raw).map_err(|e| {
        if sensitive {
            let redacted = e.to_string().replace(raw, "********");
            anyhow::anyhow!("{name}: {redacted}")
        } else {
            anyhow::anyhow!("{name}: {e}")
        }
    })?;
    let params = json!({ "changes": [{ "path": name, "value": value }] });
    let response = settings_rpc(config, "settings.update", params).await?;
    if let Some(error) = response.get("error") {
        // Daemon-side validation (bad enum value, out-of-range number,
        // read-only) surfaces its message verbatim.
        anyhow::bail!("{}", rpc_error_text(error));
    }
    let applied = response
        .pointer("/result/applied/0/value")
        .cloned()
        .unwrap_or_else(|| {
            // Unreachable today (`settings.update` always echoes the applied
            // entry), but if the response shape ever drifts, never fall back
            // to the caller's plaintext for a sensitive setting — print the
            // daemon's redaction placeholder instead.
            if sensitive {
                json!("********")
            } else {
                value
            }
        });
    println!("{name} = {}", display_setting_value(&applied));
    if let Some(description) = definition
        .get("description")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        println!("  {description}");
    }
    Ok(())
}

/// Coerce a raw CLI string into a JSON value matching the setting
/// definition's wire `type` (§5.12): boolean → `true`/`false`, number →
/// numeric parse (integer shape preserved), enum/string → the string as-is,
/// object → parsed JSON (object or array). Enum membership and number
/// range stay with the daemon, whose `-32602` message is authoritative.
fn coerce_setting_value(definition: &Value, raw: &str) -> anyhow::Result<Value> {
    let ty = definition
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("string");
    match ty {
        "boolean" => match raw {
            "true" => Ok(json!(true)),
            "false" => Ok(json!(false)),
            _ => anyhow::bail!("expected a boolean: true or false (got `{raw}`)"),
        },
        "number" => {
            if let Ok(n) = raw.parse::<i64>() {
                return Ok(json!(n));
            }
            let n: f64 = raw
                .parse()
                .map_err(|_| anyhow::anyhow!("expected a number (got `{raw}`)"))?;
            if !n.is_finite() {
                anyhow::bail!("expected a finite number (got `{raw}`)");
            }
            Ok(json!(n))
        }
        "object" => {
            let v: Value = serde_json::from_str(raw)
                .map_err(|e| anyhow::anyhow!("expected a JSON object or array: {e}"))?;
            if !(v.is_object() || v.is_array()) {
                anyhow::bail!("expected a JSON object or array (got `{raw}`)");
            }
            Ok(v)
        }
        // Enums are strings on the wire; strings pass through as-is.
        _ => Ok(json!(raw)),
    }
}

/// Render a setting value for terminal output: unset → `(unset)`, strings
/// bare, everything else compact JSON. Sensitive values arrive pre-redacted
/// from the daemon and are printed as-is.
fn display_setting_value(value: &Value) -> String {
    match value {
        Value::Null => "(unset)".to_string(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Render a definition's type for terminal output, folding in the enum
/// values / number bounds when present.
fn display_setting_type(definition: &Value) -> String {
    let ty = definition
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("?");
    match ty {
        "enum" => {
            let values = definition
                .get("enumValues")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            format!("enum [{values}]")
        }
        "number" => {
            let mut bounds = Vec::new();
            if let Some(min) = definition.get("min").and_then(Value::as_f64) {
                bounds.push(format!("min {min}"));
            }
            if let Some(max) = definition.get("max").and_then(Value::as_f64) {
                bounds.push(format!("max {max}"));
            }
            if bounds.is_empty() {
                "number".to_string()
            } else {
                format!("number ({})", bounds.join(", "))
            }
        }
        other => other.to_string(),
    }
}

async fn cmd_status() -> ExitCode {
    let config = match resolve_config() {
        Ok(c) => c,
        Err(e) => return to_exit(Err(e)),
    };
    // Source the status from the live `system.status` control RPC (§5.7) rather
    // than guessing — a successful response is itself the liveness proof.
    match rpc_call(&config.socket_path, "system.status", json!({})).await {
        Ok(resp) if resp.get("result").is_some() => {
            print_status(&config, &resp["result"]);
            ExitCode::SUCCESS
        }
        Ok(resp)
            if resp["error"]["code"] == -32012
                && matches!(
                    resp["error"]["data"]["code"].as_str(),
                    Some("daemon-not-ready" | "daemon-startup-failed")
                ) =>
        {
            let phase = resp["error"]["data"]["startup"]["phase"]
                .as_str()
                .unwrap_or("starting");
            println!("intentd: not ready ({phase})");
            println!("  socket: {} (reachable)", config.socket_path.display());
            ExitCode::FAILURE
        }
        Ok(resp) => {
            // Reachable but the control method is unavailable (older daemon): the
            // socket answered, so it is up, but we cannot render full status.
            println!("intentd: up (status rpc unavailable)");
            println!("  socket: {}", config.socket_path.display());
            if let Some(e) = resp.get("error") {
                println!("  error: {e}");
            }
            ExitCode::SUCCESS
        }
        Err(_) => {
            println!("intentd: down");
            println!("  socket: {} (not reachable)", config.socket_path.display());
            ExitCode::FAILURE
        }
    }
}

/// Render the `system.status` result (§5.7): liveness, transports + listen mode,
/// bound port, connected clients, active agents, cert fingerprint, host caps.
fn print_status(config: &Config, r: &Value) {
    let transports = r["transports"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "(none)".to_string());
    println!("intentd: up");
    println!("  socket: {}", config.socket_path.display());
    println!("  listenMode: {}", r["listenMode"].as_str().unwrap_or("?"));
    println!("  transports: {transports}");
    match r["port"].as_u64() {
        Some(p) => println!("  port: {p}"),
        None => println!("  port: (uds-only)"),
    }
    println!("  clients: {}", r["clients"].as_u64().unwrap_or(0));
    println!("  agents: {}", r["agents"].as_u64().unwrap_or(0));
    println!(
        "  cpuPercent: {:.1}",
        r["cpuPercent"].as_f64().unwrap_or(0.0)
    );
    if let Some(host_cpu) = r["hostCpuPercent"].as_f64() {
        println!("  hostCpuPercent: {host_cpu:.1}");
    }
    if let (Some(one), Some(five), Some(fifteen)) = (
        r["loadAverage"]["one"].as_f64(),
        r["loadAverage"]["five"].as_f64(),
        r["loadAverage"]["fifteen"].as_f64(),
    ) {
        println!("  loadAverage: {one:.2}, {five:.2}, {fifteen:.2}");
    }
    println!("  memoryBytes: {}", r["memoryBytes"].as_u64().unwrap_or(0));
    if let Some(count) = r["fdCount"].as_u64() {
        match r["fdLimit"].as_u64() {
            Some(limit) => println!("  fds: {count} / {limit}"),
            None => println!("  fds: {count}"),
        }
    }
    println!(
        "  updateSupported: {}",
        r["updateSupported"].as_bool().unwrap_or(false)
    );
    println!("  busyAgents: {}", r["busyAgents"].as_u64().unwrap_or(0));
    let idle = &r["idleUpdateCheck"];
    println!(
        "  idleUpdateCheck: enabled={} supported={} restartPending={}",
        idle["enabled"].as_bool().unwrap_or(false),
        idle["supported"].as_bool().unwrap_or(false),
        idle["restartPending"].as_bool().unwrap_or(false),
    );
    println!(
        "    lastRequestedAt: {}",
        idle["lastRequestedAt"].as_str().unwrap_or("(never)")
    );
    println!(
        "    nextEligibleAt: {}",
        idle["nextEligibleAt"].as_str().unwrap_or("(disabled)")
    );
    match r["fingerprint"].as_str() {
        Some(fp) => println!("  fingerprint: {fp}"),
        None => println!("  fingerprint: (none)"),
    }
    let host = &r["host"];
    println!(
        "  host: {} / {} (hasDisplay={}, locality={})",
        host["os"].as_str().unwrap_or("?"),
        host["arch"].as_str().unwrap_or("?"),
        host["hasDisplay"].as_bool().unwrap_or(false),
        host["locality"].as_str().unwrap_or("?"),
    );
    for line in runner_waits_lines(&r["runnerWaits"]) {
        println!("{line}");
    }
}

/// `system.status.runnerWaits` for `intentd status`: per backend, each
/// launch not started yet and each lock held or awaited, with its holder.
fn runner_waits_lines(waits: &Value) -> Vec<String> {
    let Some(backends) = waits.as_array() else {
        return Vec::new();
    };
    let secs = |v: &Value| v.as_u64().unwrap_or(0) / 1000;
    let lock = |what: String, state: &Value| {
        let holder = match state.get("holder") {
            Some(h) => format!(
                "held by {} for {}s",
                h["op"].as_str().unwrap_or("?"),
                secs(&h["heldMs"])
            ),
            None => "free".to_owned(),
        };
        let waiters: Vec<String> = state["waiters"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|w| {
                format!(
                    "{} {}s",
                    w["op"].as_str().unwrap_or("?"),
                    secs(&w["waitedMs"])
                )
            })
            .collect();
        if waiters.is_empty() {
            format!("      {what}: {holder}")
        } else {
            format!("      {what}: {holder}; waiting: {}", waiters.join(", "))
        }
    };
    let mut lines = vec!["  runnerWaits:".to_owned()];
    if backends.is_empty() {
        lines.push("    (no backend runs agents here)".to_owned());
    }
    for backend in backends {
        let name = backend["backend"].as_str().unwrap_or("?");
        let launches = backend["launches"]
            .as_array()
            .map_or(&[][..], Vec::as_slice);
        let homes = backend["homeLocks"]
            .as_array()
            .map_or(&[][..], Vec::as_slice);
        let cache = backend.get("cacheLock");
        if launches.is_empty() && homes.is_empty() && cache.is_none() {
            lines.push(format!("    {name}: nothing in flight"));
            continue;
        }
        lines.push(format!("    {name}:"));
        for launch in launches {
            let home = launch["homeId"]
                .as_str()
                .map(|home| format!(" (home {home})"))
                .unwrap_or_default();
            lines.push(format!(
                "      launch {} of {}: {}{home} for {}s, {}s since it arrived",
                launch["agentId"].as_str().unwrap_or("?"),
                launch["workspaceId"].as_str().unwrap_or("?"),
                launch["stage"].as_str().unwrap_or("?"),
                secs(&launch["stageMs"]),
                secs(&launch["waitedMs"]),
            ));
        }
        for home in homes {
            lines.push(lock(
                format!(
                    "{} lock of home {}",
                    home["lock"].as_str().unwrap_or("?"),
                    home["homeId"].as_str().unwrap_or("?")
                ),
                home,
            ));
        }
        if let Some(cache) = cache {
            lines.push(lock("checkout caches' lock".to_owned(), cache));
        }
    }
    lines
}

/// Ask a running daemon to stop (§5.7): issue the graceful `system.shutdown`
/// control RPC, then escalate via the pidfile (SIGTERM → SIGKILL) with timeouts.
/// Exits non-zero only if shutdown cannot be confirmed.
#[cfg(unix)]
async fn cmd_stop() -> ExitCode {
    let config = match resolve_config() {
        Ok(c) => c,
        Err(e) => return to_exit(Err(e)),
    };
    let Some(pid) = read_pid(&config.pid_path) else {
        println!(
            "intentd: not running (no pidfile at {})",
            config.pid_path.display()
        );
        return ExitCode::SUCCESS;
    };
    if !pid_is_alive(pid) {
        println!("intentd: not running (stale pidfile for pid {pid}); cleaning up");
        let _ = std::fs::remove_file(&config.pid_path);
        return ExitCode::SUCCESS;
    }

    // (1) Politely request a graceful shutdown over the control RPC.
    let graceful = match rpc_call(&config.socket_path, "system.shutdown", json!({})).await {
        Ok(resp) if resp.get("result").is_some() => {
            println!("intentd: graceful shutdown requested (pid {pid})");
            true
        }
        _ => {
            println!("intentd: control RPC unavailable; signalling pid {pid}");
            false
        }
    };

    // (2)-(4) Wait, then escalate SIGTERM → SIGKILL with timeouts.
    #[cfg(unix)]
    {
        match run_stop_escalation(pid, graceful).await {
            StopOutcome::AlreadyDown => println!("intentd: stopped"),
            StopOutcome::Graceful => println!("intentd: stopped gracefully"),
            StopOutcome::Terminated => println!("intentd: stopped (SIGTERM)"),
            StopOutcome::Killed => println!("intentd: stopped (SIGKILL)"),
            StopOutcome::Failed => {
                eprintln!("error: could not confirm intentd shutdown (pid {pid})");
                return ExitCode::FAILURE;
            }
        }
        ExitCode::SUCCESS
    }
}

/// Confirm Windows shutdown against a retained process handle. A stale/reused
/// numeric PID never authorizes force-kill; the daemon's creation record must match.
#[cfg(windows)]
async fn cmd_stop() -> ExitCode {
    use intentd_sitter::windows::Process;
    let config = match resolve_config() {
        Ok(config) => config,
        Err(error) => return to_exit(Err(error)),
    };
    let Some(pid) = read_pid(&config.pid_path) else {
        if uds_is_live(&config.socket_path).await {
            eprintln!("error: daemon responds but its process ownership record is missing");
            return ExitCode::FAILURE;
        }
        println!("intentd: not running");
        return ExitCode::SUCCESS;
    };
    let process = match Process::open(pid, true) {
        Ok(process) => process,
        Err(error) if error.raw_os_error() == Some(87) => {
            if uds_is_live(&config.socket_path).await {
                return ExitCode::FAILURE;
            }
            println!("intentd: not running (stale pidfile)");
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("error: cannot confirm daemon ownership: {error}");
            return ExitCode::FAILURE;
        }
    };
    let owned = process.matches_record(&config.pid_path, pid);
    let rpc = tokio::time::timeout(
        Duration::from_secs(5),
        rpc_call(&config.socket_path, "system.shutdown", json!({})),
    )
    .await;
    let graceful = matches!(rpc, Ok(Ok(ref response)) if response.get("result").is_some());
    if !owned {
        eprintln!("error: shutdown unconfirmed; refusing to terminate an unverified process (pid {pid}, graceful request: {graceful})");
        return ExitCode::FAILURE;
    }
    if wait_windows_exit(&process, Duration::from_secs(5)).await {
        println!("intentd: stopped");
        return ExitCode::SUCCESS;
    }
    if process.terminate().is_ok() && wait_windows_exit(&process, Duration::from_secs(3)).await {
        println!("intentd: stopped (forced after graceful shutdown timeout)");
        ExitCode::SUCCESS
    } else {
        eprintln!("error: could not confirm intentd shutdown (pid {pid})");
        ExitCode::FAILURE
    }
}

#[cfg(windows)]
async fn wait_windows_exit(process: &intentd_sitter::windows::Process, budget: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        match process.exited() {
            Ok(true) => return true,
            Err(_) => return false,
            Ok(false) => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Run the escalation with production timeouts, using the real OS signaller.
#[cfg(unix)]
async fn run_stop_escalation(pid: u32, graceful: bool) -> StopOutcome {
    escalate_stop(
        &NixSignaller,
        pid,
        graceful,
        Duration::from_secs(5),
        Duration::from_secs(5),
        Duration::from_secs(3),
        Duration::from_millis(100),
    )
    .await
}

/// The terminal result of a stop escalation (§5.7).
#[cfg(unix)]
#[derive(Debug, PartialEq, Eq)]
enum StopOutcome {
    /// The process was already gone before any escalation.
    AlreadyDown,
    /// Exited after the graceful control RPC, before any signal.
    Graceful,
    /// Exited after SIGTERM.
    Terminated,
    /// Exited after SIGKILL.
    Killed,
    /// Still alive after SIGKILL + timeout — shutdown unconfirmed.
    Failed,
}

/// Process-signalling seam so the escalation logic is unit-testable with a fake
/// (§5.7 verification). The real impl uses `nix` signal-0/SIGTERM/SIGKILL.
#[cfg(unix)]
trait Signaller {
    fn is_alive(&self, pid: u32) -> bool;
    fn term(&self, pid: u32);
    fn kill(&self, pid: u32);
}

/// SIGTERM → SIGKILL escalation. The caller has already issued the graceful
/// control RPC; `graceful_requested` says whether to first wait for a polite
/// exit. Each phase polls liveness up to its timeout before escalating.
#[cfg(unix)]
async fn escalate_stop<S: Signaller>(
    sig: &S,
    pid: u32,
    graceful_requested: bool,
    grace: Duration,
    term_timeout: Duration,
    kill_timeout: Duration,
    poll: Duration,
) -> StopOutcome {
    if !sig.is_alive(pid) {
        return StopOutcome::AlreadyDown;
    }
    if graceful_requested && wait_for_exit(sig, pid, grace, poll).await {
        return StopOutcome::Graceful;
    }
    sig.term(pid);
    if wait_for_exit(sig, pid, term_timeout, poll).await {
        return StopOutcome::Terminated;
    }
    sig.kill(pid);
    if wait_for_exit(sig, pid, kill_timeout, poll).await {
        return StopOutcome::Killed;
    }
    StopOutcome::Failed
}

/// Poll `is_alive` until the process exits or `timeout` elapses; `true` on exit.
#[cfg(unix)]
async fn wait_for_exit<S: Signaller>(sig: &S, pid: u32, timeout: Duration, poll: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if !sig.is_alive(pid) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(poll).await;
    }
}

/// The real OS signaller (unix): signal-0 liveness probe + SIGTERM/SIGKILL.
#[cfg(unix)]
struct NixSignaller;

#[cfg(unix)]
impl Signaller for NixSignaller {
    fn is_alive(&self, pid: u32) -> bool {
        pid_is_alive(pid)
    }
    fn term(&self, pid: u32) {
        use nix::sys::signal::{kill, Signal};
        use nix::unistd::Pid;
        let _ = kill(Pid::from_raw(pid.cast_signed()), Signal::SIGTERM);
    }
    fn kill(&self, pid: u32) {
        use nix::sys::signal::{kill, Signal};
        use nix::unistd::Pid;
        let _ = kill(Pid::from_raw(pid.cast_signed()), Signal::SIGKILL);
    }
}

async fn cmd_doctor(codex_models: bool) -> ExitCode {
    // `resolve_config` parses config.toml strictly — the same gate `serve`
    // applies. A malformed file exits non-zero here with the offending key.
    let config = match resolve_config() {
        Ok(c) => c,
        Err(e) => return to_exit(Err(e)),
    };
    let mut ok = true;

    report_config_status(&config);

    match check_data_dir_writable(&config) {
        Ok(()) => println!("[ok] data dir writable: {}", config.data_dir.display()),
        Err(e) => {
            ok = false;
            println!("[FAIL] data dir not writable: {e}");
        }
    }

    match intent_store::DiagnosticStore::open(&config.db_path).await {
        Ok(store) => {
            println!("[ok] sqlite openable: {}", config.db_path.display());
            match store.migration_status().await {
                Ok(status) if status.is_current() => {
                    println!(
                        "[ok] migrations current: {} applied {:?}",
                        status.applied.len(),
                        status.applied
                    );
                    // Explicit gate on the agent_session schema (migration 0004),
                    // the persistence behind the M3 orchestration loop (§9.2).
                    if status.applied.contains(&4) {
                        println!("[ok] migration 0004 (agent_session) applied");
                    } else {
                        ok = false;
                        println!("[FAIL] migration 0004 (agent_session) missing");
                    }
                }
                Ok(status) => {
                    ok = false;
                    println!(
                        "[FAIL] migrations not current: expected {:?}, applied {:?}",
                        status.expected, status.applied
                    );
                }
                Err(e) => {
                    ok = false;
                    println!("[FAIL] migration status: {e}");
                }
            }

            // DB health checks (STAB-15 observability)
            if !report_db_health(&store, &config.data_dir).await {
                ok = false;
            }
            store.close().await;
        }
        Err(e) => {
            ok = false;
            println!("[FAIL] sqlite/migrations: {e}");
        }
    }

    report_provider_availability(&config, codex_models).await;

    // §5.7 additions: ports-free window, cert validity, GitHub token presence,
    // context-engine availability, and host display/locality. The first two are
    // gating; the rest are graceful-degradation reports (never fatal, G6).
    if !check_ports_free() {
        ok = false;
    }
    if !check_cert_validity(&config) {
        ok = false;
    }
    report_github_token();
    report_context_engine().await;
    report_host_capabilities();
    report_fd_limit();
    report_cow_support(&config);
    report_workload_containment(&config).await;

    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Process descriptor limit (`RLIMIT_NOFILE`), informational only: `serve`
/// raises the soft limit at startup (intent-hq/intent#4390), so this reports
/// the limit `doctor` itself inherited, never a failure.
/// Workload memory containment (#9809) as the running daemon applied it: the
/// mode, and the reason with the fix when its cgroup is not used. Never fatal.
async fn report_workload_containment(config: &Config) {
    let status =
        client::rpc_call(&config.socket_path, "system.status", serde_json::json!({})).await;
    let Some(containment) = status
        .ok()
        .and_then(|r| r.get("result")?.get("workloadContainment").cloned())
    else {
        println!("[--] workload memory containment: daemon not running (start it to check)");
        return;
    };
    let reason = containment["reason"].as_str().unwrap_or("");
    match containment["mode"].as_str() {
        Some("cgroup") => println!(
            "[ok] workload memory containment: cgroup, ceiling {} MB",
            containment["memoryMaxBytes"].as_u64().unwrap_or(0) / (1024 * 1024)
        ),
        Some("oomScoreAdj") => println!(
            "[--] workload memory containment: OOM score only ({reason}); for a memory box run intentd as root or in a systemd unit with Delegate=memory pids"
        ),
        _ => println!("[--] workload memory containment: none ({reason})"),
    }
}

fn report_fd_limit() {
    match fd_limit::read() {
        Ok((soft, hard)) => println!(
            "[ok] fd limit: soft={soft} hard={}",
            fd_limit::fmt_hard(hard)
        ),
        Err(e) => println!("[--] fd limit: unavailable ({e})"),
    }
}

/// §5.7 ports-free check: probe the WSS listen port `serve` will actually bind.
/// Honours the same `INTENTD_TCP_PORT` seam the daemon reads (§13.1 E2E), and
/// falls back to `DEFAULT_PORT` otherwise. Fails when the port cannot be bound
/// — the listener would exit immediately with the same error, so surface it
/// here before `serve` is attempted.
fn check_ports_free() -> bool {
    use intent_transport::lifecycle::DEFAULT_PORT;
    let port = std::env::var("INTENTD_TCP_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(DEFAULT_PORT);
    // Port 0 is the "OS-assigned ephemeral" seam — always bindable, do not
    // probe it (there is no fixed port to reserve).
    if port == 0 {
        println!("[ok] WSS port ephemeral (INTENTD_TCP_PORT=0)");
        return true;
    }
    match std::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, port)) {
        Ok(_) => {
            println!("[ok] WSS port {port} bindable");
            true
        }
        Err(e) => {
            println!("[FAIL] WSS port {port} not bindable: {e}");
            false
        }
    }
}

/// §5.7 cert-validity check: inspect (never generate) the persisted WSS cert. A
/// missing cert is fine (generated on first TCP serve); an expired/unparseable
/// one is a real failure to surface (the pinned fingerprint will change).
fn check_cert_validity(config: &Config) -> bool {
    match intent_transport::inspect_cert(&config.data_dir) {
        CertStatus::Missing => {
            println!("[ok] TLS cert: none yet (generated on first secure `serve`)");
            true
        }
        CertStatus::Valid { fingerprint } => {
            println!("[ok] TLS cert valid (fingerprint {fingerprint})");
            true
        }
        CertStatus::Expired => {
            println!("[FAIL] TLS cert expired/not-yet-valid (regenerated on next TCP serve)");
            false
        }
        CertStatus::Unparseable => {
            println!("[FAIL] TLS cert unparseable on disk");
            false
        }
    }
}

/// §5.7 / §11.3 GitHub-token presence: report presence only, never the value.
/// Non-fatal — GitHub features degrade gracefully when no token is configured.
fn report_github_token() {
    let env_present =
        std::env::var_os("GITHUB_TOKEN").is_some() || std::env::var_os("GH_TOKEN").is_some();
    let gh_cli = intent_providers::resolve_on_path("gh").is_some();
    if env_present {
        println!("[ok] GitHub token present (GITHUB_TOKEN/GH_TOKEN set)");
    } else if gh_cli {
        println!("[--] GitHub token: none in env; `gh` CLI on PATH (may provide one)");
    } else {
        println!("[--] GitHub token: not present (GitHub features degrade gracefully)");
    }
}

/// §5.7 context-engine availability via the real [`ContextEngine::availability`]
/// probe (§8.1). Non-fatal — codebase retrieval degrades gracefully when the
/// engine is absent or unauthenticated (§8.3).
async fn report_context_engine() {
    use intent_context::{AuggieContextEngine, ContextEngine, EngineAvailability};
    let engine = AuggieContextEngine::new();
    match engine.availability().await {
        EngineAvailability::Available { name, version } => {
            let version = version.unwrap_or_else(|| "unknown".to_string());
            println!("[ok] context engine: {name} available (version {version})");
        }
        EngineAvailability::Unavailable { reason } => {
            println!("[--] context engine: unavailable ({reason}) — retrieval degrades gracefully");
        }
    }
}

/// Parse [`intent_services::PROVIDER_DISCOVERY_PREWARM_TEST_ENV`] (test-only;
/// production never sets it). Unset → `None` (follow daemon mode). `"on"` →
/// `Some(true)`, `"off"` → `Some(false)`; any other value fails startup so a
/// typo in a test harness cannot silently re-enable background CLI probes.
fn parse_provider_discovery_prewarm_test_override(
    raw: Option<std::ffi::OsString>,
) -> anyhow::Result<Option<bool>> {
    use intent_services::PROVIDER_DISCOVERY_PREWARM_TEST_ENV;
    let Some(raw) = raw else {
        return Ok(None);
    };
    match raw.to_str() {
        Some("on") => Ok(Some(true)),
        Some("off") => Ok(Some(false)),
        _ => anyhow::bail!(
            "{PROVIDER_DISCOVERY_PREWARM_TEST_ENV}={} is invalid; expected on or off",
            raw.display()
        ),
    }
}

/// Whether `intentd serve` should spawn the post-bind provider discovery
/// prewarm. Orchestrator mode runs no local providers and answers
/// `host.providerDiscovery` with an empty list, so it always skips prewarming.
/// Regular and node modes prewarm unless the hermetic test seam pinned it off.
fn should_prewarm_provider_discovery(
    daemon_mode: intent_core::settings_file::DaemonMode,
    test_override: Option<bool>,
) -> bool {
    if daemon_mode == intent_core::settings_file::DaemonMode::Orchestrator {
        return false;
    }
    test_override.unwrap_or(true)
}

async fn run_provider_discovery_prewarm_after<R, F, Fut>(
    ready: R,
    mut stopping: tokio::sync::watch::Receiver<bool>,
    run_prewarm: F,
) where
    R: std::future::Future<Output = ()>,
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    tokio::select! {
        biased;
        _ = stopping.wait_for(|stop| *stop) => return,
        () = ready => {},
    }
    let prewarm = Box::pin(run_prewarm());
    tokio::select! {
        biased;
        _ = stopping.wait_for(|stop| *stop) => {
            tracing::debug!("provider discovery startup prewarm cancelled on shutdown");
        }
        () = prewarm => {
            tracing::debug!("provider discovery startup prewarm complete");
        }
    }
}

fn spawn_provider_discovery_prewarm(
    daemon_mode: intent_core::settings_file::DaemonMode,
    test_override: Option<bool>,
    services: Services,
    dispatch: intent_transport::startup::StartupDispatch,
    stopping: tokio::sync::watch::Receiver<bool>,
) -> Option<tokio::task::JoinHandle<()>> {
    if !should_prewarm_provider_discovery(daemon_mode, test_override) {
        return None;
    }
    Some(intent_core::spawn_daemon(Box::pin(async move {
        run_provider_discovery_prewarm_after(dispatch.retired(), stopping, move || async move {
            services.prewarm_provider_discovery().await;
        })
        .await;
    })))
}

/// Parse [`intent_core::settings_file::RESUME_ON_START_TEST_DEFAULT_ENV`]
/// (test-only; production never sets it). Unset → `None`. A value that is
/// not exactly `auto` / `on` / `off` (or is not UTF-8) is a startup error:
/// silently ignoring it would fall back to `auto`, which resumes only on
/// display-less hosts — the CI-only flake the seam exists to prevent.
fn parse_resume_test_default(
    raw: Option<std::ffi::OsString>,
) -> anyhow::Result<Option<intent_core::settings_file::ResumeInterruptedOnStart>> {
    use intent_core::settings_file::{ResumeInterruptedOnStart, RESUME_ON_START_TEST_DEFAULT_ENV};
    let Some(raw) = raw else {
        return Ok(None);
    };
    raw.to_str()
        .and_then(ResumeInterruptedOnStart::from_wire)
        .map(Some)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "{RESUME_ON_START_TEST_DEFAULT_ENV}={} is invalid; expected auto, on, or off",
                raw.display()
            )
        })
}

/// Effective resume-on-start setting plus whether the test default was
/// applied. `test_default` replaces only `auto` — the schema default, which a
/// fresh data dir's generated `config.toml` template also writes out
/// explicitly — so an explicit `on` / `off` always wins.
fn resolve_resume_setting(
    setting: intent_core::settings_file::ResumeInterruptedOnStart,
    test_default: Option<intent_core::settings_file::ResumeInterruptedOnStart>,
) -> (intent_core::settings_file::ResumeInterruptedOnStart, bool) {
    use intent_core::settings_file::ResumeInterruptedOnStart as R;
    match (setting, test_default) {
        (R::Auto, Some(value)) => (value, true),
        _ => (setting, false),
    }
}

/// Whether the startup interrupted-agent resume sweep should run. The
/// `--resume-all` flag forces the sweep, as does `update_restart` (the
/// sitter set `INTENTD_UPDATE_RESTART=1` because this start is an
/// update-triggered respawn); otherwise the
/// `agents.resumeInterruptedOnStart` setting decides: `on` always resumes,
/// `off` never resumes, and `auto` (the default) resumes only on headless
/// hosts (no display detected).
fn should_resume_on_start(
    resume_all: bool,
    update_restart: bool,
    setting: intent_core::settings_file::ResumeInterruptedOnStart,
    has_display: bool,
) -> bool {
    use intent_core::settings_file::ResumeInterruptedOnStart;
    if resume_all || update_restart {
        return true;
    }
    match setting {
        ResumeInterruptedOnStart::On => true,
        ResumeInterruptedOnStart::Off => false,
        ResumeInterruptedOnStart::Auto => !has_display,
    }
}

/// §5.7 / §12.3 host capabilities: display availability + derived locality. The
/// local UDS control path is `local`; remote WSS clients are `remote` (the live
/// value is reported per-connection by `intentd status`).
fn report_host_capabilities() {
    println!(
        "[ok] host: {} / {} (hasDisplay={}, locality=local over UDS)",
        std::env::consts::OS,
        std::env::consts::ARCH,
        detect_has_display(),
    );
}

/// Probe `CoW` support for the workspaces root at daemon startup. This populates
/// the cache so later `cow_probe` calls for the same volume pair are instant. Best-effort;
/// failures are silent (the probe will be retried on demand if needed).
fn probe_cow_at_startup(config: &Config) {
    let workspaces_root = config.data_dir.join("workspaces");
    if std::fs::create_dir_all(&workspaces_root).is_ok() {
        // Probe and cache; ignore errors (doctor will report them if persistent)
        let _ = intent_git::cow_probe(&workspaces_root, &workspaces_root);
    }
}

/// `CoW` isolation support: probe the workspaces root for copy-on-write capability.
/// Non-fatal — `CoW` isolation degrades gracefully when unsupported (shared mode).
/// Uses the cached result if available (populated by `probe_cow_at_startup`).
fn report_cow_support(config: &Config) {
    let workspaces_root = config.data_dir.join("workspaces");
    // Create workspaces dir if it doesn't exist (probe needs it)
    if !workspaces_root.exists() {
        if let Err(e) = std::fs::create_dir_all(&workspaces_root) {
            println!("[--] CoW isolation: probe failed (cannot create workspaces dir: {e})");
            return;
        }
    }

    match intent_git::cow_probe(&workspaces_root, &workspaces_root) {
        Ok(intent_git::CowSupport::Supported) => {
            #[cfg(target_os = "macos")]
            println!("[ok] CoW isolation: supported (apfs)");
            #[cfg(target_os = "linux")]
            println!("[ok] CoW isolation: supported (btrfs/xfs/bcachefs/zfs)");
            #[cfg(target_os = "windows")]
            println!("[ok] CoW isolation: supported (refs)");
            #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
            println!("[ok] CoW isolation: supported");
        }
        Ok(intent_git::CowSupport::Unsupported) => {
            #[cfg(target_os = "macos")]
            println!("[--] CoW isolation: unsupported (not apfs or different volumes)");
            #[cfg(target_os = "linux")]
            println!(
                "[--] CoW isolation: unsupported (not btrfs/xfs/bcachefs/zfs or different volumes)"
            );
            #[cfg(target_os = "windows")]
            println!("[--] CoW isolation: unsupported (not ReFS or different volumes)");
            #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
            println!("[--] CoW isolation: unsupported (platform not supported)");
        }
        Err(e) => {
            println!("[--] CoW isolation: probe failed ({e})");
        }
    }
}

/// Doctor provider-discovery section (§6.9): print which configured ACP
/// providers are installed (resolvable on `PATH` or via a valid
/// `providers.paths` override — monorepo#1065) and, best-effort, which are
/// authenticated. Provider availability never fails `doctor` — a host with no
/// providers installed is a valid (if limited) state.
async fn report_provider_availability(config: &Config, codex_models: bool) {
    // Same settings source `serve` uses; a missing/unreadable file degrades
    // to no overrides (auto-detection only) rather than failing doctor.
    let settings = intent_core::settings_file::SettingsFile::load_or_init(&config.config_path)
        .unwrap_or_default();
    let provider_paths = &settings.providers.paths;
    println!("providers:");
    for provider in intent_providers::discover_providers_with_overrides(&|key| {
        provider_paths
            .get(key)
            .filter(|p| !p.trim().is_empty())
            .cloned()
    }) {
        if let Some(reason) = &provider.gated_off {
            println!("  [--] {} ({})", provider.id, reason);
            continue;
        }
        if provider.id == "codex" {
            // Node+npx availability says nothing about the pinned package's
            // runtime. Only the safe diagnostic report supplies that evidence;
            // do not run an opaque adapter as a generic auth/version probe.
            if provider.installed {
                println!("  [ok] codex Node.js/npx prerequisites: available");
            } else {
                println!(
                    "{}",
                    npx_provider_availability_line(
                        "codex",
                        intent_providers::CODEX_ACP_NPX_PACKAGE,
                        None
                    )
                );
            }
            doctor_codex::report(settings.clone(), codex_models).await;
            continue;
        }
        // npx-only providers (claude-code, codex, pi) never resolve a local binary;
        // report npx availability instead (the auth probe would need a package
        // download, so it is skipped — auth is the external `claude` CLI).
        // A valid `providers.paths` adapter override (claude-code opts in,
        // monorepo#4352) is exec'd directly, so it is reported in place of
        // npx — matching discovery's `installed` and the session spawn.
        if let Some(pkg) = provider.npx_only_package {
            let adapter_override = intent_providers::find_provider(provider.id).and_then(|cfg| {
                intent_providers::resolve_npx_only_override(
                    cfg,
                    provider_paths.get(provider.id).map(String::as_str),
                )
            });
            if let Some(adapter) = adapter_override {
                println!(
                    "  [ok] {} via providers.paths override: {}",
                    provider.id,
                    adapter.display()
                );
                continue;
            }
            match &provider.resolved_path {
                Some(npx) => {
                    // pi additionally requires the `pi` CLI (which the pi-acp
                    // adapter spawns) at PI_CLI_MIN_VERSION+ (monorepo#1662);
                    // append its verdict to the doctor line.
                    let pi_cli = if provider.id == "pi" {
                        Some(report_pi_cli_verdict().await)
                    } else {
                        None
                    };
                    match pi_cli {
                        Some((true, verdict)) => println!(
                            "  [ok] {} via npx: {} -y {pkg}{verdict}",
                            provider.id,
                            npx.display()
                        ),
                        Some((false, verdict)) => {
                            println!("  [--] {} unavailable{verdict}", provider.id);
                        }
                        None => {
                            println!(
                                "{}",
                                npx_provider_availability_line(provider.id, pkg, Some(npx))
                            );
                        }
                    }
                }
                None => println!("{}", npx_provider_availability_line(provider.id, pkg, None)),
            }
            continue;
        }
        if !provider.installed {
            // Name the actually-missing binary: dual-binary providers
            // (unsloth: opencode + the unsloth CLI) must not blame the
            // primary command when the secondary is what failed to resolve
            // (monorepo#935).
            println!(
                "  [--] {} not installed ({})",
                provider.id,
                intent_providers::not_installed_detail(
                    provider.command,
                    provider.resolved_path.is_some(),
                    provider
                        .secondary_binary
                        .as_ref()
                        .map(|s| (s.command, s.resolved)),
                )
            );
            continue;
        }
        let path = provider
            .resolved_path
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_default();
        // Spawn via the resolved path when available (grok's binary may live
        // outside PATH at ~/.grok/bin/grok), else the bare command.
        let program = provider.resolved_path.as_ref().map_or_else(
            || std::ffi::OsString::from(provider.command),
            |p| p.as_os_str().to_os_string(),
        );
        let auth = check_provider_auth(provider.id, &program, provider.auth_check_args).await;
        println!("  [ok] {} installed: {path}{auth}", provider.id);
    }
}

/// Format the ordinary npx doctor line from discovery's result without probing again.
fn npx_provider_availability_line(id: &str, package: &str, npx: Option<&Path>) -> String {
    match npx {
        Some(npx) => format!("  [ok] {id} via npx: {} -y {package}", npx.display()),
        None if id == "codex" => format!(
            "  [--] {id} unavailable ({})",
            intent_providers::CODEX_ACP_PREREQUISITE_ERROR
        ),
        None => format!(
            "  [--] {id} unavailable (npx not found — {} is required)",
            intent_providers::CLAUDE_AGENT_ACP_NODE_REQUIREMENT
        ),
    }
}

/// Probe the `pi` CLI (the binary the pi-acp adapter spawns) and render the
/// doctor verdict fragment (monorepo#1662): `(ok, fragment)` where `ok` is
/// whether pi stays available. Missing/too-old CLI names
/// `PI_CLI_REQUIREMENT` (like the Node requirement line for npx); an
/// inconclusive probe is permissive with a warning fragment. The probe is
/// blocking (subprocess, ≤3s), so it runs off the async runtime.
async fn report_pi_cli_verdict() -> (bool, String) {
    use intent_providers::PiCliGate;
    let status = tokio::task::spawn_blocking(intent_services::pi_cli::probe_pi_cli)
        .await
        .expect("pi CLI probe task");
    match &status.gate {
        PiCliGate::Ok => {
            let path = status
                .resolved_path
                .as_ref()
                .map_or_else(|| status.command.clone(), |p| p.display().to_string());
            let version = status.version_output.as_deref().unwrap_or("unknown");
            (true, format!(" (pi CLI {version}: {path})"))
        }
        PiCliGate::Unknown => (
            true,
            " (pi CLI version unknown — probe inconclusive)".to_string(),
        ),
        gate => {
            let reason = intent_providers::pi_gate_reason(gate)
                .unwrap_or_else(|| intent_providers::PI_CLI_REQUIREMENT.to_string());
            (false, format!(" ({reason})"))
        }
    }
}

/// Best-effort authentication probe for an installed provider: run its
/// `auth_check_args` via the shared CLI probe
/// (`intent_services::provider_auth::check_provider_auth_cli` — the same
/// implementation backing `host.providerAuthStatus`, so doctor and the RPC
/// cannot drift). Returns a trailing status fragment for the doctor line, or
/// empty when no probe applies.
async fn check_provider_auth(
    provider_id: &str,
    program: &std::ffi::OsStr,
    auth_check_args: Option<&[&str]>,
) -> String {
    use intent_services::provider_auth::{check_provider_auth_cli, CliAuthProbe};
    let Some(args) = auth_check_args else {
        return String::new();
    };
    match check_provider_auth_cli(provider_id, program, args).await {
        CliAuthProbe::Authenticated => " (authenticated)".to_string(),
        CliAuthProbe::NotAuthenticated => " (not authenticated)".to_string(),
        CliAuthProbe::StatusUnknown => " (auth status unknown)".to_string(),
        CliAuthProbe::Failed => " (auth check failed)".to_string(),
        CliAuthProbe::TimedOut => " (auth check timed out)".to_string(),
    }
}

/// Doctor config section (§9.8): the file already parsed strictly via
/// `resolve_config`, so report its path plus every env override that will pin
/// a settings key at serve time (flag > file precedence). `--insecure` pins
/// are serve-CLI-scoped and not visible here.
fn report_config_status(config: &Config) {
    println!("[ok] config.toml parsed: {}", config.config_path.display());
    // Mirror `apply_startup_pins` exactly: a numeric env var only pins when
    // it parses (and `INTENTD_TCP_PORT=0` is the ephemeral-port seam, never a
    // pin); the data/workspaces path overrides pin whenever set, and the
    // specialists replacement dir only when non-empty.
    let tcp_port_pins = std::env::var("INTENTD_TCP_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .is_some_and(|p| p != 0);
    let env_u32_pins = |name: &str| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .is_some()
    };
    let env_pins = [
        ("INTENTD_TCP_PORT", "server.wsApi.port", tcp_port_pins),
        (
            "INTENTD_IDLE_REAP_MINUTES",
            "agents.idleReapMinutes",
            env_u32_pins("INTENTD_IDLE_REAP_MINUTES"),
        ),
        (
            "INTENTD_STREAM_RETENTION_HOURS",
            "events.streamRetentionHours",
            env_u32_pins("INTENTD_STREAM_RETENTION_HOURS"),
        ),
        (
            "INTENTD_DATA_DIR",
            "storage.dataDir",
            std::env::var_os("INTENTD_DATA_DIR").is_some(),
        ),
        (
            "INTENTD_WORKSPACES_DIR",
            "workspaces.root",
            std::env::var_os("INTENTD_WORKSPACES_DIR").is_some(),
        ),
        (
            "INTENTD_SPECIALISTS_DIR",
            "specialists.dir",
            std::env::var_os("INTENTD_SPECIALISTS_DIR").is_some_and(|d| !d.is_empty()),
        ),
        (
            "INTENTD_EXECUTOR_WORK_DIR",
            "remoteAgents.workDir",
            std::env::var_os("INTENTD_EXECUTOR_WORK_DIR")
                .is_some_and(|d| !d.to_string_lossy().trim().is_empty()),
        ),
    ];
    let mut any = false;
    for (env, path, pins) in env_pins {
        if pins {
            println!("  [--] {path} pinned by {env} (file value ignored)");
            any = true;
        }
    }
    if !any {
        println!("  [--] no env overrides; all settings follow config.toml");
    }
}

fn check_data_dir_writable(config: &Config) -> anyhow::Result<()> {
    std::fs::create_dir_all(&config.data_dir)?;
    let probe = config.data_dir.join(".intentd-doctor-probe");
    std::fs::write(&probe, b"ok")?;
    std::fs::remove_file(&probe)?;
    Ok(())
}

/// Report database health metrics for diagnostics (STAB-15 observability).
/// Runs read-only integrity and space queries; never checkpoints the WAL.
/// Returns false when `PRAGMA integrity_check` or the message search drift
/// check reports any problem or cannot run, so doctor exits non-zero: a damaged search index blocks writes until
/// `intentd repair-indexes` rebuilds it (intent-hq/intent#8592). The space
/// and pool metrics stay informational.
async fn report_db_health(
    store: &intent_store::DiagnosticStore,
    data_dir: &std::path::Path,
) -> bool {
    println!("database health:");

    // PRAGMA integrity_check: verify DB structural integrity, attributing
    // each problem so a damaged (rebuildable) search index is told apart
    // from damage to canonical tables.
    let healthy = match store.integrity_report().await {
        Ok(report) if report.is_ok() => {
            println!("  [ok] integrity_check: ok");
            true
        }
        Ok(report) => {
            db_repair::print_problems(&report, data_dir, db_repair::Severity::Fail);
            false
        }
        Err(e) => {
            println!("  [FAIL] integrity_check could not run: {e}");
            false
        }
    };

    println!("  [ok] WAL checkpoint skipped (read-only diagnostics)");

    // auto_vacuum / freelist: new databases are created with
    // auto_vacuum=INCREMENTAL so the retention loop's bounded
    // incremental_vacuum can release deleted pages. Existing databases stay
    // in NONE mode until a one-time VACUUM, which `intentd serve` runs
    // automatically at startup (monorepo#720 finding 1); print that story
    // plus the manual fallback.
    let auto_vacuum = store.auto_vacuum_mode().await.ok();
    let freelist = store.freelist_count().await;
    match (auto_vacuum, &freelist) {
        (Some(2), Ok(freelist)) => {
            println!("  [ok] auto_vacuum: INCREMENTAL (freelist_count={freelist} pages)");
        }
        (Some(mode), Ok(freelist)) => {
            let label = if mode == 1 { "FULL" } else { "NONE" };
            println!(
                "  [WARN] auto_vacuum: {label} (freelist_count={freelist} pages; deleted pages are not returned to the filesystem)"
            );
            if mode == 0 {
                println!(
                    "         will be activated automatically on the next daemon start (one-time VACUUM); manual fallback (daemon must be STOPPED): sqlite3 <db_path> \"PRAGMA auto_vacuum=INCREMENTAL; VACUUM;\""
                );
            }
        }
        _ => println!("  [WARN] auto_vacuum/freelist_count: failed to query"),
    }

    let (size, idle) = store.read_pool_stats();
    println!("  [ok] diagnostic read_pool: size={size}, idle={idle}");
    healthy
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let Ok(mut term) = signal(SignalKind::terminate()) else {
        let _ = tokio::signal::ctrl_c().await;
        return;
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    tracing::info!("shutdown signal received");
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

/// Deliberate test composition only. Neither normal builds nor the private app
/// profile interprets this environment input as provider authority.
#[cfg(feature = "repository-test-fixtures")]
async fn initialize_gitlab_test_transports(services: &Services) -> anyhow::Result<bool> {
    let Some(raw) = std::env::var_os("INTENTD_REPOSITORY_TEST_TRANSPORTS") else {
        return Ok(false);
    };
    let raw = raw
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("invalid test transport input"))?;
    anyhow::ensure!(raw.len() <= 4096, "oversized test transport input");
    let pairs: Vec<(String, String)> = serde_json::from_str(raw)?;
    anyhow::ensure!(
        !pairs.is_empty() && pairs.len() <= 8,
        "invalid test transport count"
    );
    let fixtures = pairs
        .into_iter()
        .map(|(instance, endpoint)| {
            intent_sourcecontrol::GitlabDescriptor::with_loopback_endpoint(
                intent_sourcecontrol::GitlabInstance::parse(&instance)?,
                &endpoint,
            )
        })
        .collect::<intent_sourcecontrol::Result<Vec<_>>>()?;
    services
        .initialize_repository_test_fixtures(fixtures)
        .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn boot_mcp_shutdown_retains_actual_held_handshake() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        // Construct Services only in a child with a private secret path installed
        // before process startup; never mutate the parallel test process's env.
        if std::env::var_os("INTENT_TEST_MCP_BOOT_CHILD").is_none() {
            let private = tempfile::tempdir().unwrap();
            let output = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::boot_mcp_shutdown_retains_actual_held_handshake",
                    "--nocapture",
                ])
                .env("INTENT_TEST_MCP_BOOT_CHILD", "1")
                .env("INTENTD_SECRETS_FILE", private.path().join("secrets.json"))
                .output()
                .await
                .unwrap();
            assert!(
                output.status.success(),
                "MCP child failed: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db");
        let store = intent_store::Store::open(&path).await.unwrap();
        let bus = EventBus::new(store.clone());
        let services = Services::new_isolated(store.clone()).with_event_bus(bus.clone());
        let hub = services.mcp_hub();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let script = r"import json,os,socket,sys
for line in sys.stdin:
    req=json.loads(line)
    if req.get('method')=='initialize':
        host,port=sys.argv[1].rsplit(':',1)
        with socket.create_connection((host,int(port))) as control:
            control.sendall((str(os.getpid())+'\n').encode())
            control.recv(1)
    if 'id' in req:
        result={'tools':[]} if req.get('method')=='tools/list' else {}
        print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}),flush=True)
";
        let config = serde_json::json!({"id":"held-boot", "transport":"stdio", "command":"python3", "args":["-u","-c",script,address]});
        let owner = hub.clone();
        let start = intent_core::spawn_daemon(async move {
            owner.start(config, true).await;
        });
        let (control, _) = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            listener.accept(),
        )
        .await
        .unwrap()
        .unwrap();
        let (read, mut write) = control.into_split();
        let mut reader = tokio::io::BufReader::new(read);
        let mut pid = String::new();
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            reader.read_line(&mut pid),
        )
        .await
        .unwrap()
        .unwrap();
        let pid: i32 = pid.trim().parse().unwrap();
        let monitor = hub.spawn_health_monitor();
        hub.begin_background_shutdown();
        let mut shutdown = intent_core::spawn_daemon(settle_mcp_background(start, monitor));
        // fixed-deadline: allow — past the 2s boot-shutdown grace but before mcp_handshake's fixed 10s init timeout reaps the fake child
        let retained = tokio::time::timeout(Duration::from_millis(2200), &mut shutdown)
            .await
            .is_err();
        let _ = write.write_all(b"x").await;
        if retained {
            tokio::time::timeout(
                intentd_test_support::test_timeout(Duration::from_secs(5)),
                shutdown,
            )
            .await
            .unwrap()
            .unwrap();
        }
        hub.shutdown().await;
        assert!(
            retained,
            "boot shutdown aborted an admitted MCP handshake at its two-second grace"
        );
        services.shutdown_store_writers().await;
        bus.shutdown().await.unwrap();
        store.close().await;
        let reopened = intent_store::Store::open(&path).await.unwrap();
        let events = reopened
            .query_events(&intent_store::EventQuery::default())
            .await
            .unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| event.event_type == "mcp.servers:status-changed"
                    && event.data["serverId"] == "held-boot"
                    && event.data["status"]["state"] == "running")
                .count(),
            1
        );
        assert_eq!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
            Err(nix::errno::Errno::ESRCH)
        );
        reopened.close().await;
    }

    #[tokio::test]
    async fn ws_stop_before_handle_publication_prevents_binding_and_assignment() {
        use std::future::{poll_fn, Future};
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::task::Poll;
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let bus = EventBus::new(store.clone());
        let api: Arc<dyn WorkspaceApi> = Arc::new(Services::new_isolated(store));
        let server = WsApiServer::new_insecure(
            api,
            bus,
            WsOptions {
                base_port: 0,
                ..WsOptions::default()
            },
            None,
        );
        let state = tokio::sync::Mutex::new(WsRuntimeState {
            ws_server: None,
            port: None,
            bind_addresses: None,
        });
        let stop_generation = AtomicU64::new(0);
        let attempted_assignment = Arc::new(AtomicBool::new(false));
        let observed = attempted_assignment.clone();
        // Stop holds the same state lock that publication needs. Start has
        // already captured generation zero and constructed its transport.
        let stopping = state.lock().await;
        let start = async {
            publish_starting_ws_server(&state, &stop_generation, 0, server.clone()).await?;
            server
                .start_with_port_assignment(move |_| {
                    observed.store(true, Ordering::SeqCst);
                    Err(std::io::Error::other("unexpected assignment after stop"))
                })
                .await
                .map_err(|e| intent_core::Error::Internal(e.to_string()))
        };
        tokio::pin!(start);
        assert!(poll_fn(|cx| Poll::Ready(start.as_mut().poll(cx).is_pending())).await);
        stop_generation.fetch_add(1, Ordering::SeqCst);
        assert!(
            stopping.ws_server.is_none(),
            "stop cannot yet see the new transport"
        );
        drop(stopping);
        let error = start.await.unwrap_err();
        assert!(error.to_string().contains("cancelled by stop"), "{error}");
        assert!(!attempted_assignment.load(Ordering::SeqCst));
        assert!(state.lock().await.ws_server.is_none());
        assert_eq!(server.bound_port().await, None);
    }

    #[tokio::test]
    async fn ws_stop_after_handle_publication_prevents_late_transport_start() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        let bus = EventBus::new(store.clone());
        let api: Arc<dyn WorkspaceApi> = Arc::new(Services::new_isolated(store));
        let server = WsApiServer::new_insecure(
            api,
            bus,
            WsOptions {
                base_port: 0,
                ..WsOptions::default()
            },
            None,
        );
        let state = tokio::sync::Mutex::new(WsRuntimeState {
            ws_server: None,
            port: None,
            bind_addresses: None,
        });
        let stop_generation = Arc::new(AtomicU64::new(0));
        publish_starting_ws_server(&state, &stop_generation, 0, server.clone())
            .await
            .unwrap();
        // Runtime stop finds the handle and finishes transport shutdown before
        // the original start ever polls the transport start future.
        stop_generation.fetch_add(1, Ordering::SeqCst);
        let stopping = state.lock().await.ws_server.clone().unwrap();
        stopping.stop().await;
        let attempted_assignment = Arc::new(AtomicBool::new(false));
        let observed = attempted_assignment.clone();
        let error = server
            .start_with_cancellable_port_assignment(
                move |_| {
                    observed.store(true, Ordering::SeqCst);
                    Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "cancelled at persistence",
                    ))
                },
                move || stop_generation.load(Ordering::SeqCst) != 0,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
        assert!(
            !attempted_assignment.load(Ordering::SeqCst),
            "cancel before binding, not only at persistence"
        );
        assert_eq!(server.bound_port().await, None);
    }

    #[tokio::test]
    async fn shutdown_queue_lookup_failure_prevents_serving_and_preserves_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("queues.db")).await.unwrap();
        let agent = AgentId::from("queue-recovery");
        let now = intent_core::now_iso();
        sqlx::query("INSERT INTO workspace (id,title,branch,created_at,updated_at) VALUES ('queue-ws','queues','main',?,?)").bind(&now).bind(&now).execute(store.write_pool()).await.unwrap();
        sqlx::query("INSERT INTO agent_session (id,workspace_id,name,status,created_at,updated_at) VALUES (?,'queue-ws','queue recovery','idle',?,?)").bind(&agent.0).bind(&now).bind(&now).execute(store.write_pool()).await.unwrap();
        let rows: Vec<_> = (0..2).map(|n| intent_store::AgentQueueRow {
            id: format!("recovered-{n}"), agent_id: agent.clone(), position:n,
            payload: json!({"id":format!("recovered-{n}"),"turnId":format!("recovered-{n}"),"content":format!("saved {n}"),"imageBlocks":null,"fileBlocks":null,"queuedAt":now,"messageMetadata":null,"shutdownRecovery":true}),
            created_at:now.clone(),turn_id:format!("recovered-{n}")
        }).collect();
        store.replace_agent_queue(&agent, &rows).await.unwrap();
        store
            .append_agent_message_with_metadata(
                &agent,
                "user",
                &json!([{"type":"text","text":"saved 0"}]),
                Some(&json!({"queueInfo":{"queuedMessageId":"recovered-0"}})),
                &now,
            )
            .await
            .unwrap();
        // Loading agent_queue succeeds; only the new reconciliation lookup fails.
        sqlx::query("ALTER TABLE agent_message RENAME TO hidden_recovery_messages")
            .execute(store.write_pool())
            .await
            .unwrap();
        let services = Services::new_isolated(store.clone());
        let startup: intent_core::Result<()> = async {
            intent_app::agents::restore_startup_queues(&services).await?;
            // Models the first request after listeners are allowed to start:
            // an empty in-memory queue would replace the saved snapshot.
            store.replace_agent_queue(&agent, &[]).await?;
            Ok(())
        }
        .await;
        sqlx::query("ALTER TABLE hidden_recovery_messages RENAME TO agent_message")
            .execute(store.write_pool())
            .await
            .unwrap();
        assert!(
            startup.is_err(),
            "failed reconciliation must stop startup before queue writes are served"
        );
        let saved = store.load_all_agent_queues().await.unwrap();
        assert_eq!(
            saved.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["recovered-0", "recovered-1"]
        );
        assert_eq!(
            intent_app::agents::restore_startup_queues(&services)
                .await
                .unwrap(),
            2
        );
        intent_core::with_caller(
            intent_core::Caller::Daemon,
            services.agent_queue_message(agent, "later send".into(), None, None, None),
        )
        .await
        .unwrap();
        let saved = store.load_all_agent_queues().await.unwrap();
        assert_eq!(saved.len(), 3);
        assert_eq!(saved[0].id, "recovered-0");
        assert_eq!(saved[1].id, "recovered-1");
        assert_eq!(saved[0].payload["persisted"], true);
        assert_eq!(saved[1].payload["persisted"], false);
    }

    #[test]
    fn doctor_codex_unavailable_names_both_runtime_prerequisites() {
        // Codex discovery returns None when Node is missing even if npx
        // exists, as well as when npx or both are missing. The provider
        // resolver tests cover that executable matrix without touching PATH.
        let line =
            npx_provider_availability_line("codex", intent_providers::CODEX_ACP_NPX_PACKAGE, None);
        assert_eq!(
            line,
            format!(
                "  [--] codex unavailable ({})",
                intent_providers::CODEX_ACP_PREREQUISITE_ERROR
            )
        );
        assert!(!line.contains("npx not found"));
    }

    #[test]
    fn doctor_npx_unavailable_keeps_other_provider_diagnostics() {
        for id in ["claude-code", "pi"] {
            let provider = intent_providers::find_provider(id).unwrap();
            assert_eq!(
                npx_provider_availability_line(id, provider.npx_only_package.unwrap(), None),
                format!(
                    "  [--] {id} unavailable (npx not found — {} is required)",
                    intent_providers::CLAUDE_AGENT_ACP_NODE_REQUIREMENT
                )
            );
        }
    }

    #[test]
    fn doctor_available_npx_provider_keeps_selected_package_and_path() {
        let npx = Path::new("/toolchain/npx");
        for id in ["codex", "claude-code"] {
            let package = intent_providers::find_provider(id)
                .unwrap()
                .npx_only_package
                .unwrap();
            assert_eq!(
                npx_provider_availability_line(id, package, Some(npx)),
                format!("  [ok] {id} via npx: {} -y {package}", npx.display())
            );
        }
    }

    /// Regression guard for [`WORKER_THREAD_STACK_BYTES`]: a task whose
    /// frame needs more than the 2 MiB std default must still complete on a
    /// runtime worker. On a default-sized runtime this aborts the test
    /// process with "has overflowed its stack" instead of failing an
    /// assertion, which is the same symptom the daemon showed.
    #[test]
    fn runtime_workers_carry_more_than_the_default_thread_stack() {
        const FRAME_BYTES: usize = 3 * 1024 * 1024;
        // The oversized frame is the point: it has to live on the worker's
        // stack, not the heap, to exercise the configured stack size.
        #[expect(clippy::large_stack_arrays)]
        #[inline(never)]
        fn burn_stack() -> usize {
            let mut buf = [0u8; FRAME_BYTES];
            std::hint::black_box(&mut buf);
            usize::from(buf[0]) + usize::from(buf[FRAME_BYTES - 1])
        }
        let sum = build_runtime().block_on(async {
            tokio::spawn(async { burn_stack() })
                .await
                .expect("stack-heavy task joins")
        });
        assert_eq!(sum, 0);
    }

    #[test]
    fn banner_build_commit_passes_through_embedded_commit() {
        assert_eq!(banner_build_commit(Some("abc1234")), "abc1234");
    }

    #[test]
    fn banner_build_commit_falls_back_to_unknown() {
        assert_eq!(banner_build_commit(None), "unknown");
    }

    #[test]
    fn fd_limit_target_raises_soft_to_finite_hard() {
        assert_eq!(fd_limit::target_soft(256, Some(65536), None), Some(65536));
    }

    #[test]
    fn fd_limit_target_uses_platform_cap_when_hard_unlimited() {
        assert_eq!(fd_limit::target_soft(256, None, Some(10240)), Some(10240));
    }

    #[test]
    fn fd_limit_target_is_none_when_hard_unlimited_and_uncapped() {
        assert_eq!(fd_limit::target_soft(256, None, None), None);
    }

    #[test]
    fn fd_limit_target_never_lowers_soft() {
        // Already at the target.
        assert_eq!(fd_limit::target_soft(65536, Some(65536), None), None);
        // Above the target (soft can legitimately exceed the cap).
        assert_eq!(fd_limit::target_soft(20000, None, Some(10240)), None);
        assert_eq!(fd_limit::target_soft(20000, Some(65536), Some(10240)), None);
    }

    #[test]
    fn fd_limit_target_cap_never_exceeds_hard() {
        assert_eq!(
            fd_limit::target_soft(256, Some(4096), Some(10240)),
            Some(4096)
        );
        assert_eq!(
            fd_limit::target_soft(256, Some(65536), Some(10240)),
            Some(10240)
        );
    }

    /// Raising the real limit is idempotent and never lowers it: a second
    /// call finds nothing to raise and the recorded soft value is stable.
    #[cfg(unix)]
    #[test]
    fn fd_limit_raise_at_startup_never_lowers_and_records_soft() {
        let (before_soft, _) = fd_limit::read().unwrap();
        fd_limit::raise_at_startup();
        let (after_soft, after_hard) = fd_limit::read().unwrap();
        assert!(after_soft >= before_soft);
        if let Some(hard) = after_hard {
            assert!(after_soft <= hard);
        }
        assert_eq!(fd_limit::soft_limit(), Some(after_soft));
        fd_limit::raise_at_startup();
        assert_eq!(fd_limit::read().unwrap().0, after_soft);
    }

    /// The sampler's own directory handle is excluded, and a live test
    /// process always holds at least stdio plus the file it opens here.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn count_open_fds_counts_the_live_table() {
        let before = count_open_fds().expect("fd table readable");
        assert!(before >= 3, "at least stdio: {before}");
        let held = std::fs::File::open(env!("CARGO_MANIFEST_DIR")).unwrap();
        let during = count_open_fds().unwrap();
        assert!(during > before, "{during} > {before}");
        drop(held);
        assert!(count_open_fds().unwrap() < during);
    }

    /// At exhaustion the table read itself fails with EMFILE/ENFILE; that must
    /// read as "saturated" (count = limit) so the pressure WARN still fires,
    /// while any other failure leaves the gauge alone.
    #[cfg(unix)]
    #[test]
    fn resolve_fd_count_saturates_to_the_limit_on_exhaustion() {
        use std::io::{Error, ErrorKind};
        assert_eq!(resolve_fd_count(Ok(42), Some(1024)), Some(42));
        assert_eq!(resolve_fd_count(Ok(42), None), Some(42));
        for code in [libc::EMFILE, libc::ENFILE] {
            assert_eq!(
                resolve_fd_count(Err(Error::from_raw_os_error(code)), Some(1024)),
                Some(1024),
                "errno {code} saturates"
            );
            assert_eq!(
                resolve_fd_count(Err(Error::from_raw_os_error(code)), None),
                None,
                "errno {code} without a known limit has no count to report"
            );
        }
        assert_eq!(
            resolve_fd_count(Err(Error::from_raw_os_error(libc::EACCES)), Some(1024)),
            None
        );
        assert_eq!(
            resolve_fd_count(Err(ErrorKind::Unsupported.into()), Some(1024)),
            None
        );
    }

    #[test]
    fn fd_pressure_never_warns_without_a_usable_limit() {
        use std::time::Instant;
        let mut p = FdPressure::new();
        let t0 = Instant::now();
        assert_eq!(p.observe(0, 0, t0), None);
        assert_eq!(p.observe(500, 0, t0), None);
    }

    #[test]
    fn fd_pressure_warns_at_80_percent_and_recovers_below_60() {
        use std::time::{Duration, Instant};
        let mut p = FdPressure::new();
        let t0 = Instant::now();
        assert_eq!(p.observe(700, 1000, t0), None);
        assert_eq!(p.observe(800, 1000, t0), Some(FdPressureEvent::Warn));
        // Hysteresis band: no log either way while it drains.
        assert_eq!(p.observe(700, 1000, t0 + Duration::from_secs(1)), None);
        assert_eq!(p.observe(600, 1000, t0 + Duration::from_secs(2)), None);
        assert_eq!(
            p.observe(599, 1000, t0 + Duration::from_secs(3)),
            Some(FdPressureEvent::Recovered)
        );
        // Recovery is logged once; staying low is silent.
        assert_eq!(p.observe(100, 1000, t0 + Duration::from_secs(4)), None);
        // Re-entry warns immediately: the rate limit reset on recovery.
        assert_eq!(
            p.observe(950, 1000, t0 + Duration::from_secs(5)),
            Some(FdPressureEvent::Warn)
        );
    }

    #[test]
    fn fd_pressure_rate_limits_repeat_warnings_to_once_a_minute() {
        use std::time::{Duration, Instant};
        let mut p = FdPressure::new();
        let t0 = Instant::now();
        assert_eq!(p.observe(900, 1000, t0), Some(FdPressureEvent::Warn));
        assert_eq!(p.observe(950, 1000, t0 + Duration::from_secs(1)), None);
        assert_eq!(p.observe(999, 1000, t0 + Duration::from_secs(59)), None);
        assert_eq!(
            p.observe(999, 1000, t0 + Duration::from_secs(60)),
            Some(FdPressureEvent::Warn)
        );
        assert_eq!(p.observe(999, 1000, t0 + Duration::from_secs(61)), None);
        // A dip into the hysteresis band does not restart the clock.
        assert_eq!(p.observe(700, 1000, t0 + Duration::from_secs(90)), None);
        assert_eq!(p.observe(900, 1000, t0 + Duration::from_secs(91)), None);
        assert_eq!(
            p.observe(900, 1000, t0 + Duration::from_secs(120)),
            Some(FdPressureEvent::Warn)
        );
    }

    /// Thresholds compare exactly in integer arithmetic — no float rounding
    /// at the boundaries, no division by the limit.
    #[test]
    fn fd_pressure_uses_exact_integer_thresholds() {
        use std::time::Instant;
        let mut p = FdPressure::new();
        let t0 = Instant::now();
        // 4/5 = 80 % exactly ⇒ warn; 3/5 = 60 % is not below 60 % ⇒ no recovery.
        assert_eq!(p.observe(4, 5, t0), Some(FdPressureEvent::Warn));
        assert_eq!(p.observe(3, 5, t0), None);
        assert_eq!(p.observe(2, 5, t0), Some(FdPressureEvent::Recovered));
    }

    /// Overwrite regression guard: `write_private` uses `create_new`, so
    /// re-exporting to the same path only works because of the preceding
    /// `remove_file` — a refactor dropping it would break `pair --png`
    /// re-runs against an existing file.
    #[test]
    fn write_secret_file_overwrites_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pair.png");

        write_secret_file(&path, b"first").unwrap();
        write_secret_file(&path, b"second").unwrap();

        assert_eq!(std::fs::read(&path).unwrap(), b"second");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "re-exported file should stay 0600");
        }
    }

    /// A symlink at the export path is replaced with a regular file — the
    /// bytes must not be written through to the link target.
    #[cfg(unix)]
    #[test]
    fn write_secret_file_replaces_symlink_instead_of_writing_through() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        let link = dir.path().join("pair.png");
        std::fs::write(&target, b"untouched").unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();

        write_secret_file(&link, b"secret").unwrap();

        assert_eq!(std::fs::read(&target).unwrap(), b"untouched");
        assert!(!std::fs::symlink_metadata(&link).unwrap().is_symlink());
        assert_eq!(std::fs::read(&link).unwrap(), b"secret");
    }

    /// A stand-in sitter child (see [`spawn_stand_in_sitter`]) that is
    /// killed and reaped on drop, so a failing assertion mid-test never
    /// leaks it past the test (nextest `LEAK`, intent-hq/intent#4942).
    #[cfg(unix)]
    struct StandInSitter(std::process::Child);

    #[cfg(unix)]
    impl std::ops::Deref for StandInSitter {
        type Target = std::process::Child;
        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    #[cfg(unix)]
    impl std::ops::DerefMut for StandInSitter {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.0
        }
    }

    #[cfg(unix)]
    impl Drop for StandInSitter {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    /// A stand-in "sitter": `sleep` COPIED as `name` — the kernel-visible
    /// process name comes from the executed image itself, so a copy carries
    /// the name on every platform, whereas a symlink resolves to the
    /// target's name on macOS (intent-hq/monorepo#4220) — `intentd-sitter`
    /// for the dev build, `intentd` for the packaged rename. SIGUSR1's
    /// default disposition is terminate, so the child exiting on signal
    /// 10/30 proves delivery.
    ///
    /// Returns only once the child is observable under its sitter name:
    /// `Command::spawn` returns when the child has committed to its exec
    /// (glibc `posix_spawn` resumes the vfork parent from `exec_mmap`),
    /// but the kernel installs the new `comm` — the `/proc/<pid>/stat`
    /// name `pid_is_sitter` reads via sysinfo — later in `begin_new_exec`,
    /// so a just-spawned copy can still carry this test binary's name
    /// (intent-hq/intent#4942, ~25% of spawns idle, ~70% under CPU load).
    /// The fixture therefore polls the production identity check itself
    /// (`pid_is_sitter` with the pid as its own expected parent, so only
    /// the name gate is exercised) until it accepts, bounded.
    #[cfg(unix)]
    fn spawn_stand_in_sitter(dir: &Path, name: &str) -> StandInSitter {
        let sleep = ["/bin/sleep", "/usr/bin/sleep"]
            .iter()
            .find(|p| Path::new(p).exists())
            .expect("sleep binary");
        let bin = dir.join(name);
        std::fs::copy(sleep, &bin).unwrap();
        // Bounded ETXTBSY retry: a concurrently forked test child can
        // transiently inherit the copy's write fd (closed only at that
        // child's own exec), making exec of the fresh copy fail with
        // "Text file busy".
        for _ in 0..400 {
            match std::process::Command::new(&bin).arg("30").spawn() {
                Ok(child) => {
                    let child = StandInSitter(child);
                    let pid = child.id();
                    let deadline = std::time::Instant::now()
                        + intentd_test_support::test_timeout(Duration::from_secs(10));
                    while !pid_is_sitter(pid, pid) {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "stand-in sitter {name} (pid {pid}) never became visible under its sitter name"
                        );
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    return child;
                }
                Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("spawn stand-in sitter: {e}"),
            }
        }
        panic!("stand-in sitter spawn kept failing with ETXTBSY");
    }

    #[cfg(unix)]
    #[test]
    fn signal_sitter_update_errors_when_not_supervised() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");

        // Missing pidfile ⇒ not supervised.
        let err = signal_sitter_update(&path).unwrap_err();
        assert!(err.contains("not supervised"), "missing pidfile: {err}");

        // Garbage / out-of-range contents ⇒ not supervised. u32::MAX would
        // cast to pid -1 — the signal-everything broadcast target — so the
        // range clamp must reject it before any kill().
        for garbage in ["", "not a pid", "-4", "0", "2147483648", "4294967295"] {
            std::fs::write(&path, garbage).unwrap();
            let err = signal_sitter_update(&path).unwrap_err();
            assert!(err.contains("not supervised"), "garbage {garbage:?}: {err}");
        }

        // A stale pid (spawned and already reaped) ⇒ not supervised.
        let mut dead = std::process::Command::new("true").spawn().unwrap();
        let dead_pid = dead.id();
        dead.wait().unwrap();
        std::fs::write(&path, dead_pid.to_string()).unwrap();
        let err = signal_sitter_update(&path).unwrap_err();
        assert!(err.contains("not supervised"), "stale pid: {err}");

        // A live pid that is not the daemon's parent (a recycled stale pid)
        // ⇒ not supervised — never a signal target.
        let mut not_sitter = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        std::fs::write(&path, not_sitter.id().to_string()).unwrap();
        let err = signal_sitter_update(&path).unwrap_err();
        assert!(err.contains("not supervised"), "live non-parent pid: {err}");
        not_sitter.kill().unwrap();
        not_sitter.wait().unwrap();
    }

    /// Acceptance requires BOTH signals: a live process named
    /// `intentd-sitter` (dev) or `intentd` (packaged rename) is rejected
    /// when it is not the daemon's parent — the daemon and one-shot sitter
    /// commands run under the same `intentd` basename, so a recycled pid
    /// could too — and signaled once it is also injected as the expected
    /// parent.
    #[cfg(unix)]
    #[test]
    fn signal_sitter_update_requires_both_parenthood_and_sitter_name() {
        use std::os::unix::process::ExitStatusExt;

        for name in ["intentd-sitter", "intentd"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("sitter.pid");
            let mut child = spawn_stand_in_sitter(dir.path(), name);
            std::fs::write(&path, format!("{}\n", child.id())).unwrap();

            // Sitter name but not the daemon's parent ⇒ rejected.
            let err = signal_sitter_update(&path).unwrap_err();
            assert!(err.contains("not supervised"), "{name}: {err}");

            // Sitter name AND expected parent ⇒ signaled.
            signal_sitter_update_with_parent(&path, child.id())
                .unwrap_or_else(|e| panic!("{name} as parent is signaled: {e}"));

            let status = child.wait().unwrap();
            assert_eq!(
                status.signal(),
                Some(nix::sys::signal::Signal::SIGUSR1 as i32),
                "{name} child must be terminated by SIGUSR1"
            );
        }
    }

    /// `system.shutdown` under a sitter stops the sitter (SIGTERM), since a
    /// daemon exiting on its own is respawned; with no verified sitter it
    /// signals nothing and the daemon stops itself.
    #[cfg(unix)]
    #[test]
    fn signal_sitter_stop_terminates_only_a_verified_sitter() {
        use std::os::unix::process::ExitStatusExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let mut child = spawn_stand_in_sitter(dir.path(), "intentd");
        std::fs::write(&path, format!("{}\n", child.id())).unwrap();

        let err =
            signal_sitter_stop_with_parent(&path, std::os::unix::process::parent_id()).unwrap_err();
        assert!(err.contains("not supervised"), "non-parent sitter: {err}");

        signal_sitter_stop_with_parent(&path, child.id()).unwrap();
        let status = child.wait().unwrap();
        assert_eq!(
            status.signal(),
            Some(nix::sys::signal::Signal::SIGTERM as i32),
            "the supervising sitter must get SIGTERM"
        );
    }

    /// Parent equality alone is not enough: a pidfile pid that matches the
    /// daemon's parent but is not a sitter-named process (here a plain
    /// `sleep`, standing in for a shell/service-manager parent next to a
    /// stale recycled pidfile) must be rejected, never signaled.
    #[cfg(unix)]
    #[test]
    fn signal_sitter_update_rejects_a_parent_that_is_not_a_sitter() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        std::fs::write(&path, format!("{}\n", child.id())).unwrap();

        let err = signal_sitter_update_with_parent(&path, child.id()).unwrap_err();
        assert!(err.contains("not supervised"), "non-sitter parent: {err}");

        child.kill().unwrap();
        child.wait().unwrap();
    }

    /// The `system.status` → `updateSupported` probe (intent-hq/intent#3875)
    /// mirrors the `signal_sitter_update` gate for every unsupervised shape:
    /// missing pidfile, garbage / out-of-range contents, and a stale
    /// (reaped) pid all read `false`.
    #[cfg(unix)]
    #[test]
    fn sitter_update_supported_is_false_when_not_supervised() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let ppid = std::os::unix::process::parent_id();

        // Missing pidfile ⇒ unsupervised (also exercises the real-ppid wrapper).
        assert!(!sitter_update_supported(&path), "missing pidfile");

        // Garbage / out-of-range contents ⇒ unsupervised.
        for garbage in ["", "not a pid", "-4", "0", "2147483648", "4294967295"] {
            std::fs::write(&path, garbage).unwrap();
            assert!(
                supervising_sitter_pid(&path, ppid).is_none(),
                "garbage {garbage:?}"
            );
        }

        // A stale pid (spawned and already reaped) ⇒ unsupervised.
        let mut dead = std::process::Command::new("true").spawn().unwrap();
        let dead_pid = dead.id();
        dead.wait().unwrap();
        std::fs::write(&path, dead_pid.to_string()).unwrap();
        assert!(supervising_sitter_pid(&path, ppid).is_none(), "stale pid");
    }

    /// A verified supervising sitter reads `true` — and the probe is
    /// signal-free: unlike `signal_sitter_update`, the stand-in sitter must
    /// still be alive after the probe accepts it.
    #[cfg(unix)]
    #[test]
    fn sitter_update_supported_probe_accepts_without_signaling() {
        for name in ["intentd-sitter", "intentd"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("sitter.pid");
            let mut child = spawn_stand_in_sitter(dir.path(), name);
            std::fs::write(&path, format!("{}\n", child.id())).unwrap();

            // Sitter name but not the daemon's parent ⇒ unsupervised.
            assert!(
                supervising_sitter_pid(&path, std::os::unix::process::parent_id()).is_none(),
                "{name}: non-parent pid must be rejected"
            );

            // Sitter name AND expected parent ⇒ supervised.
            assert_eq!(
                supervising_sitter_pid(&path, child.id()),
                Some(child.id()),
                "{name}: parent sitter is accepted"
            );

            // No signal was sent: the stand-in (which dies on SIGUSR1) is
            // still running.
            assert!(
                child.try_wait().unwrap().is_none(),
                "{name}: probe must not signal the sitter"
            );
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }

    /// The idle-mode signal shares the supervision gate with
    /// `signal_sitter_update` (non-parent pids rejected) and sends SIGUSR2,
    /// never SIGUSR1: the stand-in (default disposition for both) must die by
    /// SIGUSR2.
    #[cfg(unix)]
    #[test]
    fn signal_sitter_idle_update_sends_sigusr2_to_the_parent_sitter() {
        use std::os::unix::process::ExitStatusExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sitter.pid");
        let mut child = spawn_stand_in_sitter(dir.path(), "intentd-sitter");
        std::fs::write(&path, format!("{}\n", child.id())).unwrap();

        let err = signal_sitter_idle_update_with_parent(&path, std::os::unix::process::parent_id())
            .unwrap_err();
        assert!(err.contains("not supervised"), "{err}");
        assert!(
            child.try_wait().unwrap().is_none(),
            "rejected pid must not be signaled"
        );

        signal_sitter_idle_update_with_parent(&path, child.id()).unwrap();
        let status = child.wait().unwrap();
        assert_eq!(
            status.signal(),
            Some(nix::sys::signal::Signal::SIGUSR2 as i32),
            "sitter must be terminated by SIGUSR2"
        );
    }

    /// `IdleUpdatePolicy` applies the settings clamps (the sitter contract's
    /// floors) and converts minutes/seconds to durations.
    #[cfg(unix)]
    #[test]
    fn idle_update_policy_applies_settings_clamps() {
        use intent_core::config::{
            MIN_UPDATES_IDLE_CHECK_INTERVAL_MINUTES, MIN_UPDATES_IDLE_GRACE_SECONDS,
        };
        use intent_core::settings_file::UpdatesSettings;
        let below = UpdatesSettings {
            check_on_idle: true,
            idle_check_interval_minutes: 0,
            idle_grace_seconds: 0,
        };
        let policy = IdleUpdatePolicy::from_settings(true, &below);
        assert_eq!(
            policy,
            IdleUpdatePolicy {
                advertised: true,
                check_on_idle: true,
                interval: Duration::from_secs(
                    u64::from(MIN_UPDATES_IDLE_CHECK_INTERVAL_MINUTES) * 60
                ),
                grace: Duration::from_secs(u64::from(MIN_UPDATES_IDLE_GRACE_SECONDS)),
            }
        );

        let above = UpdatesSettings {
            check_on_idle: false,
            idle_check_interval_minutes: 90,
            idle_grace_seconds: 600,
        };
        let policy = IdleUpdatePolicy::from_settings(false, &above);
        assert_eq!(
            policy,
            IdleUpdatePolicy {
                advertised: false,
                check_on_idle: false,
                interval: Duration::from_secs(90 * 60),
                grace: Duration::from_secs(600),
            }
        );
    }

    /// The requester decision: fires only when advertised + `checkOnIdle` +
    /// no pending restart + continuously idle ≥ grace + interval elapsed since
    /// the later of boot and the last request; busy (`idle_since == None`)
    /// never fires.
    #[cfg(unix)]
    #[test]
    fn should_request_idle_update_gates() {
        use std::time::Instant;
        let policy = IdleUpdatePolicy {
            advertised: true,
            check_on_idle: true,
            interval: Duration::from_secs(600),
            grace: Duration::from_secs(60),
        };
        let boot = Instant::now();
        let at = |secs: u64| boot + Duration::from_secs(secs);
        let decide = |now, idle_since, last, pending, policy: &IdleUpdatePolicy| {
            should_request_idle_update(now, boot, idle_since, last, pending, policy)
        };

        // Idle since boot, grace met, interval met ⇒ fire.
        assert!(decide(at(600), Some(boot), None, false, &policy));
        // Interval counts from boot: idle long enough but too soon after start.
        assert!(!decide(at(599), Some(boot), None, false, &policy));
        // Grace not met: became idle recently.
        assert!(!decide(at(700), Some(at(650)), None, false, &policy));
        assert!(decide(at(710), Some(at(650)), None, false, &policy));
        // A turn in flight never fires.
        assert!(!decide(at(700), None, None, false, &policy));
        // The reviewer's scenario: ticks saw idle at 0/30/60/90, a turn ran
        // entirely between ticks (100..110) and the manager re-armed
        // `idle_since` at its end. The 120 s tick sees only 10 s of idle and
        // must not fire even though the interval has elapsed since boot.
        assert!(!decide(at(720), Some(at(710)), None, false, &policy));
        assert!(decide(at(770), Some(at(710)), None, false, &policy));
        // Interval from the last request (later than boot).
        assert!(!decide(at(1199), Some(boot), Some(at(600)), false, &policy));
        assert!(decide(at(1200), Some(boot), Some(at(600)), false, &policy));
        // Pending staged restart suppresses further requests.
        assert!(!decide(at(1200), Some(boot), None, true, &policy));
        // checkOnIdle off / handshake not advertised ⇒ never.
        let off = IdleUpdatePolicy {
            check_on_idle: false,
            ..policy
        };
        assert!(!decide(at(1200), Some(boot), None, false, &off));
        let not_advertised = IdleUpdatePolicy {
            advertised: false,
            ..policy
        };
        assert!(!decide(at(1200), Some(boot), None, false, &not_advertised));
    }

    /// The exit-code decision is keyed on the shutdown cause (the
    /// exit-when-idle actually won the latch), not `restart_pending`: an
    /// unrelated shutdown while a restart is pending must still exit cleanly.
    #[cfg(unix)]
    #[test]
    fn staged_restart_exit_is_distinct_from_pending() {
        let state = IdleUpdateState::new(true);
        assert!(state.advertised);
        assert!(!state.is_restart_pending());
        assert!(!state.restart_exit_fired());
        assert_eq!(state.shutdown_cause(), ShutdownCause::Undecided);
        assert_eq!(state.timing(), IdleUpdateTiming::default());
        state
            .restart_pending
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(state.is_restart_pending());
        assert!(!state.restart_exit_fired());
        assert!(state.latch_shutdown_cause(ShutdownCause::RestartForUpdate));
        assert!(state.restart_exit_fired());
    }

    /// The staged-restart poll waits for running command scripts until the
    /// cap, then restarts anyway; an unstarted deadline never counts as
    /// reached; turns are waited for uncapped and win over a passed cap.
    #[cfg(unix)]
    #[test]
    fn staged_restart_wait_holds_for_scripts_until_the_cap() {
        let started = std::time::Instant::now();
        let deadline = Some(started + STAGED_RESTART_SCRIPT_WAIT_CAP);
        let later = started + Duration::from_secs(60);
        let past_cap = started + STAGED_RESTART_SCRIPT_WAIT_CAP + Duration::from_secs(1);
        assert_eq!(STAGED_RESTART_SCRIPT_WAIT_CAP, Duration::from_secs(90 * 60));
        assert_eq!(
            staged_restart_wait(0, 0, started, None),
            StagedRestartWait::Proceed
        );
        assert_eq!(
            staged_restart_wait(0, 1, past_cap, None),
            StagedRestartWait::Scripts,
            "the cap only runs once scripts alone hold the restart"
        );
        assert_eq!(
            staged_restart_wait(0, 1, later, deadline),
            StagedRestartWait::Scripts
        );
        assert_eq!(
            staged_restart_wait(0, 3, past_cap, deadline),
            StagedRestartWait::ScriptCapReached
        );
        assert_eq!(
            staged_restart_wait(1, 0, past_cap, deadline),
            StagedRestartWait::Turns,
            "the turn wait is uncapped"
        );
        assert_eq!(
            staged_restart_wait(1, 2, past_cap, deadline),
            StagedRestartWait::Turns,
            "a passed script cap never restarts under a turn"
        );
    }

    /// A command script run in flight resets the requester's idle stretch
    /// exactly like an in-flight turn, and its settlement time starts the
    /// next stretch — even for a run that began and ended between ticks.
    #[cfg(unix)]
    #[test]
    fn command_script_runs_hold_off_the_idle_update_request() {
        use intent_services::CommandScriptActivity;
        let boot = std::time::Instant::now();
        let policy = IdleUpdatePolicy {
            advertised: true,
            check_on_idle: true,
            interval: Duration::from_secs(3600),
            grace: Duration::from_secs(120),
        };
        let at = |secs| boot + Duration::from_secs(secs);
        let turns_idle = Some(boot);
        let request = |now, activity| {
            let idle = combined_idle_since(turns_idle, scripts_idle_since(activity, boot));
            should_request_idle_update(now, boot, idle, None, false, &policy)
        };

        // No run ever: idle since boot.
        assert_eq!(
            scripts_idle_since(CommandScriptActivity::default(), boot),
            Some(boot)
        );
        assert!(request(at(7200), CommandScriptActivity::default()));

        // A run in flight (process live or result not yet settled): busy.
        let running = CommandScriptActivity {
            in_flight: 1,
            last_settled_at: None,
        };
        assert_eq!(scripts_idle_since(running, boot), None);
        assert!(!request(at(7200), running));

        // A short run settled 30 s ago (between ticks): inside the grace.
        let settled = CommandScriptActivity {
            in_flight: 0,
            last_settled_at: Some(at(7170)),
        };
        assert_eq!(scripts_idle_since(settled, boot), Some(at(7170)));
        assert!(!request(at(7200), settled));
        // Past the grace after that settlement: request.
        assert!(request(at(7300), settled));

        // A turn in flight still blocks regardless of scripts.
        assert_eq!(combined_idle_since(None, Some(boot)), None);
    }

    /// intent-hq/intent#10372: a node restarted for an idle update while
    /// another backend's agent ran a turn and a script on it. Remote turns
    /// and machine script runs count as busy like local ones, and the idle
    /// grace starts again when they end, not at boot.
    #[cfg(unix)]
    #[test]
    fn remote_work_counts_as_busy_for_the_idle_update() {
        let remote = Arc::new(std::sync::Mutex::new(executor::RemoteWork::default()));
        let probe = remote.clone();
        let state = IdleUpdateState::with_probes(
            true,
            Arc::new(Default::default),
            Arc::new(Default::default),
            Arc::new(move || *probe.lock().unwrap()),
        );
        assert_eq!(state.busy_turns(0), 0);
        assert_eq!(
            state.command_scripts(),
            intent_services::CommandScriptActivity::default()
        );
        assert_eq!(
            state.background_workers(),
            intent_services::BackgroundWorkerActivity::default()
        );

        *remote.lock().unwrap() = executor::RemoteWork {
            turns: 1,
            scripts: 2,
            workers: 1,
            ..Default::default()
        };
        let seen = std::time::Instant::now();
        assert_eq!(state.busy_turns(3), 4, "remote turns add to local ones");
        assert_eq!(
            state.turns_idle_since(Some(state.boot_at)),
            None,
            "a remote turn holds the requester"
        );
        assert_eq!(state.command_scripts().in_flight, 2);
        assert_eq!(state.background_workers().in_flight, 1);
        assert_eq!(state.status(true, true, 0).running_scripts, 2);
        assert_eq!(
            scripts_idle_since(state.command_scripts(), state.boot_at),
            None
        );
        assert_eq!(
            workers_idle_since(state.background_workers(), state.boot_at),
            None
        );

        *remote.lock().unwrap() = executor::RemoteWork::default();
        let after = state.command_scripts();
        let after_workers = state.background_workers();
        assert_eq!(after.in_flight, 0);
        assert_eq!(after_workers.in_flight, 0);
        assert_eq!(
            state.turns_idle_since(Some(state.boot_at)),
            Some(state.boot_at)
        );
        assert!(
            after.last_settled_at.is_some_and(|at| at >= seen),
            "the grace restarts from the last remote work seen: {after:?}"
        );
        assert_eq!(
            scripts_idle_since(after, state.boot_at),
            after.last_settled_at
        );
        assert_eq!(
            workers_idle_since(after_workers, state.boot_at),
            after_workers.last_settled_at
        );
    }

    /// Starting remote agents, home operations, and remote quick actions
    /// (`oneShot`) hold off idle-update requests and staged restarts (up to
    /// the script wait cap) and restart the idle grace when they settle,
    /// without inflating `runningScripts`.
    #[cfg(unix)]
    #[test]
    fn remote_operations_hold_idle_update_and_staged_restart_without_inflating_scripts() {
        let cases = [
            (
                "starting agent",
                executor::RemoteWork {
                    starting: 1,
                    ..Default::default()
                },
            ),
            (
                "home operation",
                executor::RemoteWork {
                    homes: 1,
                    ..Default::default()
                },
            ),
            (
                "one-shot",
                executor::RemoteWork {
                    one_shots: 1,
                    ..Default::default()
                },
            ),
        ];
        for (label, active) in cases {
            let remote = Arc::new(std::sync::Mutex::new(executor::RemoteWork::default()));
            let probe = remote.clone();
            let state = IdleUpdateState::with_probes(
                true,
                Arc::new(Default::default),
                Arc::new(Default::default),
                Arc::new(move || *probe.lock().unwrap()),
            );
            assert_eq!(
                state.idle_since(Some(state.boot_at)),
                Some(state.boot_at),
                "{label}: idle at boot"
            );

            *remote.lock().unwrap() = active;
            let seen = std::time::Instant::now();
            assert_eq!(
                state.idle_since(Some(state.boot_at)),
                None,
                "{label}: holds off idle update requester"
            );
            assert_eq!(state.remote_operations_in_flight(), 1, "{label}");
            assert_eq!(
                state.command_scripts().in_flight,
                0,
                "{label}: does not inflate command_scripts"
            );

            let now = std::time::Instant::now();
            let deadline = now + STAGED_RESTART_SCRIPT_WAIT_CAP;
            state.set_script_wait_deadline(Some(deadline));
            state
                .restart_pending
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let status = state.status(true, true, 0);
            assert_eq!(
                status.running_scripts, 0,
                "{label}: does not inflate status.running_scripts"
            );
            assert!(
                status.restart_deferred_until.is_some(),
                "{label}: pending restart reports deferral deadline"
            );
            assert_eq!(
                staged_restart_wait(0, state.remote_operations_in_flight(), now, Some(deadline)),
                StagedRestartWait::Scripts,
                "{label}: holds staged restart before cap"
            );
            assert_eq!(
                staged_restart_wait(
                    0,
                    state.remote_operations_in_flight(),
                    deadline,
                    Some(deadline)
                ),
                StagedRestartWait::ScriptCapReached,
                "{label}: respects script wait cap"
            );

            *remote.lock().unwrap() = executor::RemoteWork::default();
            assert_eq!(state.remote_operations_in_flight(), 0, "{label}");
            let settled = state.idle_since(Some(state.boot_at));
            assert!(
                settled.is_some_and(|at| at >= seen),
                "{label}: settling restarts idle grace from remote activity: {settled:?}"
            );
            assert_eq!(
                state.status(true, true, 0).restart_deferred_until,
                None,
                "{label}: clears deferral deadline once settled"
            );
        }
    }

    /// intent-hq/intent#10942: running provider background workers hold off
    /// idle-update requests and staged restarts (up to the script wait cap)
    /// and restart the idle grace when they settle.
    #[cfg(unix)]
    #[test]
    fn background_workers_count_as_busy_for_the_idle_update() {
        let activity = Arc::new(std::sync::Mutex::new(
            intent_services::BackgroundWorkerActivity::default(),
        ));
        let probe = activity.clone();
        let state = IdleUpdateState::with_probes(
            true,
            Arc::new(Default::default),
            Arc::new(move || *probe.lock().unwrap()),
            Arc::new(Default::default),
        );
        assert_eq!(
            workers_idle_since(state.background_workers(), state.boot_at),
            Some(state.boot_at)
        );

        *activity.lock().unwrap() = intent_services::BackgroundWorkerActivity {
            in_flight: 1,
            last_settled_at: None,
        };
        assert_eq!(
            workers_idle_since(state.background_workers(), state.boot_at),
            None,
            "running background workers hold off the idle update requester"
        );
        state.set_script_wait_deadline(Some(
            std::time::Instant::now() + STAGED_RESTART_SCRIPT_WAIT_CAP,
        ));
        state
            .restart_pending
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(
            state.status(true, true, 0).restart_deferred_until.is_some(),
            "pending restart held by background workers reports its deferral deadline"
        );

        let settled = state.boot_at + STAGED_RESTART_SCRIPT_WAIT_CAP;
        *activity.lock().unwrap() = intent_services::BackgroundWorkerActivity {
            in_flight: 0,
            last_settled_at: Some(settled),
        };
        assert_eq!(
            workers_idle_since(state.background_workers(), state.boot_at),
            Some(settled),
            "settling background workers restarts the idle grace"
        );
        assert_eq!(state.status(true, true, 0).restart_deferred_until, None);
    }

    /// `system.status` reports the in-flight command runs, and the script
    /// wait deadline only while it actually governs a pending restart.
    #[cfg(unix)]
    #[test]
    fn idle_update_status_reports_running_scripts_and_deferral() {
        let running = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let probe = running.clone();
        let state = IdleUpdateState::with_command_scripts(
            true,
            Arc::new(move || intent_services::CommandScriptActivity {
                in_flight: probe.load(std::sync::atomic::Ordering::Relaxed),
                last_settled_at: None,
            }),
        );
        let idle = state.status(true, true, 0);
        assert_eq!(idle.running_scripts, 0);
        assert_eq!(idle.restart_deferred_until, None);

        running.store(2, std::sync::atomic::Ordering::Relaxed);
        let not_pending = state.status(true, true, 0);
        assert_eq!(not_pending.running_scripts, 2);
        assert_eq!(
            not_pending.restart_deferred_until, None,
            "no deferral without a pending restart"
        );

        state.set_script_wait_deadline(Some(
            std::time::Instant::now() + STAGED_RESTART_SCRIPT_WAIT_CAP,
        ));
        state
            .restart_pending
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let deferred = state.status(true, true, 0);
        assert!(deferred.restart_pending);
        assert_eq!(deferred.running_scripts, 2);
        assert!(
            deferred.restart_deferred_until.is_some(),
            "pending restart held by scripts reports its deadline"
        );
        assert_eq!(
            state.status(true, true, 1).restart_deferred_until,
            None,
            "a turn in flight holds the restart, not the script deadline"
        );

        running.store(0, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(state.status(true, true, 0).restart_deferred_until, None);
    }

    /// The deferral deadline is hidden once it has passed or is unset.
    #[cfg(unix)]
    #[test]
    fn restart_deferred_until_only_while_it_governs() {
        let now = std::time::Instant::now();
        let future = Some(now + Duration::from_secs(60));
        assert_eq!(restart_deferred_until(true, 0, 1, future, now), future);
        assert_eq!(restart_deferred_until(false, 0, 1, future, now), None);
        assert_eq!(restart_deferred_until(true, 1, 1, future, now), None);
        assert_eq!(restart_deferred_until(true, 0, 0, future, now), None);
        assert_eq!(restart_deferred_until(true, 0, 1, None, now), None);
        assert_eq!(
            restart_deferred_until(true, 0, 1, Some(now), now),
            None,
            "a passed deadline is not reported"
        );
    }

    /// The shutdown cause is write-once: whichever decision lands first
    /// stands. A requested stop that has already won is never overwritten by
    /// a staged restart landing during teardown (the reviewer's SIGTERM →
    /// SIGUSR2 hijack), and a restart that won first is not demoted by the
    /// serve loop's own `Stop` latch on wake. `Undecided` never latches.
    #[cfg(unix)]
    #[test]
    fn shutdown_cause_latch_is_write_once() {
        let stop_first = IdleUpdateState::new(true);
        assert!(!stop_first.latch_shutdown_cause(ShutdownCause::Undecided));
        assert_eq!(stop_first.shutdown_cause(), ShutdownCause::Undecided);
        assert!(stop_first.latch_shutdown_cause(ShutdownCause::Stop));
        assert!(!stop_first.latch_shutdown_cause(ShutdownCause::RestartForUpdate));
        assert!(!stop_first.latch_shutdown_cause(ShutdownCause::Stop));
        assert_eq!(stop_first.shutdown_cause(), ShutdownCause::Stop);
        assert!(!stop_first.restart_exit_fired());

        let restart_first = IdleUpdateState::new(true);
        assert!(restart_first.latch_shutdown_cause(ShutdownCause::RestartForUpdate));
        assert!(!restart_first.latch_shutdown_cause(ShutdownCause::Stop));
        assert_eq!(
            restart_first.shutdown_cause(),
            ShutdownCause::RestartForUpdate
        );
        assert!(restart_first.restart_exit_fired());
    }

    /// `instant_to_iso` projects instants on BOTH sides of `now` onto the
    /// wall clock: a future `next_eligible_at` must not collapse to `now`
    /// (which `Instant::elapsed` would do by saturating at zero).
    #[cfg(unix)]
    #[test]
    fn instant_to_iso_handles_past_and_future_instants() {
        use std::time::{Instant, SystemTime, UNIX_EPOCH};
        // Build the past instant first so `now` is derived by addition only.
        let past = Instant::now();
        let now = past + Duration::from_secs(90);
        let now_sys = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        assert_eq!(instant_to_iso(now, now, now_sys), "2027-01-15T08:00:00Z");
        assert_eq!(
            instant_to_iso(now + Duration::from_secs(3600), now, now_sys),
            "2027-01-15T09:00:00Z"
        );
        assert_eq!(instant_to_iso(past, now, now_sys), "2027-01-15T07:58:30Z");
        // A real wall clock still yields a well-formed RFC 3339 string.
        let live = instant_to_iso(now, now, SystemTime::now());
        assert!(live.ends_with('Z') && live.len() >= 20, "{live}");
    }

    /// The `idleUpdateCheck` projection: `supported` needs BOTH the boot-time
    /// handshake advertisement and a live supervising sitter; unset timing
    /// reads as null timestamps; `restartPending` mirrors the watcher flag.
    #[cfg(unix)]
    #[test]
    fn idle_update_check_status_projection() {
        use std::time::Instant;
        let state = IdleUpdateState::new(true);
        let status = state.status(true, false, 0);
        assert!(status.enabled);
        assert!(!status.supported, "advertised but not supervised");
        assert_eq!(status.last_requested_at, None);
        assert_eq!(status.next_eligible_at, None);
        assert!(!status.restart_pending);

        let last_request = Instant::now();
        state.set_timing(IdleUpdateTiming {
            idle_since: Some(last_request + Duration::from_secs(60)),
            last_request_at: Some(last_request),
            next_eligible_at: Some(last_request + Duration::from_secs(3600)),
        });
        state
            .restart_pending
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let status = state.status(false, true, 0);
        assert!(!status.enabled);
        assert!(status.supported, "advertised and supervised");
        let last = status.last_requested_at.expect("lastRequestedAt set");
        let next = status.next_eligible_at.expect("nextEligibleAt set");
        assert!(last < next, "future eligibility is after the last request");
        assert!(status.restart_pending);

        let not_advertised = IdleUpdateState::new(false);
        assert!(
            !not_advertised.status(true, true, 0).supported,
            "supervised by an older sitter without the handshake"
        );
    }

    /// `next_eligible_at` (published for `system.status`) is the later of
    /// boot and the last request plus the interval, and `None` while the
    /// requester is disabled.
    #[cfg(unix)]
    #[test]
    fn next_eligible_at_tracks_boot_then_last_request() {
        use std::time::Instant;
        let policy = IdleUpdatePolicy {
            advertised: true,
            check_on_idle: true,
            interval: Duration::from_secs(600),
            grace: Duration::from_secs(60),
        };
        let boot = Instant::now();
        assert_eq!(
            next_eligible_at(boot, None, &policy),
            Some(boot + Duration::from_secs(600))
        );
        let last = boot + Duration::from_secs(900);
        assert_eq!(
            next_eligible_at(boot, Some(last), &policy),
            Some(last + Duration::from_secs(600))
        );
        let off = IdleUpdatePolicy {
            check_on_idle: false,
            ..policy
        };
        assert_eq!(next_eligible_at(boot, Some(last), &off), None);
        let not_advertised = IdleUpdatePolicy {
            advertised: false,
            ..policy
        };
        assert_eq!(next_eligible_at(boot, Some(last), &not_advertised), None);
    }

    #[test]
    fn bind_choices_offer_no_loopback_row() {
        // Loopback is filtered out of the picker: it is not selectable —
        // the daemon binds it unconditionally (ensure_loopback_bind) — so
        // only the additional endpoints are offered.
        let ifaces = vec![
            ("lo".to_string(), std::net::Ipv4Addr::LOCALHOST),
            ("eth0".to_string(), std::net::Ipv4Addr::new(192, 168, 1, 5)),
        ];
        let choices = build_bind_choices(&ifaces);
        assert_eq!(choices.len(), 2);
        assert!(
            !choices.iter().any(|c| c.addr.is_loopback()),
            "no loopback row"
        );
        assert_eq!(
            choices[0].addr,
            "192.168.1.5".parse::<std::net::IpAddr>().unwrap()
        );
        assert!(choices[0].label.contains("eth0"), "{}", choices[0].label);
        // The all-interfaces entry is explicit and carries the exposure warning.
        assert_eq!(
            choices[1].addr,
            "0.0.0.0".parse::<std::net::IpAddr>().unwrap()
        );
        assert!(
            choices[1].label.contains("ALL interfaces"),
            "{}",
            choices[1].label
        );
        assert!(
            choices[1].label.contains("internet"),
            "{}",
            choices[1].label
        );
    }

    #[test]
    fn bind_choices_empty_enumeration_offers_only_the_unchecked_wide_entry() {
        // Empty (or loopback-only) enumeration leaves just the
        // all-interfaces entry — and nothing is pre-checked for it
        // (listen_default_indices), so the default is never the wide bind:
        // plain Enter resolves to the loopback-only bind.
        for ifaces in [
            Vec::new(),
            vec![("lo".to_string(), std::net::Ipv4Addr::LOCALHOST)],
        ] {
            let choices = build_bind_choices(&ifaces);
            assert_eq!(choices.len(), 1);
            assert!(choices[0].addr.is_unspecified());
            assert_eq!(
                listen_default_indices(&choices, &[], false),
                Vec::<usize>::new()
            );
        }
    }

    #[test]
    fn ensure_loopback_bind_matrix() {
        let lo: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let lan: std::net::IpAddr = "192.168.1.5".parse().unwrap();
        // An IP-only selection gains the loopback bind.
        let mut set = vec![lan];
        ensure_loopback_bind(&mut set);
        assert_eq!(set, vec![lan, lo]);
        // Loopback already present, or a wide bind that covers it (0.0.0.0;
        // dual-stack ::): no append, no duplicate.
        for existing in ["127.0.0.1", "0.0.0.0", "::"] {
            let mut set = vec![existing.parse::<std::net::IpAddr>().unwrap()];
            ensure_loopback_bind(&mut set);
            assert_eq!(set.len(), 1, "{existing} needs no append");
        }
        let mut set = vec![lo, lan];
        ensure_loopback_bind(&mut set);
        assert_eq!(set, vec![lo, lan]);
        // IPv6 loopback alone does not cover 127.0.0.1 (tailcat dials the
        // IPv4 loopback): the v4 loopback is appended.
        let mut set = vec!["::1".parse::<std::net::IpAddr>().unwrap()];
        ensure_loopback_bind(&mut set);
        assert_eq!(set, vec!["::1".parse::<std::net::IpAddr>().unwrap(), lo]);
        // Defense in depth: an empty set (validation forbids it) still
        // yields the loopback bind.
        let mut set = Vec::new();
        ensure_loopback_bind(&mut set);
        assert_eq!(set, vec![lo]);
    }

    #[test]
    fn parse_bind_multi_selection_matrix() {
        // Empty (plain Enter) → the pre-checked default set.
        assert_eq!(parse_bind_multi_selection("", 3, &[0]), Ok(vec![0]));
        assert_eq!(
            parse_bind_multi_selection("  \n", 3, &[0, 2]),
            Ok(vec![0, 2])
        );
        // 1-based numbers, commas and/or whitespace, deduped in input order.
        assert_eq!(parse_bind_multi_selection("1", 3, &[0]), Ok(vec![0]));
        assert_eq!(parse_bind_multi_selection("1,3\n", 3, &[0]), Ok(vec![0, 2]));
        assert_eq!(parse_bind_multi_selection("3, 1", 3, &[0]), Ok(vec![2, 0]));
        assert_eq!(parse_bind_multi_selection("2 3", 3, &[0]), Ok(vec![1, 2]));
        assert_eq!(parse_bind_multi_selection("1,1,1", 3, &[0]), Ok(vec![0]));
        // Out-of-range / non-numeric → Err (re-prompt) naming the token.
        assert!(parse_bind_multi_selection("0", 3, &[0]).is_err());
        assert!(parse_bind_multi_selection("4", 3, &[0]).is_err());
        assert!(parse_bind_multi_selection("eth0", 3, &[0]).is_err());
        assert!(parse_bind_multi_selection("1,4", 3, &[0]).is_err());
        // Only separators (no numbers) → Err, not an empty selection.
        assert!(parse_bind_multi_selection(",, ,", 3, &[0]).is_err());
        // 'none' (case-insensitive, alone) → the explicit empty selection
        // (no additional endpoints — loopback-only bind).
        assert_eq!(parse_bind_multi_selection("none", 3, &[0]), Ok(vec![]));
        assert_eq!(parse_bind_multi_selection(" NONE \n", 3, &[0]), Ok(vec![]));
        // …but it cannot combine with numbers.
        assert!(parse_bind_multi_selection("none,1", 3, &[0]).is_err());
    }

    #[test]
    fn resolve_bind_selection_enforces_exclusive_all_interfaces() {
        let choices = build_bind_choices(&[
            ("eth0".to_string(), std::net::Ipv4Addr::new(192, 168, 1, 5)),
            ("ts0".to_string(), std::net::Ipv4Addr::new(100, 64, 0, 3)),
        ]);
        // Specific IPs combine freely.
        assert_eq!(
            resolve_bind_selection(&choices, &[0, 1]).unwrap(),
            vec![
                "192.168.1.5".parse::<std::net::IpAddr>().unwrap(),
                "100.64.0.3".parse::<std::net::IpAddr>().unwrap(),
            ]
        );
        // 0.0.0.0 alone is fine…
        assert_eq!(
            resolve_bind_selection(&choices, &[2]).unwrap(),
            vec!["0.0.0.0".parse::<std::net::IpAddr>().unwrap()]
        );
        // …but cannot be mixed with specific IPs (either order), and the
        // re-prompt names the offending entry.
        let err = resolve_bind_selection(&choices, &[0, 2]).unwrap_err();
        assert!(err.contains("0.0.0.0"), "should name the wide entry: {err}");
        assert!(resolve_bind_selection(&choices, &[2, 1]).is_err());

        // A merged IPv6 unspecified entry (persisted `::`, accepted by the
        // daemon schema) is equally exclusive, and the message names it
        // rather than hardcoding 0.0.0.0.
        let with_v6_wide = merge_current_into_bind_choices(
            build_bind_choices(&[("eth0".to_string(), std::net::Ipv4Addr::new(192, 168, 1, 5))]),
            &["::".parse::<std::net::IpAddr>().unwrap()],
        );
        let v6_wide_idx = with_v6_wide
            .iter()
            .position(|c| c.addr.is_unspecified() && c.addr.is_ipv6())
            .expect("merged :: entry");
        let err = resolve_bind_selection(&with_v6_wide, &[0, v6_wide_idx]).unwrap_err();
        assert!(err.contains("::"), "should name the v6 wide entry: {err}");
    }

    #[test]
    fn canonicalized_v4_mapped_entry_equals_its_ipv4_twin() {
        // `current_bind_addresses` canonicalizes parsed entries the way the
        // daemon-side BindAddress::resolve does: a persisted
        // `::ffff:192.168.1.5` must compare equal to the enumerated IPv4
        // twin, so the picker neither duplicates the entry nor treats
        // re-selecting the twin as a change.
        let mapped: std::net::IpAddr = "::ffff:192.168.1.5".parse().unwrap();
        let v4: std::net::IpAddr = "192.168.1.5".parse().unwrap();
        assert_ne!(mapped, v4);
        assert_eq!(mapped.to_canonical(), v4);
        assert!(same_addr_set(&[mapped.to_canonical()], &[v4]));
        // Merging the canonicalized set into choices that already list the
        // IPv4 twin adds nothing.
        let base =
            build_bind_choices(&[("eth0".to_string(), std::net::Ipv4Addr::new(192, 168, 1, 5))]);
        let base_len = base.len();
        let merged = merge_current_into_bind_choices(base, &[mapped.to_canonical()]);
        assert_eq!(merged.len(), base_len);
    }

    #[test]
    fn merge_current_into_bind_choices_adds_unknown_entries_before_all_interfaces() {
        let base =
            build_bind_choices(&[("eth0".to_string(), std::net::Ipv4Addr::new(192, 168, 1, 5))]);
        let current = vec![
            "127.0.0.1".parse::<std::net::IpAddr>().unwrap(),
            "100.64.0.7".parse::<std::net::IpAddr>().unwrap(),
        ];
        let merged = merge_current_into_bind_choices(base, &current);
        // A persisted 127.0.0.1 entry (older versions offered the row) is
        // skipped — it is always bound; the unknown tailnet IP is inserted
        // ahead of the trailing all-interfaces entry.
        assert_eq!(merged.len(), 3);
        assert!(
            !merged
                .iter()
                .any(|c| c.addr == "127.0.0.1".parse::<std::net::IpAddr>().unwrap()),
            "persisted 127.0.0.1 must not resurrect its row"
        );
        assert_eq!(
            merged[0].addr,
            "192.168.1.5".parse::<std::net::IpAddr>().unwrap()
        );
        assert_eq!(
            merged[1].addr,
            "100.64.0.7".parse::<std::net::IpAddr>().unwrap()
        );
        assert!(merged[1].label.contains("currently configured"));
        assert!(merged[2].addr.is_unspecified());
    }

    #[test]
    fn merge_current_into_bind_choices_keeps_other_loopback_addresses() {
        // Only 127.0.0.1 is covered by the unconditional-bind guarantee;
        // other persisted loopback addresses (::1) keep their
        // currently-configured rows so the picker never silently drops
        // their listeners on save.
        let v6_lo: std::net::IpAddr = "::1".parse().unwrap();
        let base =
            build_bind_choices(&[("eth0".to_string(), std::net::Ipv4Addr::new(192, 168, 1, 5))]);
        let merged = merge_current_into_bind_choices(base, &[v6_lo]);
        assert_eq!(merged.len(), 3);
        assert_eq!(merged[1].addr, v6_lo);
        assert!(merged[1].label.contains("currently configured"));
        assert!(merged[2].addr.is_unspecified());

        // And it pre-checks + round-trips like any configured address.
        let defaults = listen_default_indices(&merged, &[v6_lo], false);
        assert_eq!(defaults, vec![1]);
        let sel = selection(&merged, &defaults, false);
        assert!(listen_selection_changes(&sel, &[v6_lo], false, false).is_empty());
    }

    #[test]
    fn same_addr_set_is_order_insensitive() {
        let a: Vec<std::net::IpAddr> =
            vec!["127.0.0.1".parse().unwrap(), "10.0.0.7".parse().unwrap()];
        let b: Vec<std::net::IpAddr> =
            vec!["10.0.0.7".parse().unwrap(), "127.0.0.1".parse().unwrap()];
        assert!(same_addr_set(&a, &b));
        assert!(!same_addr_set(&a, &a[..1]));
        assert!(!same_addr_set(&a[..1], &b[..1]));
        assert!(same_addr_set(&[], &[]));
    }

    #[test]
    fn bind_addresses_value_string_or_array_shape() {
        let one: Vec<std::net::IpAddr> = vec!["192.168.1.5".parse().unwrap()];
        assert_eq!(bind_addresses_value(&one), json!("192.168.1.5"));
        let two: Vec<std::net::IpAddr> =
            vec!["127.0.0.1".parse().unwrap(), "192.168.1.5".parse().unwrap()];
        assert_eq!(
            bind_addresses_value(&two),
            json!(["127.0.0.1", "192.168.1.5"])
        );
    }

    /// The prompts' result for picker `indices` plus the tunnel answer.
    fn selection(choices: &[BindChoice], indices: &[usize], tailcat: bool) -> ListenSelection {
        ListenSelection {
            addresses: resolve_bind_selection(choices, indices).unwrap(),
            tailcat,
        }
    }

    #[test]
    fn listen_default_indices_round_trip() {
        let lo: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let lan: std::net::IpAddr = "192.168.1.5".parse().unwrap();
        let choices = build_bind_choices(&[
            ("lo".to_string(), std::net::Ipv4Addr::LOCALHOST),
            ("eth0".to_string(), std::net::Ipv4Addr::new(192, 168, 1, 5)),
        ]);

        // Tunnel kept on in tunnel-only mode: nothing pre-checked, so
        // accepting the defaults round-trips to an empty changeset instead
        // of writing server.tunnel.only = false.
        let defaults = listen_default_indices(&choices, &[lo], true);
        assert_eq!(defaults, Vec::<usize>::new());
        let sel = selection(&choices, &defaults, true);
        assert!(listen_selection_changes(&sel, &[lo], true, true).is_empty());

        // Tunnel enabled alongside a LAN bind: the LAN row pre-checks and
        // the defaults still diff to no changes.
        let lan_pos = (0..choices.len())
            .find(|&i| choices[i].addr == lan)
            .unwrap();
        let defaults = listen_default_indices(&choices, &[lan], false);
        assert_eq!(defaults, vec![lan_pos]);
        let sel = selection(&choices, &defaults, true);
        assert!(listen_selection_changes(&sel, &[lan], true, false).is_empty());

        // No persisted addresses, tunnel off: nothing pre-checked (loopback
        // is not selectable — always bound). Enter (the empty default)
        // round-trips to the unchanged loopback bind.
        let defaults = listen_default_indices(&choices, &[], false);
        assert_eq!(defaults, Vec::<usize>::new());
        let sel = selection(&choices, &defaults, false);
        assert!(listen_selection_changes(&sel, &[lo], false, false).is_empty());

        // A loopback-only persisted set (older versions offered the row)
        // matches no choice: same empty default, same clean round-trip.
        let defaults = listen_default_indices(&choices, &[lo], false);
        assert_eq!(defaults, Vec::<usize>::new());
        let sel = selection(&choices, &defaults, false);
        assert!(listen_selection_changes(&sel, &[lo], false, false).is_empty());

        // Mixed persisted set the previous selector could write
        // ([127.0.0.1, lan]): only the LAN row pre-checks, and Enter still
        // round-trips clean — the hidden 127.0.0.1 is carried forward by
        // listen_selection_changes instead of being diffed away.
        let defaults = listen_default_indices(&choices, &[lo, lan], false);
        assert_eq!(defaults, vec![lan_pos]);
        let sel = selection(&choices, &defaults, false);
        assert!(listen_selection_changes(&sel, &[lo, lan], false, false).is_empty());

        // A persisted ::1 (alone or mixed) keeps a merged currently-configured
        // row, pre-checks it, and round-trips clean.
        let v6_lo: std::net::IpAddr = "::1".parse().unwrap();
        let merged = merge_current_into_bind_choices(
            build_bind_choices(&[("eth0".to_string(), std::net::Ipv4Addr::new(192, 168, 1, 5))]),
            &[v6_lo, lan],
        );
        for current in [vec![v6_lo], vec![v6_lo, lan]] {
            let defaults = listen_default_indices(&merged, &current, false);
            assert_eq!(defaults.len(), current.len());
            let sel = selection(&merged, &defaults, false);
            assert!(listen_selection_changes(&sel, &current, false, false).is_empty());
        }
    }

    #[test]
    fn parse_yes_no_takes_the_default_on_enter() {
        for default in [true, false] {
            assert_eq!(parse_yes_no("\n", default), Ok(default));
        }
        for yes in ["y", "Y", "yes", " YES \n"] {
            assert_eq!(parse_yes_no(yes, false), Ok(true), "{yes:?}");
        }
        for no in ["n", "N", "no", "No\n"] {
            assert_eq!(parse_yes_no(no, true), Ok(false), "{no:?}");
        }
        assert!(parse_yes_no("1", true).is_err());
    }

    #[test]
    fn pair_wants_tunnel_keeps_a_saved_lan_choice() {
        // First install (--tunnel), or nothing but loopback to dial: on.
        assert!(pair_wants_tunnel(true, false, false));
        assert!(pair_wants_tunnel(false, false, true));
        // A re-install keeps what was saved: on stays on, a LAN bind with
        // the tunnel off stays off.
        assert!(pair_wants_tunnel(false, true, false));
        assert!(!pair_wants_tunnel(false, false, false));
    }

    #[test]
    fn listen_selection_changes_diffs_against_current_state() {
        let lo: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let lan: std::net::IpAddr = "192.168.1.5".parse().unwrap();

        // Unchanged selection (same addresses, tunnel state matches): no writes.
        let sel = ListenSelection {
            addresses: vec![lan],
            tailcat: false,
        };
        assert!(listen_selection_changes(&sel, &[lan], false, false).is_empty());

        // New address set: bindAddress only — the persisted 127.0.0.1 (whose
        // picker row is gone) is carried forward, not silently dropped.
        let changes = listen_selection_changes(&sel, &[lo], false, false);
        assert_eq!(
            changes,
            vec![json!({
                "path": "server.bindAddress",
                "value": ["192.168.1.5", "127.0.0.1"],
            })]
        );

        // `none` on a mixed persisted set still narrows to the loopback pin:
        // an explicit empty selection means "no additional endpoints".
        let none_sel = ListenSelection {
            addresses: Vec::new(),
            tailcat: false,
        };
        let changes = listen_selection_changes(&none_sel, &[lo, lan], false, false);
        assert_eq!(
            changes,
            vec![json!({ "path": "server.bindAddress", "value": "127.0.0.1" })]
        );

        // Tunnel newly selected alongside an unchanged address: value key
        // (tunnel.only would be unchanged false) then the enable.
        let sel = ListenSelection {
            addresses: vec![lan],
            tailcat: true,
        };
        let changes = listen_selection_changes(&sel, &[lan], false, false);
        assert_eq!(
            changes,
            vec![json!({ "path": "server.tunnel.enabled", "value": true })]
        );

        // Tunnel-only selection: pins loopback explicitly, sets only + enabled,
        // and orders the value keys before the enable.
        let sel = ListenSelection {
            addresses: Vec::new(),
            tailcat: true,
        };
        let changes = listen_selection_changes(&sel, &[lan], false, false);
        assert_eq!(
            changes,
            vec![
                json!({ "path": "server.bindAddress", "value": "127.0.0.1" }),
                json!({ "path": "server.tunnel.only", "value": true }),
                json!({ "path": "server.tunnel.enabled", "value": true }),
            ]
        );
        // Same tunnel-only selection already in effect: nothing to write.
        assert!(listen_selection_changes(&sel, &[lo], true, true).is_empty());

        // The ambiguous empty-addresses + tailcat selection is ALSO the
        // picker default for a "127.0.0.1 bind + tunnel enabled (not only)"
        // state — a plain Enter re-states the current state and must not
        // silently flip server.tunnel.only.
        assert!(listen_selection_changes(&sel, &[lo], true, false).is_empty());

        // Deselecting the tunnel from tunnel-only mode: both flags drop, the
        // loopback bind persists unchanged.
        let sel = ListenSelection {
            addresses: vec![lo],
            tailcat: false,
        };
        let changes = listen_selection_changes(&sel, &[lo], true, true);
        assert_eq!(
            changes,
            vec![
                json!({ "path": "server.tunnel.only", "value": false }),
                json!({ "path": "server.tunnel.enabled", "value": false }),
            ]
        );

        // Adding a LAN address while the tunnel stays on: tunnel.only drops,
        // and the persisted loopback pin rides along.
        let sel = ListenSelection {
            addresses: vec![lan],
            tailcat: true,
        };
        let changes = listen_selection_changes(&sel, &[lo], true, true);
        assert_eq!(
            changes,
            vec![
                json!({
                    "path": "server.bindAddress",
                    "value": ["192.168.1.5", "127.0.0.1"],
                }),
                json!({ "path": "server.tunnel.only", "value": false }),
            ]
        );

        // The exclusive all-interfaces selection cannot legally carry the
        // persisted loopback (bindAddress validation): 0.0.0.0 replaces it.
        let sel = ListenSelection {
            addresses: vec![std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)],
            tailcat: false,
        };
        let changes = listen_selection_changes(&sel, &[lo, lan], false, false);
        assert_eq!(
            changes,
            vec![json!({ "path": "server.bindAddress", "value": "0.0.0.0" })]
        );
    }

    #[test]
    fn bind_value_display_handles_string_and_array_shapes() {
        assert_eq!(
            bind_value_display(&json!("192.168.1.5")).as_deref(),
            Some("192.168.1.5")
        );
        assert_eq!(
            bind_value_display(&json!(["127.0.0.1", "192.168.1.5"])).as_deref(),
            Some("127.0.0.1, 192.168.1.5")
        );
        assert_eq!(bind_value_display(&json!([])), None);
        assert_eq!(bind_value_display(&json!(true)), None);
    }

    #[test]
    fn coerce_boolean_accepts_true_false_only() {
        let def = json!({ "type": "boolean" });
        assert_eq!(coerce_setting_value(&def, "true").unwrap(), json!(true));
        assert_eq!(coerce_setting_value(&def, "false").unwrap(), json!(false));
        let err = coerce_setting_value(&def, "on").unwrap_err().to_string();
        assert!(err.contains("true or false"), "{err}");
    }

    #[test]
    fn coerce_number_parses_integers_and_floats() {
        let def = json!({ "type": "number", "min": 1.0, "max": 65535.0 });
        assert_eq!(coerce_setting_value(&def, "5181").unwrap(), json!(5181));
        assert_eq!(coerce_setting_value(&def, "0.5").unwrap(), json!(0.5));
        assert_eq!(coerce_setting_value(&def, "-3").unwrap(), json!(-3));
        let err = coerce_setting_value(&def, "abc").unwrap_err().to_string();
        assert!(err.contains("expected a number"), "{err}");
        // Range enforcement stays with the daemon: out-of-range parses fine.
        assert_eq!(coerce_setting_value(&def, "99999").unwrap(), json!(99999));
    }

    #[test]
    fn serve_node_flag_parses_and_defaults_off() {
        for (args, want) in [
            (&["intentd", "serve"][..], false),
            (&["intentd", "serve", "--node"][..], true),
        ] {
            match Cli::try_parse_from(args).expect("serve parses").command {
                Command::Serve { node, .. } => assert_eq!(node, want, "{args:?}"),
                other => panic!("expected Serve, got {other:?}"),
            }
        }
        assert!(Cli::try_parse_from(["intentd", "serve", "--node=yes"]).is_err());
    }

    #[test]
    fn the_daemon_mode_is_the_flag_or_the_setting() {
        use intent_core::settings_file::DaemonMode;
        assert_eq!(
            resolve_daemon_mode(None, DaemonMode::Regular),
            DaemonMode::Regular
        );
        assert_eq!(
            resolve_daemon_mode(None, DaemonMode::Node),
            DaemonMode::Node
        );
        assert_eq!(
            resolve_daemon_mode(None, DaemonMode::Orchestrator),
            DaemonMode::Orchestrator
        );
        let node_flag = mode_flag(true, false);
        assert_eq!(
            resolve_daemon_mode(node_flag, DaemonMode::Orchestrator),
            DaemonMode::Node
        );
        let orchestrator = mode_flag(false, true);
        assert_eq!(
            resolve_daemon_mode(orchestrator, DaemonMode::Node),
            DaemonMode::Orchestrator
        );
        assert_eq!(mode_flag(false, false), None);
        assert!(Cli::try_parse_from(["intentd", "serve", "--node", "--orchestrator"]).is_err());
        match Cli::try_parse_from(["intentd", "serve", "--orchestrator"])
            .unwrap()
            .command
        {
            Command::Serve { orchestrator, .. } => assert!(orchestrator),
            other => panic!("expected Serve, got {other:?}"),
        }
    }

    #[test]
    fn settings_value_accepts_hyphen_leading_values() {
        // `allow_hyphen_values` on the positional: without it clap rejects
        // `-3` as an unknown flag before the coercion layer ever runs.
        let cli = Cli::try_parse_from(["intentd", "settings", "some.number", "-3"])
            .expect("hyphen-leading value must parse as a positional");
        match cli.command {
            Command::Settings { name, value, stdin } => {
                assert_eq!(name.as_deref(), Some("some.number"));
                assert_eq!(value.as_deref(), Some("-3"));
                assert!(!stdin);
            }
            other => panic!("expected Settings, got {other:?}"),
        }
    }

    #[test]
    fn settings_parses_stdin_flag_and_dash_value() {
        let cli = Cli::try_parse_from(["intentd", "settings", "linear.token", "--stdin"])
            .expect("--stdin must parse");
        match cli.command {
            Command::Settings { name, value, stdin } => {
                assert_eq!(name.as_deref(), Some("linear.token"));
                assert_eq!(value, None);
                assert!(stdin);
            }
            other => panic!("expected Settings, got {other:?}"),
        }
        // A literal `-` value reaches the dispatcher (mapped to the stdin
        // path there) thanks to `allow_hyphen_values`.
        let cli = Cli::try_parse_from(["intentd", "settings", "linear.token", "-"])
            .expect("`-` value must parse as a positional");
        match cli.command {
            Command::Settings { name, value, stdin } => {
                assert_eq!(name.as_deref(), Some("linear.token"));
                assert_eq!(value.as_deref(), Some("-"));
                assert!(!stdin);
            }
            other => panic!("expected Settings, got {other:?}"),
        }
    }

    #[test]
    fn settings_value_source_matrix() {
        use SettingsValueSource::*;
        // No value: get for non-sensitive, hidden prompt for sensitive.
        assert_eq!(settings_value_source(None, false, false).unwrap(), Get);
        assert_eq!(settings_value_source(None, false, true).unwrap(), Prompt);
        // `--stdin` and the `-` sentinel map to the same stdin path,
        // regardless of sensitivity (consistent behavior).
        assert_eq!(settings_value_source(None, true, false).unwrap(), Stdin);
        assert_eq!(settings_value_source(None, true, true).unwrap(), Stdin);
        assert_eq!(
            settings_value_source(Some("-"), false, false).unwrap(),
            Stdin
        );
        assert_eq!(settings_value_source(Some("-"), true, true).unwrap(), Stdin);
        // Plain argv: unchanged for non-sensitive, warn for sensitive.
        assert_eq!(
            settings_value_source(Some("false"), false, false).unwrap(),
            Argv {
                value: "false".into(),
                warn: false
            }
        );
        assert_eq!(
            settings_value_source(Some("tok"), false, true).unwrap(),
            Argv {
                value: "tok".into(),
                warn: true
            }
        );
        // `--stdin` plus a non-`-` value is ambiguous → error.
        let err = settings_value_source(Some("tok"), true, true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("cannot combine --stdin"), "{err}");
    }

    #[test]
    fn trim_one_trailing_newline_trims_exactly_one() {
        assert_eq!(trim_one_trailing_newline("tok\n".into()), "tok");
        assert_eq!(trim_one_trailing_newline("tok\r\n".into()), "tok");
        assert_eq!(trim_one_trailing_newline("tok".into()), "tok");
        // Only ONE trailing newline is trimmed; the rest is the value.
        assert_eq!(trim_one_trailing_newline("tok\n\n".into()), "tok\n");
        assert_eq!(
            trim_one_trailing_newline("multi\nline\n".into()),
            "multi\nline"
        );
        assert_eq!(trim_one_trailing_newline(String::new()), "");
    }

    #[test]
    fn non_tty_sensitive_error_names_the_stdin_path_without_any_value() {
        let err = non_tty_sensitive_error("linear.token").to_string();
        assert!(err.contains("linear.token is sensitive"), "{err}");
        assert!(err.contains("--stdin"), "{err}");
    }

    #[test]
    fn coerce_number_rejects_non_finite() {
        let def = json!({ "type": "number" });
        for raw in ["inf", "-inf", "NaN"] {
            let err = coerce_setting_value(&def, raw).unwrap_err().to_string();
            assert!(err.contains("finite"), "{raw}: {err}");
        }
    }

    #[test]
    fn coerce_enum_and_string_pass_through_as_strings() {
        // Enum membership is validated by the daemon; the CLI only shapes
        // the value as a string.
        let enum_def = json!({ "type": "enum", "enumValues": ["on", "off", "auto"] });
        assert_eq!(
            coerce_setting_value(&enum_def, "auto").unwrap(),
            json!("auto")
        );
        assert_eq!(
            coerce_setting_value(&enum_def, "bogus").unwrap(),
            json!("bogus")
        );
        let string_def = json!({ "type": "string" });
        assert_eq!(
            coerce_setting_value(&string_def, "true").unwrap(),
            json!("true")
        );
        // A missing/unknown type falls back to string pass-through.
        assert_eq!(coerce_setting_value(&Value::Null, "x").unwrap(), json!("x"));
    }

    #[test]
    fn coerce_object_parses_json_objects_and_arrays() {
        let def = json!({ "type": "object" });
        assert_eq!(
            coerce_setting_value(&def, r#"{"a":1}"#).unwrap(),
            json!({ "a": 1 })
        );
        assert_eq!(
            coerce_setting_value(&def, r#"["x","y"]"#).unwrap(),
            json!(["x", "y"])
        );
        let err = coerce_setting_value(&def, "not json")
            .unwrap_err()
            .to_string();
        assert!(err.contains("JSON object or array"), "{err}");
        // Valid JSON scalars are still rejected — the type wants a structure.
        let err = coerce_setting_value(&def, "42").unwrap_err().to_string();
        assert!(err.contains("JSON object or array"), "{err}");
    }

    #[test]
    fn listener_down_error_is_detected_from_data_code() {
        // Preferred detection: the machine-readable discriminator
        // (monorepo#1822) — message prose is irrelevant when it is present.
        let err = json!({
            "code": -32603,
            "message": "anything at all",
            "data": { "code": "listener-down" }
        });
        assert!(is_listener_down_error(&err));
        // A different data code does not match on its own.
        let other_code = json!({
            "code": -32603,
            "message": "boom",
            "data": { "code": "not-found" }
        });
        assert!(!is_listener_down_error(&other_code));
    }

    #[test]
    fn listener_down_error_is_detected_from_message() {
        // Prose fallback for older daemons that predate the discriminator.
        let err = json!({
            "code": -32603,
            "message": "TCP listener is not running — ensure the WSS listener is enabled"
        });
        assert!(is_listener_down_error(&err));
        let other = json!({ "code": -32601, "message": "Method not found" });
        assert!(!is_listener_down_error(&other));
        let no_message = json!({ "code": -32603 });
        assert!(!is_listener_down_error(&no_message));
    }

    #[test]
    fn resume_on_start_flag_forces_resume() {
        use intent_core::settings_file::ResumeInterruptedOnStart as R;
        // --resume-all wins regardless of update-restart, setting, or display.
        for update_restart in [true, false] {
            for setting in [R::Auto, R::On, R::Off] {
                for has_display in [true, false] {
                    assert!(should_resume_on_start(
                        true,
                        update_restart,
                        setting,
                        has_display
                    ));
                }
            }
        }
    }

    #[test]
    fn resume_on_start_update_restart_forces_resume() {
        use intent_core::settings_file::ResumeInterruptedOnStart as R;
        // An update-triggered restart wins regardless of setting or display,
        // same as --resume-all.
        for setting in [R::Auto, R::On, R::Off] {
            for has_display in [true, false] {
                assert!(should_resume_on_start(false, true, setting, has_display));
            }
        }
    }

    #[test]
    fn resume_on_start_setting_on_and_off_ignore_display() {
        use intent_core::settings_file::ResumeInterruptedOnStart as R;
        for has_display in [true, false] {
            assert!(should_resume_on_start(false, false, R::On, has_display));
            assert!(!should_resume_on_start(false, false, R::Off, has_display));
        }
    }

    #[test]
    fn resume_setting_test_default_replaces_only_auto() {
        use intent_core::settings_file::ResumeInterruptedOnStart as R;
        for value in [R::Off, R::On, R::Auto] {
            assert_eq!(resolve_resume_setting(R::Auto, Some(value)), (value, true));
            for explicit in [R::On, R::Off] {
                assert_eq!(
                    resolve_resume_setting(explicit, Some(value)),
                    (explicit, false),
                    "explicit {explicit:?} must beat test default {value:?}"
                );
            }
        }
        for setting in [R::Auto, R::On, R::Off] {
            assert_eq!(resolve_resume_setting(setting, None), (setting, false));
        }
    }

    /// A fresh data dir has no `config.toml`, so the daemon writes the default
    /// template, which spells out `resumeInterruptedOnStart = "auto"`. The
    /// test default must still apply there (an origin-based "unset key only"
    /// rule would miss it and leave UDS-only fixtures resuming on CI).
    #[test]
    fn resume_test_default_applies_to_the_generated_config_template() {
        use intent_core::settings_file::ResumeInterruptedOnStart as R;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let registry = intent_services::SettingsRegistry::load(path.clone()).unwrap();
        assert!(
            std::fs::read_to_string(&path)
                .unwrap()
                .contains("resumeInterruptedOnStart = \"auto\""),
            "the generated template writes the key explicitly"
        );
        let setting = registry
            .snapshot()
            .effective
            .agents
            .resume_interrupted_on_start;
        assert_eq!(setting, R::Auto);
        assert_eq!(
            resolve_resume_setting(setting, Some(R::Off)),
            (R::Off, true)
        );
    }

    #[test]
    fn resume_test_default_parse_rejects_anything_but_exact_values() {
        use intent_core::settings_file::ResumeInterruptedOnStart as R;
        assert_eq!(parse_resume_test_default(None).unwrap(), None);
        for (raw, expected) in [("off", R::Off), ("on", R::On), ("auto", R::Auto)] {
            assert_eq!(
                parse_resume_test_default(Some(raw.into())).unwrap(),
                Some(expected)
            );
        }
        for raw in ["", "OFF", " off", "false", "0", "maybe"] {
            let err = parse_resume_test_default(Some(raw.into())).unwrap_err();
            assert!(
                err.to_string()
                    .contains(intent_core::settings_file::RESUME_ON_START_TEST_DEFAULT_ENV),
                "{err}"
            );
        }
        #[cfg(unix)]
        {
            use std::ffi::OsString;
            use std::os::unix::ffi::OsStringExt;
            assert!(parse_resume_test_default(Some(OsString::from_vec(vec![0x6f, 0xff]))).is_err());
        }
    }

    #[test]
    fn resume_on_start_auto_resumes_only_headless() {
        use intent_core::settings_file::ResumeInterruptedOnStart as R;
        assert!(should_resume_on_start(false, false, R::Auto, false));
        assert!(!should_resume_on_start(false, false, R::Auto, true));
    }

    #[test]
    fn provider_discovery_prewarm_test_override_parse_and_mode_policy() {
        use intent_core::settings_file::DaemonMode;
        assert_eq!(
            parse_provider_discovery_prewarm_test_override(None).unwrap(),
            None
        );
        assert_eq!(
            parse_provider_discovery_prewarm_test_override(Some("on".into())).unwrap(),
            Some(true)
        );
        assert_eq!(
            parse_provider_discovery_prewarm_test_override(Some("off".into())).unwrap(),
            Some(false)
        );
        for raw in ["", "ON", "OFF", "true", "false", "1", "0"] {
            let err = parse_provider_discovery_prewarm_test_override(Some(raw.into())).unwrap_err();
            assert!(
                err.to_string()
                    .contains(intent_services::PROVIDER_DISCOVERY_PREWARM_TEST_ENV),
                "{err}"
            );
        }
        #[cfg(unix)]
        {
            use std::ffi::OsString;
            use std::os::unix::ffi::OsStringExt;
            assert!(
                parse_provider_discovery_prewarm_test_override(Some(OsString::from_vec(vec![
                    0x6f, 0xff
                ])))
                .is_err()
            );
        }

        assert!(should_prewarm_provider_discovery(DaemonMode::Regular, None));
        assert!(should_prewarm_provider_discovery(DaemonMode::Node, None));
        assert!(!should_prewarm_provider_discovery(
            DaemonMode::Orchestrator,
            None
        ));
        assert!(!should_prewarm_provider_discovery(
            DaemonMode::Orchestrator,
            Some(true)
        ));
        assert!(!should_prewarm_provider_discovery(
            DaemonMode::Regular,
            Some(false)
        ));
        assert!(!should_prewarm_provider_discovery(
            DaemonMode::Node,
            Some(false)
        ));
        assert!(should_prewarm_provider_discovery(
            DaemonMode::Regular,
            Some(true)
        ));
        assert!(should_prewarm_provider_discovery(
            DaemonMode::Node,
            Some(true)
        ));
    }

    #[tokio::test]
    async fn provider_discovery_prewarm_cancels_before_readiness_and_mid_flight() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        // 1. Cancelled before readiness: prewarm closure never executes.
        let ran = Arc::new(AtomicBool::new(false));
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let ran_clone = Arc::clone(&ran);
        let prewarm = run_provider_discovery_prewarm_after(
            std::future::pending::<()>(),
            stop_rx,
            move || async move {
                ran_clone.store(true, Ordering::SeqCst);
            },
        );
        stop_tx.send_replace(true);
        prewarm.await;
        assert!(
            !ran.load(Ordering::SeqCst),
            "cancelled boot must never start provider discovery prewarm"
        );

        // 2. Cancelled mid-flight: in-flight future is dropped cleanly.
        let ran = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let pause = intentd_test_support::PausePoint::new("provider-discovery-prewarm-shutdown");
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let prewarm = {
            let ran = Arc::clone(&ran);
            let dropped = Arc::clone(&dropped);
            let pause = Arc::clone(&pause);
            run_provider_discovery_prewarm_after(async {}, stop_rx, move || async move {
                let _guard = DropFlag(dropped);
                ran.store(true, Ordering::SeqCst);
                pause.pause().await;
            })
        };
        tokio::pin!(prewarm);
        pause.reached(&mut prewarm).await;
        assert!(ran.load(Ordering::SeqCst));
        assert!(!dropped.load(Ordering::SeqCst));
        stop_tx.send_replace(true);
        prewarm.await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "shutdown must cancel and drop the in-flight prewarm future"
        );
    }

    #[test]
    fn parse_pair_host_accepts_single_hosts_and_rejects_list_breakers() {
        for ok in [
            "localhost",
            "127.0.0.1",
            "my-box.local",
            "my-box.local.",
            "::1",
            "fd00::7",
            "wsl-host-01",
        ] {
            assert_eq!(parse_pair_host(ok).as_deref(), Ok(ok));
        }
        for bad in [
            "",
            "a,b",
            "local host",
            "host\t",
            "\nhost",
            "localhost:9000",
            "[::1]",
            "wss://box",
            "box/ws",
            "-box",
            "box..local",
            "bad_host",
        ] {
            assert!(parse_pair_host(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn is_loopback_pair_host_matches_localhost_and_loopback_ips() {
        for host in [
            "localhost",
            "LOCALHOST",
            "localhost.",
            "127.0.0.1",
            "127.1.2.3",
            "::1",
        ] {
            assert!(is_loopback_pair_host(host), "{host}");
        }
        for host in [
            "192.168.1.10",
            "my-box.local",
            "localhost.example",
            "fd00::7",
        ] {
            assert!(!is_loopback_pair_host(host), "{host}");
        }
    }

    #[test]
    fn rpc_error_text_prefers_data_over_message() {
        let with_data = json!({
            "code": -32603,
            "message": "Internal error",
            "data": "failed to start WSS listener: port 5181 already in use"
        });
        assert_eq!(
            rpc_error_text(&with_data),
            "failed to start WSS listener: port 5181 already in use"
        );
        let message_only = json!({ "code": -32001, "message": "pairing.getInfo is local-only" });
        assert_eq!(
            rpc_error_text(&message_only),
            "pairing.getInfo is local-only"
        );
        let empty_data = json!({ "code": -32603, "message": "Internal error", "data": "" });
        assert_eq!(rpc_error_text(&empty_data), "Internal error");
        assert_eq!(rpc_error_text(&json!({})), "unknown error");
    }

    fn temp_config() -> Config {
        let id = uuid::Uuid::new_v4().to_string();
        let dir = std::env::temp_dir().join(format!("intentd-si-{id}"));
        std::fs::create_dir_all(&dir).unwrap();
        Config {
            config_path: dir.join("config.toml"),
            db_path: dir.join("intentd.db"),
            // UDS paths are capped at ~104 bytes (`SUN_LEN`); keep the socket on
            // a short path so a deep temp data dir does not overflow the bind.
            socket_path: short_socket_path(&id),
            pid_path: dir.join("intentd.pid"),
            idle_reap_minutes: 30,
            stream_retention_hours: DEFAULT_STREAM_RETENTION_HOURS,
            hooks_max_per_agent: intent_core::config::DEFAULT_HOOKS_MAX_PER_AGENT,
            server_max_outstanding_rpcs: intent_core::config::DEFAULT_SERVER_MAX_OUTSTANDING_RPCS,
            wake_resume_enabled: intent_core::config::DEFAULT_WAKE_RESUME_ENABLED,
            wake_resume_threshold_seconds:
                intent_core::config::DEFAULT_WAKE_RESUME_THRESHOLD_SECONDS,
            data_dir: dir,
        }
    }

    #[cfg(unix)]
    fn short_socket_path(id: &str) -> PathBuf {
        PathBuf::from(format!("/tmp/itd-{}.sock", &id[..8]))
    }

    #[cfg(not(unix))]
    fn short_socket_path(id: &str) -> PathBuf {
        std::env::temp_dir().join(format!("itd-{}.sock", &id[..8]))
    }

    #[tokio::test]
    async fn refuses_when_live_pid_holds_pidfile() {
        let config = temp_config();
        // pid 1 (init/launchd) is always alive; a signal-0 probe yields EPERM.
        std::fs::write(&config.pid_path, "1").unwrap();
        let result = acquire_single_instance(&config, None).await;
        assert!(result.is_err(), "a live pidfile owner must refuse startup");
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    /// After an unclean shutdown the old pid can belong to an unrelated live
    /// process. Holding the data-dir lock proves no intentd owns this data dir,
    /// so startup treats that pidfile as stale instead of refusing forever.
    #[cfg(unix)]
    #[tokio::test]
    async fn data_dir_lock_overrides_a_reused_live_pid() {
        let config = temp_config();
        let lock = acquire_data_dir_lock(&config).expect("take the data-dir lock");
        // pid 1 is always alive but is not an intentd for this data dir.
        std::fs::write(&config.pid_path, "1").unwrap();
        let guard = acquire_single_instance(&config, Some(&lock))
            .await
            .expect("a reused live pid must not block a lock holder");
        assert_eq!(read_pid(&config.pid_path), Some(std::process::id()));
        drop(guard);
        drop(lock);
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[tokio::test]
    async fn cleans_stale_pidfile_and_proceeds() {
        let config = temp_config();
        // A pid essentially guaranteed not to be running.
        std::fs::write(&config.pid_path, "2147483640").unwrap();
        let guard = acquire_single_instance(&config, None)
            .await
            .expect("startup proceeds past a stale pidfile");
        assert_eq!(
            read_pid(&config.pid_path),
            Some(std::process::id()),
            "claims the pidfile with our pid"
        );
        drop(guard);
        assert!(
            read_pid(&config.pid_path).is_none(),
            "the guard removes our pidfile on shutdown"
        );
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[tokio::test]
    async fn cleans_stale_socket_and_proceeds() {
        let config = temp_config();
        // A leftover socket path with nothing listening → connect refused → stale.
        std::fs::write(&config.socket_path, b"").unwrap();
        let _guard = acquire_single_instance(&config, None)
            .await
            .expect("startup proceeds past a stale socket");
        assert!(!config.socket_path.exists(), "stale socket removed");
        std::fs::remove_file(&config.socket_path).ok();
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn refuses_when_uds_is_live() {
        let config = temp_config();
        let listener = tokio::net::UnixListener::bind(&config.socket_path).expect("bind live uds");
        let result = acquire_single_instance(&config, None).await;
        assert!(result.is_err(), "a live UDS owner must refuse startup");
        drop(listener);
        std::fs::remove_file(&config.socket_path).ok();
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[test]
    fn boot_ws_listener_insecure_always_starts_plain_ws() {
        // --insecure overrides the setting in both directions.
        assert_eq!(
            boot_ws_listener(true, false),
            BootWsListener::InsecurePlainWs
        );
        assert_eq!(
            boot_ws_listener(true, true),
            BootWsListener::InsecurePlainWs
        );
    }

    #[test]
    fn boot_ws_listener_follows_ws_api_enabled_when_secure() {
        assert_eq!(boot_ws_listener(false, true), BootWsListener::SecureWss);
        assert_eq!(boot_ws_listener(false, false), BootWsListener::None);
    }

    // test_watcher_init_gate takes the raw env value as a parameter, so the
    // seam is testable without process-env mutation races.
    #[test]
    fn watcher_init_gate_parses_a_path() {
        assert_eq!(
            test_watcher_init_gate(Some(" /tmp/gate ")),
            Some(PathBuf::from("/tmp/gate"))
        );
    }

    #[test]
    fn watcher_init_gate_inert_unless_a_path_is_set() {
        assert_eq!(test_watcher_init_gate(None), None);
        assert_eq!(test_watcher_init_gate(Some("")), None);
        assert_eq!(test_watcher_init_gate(Some("  ")), None);
    }

    // resolve_ws_listener_port is pure (the env value is a parameter), so the
    // precedence is testable without process-env mutation races.
    #[test]
    fn ws_listener_port_env_zero_wins_over_settings() {
        // The E2E ephemeral seam: env 0 beats a seeded settings port.
        assert_eq!(resolve_ws_listener_port(Some("0"), Some(5999), 5181), 0);
        assert_eq!(resolve_ws_listener_port(Some(" 0 "), Some(5999), 5181), 0);
        assert_eq!(resolve_ws_listener_port(Some("0"), None, 5181), 0);
    }

    #[test]
    fn ws_listener_port_absent_env_keeps_settings_first() {
        assert_eq!(resolve_ws_listener_port(None, Some(5999), 5181), 5999);
        assert_eq!(resolve_ws_listener_port(None, None, 5181), 5181);
    }

    #[test]
    fn ws_listener_port_nonzero_env_unchanged() {
        // Nonzero env is pinned into settings by apply_startup_pins, so
        // settings-first stays correct; env is only a fallback without one.
        assert_eq!(
            resolve_ws_listener_port(Some("6000"), Some(5999), 5181),
            5999
        );
        assert_eq!(resolve_ws_listener_port(Some("6000"), None, 5181), 6000);
    }

    #[test]
    fn ws_listener_port_unparseable_env_ignored() {
        assert_eq!(
            resolve_ws_listener_port(Some("nope"), Some(5999), 5181),
            5999
        );
        assert_eq!(resolve_ws_listener_port(Some(""), None, 5181), 5181);
    }

    #[cfg(unix)]
    #[test]
    fn data_dir_lock_refuses_second_acquire_while_held() {
        let config = temp_config();
        let guard = acquire_data_dir_lock(&config).expect("first lock acquires");
        let second = acquire_data_dir_lock(&config);
        assert!(
            second.is_err(),
            "a held data-dir lock must refuse a second acquire"
        );
        drop(guard);
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn data_dir_lock_reacquires_after_drop() {
        let config = temp_config();
        let guard = acquire_data_dir_lock(&config).expect("first lock acquires");
        drop(guard);
        let _again =
            acquire_data_dir_lock(&config).expect("re-acquire succeeds after the guard is dropped");
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn data_dir_lock_contended_error_names_live_pidfile_holder() {
        let config = temp_config();
        // Our own pid is trivially alive, standing in for the lock holder.
        let pid = std::process::id();
        std::fs::write(&config.pid_path, pid.to_string()).unwrap();
        let _guard = acquire_data_dir_lock(&config).expect("first lock acquires");
        let err = acquire_data_dir_lock(&config)
            .map(|_| ())
            .expect_err("a held data-dir lock must refuse a second acquire")
            .to_string();
        assert!(
            err.contains(&format!("pid {pid}, alive")),
            "error names the live holder: {err}"
        );
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn data_dir_lock_contended_error_names_dead_pidfile_holder() {
        let config = temp_config();
        // A pid essentially guaranteed not to be running.
        std::fs::write(&config.pid_path, "2147483640").unwrap();
        let _guard = acquire_data_dir_lock(&config).expect("first lock acquires");
        let err = acquire_data_dir_lock(&config)
            .map(|_| ())
            .expect_err("a held data-dir lock must refuse a second acquire")
            .to_string();
        assert!(
            err.contains("stale pidfile names pid 2147483640 (not running); holder unknown"),
            "error flags the stale pidfile without claiming a dead holder: {err}"
        );
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn lock_holder_detail_keeps_non_contention_errno_despite_pidfile() {
        let config = temp_config();
        // A real flock failure (e.g. ENOLCK) must stay visible as-is even
        // when a parseable pidfile exists — only contention implicates it.
        std::fs::write(&config.pid_path, std::process::id().to_string()).unwrap();
        let detail = lock_holder_detail(&config.pid_path, nix::errno::Errno::ENOLCK);
        assert_eq!(detail, nix::errno::Errno::ENOLCK.to_string());
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn lock_holder_detail_ignores_implausible_pids() {
        let config = temp_config();
        // pid 0 would signal-0 our own process group; pids above i32::MAX go
        // negative in the kill() cast. Both must fall back to the errno.
        for bogus in ["0", "4294967295"] {
            std::fs::write(&config.pid_path, bogus).unwrap();
            let detail = lock_holder_detail(&config.pid_path, nix::errno::Errno::EAGAIN);
            assert_eq!(
                detail,
                nix::errno::Errno::EAGAIN.to_string(),
                "pidfile {bogus} must not be probed"
            );
        }
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[cfg(unix)]
    #[test]
    fn data_dir_lock_contended_error_falls_back_to_errno_without_pidfile() {
        let config = temp_config();
        let _guard = acquire_data_dir_lock(&config).expect("first lock acquires");
        let err = acquire_data_dir_lock(&config)
            .map(|_| ())
            .expect_err("a held data-dir lock must refuse a second acquire")
            .to_string();
        assert!(
            err.contains("EAGAIN"),
            "error keeps the raw errno when no pidfile pid is readable: {err}"
        );
        std::fs::remove_dir_all(&config.data_dir).ok();
    }

    #[cfg(unix)]
    use std::sync::Mutex;

    /// A scriptable [`Signaller`] for the stop-escalation unit tests: it models
    /// process death either after N liveness polls (a "graceful" exit) or in
    /// response to SIGTERM / SIGKILL, and records which signals were sent.
    #[cfg(unix)]
    #[derive(Default)]
    struct FakeState {
        term_called: bool,
        kill_called: bool,
        polls: u32,
    }

    #[cfg(unix)]
    struct FakeSignaller {
        inner: Mutex<FakeState>,
        die_after_polls: Option<u32>,
        die_on_term: bool,
        die_on_kill: bool,
    }

    #[cfg(unix)]
    impl FakeSignaller {
        fn new(die_after_polls: Option<u32>, die_on_term: bool, die_on_kill: bool) -> Self {
            Self {
                inner: Mutex::new(FakeState::default()),
                die_after_polls,
                die_on_term,
                die_on_kill,
            }
        }
    }

    #[cfg(unix)]
    impl Signaller for FakeSignaller {
        fn is_alive(&self, _pid: u32) -> bool {
            let mut s = self.inner.lock().unwrap();
            s.polls += 1;
            if s.kill_called && self.die_on_kill {
                return false;
            }
            if s.term_called && self.die_on_term {
                return false;
            }
            if let Some(n) = self.die_after_polls {
                if s.polls > n {
                    return false;
                }
            }
            true
        }
        fn term(&self, _pid: u32) {
            self.inner.lock().unwrap().term_called = true;
        }
        fn kill(&self, _pid: u32) {
            self.inner.lock().unwrap().kill_called = true;
        }
    }

    // Tiny timeouts keep the escalation tests fast while exercising real waits.
    #[cfg(unix)]
    const GRACE: Duration = Duration::from_millis(200);
    #[cfg(unix)]
    const TERM_T: Duration = Duration::from_millis(60);
    #[cfg(unix)]
    const KILL_T: Duration = Duration::from_millis(60);
    #[cfg(unix)]
    const POLL: Duration = Duration::from_millis(2);

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_already_down_when_not_alive() {
        // Dead on the very first liveness probe.
        let sig = FakeSignaller::new(Some(0), false, false);
        let outcome = escalate_stop(&sig, 123, true, GRACE, TERM_T, KILL_T, POLL).await;
        assert_eq!(outcome, StopOutcome::AlreadyDown);
        assert!(!sig.inner.lock().unwrap().term_called);
        assert!(!sig.inner.lock().unwrap().kill_called);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_graceful_when_exits_before_signal() {
        // Alive for the first couple of polls, then exits during the grace wait.
        let sig = FakeSignaller::new(Some(2), false, false);
        let outcome = escalate_stop(&sig, 123, true, GRACE, TERM_T, KILL_T, POLL).await;
        assert_eq!(outcome, StopOutcome::Graceful);
        assert!(!sig.inner.lock().unwrap().term_called, "no signal needed");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_escalates_to_sigterm() {
        // Never exits on its own; dies on SIGTERM. No graceful wait requested.
        let sig = FakeSignaller::new(None, true, false);
        let outcome = escalate_stop(&sig, 123, false, GRACE, TERM_T, KILL_T, POLL).await;
        assert_eq!(outcome, StopOutcome::Terminated);
        assert!(sig.inner.lock().unwrap().term_called);
        assert!(!sig.inner.lock().unwrap().kill_called);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_escalates_to_sigkill() {
        // Survives SIGTERM, dies on SIGKILL.
        let sig = FakeSignaller::new(None, false, true);
        let outcome = escalate_stop(&sig, 123, false, GRACE, TERM_T, KILL_T, POLL).await;
        assert_eq!(outcome, StopOutcome::Killed);
        assert!(sig.inner.lock().unwrap().term_called);
        assert!(sig.inner.lock().unwrap().kill_called);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_fails_when_process_never_dies() {
        let sig = FakeSignaller::new(None, false, false);
        let outcome = escalate_stop(&sig, 123, true, GRACE, TERM_T, KILL_T, POLL).await;
        assert_eq!(outcome, StopOutcome::Failed);
        assert!(sig.inner.lock().unwrap().term_called);
        assert!(sig.inner.lock().unwrap().kill_called);
    }

    #[test]
    fn permission_policy_parses_each_keyword_case_insensitively() {
        for (raw, expected) in [
            ("interactive", PermissionPolicy::Interactive),
            ("  AUTO ", PermissionPolicy::AutoByRisk),
            ("Allow", PermissionPolicy::AllowAll),
            ("deny", PermissionPolicy::DenyAll),
        ] {
            assert_eq!(parse_permission_policy(Some(raw)), Some(expected), "{raw}");
        }
    }

    #[test]
    fn permission_policy_env_absent_defers_to_the_setting() {
        // Absent, blank, and unrecognized values never override the
        // `agents.permissionPolicy` setting, so startup neither fails nor
        // silently denies.
        for raw in [None, Some("   "), Some("bogus")] {
            assert_eq!(parse_permission_policy(raw), None, "{raw:?}");
        }
    }

    /// A [`TreeWalk`] with buckets but no rows, for the `store()` tests that
    /// only exercise the aggregate and bucket fields.
    fn tree_walk(count: usize, bytes: u64, agent_bytes: HashMap<AgentId, u64>) -> TreeWalk {
        TreeWalk {
            count,
            bytes,
            agent_bytes,
            agent_processes: HashMap::new(),
        }
    }

    /// Deterministic `(name, cmdline)` for a fake pid.
    fn describe(pid: sysinfo::Pid) -> (String, String) {
        (
            format!("proc-{pid}"),
            format!("/bin/proc-{pid} --pid {pid}"),
        )
    }

    /// One row as [`walk_descendants`] builds it from [`describe`] and a
    /// `pid * 100` memory table.
    fn row(pid: u32, parent_pid: u32) -> ProcessSample {
        let (name, cmdline) = describe(sysinfo::Pid::from_u32(pid));
        ProcessSample {
            pid,
            parent_pid,
            name,
            cmdline,
            memory_bytes: u64::from(pid) * 100,
        }
    }

    /// A status read that beats the sampler's first tick must report `null`,
    /// not zero — a bundle reading `childMemoryBytes: 0` would conclude the
    /// daemon has no children, which is the opposite of what an unsampled
    /// tree means.
    #[test]
    fn child_tree_usage_is_none_until_the_first_sample() {
        let usage = ChildTreeUsage::default();
        assert_eq!(usage.load(), None);
        usage.store(tree_walk(6, 4_294_967_296, HashMap::new()), None);
        let sample = usage.load().expect("sampled");
        assert_eq!(sample.count, 6);
        assert_eq!(sample.memory_bytes, 4_294_967_296);
        assert_eq!(sample.peak_memory_bytes, 4_294_967_296);
    }

    /// The per-agent buckets are published with, and replaced by, each full
    /// sample — they describe the same sweep as `memory_bytes`, so a stale
    /// bucket surviving a later sweep would pair buckets from one tree with
    /// an aggregate from another.
    #[test]
    fn child_tree_usage_agent_buckets_follow_the_sample() {
        let usage = ChildTreeUsage::default();
        let a = AgentId::from("agent-a");
        let b = AgentId::from("agent-b");
        usage.store(
            TreeWalk {
                count: 4,
                bytes: 1_000,
                agent_bytes: HashMap::from([(a.clone(), 700), (b.clone(), 200)]),
                agent_processes: HashMap::from([
                    (a.clone(), vec![row(7, 1)]),
                    (b.clone(), vec![row(2, 1)]),
                ]),
            },
            None,
        );
        let sample = usage.load().expect("sampled");
        assert_eq!(sample.agent_bytes.get(&a), Some(&700));
        assert_eq!(sample.agent_bytes.get(&b), Some(&200));
        assert_eq!(sample.agent_processes.get(&a), Some(&vec![row(7, 1)]));
        assert_eq!(sample.agent_processes.get(&b), Some(&vec![row(2, 1)]));

        // A burst reading moves only the peak — the buckets stay put.
        usage.observe_burst(9_000);
        let after_burst = usage.load().expect("sampled");
        assert_eq!(after_burst.agent_bytes, sample.agent_bytes);
        assert_eq!(after_burst.agent_processes, sample.agent_processes);

        // The next full sample replaces the buckets wholesale: an agent that
        // exited between sweeps must not linger.
        usage.store(
            TreeWalk {
                count: 1,
                bytes: 300,
                agent_bytes: HashMap::from([(b.clone(), 300)]),
                agent_processes: HashMap::from([(b.clone(), vec![row(3, 1)])]),
            },
            None,
        );
        let next = usage.load().expect("sampled");
        assert_eq!(next.agent_bytes.get(&a), None);
        assert_eq!(next.agent_bytes.get(&b), Some(&300));
        assert_eq!(next.agent_processes.get(&a), None);
        assert_eq!(next.agent_processes.get(&b), Some(&vec![row(3, 1)]));
    }

    /// The probe's `agent_samples` (monorepo#2063 A2) serves the buckets from
    /// the latest sweep — empty before the first sample, matching `sample`'s
    /// `None` — so `agent.diagnostics` can stamp `subtreeMemoryBytes` from
    /// the same sweep the aggregate came from.
    #[test]
    fn child_tree_usage_probe_serves_agent_samples() {
        let usage = ChildTreeUsage::default();
        let probe: &dyn TreeMemoryProbe = &usage;
        assert!(probe.agent_samples().is_empty());
        let a = AgentId::from("agent-a");
        usage.store(
            TreeWalk {
                count: 2,
                bytes: 900,
                agent_bytes: HashMap::from([(a.clone(), 700)]),
                agent_processes: HashMap::from([(a.clone(), vec![row(7, 1)])]),
            },
            None,
        );
        assert_eq!(probe.agent_samples().get(&a), Some(&700));
    }

    /// The probe's `agent_memory_snapshot` (§5.5 `agent.memoryUsage`) serves
    /// the sweep's timestamp and its per-agent process rows as one value from
    /// one `load()` — `None` before the first sample — so a `store()` landing
    /// between two reads can never pair one sweep's stamp with the next
    /// sweep's rows. Each stored sweep replaces both together, and the stamp
    /// is the one the stored sample carries.
    #[test]
    fn child_tree_usage_probe_serves_one_agent_snapshot_per_sweep() {
        let usage = ChildTreeUsage::default();
        let probe: &dyn TreeMemoryProbe = &usage;
        assert_eq!(probe.agent_memory_snapshot(), None);
        let a = AgentId::from("agent-a");
        let b = AgentId::from("agent-b");
        usage.store(
            TreeWalk {
                count: 2,
                bytes: 900,
                agent_bytes: HashMap::from([(a.clone(), 700)]),
                agent_processes: HashMap::from([(a.clone(), vec![row(7, 1)])]),
            },
            None,
        );
        let first = probe.agent_memory_snapshot().expect("sampled");
        let first_stored = usage.load().expect("sampled");
        assert_eq!(
            first.sampled_at.as_deref(),
            Some(first_stored.sampled_at.as_str())
        );
        assert_eq!(
            first.processes,
            HashMap::from([(a.clone(), vec![row(7, 1)])])
        );

        usage.store(
            TreeWalk {
                count: 1,
                bytes: 200,
                agent_bytes: HashMap::from([(b.clone(), 200)]),
                agent_processes: HashMap::from([(b.clone(), vec![row(2, 1)])]),
            },
            None,
        );
        let second = probe.agent_memory_snapshot().expect("sampled");
        let second_stored = usage.load().expect("sampled");
        assert_eq!(
            second.sampled_at.as_deref(),
            Some(second_stored.sampled_at.as_str())
        );
        assert_eq!(
            second.processes,
            HashMap::from([(b.clone(), vec![row(2, 1)])]),
            "the next sweep replaces the rows wholesale alongside its stamp"
        );
    }

    /// The probe's `sample` serves the tree total, its sequence number and
    /// the host headroom as one value from one sweep — `None` before the
    /// first sample, `available_memory: None` when the sweep could not read
    /// it — so the spawn budget's "over budget but the host is not short"
    /// decision pairs a tree total with the headroom of the same instant. A
    /// `store()` between two admissions replaces all three together; no
    /// second read exists for it to land between.
    #[test]
    fn child_tree_usage_probe_serves_one_sample_per_sweep() {
        let usage = ChildTreeUsage::default();
        let probe: &dyn TreeMemoryProbe = &usage;
        assert_eq!(probe.sample(), None);
        usage.store(tree_walk(2, 900, HashMap::new()), Some(63_000_000_000));
        assert_eq!(
            probe.sample(),
            Some(TreeSample {
                memory_bytes: 900,
                seq: 1,
                available_memory: Some(63_000_000_000),
            })
        );
        usage.store(tree_walk(3, 1_200, HashMap::new()), None);
        assert_eq!(
            probe.sample(),
            Some(TreeSample {
                memory_bytes: 1_200,
                seq: 2,
                available_memory: None,
            }),
            "an unreadable headroom on a later sweep must not serve a stale one"
        );
    }

    /// The peak must survive the tree draining back to baseline — that is the
    /// whole point of it. A quick-action burst spawns ~600 MB of adapter chain
    /// per concurrent call and is gone in seconds, so a bundle captured after
    /// the fact sees only the peak.
    #[test]
    fn child_tree_usage_peak_is_a_high_water_mark() {
        let usage = ChildTreeUsage::default();
        usage.store(tree_walk(4, 1_000_000_000, HashMap::new()), None);
        usage.store(tree_walk(24, 5_000_000_000, HashMap::new()), None);
        usage.store(tree_walk(0, 0, HashMap::new()), None);
        let sample = usage.load().expect("sampled");
        assert_eq!(
            (sample.count, sample.memory_bytes, sample.peak_memory_bytes),
            (0, 0, 5_000_000_000),
            "instantaneous drains to zero; the peak does not"
        );
    }

    /// The failure monorepo#2107 filed: a burst that lives entirely between two
    /// baseline sweeps. Measured, 16 one-shot chains reached 6.97 GB and were
    /// gone in 3.3 s, and the peak reported 0.01 GB — low enough that the
    /// unbounded run read *cheaper* than the same burst under the adapter
    /// bound. The burst reading has to reach the peak.
    #[test]
    fn child_tree_usage_burst_reading_reaches_the_peak() {
        let usage = ChildTreeUsage::default();
        usage.store(tree_walk(0, 10_000_000, HashMap::new()), None);
        usage.observe_burst(6_970_000_000);
        usage.store(tree_walk(0, 10_000_000, HashMap::new()), None);
        let sample = usage.load().expect("sampled");
        assert_eq!(
            sample.peak_memory_bytes, 6_970_000_000,
            "a burst seen only between baseline sweeps must still set the peak"
        );
    }

    /// A burst reading raises the peak and touches nothing else. `seq` in
    /// particular must not move: the spawn budget (monorepo#2063) reads a
    /// changed `seq` as "the tree has been re-measured since I admitted those
    /// spawns" and drops its provisional charge for them. Bumping it every
    /// 500 ms would clear that correction before an admitted spawn is resident,
    /// admitting a whole burst against one stale total.
    #[test]
    fn child_tree_usage_burst_reading_moves_only_the_peak() {
        let usage = ChildTreeUsage::default();
        usage.store(tree_walk(4, 1_000_000_000, HashMap::new()), None);
        let before = usage.load().expect("sampled");
        usage.observe_burst(7_000_000_000);
        let after = usage.load().expect("sampled");
        assert_eq!(after.peak_memory_bytes, 7_000_000_000);
        assert_eq!(
            (after.count, after.memory_bytes, after.seq),
            (before.count, before.memory_bytes, before.seq),
            "the published sample and its sequence number keep the baseline cadence"
        );
    }

    /// A burst reading before the first full sweep is dropped rather than
    /// published: §5.7 promises the three descendant-tree fields are all-null or
    /// all-present, and a peak beside a null count would be neither.
    #[test]
    fn child_tree_usage_burst_reading_before_the_first_sample_is_dropped() {
        let usage = ChildTreeUsage::default();
        usage.observe_burst(7_000_000_000);
        assert_eq!(usage.load(), None);
    }

    /// The cadence decision. A due baseline sweep always publishes, burst or
    /// not; between baselines a live adapter chain buys a peak-only sweep and
    /// an idle daemon buys nothing at all — the ~10 ms process-table refresh is
    /// only spent while there is something to catch.
    #[test]
    fn child_tree_sweep_spends_the_refresh_only_when_it_can_pay() {
        let mid = CHILD_TREE_BASE_PERIOD / 2;
        assert_eq!(child_tree_sweep(0, mid), ChildTreeSweep::Skip);
        assert_eq!(child_tree_sweep(1, mid), ChildTreeSweep::Peak);
        assert_eq!(
            child_tree_sweep(0, CHILD_TREE_BASE_PERIOD),
            ChildTreeSweep::Full
        );
        assert_eq!(
            child_tree_sweep(16, CHILD_TREE_BASE_PERIOD),
            ChildTreeSweep::Full,
            "a due baseline sample is never downgraded to peak-only"
        );
    }

    /// Each sampler sweep runs on a Tokio blocking thread and returns the SAME
    /// `sysinfo::System` instance so `UpdateKind::OnlyIfNotSet` cmdline caching
    /// and cached host memory stay populated across subsequent Peak sweeps.
    #[tokio::test(flavor = "current_thread")]
    async fn child_tree_tick_offloads_to_blocking_pool_and_reuses_system() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use sysinfo::{ProcessRefreshKind, System, UpdateKind};

        let runtime_thread = std::thread::current().id();
        let pid = sysinfo::get_current_pid().expect("current pid");
        let sys = System::new().expect("sysinfo System");
        let refresh_kind = ProcessRefreshKind::nothing().with_memory().without_tasks();
        let publish_refresh_kind = refresh_kind.with_cmd(UpdateKind::OnlyIfNotSet);

        let ran_off_runtime = Arc::new(AtomicBool::new(false));
        let flag = ran_off_runtime.clone();
        let full = run_child_tree_tick(
            sys,
            pid,
            true,
            refresh_kind,
            publish_refresh_kind,
            move || {
                flag.store(
                    std::thread::current().id() != runtime_thread,
                    Ordering::SeqCst,
                );
                Vec::new()
            },
            HashMap::new,
        )
        .await
        .expect("full tick joins");
        assert!(
            ran_off_runtime.load(Ordering::SeqCst),
            "sampler sweep must run on a blocking worker, not the Tokio runtime thread"
        );
        let cmd_after_full = full
            .sys
            .process(pid)
            .expect("own process present after full refresh")
            .cmd()
            .to_vec();
        assert!(
            !cmd_after_full.is_empty(),
            "full sweep populates cmdline via OnlyIfNotSet"
        );
        let total_mem_after_full = full.sys.total_memory();

        // Feed the exact same `System` into a Peak sweep (which does NOT request
        // cmdline and does NOT call `refresh_memory`). Reusing the instance keeps
        // both the cached cmdline and total_memory intact.
        let peak = run_child_tree_tick(
            full.sys,
            pid,
            false,
            refresh_kind,
            publish_refresh_kind,
            Vec::new,
            HashMap::new,
        )
        .await
        .expect("peak tick joins");
        assert_eq!(
            peak.sys
                .process(pid)
                .expect("own process still present after peak refresh")
                .cmd(),
            cmd_after_full.as_slice(),
            "reused System preserves cached cmdline across non-cmd peak sweeps"
        );
        assert_eq!(
            peak.sys.total_memory(),
            total_mem_after_full,
            "reused System preserves memory state across peak sweeps"
        );
    }

    /// The published triple must always come from ONE sweep. Reading a count
    /// from sweep N beside a byte total from sweep N+1 would describe a tree
    /// that never existed, and this telemetry's whole job is to be believed
    /// later from a debug bundle. Hammers a writer alternating between two
    /// self-consistent samples while readers assert they only ever see one or
    /// the other — never a mix.
    #[test]
    fn child_tree_usage_never_publishes_a_torn_sample() {
        const A: (usize, u64) = (4, 1_000_000_000);
        const B: (usize, u64) = (24, 5_000_000_000);
        let usage = Arc::new(ChildTreeUsage::default());
        usage.store(tree_walk(A.0, A.1, HashMap::new()), None);

        let writer = {
            let usage = usage.clone();
            std::thread::spawn(move || {
                for i in 0..20_000 {
                    let (count, bytes) = if i % 2 == 0 { A } else { B };
                    usage.store(tree_walk(count, bytes, HashMap::new()), None);
                }
            })
        };
        let readers: Vec<_> = (0..3)
            .map(|_| {
                let usage = usage.clone();
                std::thread::spawn(move || {
                    for _ in 0..20_000 {
                        let s = usage.load().expect("sampled before the threads started");
                        assert!(
                            (s.count, s.memory_bytes) == A || (s.count, s.memory_bytes) == B,
                            "torn read: count {} paired with {} bytes",
                            s.count,
                            s.memory_bytes
                        );
                        // The peak is monotonic and never regresses below the
                        // larger of the two samples once B has been written.
                        assert!(s.peak_memory_bytes >= s.memory_bytes);
                    }
                })
            })
            .collect();

        writer.join().expect("writer thread");
        for reader in readers {
            reader.join().expect("reader thread");
        }
    }

    /// Build a `pid -> children` adjacency from `(parent, child)` edges.
    fn adjacency(edges: &[(usize, usize)]) -> HashMap<sysinfo::Pid, Vec<sysinfo::Pid>> {
        let mut map: HashMap<sysinfo::Pid, Vec<sysinfo::Pid>> = HashMap::new();
        for (parent, child) in edges {
            map.entry(sysinfo::Pid::from(*parent))
                .or_default()
                .push(sysinfo::Pid::from(*child));
        }
        map
    }

    /// The walk must reach grandchildren, not just direct children: an agent's
    /// provider CLI sits three levels below the daemon (`npm exec` → node ACP
    /// adapter → the CLI), and the CLI's own RSS is the bulk of the ~700 MB an
    /// agent costs. Counting only direct children would report ~90 MB/agent.
    #[test]
    fn walk_descendants_sums_the_whole_subtree_excluding_the_root() {
        // 1 (daemon) → 2 (npm exec) → 3 (node adapter) → 4 (provider CLI),
        // plus a second agent 1 → 5, and an unrelated tree 9 → 10.
        let children = adjacency(&[(1, 2), (2, 3), (3, 4), (1, 5), (9, 10)]);
        let memory = |pid: sysinfo::Pid| Some(usize::from(pid) as u64 * 100);
        let walk = walk_descendants(
            &children,
            &memory,
            &describe,
            sysinfo::Pid::from(1),
            &HashMap::<sysinfo::Pid, AgentId>::new(),
        );
        assert_eq!(walk.count, 4, "2, 3, 4 and 5 are all descendants of 1");
        // 200 + 300 + 400 + 500 — the root's own 100 is deliberately absent.
        assert_eq!(walk.bytes, 1400);
        assert!(
            walk.agent_bytes.is_empty(),
            "no registered roots, no buckets"
        );
        assert!(walk.agent_processes.is_empty(), "no buckets, no rows");
    }

    /// Attribution buckets each descendant under its nearest registered agent
    /// root: the root's own RSS and its whole chain (npm exec → adapter → CLI)
    /// are credited to the agent, siblings land in separate buckets, and a
    /// descendant under no registered root counts only toward the aggregate.
    #[test]
    fn walk_descendants_buckets_rss_by_nearest_agent_root() {
        // 1 (daemon) → 2 (agent A root) → 3 → 4, a sibling agent 1 → 5 (agent
        // B root), and an unregistered chain 1 → 6 → 7 (host.exec-style).
        let children = adjacency(&[(1, 2), (2, 3), (3, 4), (1, 5), (1, 6), (6, 7)]);
        let memory = |pid: sysinfo::Pid| Some(usize::from(pid) as u64 * 100);
        let a = AgentId::from("agent-a");
        let b = AgentId::from("agent-b");
        let roots = HashMap::from([
            (sysinfo::Pid::from(2), a.clone()),
            (sysinfo::Pid::from(5), b.clone()),
        ]);
        let walk = walk_descendants(&children, &memory, &describe, sysinfo::Pid::from(1), &roots);
        assert_eq!(walk.count, 6);
        assert_eq!(walk.bytes, 200 + 300 + 400 + 500 + 600 + 700);
        // Agent A: its root 2 plus descendants 3 and 4.
        assert_eq!(walk.agent_bytes.get(&a), Some(&(200 + 300 + 400)));
        // Agent B: just its root 5.
        assert_eq!(walk.agent_bytes.get(&b), Some(&500));
        // 6 → 7 is under no registered root: aggregate-only.
        assert_eq!(walk.agent_bytes.values().sum::<u64>(), 1400);

        // The rows behind each bucket: the same pids, each with the pid it
        // hangs off and its own RSS, and nothing from the unregistered chain.
        assert_eq!(
            walk.agent_processes.get(&a),
            Some(&vec![row(2, 1), row(3, 2), row(4, 3)])
        );
        assert_eq!(walk.agent_processes.get(&b), Some(&vec![row(5, 1)]));
        assert_eq!(walk.agent_processes.len(), 2);
        for (agent, rows) in &walk.agent_processes {
            assert_eq!(
                rows.iter().map(|r| r.memory_bytes).sum::<u64>(),
                walk.agent_bytes[agent],
                "a bucket's rows sum to its total"
            );
        }
    }

    /// A registered root nested under another agent's subtree opens its own
    /// bucket — a sub-agent's usage is credited to the sub-agent, not folded
    /// into its ancestor's bucket (the buckets partition the tree).
    #[test]
    fn walk_descendants_nested_agent_root_starts_its_own_bucket() {
        // 1 → 2 (agent A root) → 3 (agent B root, nested) → 4.
        let children = adjacency(&[(1, 2), (2, 3), (3, 4)]);
        let memory = |pid: sysinfo::Pid| Some(usize::from(pid) as u64 * 100);
        let a = AgentId::from("agent-a");
        let b = AgentId::from("agent-b");
        let roots = HashMap::from([
            (sysinfo::Pid::from(2), a.clone()),
            (sysinfo::Pid::from(3), b.clone()),
        ]);
        let walk = walk_descendants(&children, &memory, &describe, sysinfo::Pid::from(1), &roots);
        assert_eq!(walk.bytes, 200 + 300 + 400);
        assert_eq!(walk.agent_bytes.get(&a), Some(&200), "only its own pid");
        assert_eq!(walk.agent_bytes.get(&b), Some(&(300 + 400)));
        assert_eq!(walk.agent_processes.get(&a), Some(&vec![row(2, 1)]));
        assert_eq!(
            walk.agent_processes.get(&b),
            Some(&vec![row(3, 2), row(4, 3)]),
            "the nested root's rows belong to the nested agent"
        );
    }

    /// A registered root whose pid is not in the walked tree (already exited,
    /// or its subtree reparented to init) simply contributes no bucket — the
    /// aggregate is unaffected and no phantom zero-byte entry appears.
    #[test]
    fn walk_descendants_ignores_agent_roots_outside_the_tree() {
        let children = adjacency(&[(1, 2)]);
        let memory = |_: sysinfo::Pid| Some(10);
        let roots = HashMap::from([(sysinfo::Pid::from(42), AgentId::from("agent-gone"))]);
        let walk = walk_descendants(&children, &memory, &describe, sysinfo::Pid::from(1), &roots);
        assert_eq!((walk.count, walk.bytes), (1, 10));
        assert!(walk.agent_bytes.is_empty());
        assert!(walk.agent_processes.is_empty());
    }

    /// Agents the executor runs for other backends open buckets of their
    /// own in the same walk: their rows carry the launch and owner, their
    /// bytes count in `agentMemoryBytes` / `agentProcessCount` and in the
    /// `agent.memoryUsage` snapshot, but never in the local per-agent
    /// samples the spawn budget evicts by. An executor root with no process
    /// in the walk gets no row. Local buckets are unchanged.
    #[test]
    fn executor_run_agents_get_their_own_buckets_and_count_in_the_totals() {
        let children = adjacency(&[(1, 10), (10, 11), (1, 20), (20, 21), (1, 40)]);
        let memory = |pid: sysinfo::Pid| Some(u64::try_from(usize::from(pid)).unwrap() * 100);
        let local = AgentId::from("agent-local");
        let owner = intent_services::RemoteOwner {
            backend_id: "head-1".into(),
            backend_name: "Studio".into(),
        };
        let remote_root = |id: &str, root_pid: u32| RemoteAgentRoot {
            agent_id: AgentId::from(id),
            workspace_id: intent_core::WorkspaceId::from("ws-on-head"),
            provider: "claude-code".into(),
            model: Some("opus".into()),
            agent_name: None,
            workspace_title: None,
            owner: owner.clone(),
            root_pid,
        };
        let roots = HashMap::from([
            (sysinfo::Pid::from(10), MemoryRoot::Local(local.clone())),
            (sysinfo::Pid::from(20), MemoryRoot::Remote(0)),
            (sysinfo::Pid::from(30), MemoryRoot::Remote(1)),
        ]);
        let walk = walk_descendants(&children, &memory, &describe, sysinfo::Pid::from(1), &roots);
        let (walk, remote) = split_walk(
            walk,
            vec![
                remote_root("agent-remote", 20),
                remote_root("agent-gone", 30),
            ],
        );
        assert_eq!((walk.count, walk.bytes), (5, 10_200));
        assert_eq!(walk.agent_bytes, HashMap::from([(local.clone(), 2_100)]));
        assert_eq!(
            walk.agent_processes,
            HashMap::from([(local.clone(), vec![row(10, 1), row(11, 10)])])
        );
        assert_eq!(remote.len(), 1, "{remote:?}");
        assert_eq!(remote[0].agent, remote_root("agent-remote", 20));
        let mut pids: Vec<u32> = remote[0].processes.iter().map(|p| p.pid).collect();
        pids.sort_unstable();
        assert_eq!(pids, vec![20, 21]);

        let usage = ChildTreeUsage::default();
        usage.store_with_remote(walk, remote.clone(), None);
        let sample = usage.load().expect("sampled");
        assert_eq!(sample.agent_memory_bytes(), 2_100 + 4_100);
        assert_eq!(sample.agent_process_count(), 2);
        let probe: &dyn TreeMemoryProbe = &usage;
        assert_eq!(probe.agent_samples(), HashMap::from([(local, 2_100)]));
        assert_eq!(
            probe.agent_memory_snapshot().expect("sampled").remote,
            remote
        );
    }

    /// An agent root that vanished mid-walk (its memory read fails) still
    /// buckets the live descendants underneath it — the chain below a dead
    /// `npm exec` is exactly the RSS the agent is responsible for.
    #[test]
    fn walk_descendants_buckets_survive_a_dead_agent_root() {
        let children = adjacency(&[(1, 2), (2, 3)]);
        let memory = |pid: sysinfo::Pid| (usize::from(pid) != 2).then_some(700);
        let a = AgentId::from("agent-a");
        let roots = HashMap::from([(sysinfo::Pid::from(2), a.clone())]);
        let walk = walk_descendants(&children, &memory, &describe, sysinfo::Pid::from(1), &roots);
        assert_eq!((walk.count, walk.bytes), (1, 700));
        assert_eq!(walk.agent_bytes.get(&a), Some(&700));
        // The dead root itself gets no row; the live child under it keeps
        // the root as its parent pid.
        let (name, cmdline) = describe(sysinfo::Pid::from(3));
        assert_eq!(
            walk.agent_processes.get(&a),
            Some(&vec![ProcessSample {
                pid: 3,
                parent_pid: 2,
                name,
                cmdline,
                memory_bytes: 700,
            }])
        );
    }

    /// A pid table sampled while processes exit and get reparented can contain
    /// a cycle. The visited guard must make the walk terminate rather than
    /// hanging the sampler task (and with it every later `system.status` read).
    #[test]
    fn walk_descendants_terminates_on_a_cycle() {
        let children = adjacency(&[(1, 2), (2, 3), (3, 1), (3, 2)]);
        let memory = |_: sysinfo::Pid| Some(10);
        let walk = walk_descendants(
            &children,
            &memory,
            &describe,
            sysinfo::Pid::from(1),
            &HashMap::<sysinfo::Pid, AgentId>::new(),
        );
        assert_eq!(walk.count, 2, "each pid is counted exactly once");
        assert_eq!(walk.bytes, 20);
    }

    /// A pid that vanished between the table refresh and the walk contributes
    /// nothing, but its subtree is still traversed — a dead intermediate must
    /// not hide the live grandchildren underneath it.
    #[test]
    fn walk_descendants_skips_pids_that_exited_mid_walk() {
        let children = adjacency(&[(1, 2), (2, 3)]);
        let memory = |pid: sysinfo::Pid| (usize::from(pid) != 2).then_some(700);
        let walk = walk_descendants(
            &children,
            &memory,
            &describe,
            sysinfo::Pid::from(1),
            &HashMap::<sysinfo::Pid, AgentId>::new(),
        );
        assert_eq!(walk.count, 1);
        assert_eq!(walk.bytes, 700);
    }

    /// A leaf root reports an empty tree — the daemon before any agent spawns.
    #[test]
    fn walk_descendants_reports_zero_for_a_childless_root() {
        let children = adjacency(&[(9, 10)]);
        let memory = |_: sysinfo::Pid| Some(10);
        assert_eq!(
            walk_descendants(
                &children,
                &memory,
                &describe,
                sysinfo::Pid::from(1),
                &HashMap::<sysinfo::Pid, AgentId>::new()
            ),
            TreeWalk::default()
        );
    }

    /// Helper child for the thread-row regression test below: parks 16
    /// sleeping threads so its `/proc/<pid>/task` directory is populated,
    /// prints READY, and waits to be killed. Env-gated so a stray
    /// `--include-ignored` run returns immediately instead of sleeping.
    #[test]
    #[ignore = "helper child process; spawned by descendant_tree_usage_excludes_linux_thread_rows"]
    fn thread_heavy_child_helper() {
        if std::env::var("INTENTD_TEST_THREAD_HEAVY_CHILD").is_err() {
            return;
        }
        let park = || std::thread::sleep(Duration::from_secs(60));
        let _threads: Vec<_> = (0..16).map(|_| std::thread::spawn(park)).collect();
        println!("READY");
        park();
    }

    /// The monorepo#2342 regression: on Linux, sysinfo's process table lists
    /// threads (`/proc/<pid>/task` entries) as `Process` rows, each reporting
    /// the WHOLE process's RSS and chaining into the tree via `parent()` ==
    /// the owning process. The old walk counted an N-threaded child N+1
    /// times — observed up to 219x inflation of `childMemoryBytes`. A walk
    /// rooted at a multi-threaded process must charge its thread rows as
    /// neither descendants nor bytes.
    #[cfg(target_os = "linux")]
    #[test]
    fn descendant_tree_usage_excludes_linux_thread_rows() {
        use std::io::BufRead as _;

        // Re-exec this test binary filtered to the thread-heavy helper above
        // — the only guaranteed-available multi-threaded child.
        let exe = std::env::current_exe().expect("test binary path");
        let mut child = std::process::Command::new(exe)
            .args([
                "--include-ignored",
                "--exact",
                "tests::thread_heavy_child_helper",
                "--nocapture",
            ])
            .env("INTENTD_TEST_THREAD_HEAVY_CHILD", "1")
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("spawn thread-heavy child");
        let mut lines = std::io::BufReader::new(child.stdout.take().expect("piped stdout")).lines();
        loop {
            match lines.next() {
                Some(Ok(line)) if line.contains("READY") => break,
                Some(_) => {}
                None => panic!("child exited before READY"),
            }
        }

        // Refresh WITH tasks — the table shape the sampler saw before the
        // fix — so the walk itself must be what excludes the thread rows.
        let child_pid = sysinfo::Pid::from_u32(child.id());
        let mut sys = sysinfo::System::new().expect("sysinfo supports this host");
        sys.refresh_processes_specifics(
            sysinfo::ProcessesToUpdate::All,
            true,
            sysinfo::ProcessRefreshKind::nothing()
                .with_memory()
                .with_tasks(),
        );
        let thread_rows = sys
            .processes()
            .values()
            .filter(|p| p.thread_kind().is_some() && p.parent() == Some(child_pid))
            .count();
        let usage =
            descendant_tree_usage(&sys, child_pid, &HashMap::<sysinfo::Pid, AgentId>::new());
        let _ = child.kill();
        let _ = child.wait();

        assert!(
            thread_rows >= 16,
            "precondition: the refreshed table must list the child's thread rows (got {thread_rows})"
        );
        assert_eq!(
            usage,
            TreeWalk::default(),
            "threads are not descendant processes: a walk rooted at a multi-threaded child must charge nothing"
        );
    }

    /// The retention loop must not start a vacuum drain right after startup
    /// (intentd merge-queue coverage-e2e run 41259421848): an in-flight
    /// `PRAGMA incremental_vacuum` chunk keeps running on the sqlx worker after
    /// `retention_task.abort()`, so the final `wal_checkpoint(TRUNCATE)` in
    /// `Store::close` waited seconds behind it on loaded runners. Short-lived
    /// daemons must shut down before the first drain ever starts.
    #[tokio::test]
    async fn retention_loop_defers_vacuum_drain_after_startup() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("state.db")).await.unwrap();
        sqlx::query("CREATE TABLE filler (id INTEGER PRIMARY KEY, data BLOB)")
            .execute(store.write_pool())
            .await
            .unwrap();
        for id in 0..64 {
            sqlx::query("INSERT INTO filler (id, data) VALUES (?, zeroblob(65536))")
                .bind(id)
                .execute(store.write_pool())
                .await
                .unwrap();
        }
        sqlx::query("DROP TABLE filler")
            .execute(store.write_pool())
            .await
            .unwrap();
        let freelist = store.freelist_count().await.unwrap();
        assert!(
            freelist > 0,
            "seed should leave a freelist (got {freelist})"
        );
        let registry = Arc::new(
            intent_services::SettingsRegistry::load(dir.path().join("config.toml")).unwrap(),
        );
        let retention = spawn_stream_retention_loop(store.clone(), 0, registry);
        tokio::time::sleep(Duration::from_millis(750)).await;
        retention.abort();
        let _ = retention.await;
        assert_eq!(
            store.freelist_count().await.unwrap(),
            freelist,
            "no vacuum chunk may run during the startup delay"
        );
        // An aborted retention loop must not leave close waiting on a drain
        // or a checked-out connection.
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            store.close(),
        )
        .await
        .expect("close waited on the aborted retention loop");
    }

    /// The first retention tick (sweeps and vacuum drain) fires after
    /// [`RETENTION_LOOP_START_DELAY`]; later ticks keep the unchanged interval.
    #[tokio::test(start_paused = true)]
    async fn retention_ticker_waits_start_delay_then_keeps_interval() {
        let interval = Duration::from_secs(3600);
        let start = tokio::time::Instant::now();
        let mut ticker = retention_ticker(interval);
        assert!(
            tokio::time::timeout(
                RETENTION_LOOP_START_DELAY.saturating_sub(Duration::from_millis(1)),
                ticker.tick()
            )
            .await
            .is_err(),
            "the first tick must not fire before the start delay"
        );
        assert_eq!(ticker.tick().await - start, RETENTION_LOOP_START_DELAY);
        assert_eq!(
            ticker.tick().await - start,
            RETENTION_LOOP_START_DELAY + interval
        );
    }
}

#[cfg(test)]
#[expect(dead_code, reason = "build.rs exposes main() outside test builds")]
#[path = "../build.rs"]
mod build_script;
