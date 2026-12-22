//! Shared test utilities for intentd integration tests.
//!
//! This module provides RAII guards for spawned daemon processes to prevent
//! process leaks when tests panic or fail to clean up explicitly, plus
//! multiplier-aware timeout helpers so budgets are centrally tunable.

// Each integration test binary compiles this module independently and only
// uses a subset of it, so unused items are expected.
#![allow(dead_code)]

#[cfg(unix)]
pub mod claude_npx;
#[cfg(unix)]
pub mod codex_npx;
pub mod fake_relay;
pub mod submodule_repo;
#[cfg(any(unix, windows))]
pub mod uds_exchange;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Once};
use std::thread::ThreadId;
use std::time::Duration;

/// Names an async test helper's caller when the helper panics.
///
/// `#[track_caller]` is a no-op on an `async fn` (rust-lang/rust#110011), so
/// an async helper's failure reports a line inside the helper. A sync
/// `#[track_caller]` fn that captures `Location::caller()` and returns the
/// future can hold this guard inside it: any panic in the future — an
/// assertion, a timeout, an `unwrap()` — then also prints the calling test
/// line. See `test_helper_track_caller_lint`.
pub struct CallerOnPanic(pub &'static std::panic::Location<'static>);

impl Drop for CallerOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("note: the failing helper was called at {}", self.0);
        }
    }
}

/// The libtest name of test `name` declared in the module whose
/// `module_path!()` is `module_path`: that path below the crate root, then
/// `name`. A test re-executing its own binary with `--exact` must pass this,
/// not the bare function name: a test file built as a module of a suite target
/// (`tests/suite_*.rs`) names its tests `<file>::<test>`, and an `--exact`
/// filter matching nothing makes libtest exit 0 having run no test at all.
pub fn exact_test_name(module_path: &str, name: &str) -> String {
    match module_path.split_once("::") {
        Some((_, below_root)) => format!("{below_root}::{name}"),
        None => name.to_owned(),
    }
}

/// The four repository retirement feeds share the response connection. Their
/// typed, nonsecret envelopes are notifications, never an RPC acknowledgment.
pub fn is_repository_retirement_notification(value: &serde_json::Value) -> bool {
    let Some(frame) = value.as_object() else {
        return false;
    };
    if frame.len() != 3 || value["jsonrpc"] != "2.0" {
        return false;
    }
    let ids = match value["method"].as_str() {
        Some("workspace.repositoryContext.retired") => "lifetimeIds",
        Some("workspace.repositorySelection.retired") => "selectionIds",
        Some("accept-changes.retired") => "operationIds",
        Some("sourceControl.read.retired") => "readLifetimeIds",
        _ => return false,
    };
    let Some(params) = value["params"].as_object() else {
        return false;
    };
    params.len() == 4
        && params
            .get(ids)
            .and_then(serde_json::Value::as_array)
            .is_some_and(|ids| ids.iter().all(serde_json::Value::is_string))
        && params
            .get("sequence")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|sequence| {
                sequence
                    .parse::<u64>()
                    .is_ok_and(|n| n.to_string() == sequence)
            })
        && params
            .get("allRetired")
            .is_some_and(serde_json::Value::is_boolean)
        && params
            .get("terminal")
            .is_some_and(serde_json::Value::is_boolean)
}

/// Force the hermetic-root guard on for every integration-test binary that
/// compiles this module. Runs before `main()` — and therefore before any test
/// threads exist, making `set_var` race-free — so any in-process code path
/// that falls back to the default `~/intent/workspaces` root panics loudly
/// (see `assert_hermetic_root_absent` in intent-services). Spawned daemons
/// inherit the variable, which is the already-supported hermetic mode: the
/// spawn helpers set `INTENTD_WORKSPACES_DIR` to a tempdir.
///
/// The same ctor arms the bound-caller guard: every daemon the suite spawns
/// inherits `INTENTD_ASSERT_BOUND_CALLER`, so a capability gate evaluated
/// without a bound `Caller` (a `tokio::spawn` that dropped the binding)
/// aborts the daemon instead of quietly refusing — even on a detached task
/// no test awaits — so the fail-closed service layer is never reached unbound
/// from a production entry point (see `intent_services::capability`).
#[ctor::ctor(unsafe)]
fn force_hermetic_root_guard() {
    std::env::set_var("INTENTD_ASSERT_HERMETIC_ROOT", "1");
    std::env::set_var("INTENTD_ASSERT_BOUND_CALLER", "1");
    // Node children spawned by tests (mock ACP agents, MCP fixtures) inherit
    // this and skip `module.enableCompileCache()`, which would otherwise leave
    // a `node-compile-cache/` residue at the TMPDIR root after the suite.
    std::env::set_var("NODE_DISABLE_COMPILE_CACHE", "1");
    // Daemon-spawned provider probes can exec a real `pi` CLI, whose jiti
    // extension loader transpile-caches `.mjs` files under `$TMPDIR/jiti/`.
    // jiti honors this boolean env (`_booleanEnv("JITI_FS_CACHE", ...)`), so
    // disabling the fs cache keeps the TMPDIR root clean after e2e suites.
    std::env::set_var("JITI_FS_CACHE", "false");
    // In-process forge clients and every child the suite spawns go through a
    // dead proxy; `hermetic_fixture_identity` re-applies it to daemon
    // commands built with `env_clear()`.
    intentd_test_support::block_test_egress();
}

/// [`intentd_test_support::test_timeout`]: `base` stretched by
/// `INTENTD_TEST_TIMEOUT_MULTIPLIER` (3 under coverage) and capped at
/// [`intentd_test_support::STEP_CEILING`], below nextest's kill.
pub fn test_timeout(base: Duration) -> Duration {
    intentd_test_support::test_timeout(base)
}

/// Shared budget for waiting on daemon startup (UDS/socket ready): 60s base,
/// scaled by `INTENTD_TEST_TIMEOUT_MULTIPLIER` and capped below nextest's
/// kill ([`intentd_test_support::test_timeout`]). The generous budget
/// absorbs coverage-instrumented startup on oversubscribed CI runners; the
/// cap makes a daemon that never comes up fail with this helper's message
/// instead of a bare nextest "timed out" (intentd#3972). Every scaled budget
/// in `common` is capped the same way (`shared_budget_lint`).
pub fn daemon_startup_timeout() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(60))
}

/// Shared budget for one RPC/frame read against a live daemon — UDS
/// `read_line` responses, WSS `ws.next()` responses/events. Delegates to
/// [`daemon_startup_timeout`] (60s base, scaled and capped): the bound only
/// guards against hangs — a healthy daemon answers in milliseconds — while
/// absorbing CPU contention when the parallel suite saturates the machine
/// (intent-hq/monorepo#615).
pub fn rpc_read_timeout() -> Duration {
    daemon_startup_timeout()
}

/// Create a temp dir with a recognizable `prefix` under the system temp root.
/// The returned guard removes the dir on drop (including on panic); set
/// `INTENTD_TEST_KEEP_TMP` (non-empty) to keep it around for debugging.
///
/// When the creating test thread panics, the dir is retained for post-mortem
/// instead — see [`register_for_failure_retention`].
pub fn test_tempdir(prefix: &str) -> tempfile::TempDir {
    let mut dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(canonical_root(&std::env::temp_dir()))
        .expect("create test tempdir");
    if keep_tmp_requested() {
        dir.disable_cleanup(true);
    }
    register_for_failure_retention(dir.path());
    dir
}

/// Like [`test_tempdir`], but rooted at `base` instead of the system temp
/// root. Use with `"/tmp"` when the dir must stay short enough for a UDS
/// socket path (macOS caps them at ~104 bytes; `temp_dir()` resolves to a
/// long `/var/folders/...` path).
pub fn test_tempdir_in(base: &str, prefix: &str) -> tempfile::TempDir {
    let mut dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(canonical_root(std::path::Path::new(base)))
        .expect("create test tempdir");
    if keep_tmp_requested() {
        dir.disable_cleanup(true);
    }
    register_for_failure_retention(dir.path());
    dir
}

/// `root` with symlinks resolved, so tests see the same paths the daemon
/// canonicalizes (macOS temp roots sit under the `/var` and `/tmp` symlinks),
/// without introducing a Windows `\\?\` verbatim prefix that breaks Node.js
/// `fs.realpathSync`.
fn canonical_root(root: &std::path::Path) -> std::path::PathBuf {
    intent_core::canonicalize(root).unwrap_or_else(|_| root.to_path_buf())
}

fn keep_tmp_requested() -> bool {
    std::env::var_os("INTENTD_TEST_KEEP_TMP").is_some_and(|v| !v.is_empty())
}

/// Test tempdirs still eligible for failure-time retention, keyed by the
/// thread that created them. Entries whose dir no longer exists (dropped by
/// a passing test) are pruned opportunistically; the panic hook removes the
/// entries it retains.
static RETENTION_REGISTRY: Mutex<Vec<(ThreadId, PathBuf)>> = Mutex::new(Vec::new());
static RETENTION_HOOK: Once = Once::new();

thread_local! {
    static RETENTION_SUPPRESSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Prefix of a retained (renamed) test tempdir. Deliberately not `itd-` so
/// retained evidence never counts as a leak in `/tmp/itd-*` hygiene sweeps.
const RETAINED_DIR_PREFIX: &str = "failed-";

/// Cap on the `daemon.log` lines echoed when a tempdir is retained.
const RETAINED_LOG_TAIL_LINES: usize = 200;

/// Keep `dir` for post-mortem when the current thread panics (intent-hq/intent#4971).
///
/// `tempfile::TempDir` sweeps its dir during unwinding, which destroys the
/// daemon log / config / database state of an intermittently failing e2e before
/// anyone can read it. A process-wide panic hook (installed once, chaining the
/// previous hook) renames every dir registered by the panicking thread to a
/// `failed-<original name>` sibling *before* unwinding reaches the guard, so
/// the guard's `remove_dir_all` finds nothing and the evidence survives. The
/// retained path and a bounded `daemon.log` tail are echoed to stderr, which
/// libtest/nextest surface for failed tests. Under `INTENTD_TEST_KEEP_TMP` the
/// dir is already kept, so only the path and tail are echoed.
///
/// Scoping is by creating thread, so a passing test never has its dir
/// retained: with nextest each test is its own process, and under `cargo
/// test` a panic on one test thread does not touch sibling tests' dirs. Tests
/// that *deliberately* trigger caught panics on the test thread (e.g.
/// `catch_unwind`-guarded handler panics on a current-thread runtime) hold a
/// [`suppress_failure_retention`] guard across that window or they leave a
/// `failed-*` dir behind on every passing run.
///
/// A test killed for running too long never reaches the hook, so `dir` is
/// also listed for `make test-stress` ([`intentd_test_support::record_test_tempdir`]).
pub fn register_for_failure_retention(dir: &Path) {
    intentd_test_support::record_test_tempdir(dir);
    RETENTION_HOOK.call_once(install_retention_panic_hook);
    if let Ok(mut registry) = RETENTION_REGISTRY.lock() {
        registry.retain(|(_, path)| path.exists());
        registry.push((std::thread::current().id(), dir.to_path_buf()));
    }
}

/// Opt the current thread out of failure-time tempdir retention while the
/// returned guard lives. For tests whose *passing* path panics on the test
/// thread (caught panics); see [`register_for_failure_retention`].
///
/// A genuine failure inside the window still keeps its evidence: the panic
/// hook skips the thread, but the guard is dropped by the unwinding itself and
/// then runs the retention. Declare the guard *after* the tempdirs it covers
/// so it drops before their `TempDir` guards sweep.
#[must_use = "retention is suppressed only while the guard is alive"]
pub fn suppress_failure_retention() -> RetentionSuppressed {
    let previous = RETENTION_SUPPRESSED.with(|flag| flag.replace(true));
    RetentionSuppressed { previous }
}

/// Guard returned by [`suppress_failure_retention`].
pub struct RetentionSuppressed {
    previous: bool,
}

impl Drop for RetentionSuppressed {
    fn drop(&mut self) {
        RETENTION_SUPPRESSED.with(|flag| flag.set(self.previous));
        if std::thread::panicking() && !self.previous {
            retain_tempdirs_of_panicking_thread();
        }
    }
}

/// Where [`register_for_failure_retention`] moves `dir` on failure: a
/// `failed-`-prefixed sibling in the same parent.
pub fn retained_path_for(dir: &Path) -> PathBuf {
    let name = dir
        .file_name()
        .map(|n| n.to_string_lossy())
        .unwrap_or_default();
    dir.with_file_name(format!("{RETAINED_DIR_PREFIX}{name}"))
}

fn install_retention_panic_hook() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        previous(info);
        retain_tempdirs_of_panicking_thread();
    }));
}

fn retain_tempdirs_of_panicking_thread() {
    if RETENTION_SUPPRESSED.with(std::cell::Cell::get) {
        return;
    }
    let me = std::thread::current().id();
    // Bounded spin rather than `lock()`: a panic raised while this thread
    // holds the registry (inside `register_for_failure_retention`) would
    // otherwise deadlock the hook.
    let mut mine = Vec::new();
    for _ in 0..50 {
        match RETENTION_REGISTRY.try_lock() {
            Ok(mut registry) => {
                registry.retain(|(_, path)| path.exists());
                let (taken, kept): (Vec<_>, Vec<_>) =
                    registry.drain(..).partition(|(tid, _)| *tid == me);
                *registry = kept;
                mine = taken.into_iter().map(|(_, path)| path).collect();
                break;
            }
            Err(std::sync::TryLockError::WouldBlock) => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(std::sync::TryLockError::Poisoned(_)) => return,
        }
    }
    if mine.is_empty() {
        return;
    }
    let thread = std::thread::current();
    let test = thread.name().unwrap_or("<unnamed>");
    let mut report = String::new();
    for original in mine {
        let retained = if keep_tmp_requested() {
            original.clone()
        } else {
            let target = retained_path_for(&original);
            match std::fs::rename(&original, &target) {
                Ok(()) => target,
                Err(e) => {
                    let _ = writeln!(
                        report,
                        "--- test tempdir NOT retained (test `{test}`): rename {} -> {} failed: {e} ---",
                        original.display(),
                        target.display()
                    );
                    continue;
                }
            }
        };
        report.push_str(&retained_dir_report(test, &original, &retained));
    }
    eprint!("{report}");
}

/// What the retention hook prints for one retained dir: the retained and
/// original paths, then the last [`RETAINED_LOG_TAIL_LINES`] lines of its
/// `daemon.log` (or a placeholder when there is none).
fn retained_dir_report(test: &str, original: &Path, retained: &Path) -> String {
    let mut report = format!(
        "--- test tempdir retained for post-mortem (test `{test}`) ---\nretained: {}\noriginal: {}\n",
        retained.display(),
        original.display()
    );
    let log = retained.join("daemon.log");
    if log.is_file() {
        let _ = writeln!(
            report,
            "{}",
            log_tail_section(&log, RETAINED_LOG_TAIL_LINES).trim_start_matches('\n')
        );
    } else {
        let _ = writeln!(report, "(no daemon.log in retained dir)");
    }
    report
}

/// Return a unique, hermetic workspaces root under the OS temp dir.
///
/// `Services::new_isolated(...)` already roots workspaces in its own scratch
/// dir; chain `.with_workspaces_root(root.path().to_path_buf())` when a test
/// needs to know the root or share it with a spawned daemon. The returned
/// `TempDir` guard must be held for the full test lifetime: it
/// removes the tree on drop (including on panic), so dropping it early would
/// let the services layer recreate — and leak — the root. Set
/// `INTENTD_TEST_KEEP_TMP` (non-empty) to keep the dir for debugging.
pub fn hermetic_workspaces_root() -> tempfile::TempDir {
    test_tempdir("itd-ws-")
}

/// A settings registry (backed by `config.toml` under `dir`) seeding
/// `model.defaultProvider = "auggie"`: since monorepo#3044 there is no positional
/// provider fallback, so in-process tests that create/delegate agents without
/// an explicit provider or model must chain
/// `.with_settings_registry(common::registry_with_default_provider(dir))`
/// onto `Services::new_isolated(...)` to have a configured default to resolve to. The
/// `providers.paths` override points auggie at a deterministic executable so
/// availability checks (`agent.delegate`) pass without the real binary on
/// the test host.
pub fn registry_with_default_provider(
    dir: &std::path::Path,
) -> Arc<intent_services::SettingsRegistry> {
    let registry = Arc::new(
        intent_services::SettingsRegistry::load(dir.join("config.toml")).expect("load registry"),
    );
    registry
        .apply(&[
            (
                "model.defaultProvider".to_string(),
                serde_json::json!("auggie"),
            ),
            (
                "providers.paths".to_string(),
                serde_json::json!({ "auggie": "/bin/sh" }),
            ),
        ])
        .expect("seed default provider");
    registry
}

/// Wait until a freshly spawned `intentd serve` child serves application RPCs on
/// its UDS `socket`, budgeted by [`daemon_startup_timeout`]. Fails fast —
/// panicking with the daemon log — if the child exits before listening, so
/// tests don't keep polling a dead daemon for the full window. Unix (UDS)
/// and Windows (the named pipe for `socket`); gated so test binaries still
/// compile `common` on other targets and keep the ctor guard.
#[cfg(any(unix, windows))]
pub async fn await_daemon_listening(
    child: &mut std::process::Child,
    socket: &Path,
    log_path: &Path,
) {
    let budget = daemon_startup_timeout();
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        if daemon_is_ready(socket).await {
            return;
        }
        if let Ok(Some(status)) = child.try_wait() {
            let logs = std::fs::read_to_string(log_path).unwrap_or_default();
            panic!(
                "daemon exited ({status}) before listening on {}\n--- daemon log ---\n{logs}",
                socket.display()
            );
        }
        if tokio::time::Instant::now() >= deadline {
            let logs = std::fs::read_to_string(log_path).unwrap_or_default();
            panic!(
                "daemon never listened on {} within {budget:?}\n--- daemon log ---\n{logs}",
                socket.display()
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// A listening startup socket is not application readiness. Probe only a read;
/// never retry a test's writes or open its store while migrations are running.
#[cfg(any(unix, windows))]
pub async fn daemon_is_ready(socket: &Path) -> bool {
    try_status_rpc(socket, Duration::from_secs(1))
        .await
        .is_ok_and(|reply| reply["result"].is_object())
}

/// One `system.status` round-trip over the daemon's local control transport
/// (UDS on Unix, named pipe on Windows). The whole connect + write + read
/// sequence shares a single `budget` timeout, including a busy pipe instance.
#[cfg(any(unix, windows))]
async fn try_status_rpc(socket: &Path, budget: Duration) -> Result<serde_json::Value, String> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let rpc = async {
        #[cfg(unix)]
        let stream = tokio::net::UnixStream::connect(socket)
            .await
            .map_err(|e| format!("uds connect failed: {e}"))?;
        #[cfg(unix)]
        let (read_half, mut write_half) = stream.into_split();
        #[cfg(windows)]
        let (read_half, mut write_half) = {
            let pipe = intent_transport::pipe_name_for_socket_path(socket)
                .map_err(|e| format!("pipe name failed: {e}"))?;
            // A busy pipe is not ready yet; the caller's bounded poll retries
            // this read-only probe on a fresh connection, never a test write.
            let stream = tokio::net::windows::named_pipe::ClientOptions::new()
                .open(&pipe)
                .map_err(|e| format!("pipe connect failed: {e}"))?;
            tokio::io::split(stream)
        };
        let frame = "{\"jsonrpc\":\"2.0\",\"id\":0,\"method\":\"system.status\",\"params\":{}}\n";
        write_half
            .write_all(frame.as_bytes())
            .await
            .map_err(|e| format!("control write failed: {e}"))?;
        write_half
            .flush()
            .await
            .map_err(|e| format!("control write failed: {e}"))?;
        let mut buf = String::new();
        BufReader::new(read_half)
            .read_line(&mut buf)
            .await
            .map_err(|e| format!("control read failed: {e}"))?;
        serde_json::from_str(buf.trim_end()).map_err(|e| format!("invalid JSON frame: {e}"))
    };
    tokio::time::timeout(budget, rpc)
        .await
        .map_err(|_| format!("status rpc timed out after {budget:?}"))?
}

/// Cap on the daemon-log lines included in a readiness-timeout panic, so
/// the tail stays readable in test output.
#[cfg(unix)]
const LOG_TAIL_LINES: usize = 100;

/// Render the tail of the daemon log at `log_path` as a panic-message
/// section, mirroring [`await_daemon_listening`]'s log-dump pattern so a
/// readiness timeout is attributable (monorepo#1051: "slow" vs "bind
/// failed"). Returns an empty string when no log path was provided; an
/// unreadable log yields a placeholder rather than masking the timeout
/// panic. Bounded to the last [`LOG_TAIL_LINES`] lines.
#[cfg(unix)]
fn daemon_log_tail_section(log_path: Option<&Path>) -> String {
    let Some(path) = log_path else {
        return String::new();
    };
    log_tail_section(path, LOG_TAIL_LINES)
}

/// Render the last `max_lines` of the log at `path` as a
/// `--- daemon log tail ---` section (leading newline included); an
/// unreadable log yields a placeholder instead.
fn log_tail_section(path: &Path, max_lines: usize) -> String {
    let logs = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) => return format!("\n--- daemon log ({}) unreadable: {e} ---", path.display()),
    };
    let lines: Vec<&str> = logs.lines().collect();
    let skipped = lines.len().saturating_sub(max_lines);
    let tail = lines[skipped..].join("\n");
    format!(
        "\n--- daemon log tail ({}{}) ---\n{tail}",
        path.display(),
        if skipped > 0 {
            format!(", {skipped} earlier lines omitted")
        } else {
            String::new()
        }
    )
}

/// Panic for a nested single-test run (`claude_npx`, `codex_npx`, the
/// `wss_integration` import test) still running at
/// [`intentd_test_support::TEST_BUDGET`]. The nested run has no whole-test
/// deadline of its own, so a stall after setup can reach this bound before
/// its capped step fails; the log tail shows the last step.
#[track_caller]
pub fn nested_run_timed_out(test_name: &str, log_path: &Path) -> ! {
    panic!(
        "isolated run of {test_name} still running after {:?}; it is killed now{}",
        intentd_test_support::TEST_BUDGET,
        log_tail_section(log_path, RETAINED_LOG_TAIL_LINES)
    )
}

/// Poll `system.status` over the daemon's UDS control socket until the WSS
/// listener is bound — i.e. the response carries `result.port` — and return
/// that full JSON-RPC response (intent-hq/monorepo#559). The UDS socket can
/// accept (and `system.status` answer) while the status snapshot still lacks
/// the WSS port, so a single-shot lookup panics on `expect("port")` under
/// parallel load. Bounded by [`daemon_startup_timeout`] with a short
/// exponential backoff; a daemon whose WSS listener never binds still fails
/// deterministically, panicking with the last observed response. Readiness
/// poll ONLY — callers must not use this to retry assertions or other RPCs.
///
/// Prefer [`await_wss_status_logged`] where the daemon log path is at hand:
/// it additionally dumps the log tail on timeout (monorepo#1051).
#[cfg(unix)]
pub async fn await_wss_status(socket: &Path) -> serde_json::Value {
    await_wss_status_impl(socket, None, daemon_startup_timeout()).await
}

/// [`await_wss_status`] variant that also surfaces the tail of the daemon
/// log at `log_path` in the timeout panic, so a readiness flake is
/// attributable from the failure output alone (monorepo#1051).
#[cfg(unix)]
pub async fn await_wss_status_logged(socket: &Path, log_path: &Path) -> serde_json::Value {
    await_wss_status_impl(socket, Some(log_path), daemon_startup_timeout()).await
}

#[cfg(unix)]
async fn await_wss_status_impl(
    socket: &Path,
    log_path: Option<&Path>,
    budget: Duration,
) -> serde_json::Value {
    let deadline = tokio::time::Instant::now() + budget;
    let rpc_budget = intentd_test_support::test_timeout(Duration::from_secs(5));
    let mut backoff = Duration::from_millis(25);
    let mut attempts: u32 = 0;
    let mut last: String;
    loop {
        attempts += 1;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match try_status_rpc(
            socket,
            rpc_budget.min(remaining.max(Duration::from_millis(1))),
        )
        .await
        {
            Ok(resp) => {
                if resp["result"]["port"].as_u64().is_some() {
                    return resp;
                }
                last = resp.to_string();
            }
            Err(e) => last = e,
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "WSS listener not ready: system.status returned no result.port on {} within \
             {budget:?} ({attempts} attempts); last: {last}{}",
            socket.display(),
            daemon_log_tail_section(log_path)
        );
        tokio::time::sleep(backoff.min(remaining)).await;
        backoff = (backoff * 2).min(Duration::from_millis(500));
    }
}

/// Poll `system.status` over the daemon's UDS control socket until the WSS
/// listener is stopped — i.e. the response carries a null `result.port` —
/// the counterpart of [`await_wss_status`] for runtime-disable paths
/// (monorepo#515). Listener teardown after a `settings.update` disable is
/// asynchronous, so a fixed post-disable sleep plus a single-shot status
/// lookup flakes under parallel load. Same budget/backoff discipline;
/// readiness poll ONLY — callers must not use this to retry assertions.
///
/// Prefer [`await_wss_stopped_logged`] where the daemon log path is at hand:
/// it additionally dumps the log tail on timeout (monorepo#1051).
#[cfg(unix)]
pub async fn await_wss_stopped(socket: &Path) {
    await_wss_stopped_impl(socket, None).await;
}

/// [`await_wss_stopped`] variant that also surfaces the tail of the daemon
/// log at `log_path` in the timeout panic, so a teardown flake is
/// attributable from the failure output alone (monorepo#1051).
#[cfg(unix)]
pub async fn await_wss_stopped_logged(socket: &Path, log_path: &Path) {
    await_wss_stopped_impl(socket, Some(log_path)).await;
}

#[cfg(unix)]
async fn await_wss_stopped_impl(socket: &Path, log_path: Option<&Path>) {
    let budget = daemon_startup_timeout();
    let deadline = tokio::time::Instant::now() + budget;
    let rpc_budget = intentd_test_support::test_timeout(Duration::from_secs(5));
    let mut backoff = Duration::from_millis(25);
    let mut attempts: u32 = 0;
    let mut last: String;
    loop {
        attempts += 1;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match try_status_rpc(
            socket,
            rpc_budget.min(remaining.max(Duration::from_millis(1))),
        )
        .await
        {
            Ok(resp) => {
                // Require a real success envelope: an error response also has
                // a null `result.port` under serde_json indexing, but proves
                // nothing about the listener.
                if resp["result"].is_object() && resp["result"]["port"].is_null() {
                    return;
                }
                last = resp.to_string();
            }
            Err(e) => last = e,
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "WSS listener not stopped: system.status still reports result.port on {} within \
             {budget:?} ({attempts} attempts); last: {last}{}",
            socket.display(),
            daemon_log_tail_section(log_path)
        );
        tokio::time::sleep(backoff.min(remaining)).await;
        backoff = (backoff * 2).min(Duration::from_millis(500));
    }
}

/// Build a daemon fixture with complete GitHub identity isolation and an
/// OS-assigned WSS port. The caller owns `data_dir` through child shutdown.
/// Workspaces, stdio, authentication, and mock-provider settings remain caller-owned.
/// Later explicit TCP port overrides retain their usual meaning.
pub fn hermetic_serve_command(data_dir: &Path) -> std::process::Command {
    let mut cmd = hermetic_serve_command_fixed_port(data_dir);
    cmd.env("INTENTD_TCP_PORT", "0");
    cmd
}

/// Complete fixture constructor for tests that must bind the settings-file port.
/// Sets no TCP-port env override, preserving explicit pins and listener restarts.
pub fn hermetic_serve_command_fixed_port(data_dir: &Path) -> std::process::Command {
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_intentd"));
    // A sandbox daemon's shell may export the user-tier relocation; fixtures
    // own their user tier through HOME. An exported config path or Postgres
    // URL would point the fixture at the host's `config.toml` or make every
    // non-orchestrator fixture refuse to start; a test sets either itself.
    cmd.arg("serve")
        .env("INTENTD_DATA_DIR", data_dir)
        .env_remove("INTENTD_USER_SPECIALISTS_DIR")
        .env_remove("INTENTD_CONFIG")
        .env_remove("INTENTD_POSTGRES_URL");
    hermetic_fixture_identity(&mut cmd, data_dir);
    cmd
}

/// Remove standard/enterprise GitHub tokens and `GH_HOST`, and select private
/// config/secrets paths, including after caller env overrides.
/// Reuse an existing `gh-config` only when it is a real, empty directory;
/// reject populated directories and symlinks without deleting fixture state.
/// The private secrets file may contain deliberately seeded state and is never
/// truncated (restarts must retain it); symlinks and non-files are rejected.
/// Intentional identity tests can layer private mock configuration afterwards.
///
/// Routes the daemon through the dead test proxy
/// ([`intentd_test_support::apply_test_egress`]), also after `env_clear()`;
/// a proxy key the command already sets or removes stays the caller's.
///
/// Also pins startup resume off ([`RESUME_ON_START_TEST_DEFAULT_ENV`] =
/// `off`) unless the command already sets a value for it (an
/// [`opt_into_resume_on_start`] opt-in survives a later reset; an
/// `env_remove` or an inherited host value does not). Every daemon fixture
/// passes through here — `serve_spawn_lint.rs` requires it — so no restart
/// can quietly resume an interrupted turn on a headless CI runner.
///
/// Drops the runner's command-scope git configuration with the same
/// caller-wins rule ([`clear_inherited_git_config`]).
pub fn hermetic_fixture_identity(cmd: &mut std::process::Command, data_dir: &Path) {
    let resume_is_caller_owned = cmd.get_envs().any(|(key, value)| {
        key == std::ffi::OsStr::new(RESUME_ON_START_TEST_DEFAULT_ENV) && value.is_some()
    });
    if !resume_is_caller_owned {
        cmd.env(RESUME_ON_START_TEST_DEFAULT_ENV, "off");
    }
    let prewarm_is_caller_owned = cmd.get_envs().any(|(key, value)| {
        key == std::ffi::OsStr::new(PROVIDER_DISCOVERY_PREWARM_TEST_ENV) && value.is_some()
    });
    if !prewarm_is_caller_owned {
        cmd.env(PROVIDER_DISCOVERY_PREWARM_TEST_ENV, "off");
    }
    intentd_test_support::apply_test_egress(cmd);
    clear_inherited_git_config(cmd);
    let gh_config_dir = data_dir.join("gh-config");
    match std::fs::create_dir(&gh_config_dir) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => panic!(
            "create private gh config {}: {error}",
            gh_config_dir.display()
        ),
    }
    assert!(
        std::fs::symlink_metadata(&gh_config_dir)
            .expect("inspect private gh config")
            .file_type()
            .is_dir(),
        "private gh config must be a real directory: {}",
        gh_config_dir.display()
    );
    assert!(
        std::fs::read_dir(&gh_config_dir)
            .expect("read private gh config")
            .next()
            .is_none(),
        "private gh config must be empty: {}",
        gh_config_dir.display()
    );
    let secrets = data_dir.join("secrets.json");
    match std::fs::symlink_metadata(&secrets) {
        Ok(metadata) => assert!(
            metadata.file_type().is_file(),
            "private secrets must be a regular file: {}",
            secrets.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("inspect private secrets {}: {error}", secrets.display()),
    }
    cmd.env_remove("GITHUB_TOKEN")
        .env_remove("GH_TOKEN")
        .env_remove("GH_ENTERPRISE_TOKEN")
        .env_remove("GITHUB_ENTERPRISE_TOKEN")
        .env_remove("GH_HOST")
        .env("GH_CONFIG_DIR", gh_config_dir)
        .env("INTENTD_SECRETS_FILE", secrets)
        // A machine's agent checkouts stay out of the runner's home.
        .env("INTENTD_EXECUTOR_WORK_DIR", data_dir.join("w"));
    // macOS `gh` reads its login from the Keychain, so an empty GH_CONFIG_DIR
    // does not hide the host's GitHub account. Tagged, so a later pass (after
    // the caller put its own `gh` shim on PATH) can undo it; a caller's own
    // setting stays.
    let disable = intent_core::process_policy::DISABLE_GH_CREDENTIALS_ENV;
    let ours = cmd.get_envs().any(|(key, value)| {
        key == std::ffi::OsStr::new(disable) && value == Some(HOST_GH_OFF.as_ref())
    });
    let caller_set = !ours
        && cmd
            .get_envs()
            .any(|(key, _)| key == std::ffi::OsStr::new(disable));
    if cfg!(target_os = "macos") && !caller_set {
        if host_gh_would_run(cmd) {
            cmd.env(disable, HOST_GH_OFF);
        } else if ours {
            cmd.env_remove(disable);
        }
    }
}

/// The value [`hermetic_fixture_identity`] gives the gh-credentials switch on
/// macOS, so a later pass can tell its own setting from a caller's.
const HOST_GH_OFF: &str = "macos-host-gh";

/// Whether the daemon could reach a `gh` other than a test's own shim. A
/// shim lives in a test temp folder; any other `gh` on the daemon's search
/// path (intent-sourcecontrol's PATH and fallback folders), or none there
/// (its login-shell probe may still find one), is the host's.
fn host_gh_would_run(cmd: &std::process::Command) -> bool {
    let runner = std::env::var_os("PATH").unwrap_or_default();
    let daemon = cmd
        .get_envs()
        .find(|(key, _)| *key == std::ffi::OsStr::new("PATH"))
        .map_or_else(|| Some(runner.clone()), |(_, value)| value.map(Into::into))
        .unwrap_or_default();
    let mut fallback = vec![
        PathBuf::from("/usr/local/bin"),
        PathBuf::from("/opt/homebrew/bin"),
        PathBuf::from("/usr/bin"),
    ];
    if let Some(home) = std::env::var_os("HOME") {
        fallback.push(PathBuf::from(home).join(".local/bin"));
    }
    let first = std::env::split_paths(&daemon)
        .chain(fallback)
        .map(|dir| dir.join("gh"))
        .find(|gh| gh.is_file());
    let temp_roots = [std::env::temp_dir(), PathBuf::from("/tmp")]
        .map(|root| intent_core::canonicalize(&root).unwrap_or(root));
    first.is_none_or(|gh| {
        let gh = intent_core::canonicalize(&gh).unwrap_or(gh);
        !temp_roots.iter().any(|root| gh.starts_with(root))
    })
}

/// Keep the test runner's command-scope git configuration out of `cmd`:
/// `GIT_CONFIG_PARAMETERS`, `GIT_CONFIG_COUNT` and every inherited
/// `GIT_CONFIG_KEY_<n>` / `GIT_CONFIG_VALUE_<n>`. Inside an Intent agent these
/// carry Intent's own GitHub credential helpers, which CI never has
/// (intentd#3992). A value the command already sets is the test's and stays,
/// so a repeat [`hermetic_fixture_identity`] after overrides keeps it. A test
/// that sets `GIT_CONFIG_COUNT` sets its `GIT_CONFIG_KEY_<n>` /
/// `GIT_CONFIG_VALUE_<n>` pairs too.
fn clear_inherited_git_config(cmd: &mut std::process::Command) {
    let inherited = std::env::vars_os()
        .filter_map(|(key, _)| key.into_string().ok())
        .filter(|key| key.starts_with("GIT_CONFIG_KEY_") || key.starts_with("GIT_CONFIG_VALUE_"));
    let keys: Vec<String> = ["GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT"]
        .into_iter()
        .map(str::to_owned)
        .chain(inherited)
        .collect();
    for key in keys {
        let caller_owned = cmd
            .get_envs()
            .any(|(k, v)| k == std::ffi::OsStr::new(&key) && v.is_some());
        if !caller_owned {
            cmd.env_remove(key);
        }
    }
}

/// Deliberate mock-token exception. Call only with a test-owned synthetic token
/// and a loopback API mock; a statement-local fixture-identity marker names the
/// scenario. Restore private paths first so generic overrides cannot leak in.
#[track_caller]
pub fn mock_github_token(cmd: &mut std::process::Command, data_dir: &Path, token: &str) {
    hermetic_fixture_identity(cmd, data_dir);
    let endpoint = |key: &str| {
        cmd.get_envs()
            .find(|(k, _)| *k == key)
            .and_then(|(_, v)| v)
            .and_then(|v| v.to_str())
            .map(str::to_owned)
    };
    let api = endpoint("INTENTD_GITHUB_API_BASE_URI").expect("mock GitHub API required");
    let login = endpoint("INTENTD_GITHUB_LOGIN_BASE_URI")
        .unwrap_or_else(|| "http://127.0.0.1:0".to_owned());
    for value in [&api, &login] {
        let address = value.strip_prefix("http://").and_then(|v| {
            v.trim_end_matches('/')
                .parse::<std::net::SocketAddrV4>()
                .ok()
        });
        assert!(
            address.is_some_and(|a| *a.ip() == std::net::Ipv4Addr::LOCALHOST),
            "mock GitHub endpoint must be explicit IPv4 loopback HTTP"
        );
    }
    cmd.env("INTENTD_GITHUB_LOGIN_BASE_URI", login)
        .env("GITHUB_TOKEN", token);
}

/// The PTY driver execs the daemon through bash. Copy the supported constructor's
/// complete environment, including explicit removals, into its wrapper command.
/// `portable_pty` snapshots the environment at construction; `env_remove` deletes
/// inherited entries from that snapshot as well as explicit overrides. The
/// snapshot cannot tell an inherited resume-on-start value from an explicit
/// one, so PTY daemons always take the constructor's `off` pin. Git config
/// is the same: a PTY test sets its own `GIT_CONFIG_*` after this call.
pub fn hermetic_pty_fixture_identity(cmd: &mut portable_pty::CommandBuilder, data_dir: &Path) {
    let isolated = hermetic_serve_command(data_dir);
    for (key, value) in isolated.get_envs() {
        match value {
            Some(value) => cmd.env(key, value),
            None => cmd.env_remove(key),
        }
    }
}

/// Enable the WSS/TCP listener for a daemon booted from `data_dir` by seeding
/// `config.toml` with `[server.wsApi] enabled = true` plus an OS-assigned free
/// port (the config-driven replacement for the retired `serve --listen both`
/// flag: UDS always serves; the WSS listener boot-starts iff the effective
/// `server.wsApi.enabled` is true, binding `server.wsApi.port`).
///
/// Port interplay: daemons spawned via [`hermetic_serve_command`] carry the
/// `INTENTD_TCP_PORT=0` seam, which wins over the seeded settings port, so
/// they get a true OS-assigned ephemeral bind and never race another process
/// for the port this helper reserved and released before the daemon booted
/// (monorepo#1051). The seeded port is bound only by
/// [`hermetic_serve_command_fixed_port`] spawns, keeping them off the fixed 5181
/// default that would collide across parallel daemons. Either way, read the
/// real port from `system.status` ([`await_wss_status`]), never from the
/// seeded config value — with the seam, the ephemeral port changes across
/// boots on the same data dir. `serve_spawn_lint.rs` backs this up with a
/// file-level rule: a file whose code calls this helper must also call one of
/// the two builders in code (comments do not count), or carry a reasoned
/// `serve-spawn: allow` marker. Appends to an existing seeded config; no-op if
/// the table is already present.
pub fn enable_ws_api(data_dir: &std::path::Path) {
    std::fs::create_dir_all(data_dir).expect("mkdir data dir");
    let path = data_dir.join("config.toml");
    let mut text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => panic!("read {}: {e}", path.display()),
    };
    if text
        .lines()
        .any(|l| l.trim_start().starts_with("[server.wsApi]"))
    {
        return;
    }
    let port = std::net::TcpListener::bind(("127.0.0.1", 0))
        .expect("bind free port")
        .local_addr()
        .expect("local addr")
        .port();
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    let _ = write!(text, "\n[server.wsApi]\nenabled = true\nport = {port}\n");
    std::fs::write(&path, text).expect("seed config.toml with server.wsApi.enabled");
}

/// Seed the daemon's `config.toml` under `data_dir` with
/// `[model] defaultProvider = "auggie"`: since monorepo#3044 there is no
/// positional provider fallback, so spawned-daemon suites whose tests
/// create/delegate agents without an explicit provider or model must seed a
/// configured default before boot. Also seeds a `providers.paths` override
/// pointing `auggie` at `/bin/sh` so availability checks (e.g.
/// `agent.delegate`'s `ensure_provider_available`) stay hermetic — no real
/// auggie binary required on the test host (monorepo#3162). Appends to an
/// existing seeded config; no-op if a `[model]` table is already present.
#[track_caller]
pub fn seed_default_provider(data_dir: &std::path::Path) {
    std::fs::create_dir_all(data_dir).expect("mkdir data dir");
    let path = data_dir.join("config.toml");
    let mut text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => panic!("read {}: {e}", path.display()),
    };
    if text.lines().any(|l| l.trim_start().starts_with("[model]")) {
        return;
    }
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
    text.push_str(
        "\n[model]\ndefaultProvider = \"auggie\"\n\n[providers.paths]\nauggie = \"/bin/sh\"\n",
    );
    std::fs::write(&path, text).expect("seed config.toml with model.defaultProvider");
}

/// Seed the store under `data_dir`, then start a daemon on it: the one way
/// for a test to put rows in `intentd.db` before its daemon runs.
///
/// Opens `data_dir/intentd.db`, runs `seed` with the store and `data_dir`,
/// closes the store, and only then calls `start` with what `seed` returned
/// (a workspace id, say). A test that writes the store while a daemon it
/// spawned is running races that daemon and fails at random with "database
/// is locked" (`SQLite` 5/517; intentd#3799), which `live_store_write_lint`
/// rejects. Seed here instead of adding a per-file `*_seeded` hook:
///
/// ```ignore
/// let (daemon, ws_id) = common::seed_then_start(
///     &data_dir,
///     async |store, _| insert_workspace(store).await,
///     async |ws_id| (spawn_daemon(&data_dir), ws_id),
/// )
/// .await;
/// ```
///
/// For state that only a daemon can make, stop it, seed, and restart it
/// here.
pub async fn seed_then_start<S, T>(
    data_dir: &Path,
    seed: impl AsyncFnOnce(&intent_store::Store, &Path) -> S,
    start: impl AsyncFnOnce(S) -> T,
) -> T {
    std::fs::create_dir_all(data_dir).expect("mkdir data dir");
    let store = intent_store::Store::open(&data_dir.join("intentd.db"))
        .await
        .expect("open store to seed");
    let seeded = seed(&store, data_dir).await;
    store.close().await;
    start(seeded).await
}

/// Daemon env seam (defined in `intent_core`, read in `intentd` `main.rs`;
/// an invalid value fails daemon startup) that resolves an
/// `agents.resumeInterruptedOnStart` of `auto` — the schema default, also
/// written by the generated config template on a fresh data dir — while an
/// explicit `on` / `off`, `--resume-all`, and update restarts still win.
/// [`hermetic_fixture_identity`] pins it to `off` for every fixture daemon:
/// `auto` resumes interrupted agents only on headless hosts, so restart
/// suites used to pick up an extra agent turn on CI runners alone
/// (intent-hq/intent#6058, intent-hq/intent#7706).
pub const RESUME_ON_START_TEST_DEFAULT_ENV: &str =
    intent_core::settings_file::RESUME_ON_START_TEST_DEFAULT_ENV;

/// Opt a fixture daemon back into startup resume of interrupted agents.
/// Sets `on` (not the production `auto`) so recovery tests resume on every
/// host, display or not. Survives a later [`hermetic_fixture_identity`]
/// reset; call on every boot that should resume.
pub fn opt_into_resume_on_start(cmd: &mut std::process::Command) {
    cmd.env(RESUME_ON_START_TEST_DEFAULT_ENV, "on");
}

/// Daemon env seam (defined in `intent_services`, read in `intentd` `main.rs`;
/// an invalid value fails daemon startup) governing post-bind startup
/// prewarming of provider discovery caches. [`hermetic_fixture_identity`] pins
/// it to `off` for every fixture daemon so unrelated e2e suites do not spawn
/// background CLI probes or race with mutable fake binaries.
pub const PROVIDER_DISCOVERY_PREWARM_TEST_ENV: &str =
    intent_services::PROVIDER_DISCOVERY_PREWARM_TEST_ENV;

/// Opt a fixture daemon back into post-bind startup provider discovery
/// prewarming. Survives a later [`hermetic_fixture_identity`] reset.
pub fn opt_into_provider_discovery_prewarm(cmd: &mut std::process::Command) {
    cmd.env(PROVIDER_DISCOVERY_PREWARM_TEST_ENV, "on");
}

/// The pinned-TLS WebSocket client stream type shared by the WSS e2e suites.
pub type TlsWs =
    tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

/// Bounded retry budget for WSS/TLS connection establishment (#553): up to 5
/// attempts with a short exponential backoff. Retries cover **connection
/// establishment only** — TCP connect, TLS handshake, WebSocket upgrade — and
/// trigger only on transient connect-phase I/O errors (reset / refused /
/// aborted / broken pipe / unexpected EOF), which the daemon's accept path can
/// produce when the machine is saturated by the parallel test suite. Genuine
/// failures (auth rejections, fingerprint mismatches, timeouts) stay fatal on
/// the first attempt, so a daemon that never accepts still fails the test
/// within a bounded time.
const CONNECT_ATTEMPTS: u32 = 5;
const CONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(100);

/// Per-phase budget for one connection attempt, scaled by
/// `INTENTD_TEST_TIMEOUT_MULTIPLIER` and capped like every shared budget.
fn connect_phase_timeout() -> Duration {
    intentd_test_support::test_timeout(Duration::from_secs(5))
}

/// One failed connection-establishment phase. `transient` marks the
/// load-induced I/O errors worth retrying; everything else is fatal.
pub struct ConnectAttemptError {
    phase: &'static str,
    message: String,
    transient: bool,
}

fn transient_connect_kind(kind: std::io::ErrorKind) -> bool {
    matches!(
        kind,
        std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::UnexpectedEof
    )
}

/// One TCP + TLS connection attempt, each phase bounded by
/// [`connect_phase_timeout`].
async fn try_tls_connect(
    port: u16,
    cfg: Arc<rustls::ClientConfig>,
) -> Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>, ConnectAttemptError> {
    let budget = connect_phase_timeout();
    let tcp = match tokio::time::timeout(
        budget,
        tokio::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)),
    )
    .await
    {
        Err(_) => {
            return Err(ConnectAttemptError {
                phase: "tcp connect",
                message: format!("timed out after {budget:?}"),
                transient: false,
            })
        }
        Ok(Err(e)) => {
            return Err(ConnectAttemptError {
                phase: "tcp connect",
                transient: transient_connect_kind(e.kind()),
                message: e.to_string(),
            })
        }
        Ok(Ok(tcp)) => tcp,
    };
    let name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    match tokio::time::timeout(
        budget,
        tokio_rustls::TlsConnector::from(cfg).connect(name, tcp),
    )
    .await
    {
        Err(_) => Err(ConnectAttemptError {
            phase: "tls connect",
            message: format!("timed out after {budget:?}"),
            transient: false,
        }),
        Ok(Err(e)) => Err(ConnectAttemptError {
            phase: "tls connect",
            transient: transient_connect_kind(e.kind()),
            message: e.to_string(),
        }),
        Ok(Ok(tls)) => Ok(tls),
    }
}

/// One full connection-establishment attempt: TCP + TLS + WebSocket upgrade.
pub async fn try_wss_connect(
    port: u16,
    cfg: Arc<rustls::ClientConfig>,
    url: &str,
) -> Result<TlsWs, ConnectAttemptError> {
    let tls = try_tls_connect(port, cfg).await?;
    let budget = connect_phase_timeout();
    match tokio::time::timeout(budget, tokio_tungstenite::client_async(url, tls)).await {
        Err(_) => Err(ConnectAttemptError {
            phase: "ws handshake",
            message: format!("timed out after {budget:?}"),
            transient: false,
        }),
        Ok(Err(e)) => Err(ConnectAttemptError {
            phase: "ws handshake",
            transient: matches!(
                &e,
                tokio_tungstenite::tungstenite::Error::Io(io) if transient_connect_kind(io.kind())
            ),
            message: e.to_string(),
        }),
        Ok(Ok((ws, _resp))) => Ok(ws),
    }
}

/// Open a pinned TLS stream to `127.0.0.1:port` (SNI `localhost`), retrying
/// transient connect-phase failures per the bounded policy above. Panics —
/// like the `expect`-based helpers it replaces — once the attempt budget is
/// exhausted or on any non-transient failure.
pub async fn tls_connect_with_retry(
    port: u16,
    cfg: Arc<rustls::ClientConfig>,
) -> tokio_rustls::client::TlsStream<tokio::net::TcpStream> {
    let mut backoff = CONNECT_INITIAL_BACKOFF;
    let mut attempt = 1;
    loop {
        match try_tls_connect(port, cfg.clone()).await {
            Ok(tls) => return tls,
            Err(e) if e.transient && attempt < CONNECT_ATTEMPTS => {
                eprintln!(
                    "tls connect attempt {attempt}/{CONNECT_ATTEMPTS} failed during {} ({}); \
                     retrying in {backoff:?}",
                    e.phase, e.message
                );
                tokio::time::sleep(backoff).await;
                backoff *= 2;
                attempt += 1;
            }
            Err(e) => panic!(
                "{} failed on attempt {attempt}/{CONNECT_ATTEMPTS}: {}",
                e.phase, e.message
            ),
        }
    }
}

/// Establish a pinned-TLS WebSocket connection to `url`, retrying transient
/// connect-phase failures (each retry redoes TCP + TLS + upgrade on a fresh
/// socket). Only connection establishment is retried — RPCs, event waits, and
/// assertions never pass through this helper. `url` must target the same
/// `port` the socket is opened against (`wss://localhost:{port}/…`).
pub async fn wss_connect_with_retry(port: u16, cfg: Arc<rustls::ClientConfig>, url: &str) -> TlsWs {
    assert!(
        url.starts_with(&format!("wss://localhost:{port}/")),
        "wss_connect_with_retry: url {url:?} does not target wss://localhost:{port}/"
    );
    let mut backoff = CONNECT_INITIAL_BACKOFF;
    let mut attempt = 1;
    loop {
        match try_wss_connect(port, cfg.clone(), url).await {
            Ok(ws) => return ws,
            Err(e) if e.transient && attempt < CONNECT_ATTEMPTS => {
                eprintln!(
                    "wss connect attempt {attempt}/{CONNECT_ATTEMPTS} failed during {} ({}); \
                     retrying in {backoff:?}",
                    e.phase, e.message
                );
                tokio::time::sleep(backoff).await;
                backoff *= 2;
                attempt += 1;
            }
            Err(e) => panic!(
                "{} failed on attempt {attempt}/{CONNECT_ATTEMPTS}: {}",
                e.phase, e.message
            ),
        }
    }
}

/// The process a [`DaemonGuard`] owns: an `intentd_test_support::GuardedChild`
/// on Unix — its own process group, killed with the group on drop and by a
/// watchdog when the test process itself dies (a nextest timeout runs no
/// `Drop`) — and a plain `Child` on Windows, which has no process groups.
#[cfg(unix)]
pub type DaemonChild = intentd_test_support::GuardedChild;
/// See the Unix definition; Windows has no process groups to guard.
#[cfg(not(unix))]
// raw-child: allow — GuardedChild is Unix-only; Windows has no process groups
pub type DaemonChild = std::process::Child;

/// Spawn `cmd` as a [`DaemonChild`] (see there for the platform split).
///
/// # Errors
///
/// Any error from spawning the command.
pub fn spawn_guarded(cmd: &mut std::process::Command) -> std::io::Result<DaemonChild> {
    #[cfg(unix)]
    {
        intentd_test_support::GuardedChild::spawn(cmd)
    }
    #[cfg(not(unix))]
    {
        cmd.spawn()
    }
}

/// RAII guard for a spawned `intentd serve` process.
///
/// Holds a [`DaemonChild`], so on Unix the daemon, its process group, and
/// every transitive descendant (including ACP providers started with
/// `process_group(0)`) are torn down when the guard drops, on panic, and — via
/// the `GuardedChild` watchdog — when the test process is killed (nextest
/// timeout) before any `Drop` runs. `Drop` prefers a graceful `SIGTERM` first
/// so the daemon can tear down its own providers cleanly, then falls back to
/// a full descendant-sweeping `SIGKILL`. Optionally removes the temp data
/// directory on drop.
pub struct DaemonGuard {
    child: DaemonChild,
    data_dir: Option<PathBuf>,
}

impl DaemonGuard {
    /// Create a new daemon guard that will kill the child process on drop.
    ///
    /// If `cleanup_data_dir` is true, the data directory will be removed on drop.
    pub fn new(child: DaemonChild, data_dir: PathBuf, cleanup_data_dir: bool) -> Self {
        Self {
            child,
            data_dir: if cleanup_data_dir {
                Some(data_dir)
            } else {
                None
            },
        }
    }

    /// Create a daemon guard that only kills the process (no data dir cleanup).
    pub fn process_only(child: DaemonChild) -> Self {
        Self {
            child,
            data_dir: None,
        }
    }

    /// Return the underlying daemon process ID.
    pub fn child_id(&self) -> u32 {
        self.child.id()
    }

    /// Get a mutable reference to the child process.
    ///
    /// Useful for `try_wait()` or signalling. To stop the daemon, call
    /// [`DaemonGuard::kill_tree`] rather than `kill()` + `wait()`: reaping the
    /// leader first leaves nothing for the group sweep to name.
    pub fn child_mut(&mut self) -> &mut DaemonChild {
        &mut self.child
    }

    /// Force-kill the daemon (its whole process group on Unix) and reap it,
    /// e.g. to simulate a crash before restarting on the same data dir.
    ///
    /// # Errors
    ///
    /// Any error from waiting on the child.
    pub fn kill_tree(&mut self) -> std::io::Result<std::process::ExitStatus> {
        #[cfg(unix)]
        {
            self.child.kill_tree()
        }
        #[cfg(not(unix))]
        {
            let _ = self.child.kill();
            self.child.wait()
        }
    }

    /// Disable data directory cleanup on drop.
    ///
    /// Useful when the test wants to inspect the data directory after the daemon stops.
    pub fn keep_data_dir(mut self) -> Self {
        self.data_dir = None;
        self
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        // Ask the daemon to shut down gracefully first so it tears down its
        // own providers cleanly, then freeze-and-sweep any leftover group
        // members or foreign-group descendants before removing its data dir.
        #[cfg(unix)]
        let _ = self.child.terminate(test_timeout(Duration::from_secs(3)));
        #[cfg(not(unix))]
        let _ = self.kill_tree();

        // Clean up data directory if requested.
        if let Some(ref dir) = self.data_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// Stable identity projection of an `agent.getConversation` page for
/// cross-time equality assertions ("no wake was delivered between these two
/// reads"): one entry per `messages[]` row keeping exactly the persisted
/// fields that identify a delivered message — `id`, `seq`, `role`,
/// `contentBlocks`, `timestamp` — and dropping every field the daemon
/// attaches at read time. In particular `author` is excluded: it is resolved
/// from the principal store on every read, and the daemon refreshes the
/// primary principal's GitHub profile asynchronously, so two reads of an
/// unchanged transcript can differ only in `author` (`login` /
/// `displayName` / `avatarUrl` null → hydrated) — comparing the raw payload
/// registered that hydration as a delivered wake (intent-hq/intent#5603).
/// Page-level fields (`turnInFlight`, `lastStreamActivityAt`, cursors) are
/// likewise outside the fingerprint. A genuinely new or edited message still
/// changes it. Compare with `==`; on mismatch print [`fingerprint_diff`].
pub fn conversation_fingerprint(convo: &serde_json::Value) -> Vec<serde_json::Value> {
    convo["messages"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    serde_json::json!({
                        "id": row["id"],
                        "seq": row["seq"],
                        "role": row["role"],
                        "contentBlocks": row["contentBlocks"],
                        "timestamp": row["timestamp"],
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Row-by-row description of how two [`conversation_fingerprint`]s differ
/// (changed / added / removed rows by index, each with its projected row),
/// for assertion messages; empty when the fingerprints are equal.
#[track_caller]
pub fn fingerprint_diff(before: &[serde_json::Value], after: &[serde_json::Value]) -> String {
    let mut out = String::new();
    for i in 0..before.len().max(after.len()) {
        match (before.get(i), after.get(i)) {
            (Some(b), Some(a)) if b == a => {}
            (Some(b), Some(a)) => {
                let _ = writeln!(out, "row {i} changed:\n  before: {b}\n  after:  {a}");
            }
            (Some(b), None) => {
                let _ = writeln!(out, "row {i} removed: {b}");
            }
            (None, Some(a)) => {
                let _ = writeln!(out, "row {i} added: {a}");
            }
            (None, None) => unreachable!("index bounded by the longer fingerprint"),
        }
    }
    out
}

/// Whether the `workspace_api` description names `path` (`"agent.retire"`):
/// as a signature line (`ws.agent.retire(`) or, on harness 3.10's compact
/// reference, in its namespace's capability-map line (`ws.agent.{…, retire}`).
pub fn lists_method(desc: &str, path: &str) -> bool {
    let (ns, name) = path.rsplit_once('.').expect("namespace.method");
    if desc.contains(&format!("ws.{path}(")) {
        return true;
    }
    let prefix = format!("ws.{ns}.{{");
    desc.lines().any(|line| {
        line.trim_start()
            .strip_prefix(&prefix)
            .and_then(|rest| rest.split_once('}'))
            .is_some_and(|(methods, _)| methods.split(", ").any(|m| m == name))
    })
}

#[cfg(test)]
mod exact_test_name_tests {
    use super::exact_test_name;

    #[test]
    fn standalone_target_root_keeps_the_bare_name() {
        assert_eq!(exact_test_name("e2e_x", "probe"), "probe");
    }

    #[test]
    fn suite_module_and_nested_modules_are_prefixed_below_the_root() {
        assert_eq!(exact_test_name("suite_e2e::e2e_x", "probe"), "e2e_x::probe");
        assert_eq!(
            exact_test_name("suite_e2e::e2e_x::inner", "probe"),
            "e2e_x::inner::probe"
        );
        assert_eq!(exact_test_name("e2e_x::inner", "probe"), "inner::probe");
    }

    /// The name this module computes for itself is the one libtest lists, so
    /// `--exact` re-execs of it select exactly this test.
    #[test]
    fn computed_name_matches_the_running_test() {
        let name = exact_test_name(module_path!(), "computed_name_matches_the_running_test");
        assert_eq!(std::thread::current().name(), Some(name.as_str()));
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};

    #[test]
    fn test_timeout_never_reaches_the_nextest_kill() {
        // Duration::MAX saturates at any multiplier, so only the cap bounds it.
        assert_eq!(
            test_timeout(Duration::MAX),
            intentd_test_support::STEP_CEILING
        );
        assert!(intentd_test_support::STEP_CEILING < intentd_test_support::NEXTEST_KILL);
    }

    #[test]
    fn guard_kills_process_on_drop() {
        // Spawn a sleep process. Detach all three stdio streams so the child
        // never inherits nextest's stdout/stderr capture pipes — an inherited
        // pipe is what nextest's leak detector keys on (intent-hq/intent#4284).
        let child = spawn_guarded(
            Command::new("sleep")
                .arg("3600")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null()),
        )
        .expect("spawn sleep");
        let pid = child.id();

        {
            let _guard = DaemonGuard::process_only(child);
            // Guard goes out of scope here
        }

        // Process should be dead. Probe with signal 0 in-process instead of
        // spawning an external `kill -0`, which would inherit the same pipes.
        let probe = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid.cast_signed()), None);

        assert!(
            probe.is_err(),
            "process should be dead after guard drop (kill(pid, 0) returned {probe:?})"
        );
    }

    /// Run `f` on a fresh thread so the retention registry / suppression
    /// flag see a thread that owns nothing but what `f` creates.
    fn on_fresh_thread<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        std::thread::spawn(f).join().expect("test thread")
    }

    fn caught_panic() {
        let _ = std::panic::catch_unwind(|| panic!("intentional: exercise retention hook"));
    }

    // Hold a unique parent until every original/retained-path assertion is done.
    // A panic frees the original child name, so another test can reuse it while
    // the failed-* sibling still belongs to the earlier test. The parent is
    // registered on the assertion thread to retain diagnostics on a real failure.
    fn with_retention_test_root(base: &Path, f: impl FnOnce(PathBuf)) {
        let root = test_tempdir_in(base.to_str().expect("UTF-8 temp root"), "itd-retain-case-");
        f(root.path().to_path_buf());
    }

    #[test]
    fn retention_checks_isolate_reused_names() {
        // Force the same candidate name, without depending on random collisions.
        fn fixed_tempdir(base: &Path) -> tempfile::TempDir {
            let mut dir = tempfile::Builder::new()
                .prefix("itd-retain-reused")
                .rand_bytes(0)
                .tempdir_in(base)
                .expect("create fixed-name test dir");
            if keep_tmp_requested() {
                dir.disable_cleanup(true);
            }
            register_for_failure_retention(dir.path());
            dir
        }

        let namespace = test_tempdir("itd-retain-reuse-");
        with_retention_test_root(namespace.path(), |failing_root| {
            with_retention_test_root(namespace.path(), |passing_root| {
                let (ready_tx, ready_rx) = std::sync::mpsc::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel();
                let failing = std::thread::spawn(move || {
                    let dir = fixed_tempdir(&failing_root);
                    let original = dir.path().to_path_buf();
                    let retained = retained_path_for(&original);
                    let owner = format!(
                        "pid={} tid={:?}",
                        std::process::id(),
                        std::thread::current().id()
                    );
                    std::fs::write(dir.path().join("daemon.log"), &owner).expect("write owner");
                    caught_panic();
                    ready_tx.send((original, retained, owner)).expect("ready");
                    release_rx
                        .recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
                        .expect("release");
                });
                let (failed_original, failed_retained, failed_owner) = ready_rx
                    .recv_timeout(intentd_test_support::test_timeout(Duration::from_secs(5)))
                    .expect("retained");
                // KEEP_TMP intentionally leaves the original occupied, so name
                // reuse only applies to the ordinary rename-on-panic policy.
                if keep_tmp_requested() {
                    release_tx.send(()).expect("release");
                    failing.join().expect("failing owner finished");
                    assert_eq!(
                        std::fs::read_to_string(failed_original.join("daemon.log")).unwrap(),
                        failed_owner
                    );
                    std::fs::remove_dir_all(failed_original).expect("clean up kept dir");
                    return;
                }
                let (original, retained, passing_owner, retained_exists) =
                    on_fresh_thread(move || {
                        let dir = fixed_tempdir(&passing_root);
                        let original = dir.path().to_path_buf();
                        let retained = retained_path_for(&original);
                        let owner = std::thread::current().id();
                        drop(dir);
                        let exists = retained.exists();
                        (original, retained, owner, exists)
                    });
                release_tx.send(()).expect("release");
                failing.join().expect("failing owner finished");
                let diagnostics = std::fs::read_to_string(failed_retained.join("daemon.log"))
                    .expect("retained diagnostics");
                assert_eq!(
                    diagnostics, failed_owner,
                    "failed diagnostics are preserved"
                );
                assert_eq!(original.file_name(), failed_original.file_name());
                assert!(
                    !original.exists(),
                    "passing owner removed {}",
                    original.display()
                );
                assert!(
                    !retained_exists,
                    "no failed-* sibling for passing pid={} tid={passing_owner:?}: original={} retained={}; failed owner {failed_owner}: original={} retained={}",
                    std::process::id(), original.display(), retained.display(),
                    failed_original.display(), failed_retained.display()
                );
            });
        });
    }

    #[test]
    fn tempdir_is_retained_when_creating_thread_panics() {
        with_retention_test_root(&std::env::temp_dir(), |base| {
            let (original, retained) = on_fresh_thread(move || {
                let dir = test_tempdir_in(base.to_str().expect("UTF-8 temp root"), "itd-retain-");
                std::fs::write(dir.path().join("daemon.log"), "line\n".repeat(3))
                    .expect("write log");
                let original = dir.path().to_path_buf();
                let retained = retained_path_for(&original);
                assert_eq!(
                    retained.file_name().unwrap().to_string_lossy(),
                    format!("failed-{}", original.file_name().unwrap().to_string_lossy())
                );
                caught_panic();
                (original, retained)
            });
            if keep_tmp_requested() {
                assert!(original.is_dir(), "KEEP_TMP keeps the dir in place");
                let _ = std::fs::remove_dir_all(&original);
                return;
            }
            assert!(!original.exists(), "original swept after retention");
            assert!(
                retained.is_dir(),
                "retained dir exists at {}",
                retained.display()
            );
            assert!(
                retained.join("daemon.log").is_file(),
                "daemon.log travelled with the dir"
            );
            std::fs::remove_dir_all(&retained).expect("clean up retained dir");
        });
    }

    #[test]
    fn tempdir_is_not_retained_on_success() {
        with_retention_test_root(&std::env::temp_dir(), |base| {
            let (original, retained, owner) = on_fresh_thread(move || {
                let dir = test_tempdir_in(base.to_str().expect("UTF-8 temp root"), "itd-retain-");
                let original = dir.path().to_path_buf();
                (
                    original.clone(),
                    retained_path_for(&original),
                    std::thread::current().id(),
                )
            });
            if keep_tmp_requested() {
                let _ = std::fs::remove_dir_all(&original);
            } else {
                assert!(
                    !original.exists(),
                    "passing thread {owner:?} sweeps {} (pid={})",
                    original.display(),
                    std::process::id()
                );
            }
            assert!(
                !retained.exists(),
                "no failed-* sibling without a panic: pid={} tid={owner:?} original={} retained={}",
                std::process::id(),
                original.display(),
                retained.display()
            );
        });
    }

    #[test]
    fn retained_dir_report_carries_bounded_log_tail() {
        let dir = test_tempdir("itd-retain-");
        let total = RETAINED_LOG_TAIL_LINES + 50;
        let log = (1..=total).fold(String::new(), |mut s, i| {
            let _ = writeln!(s, "line {i}");
            s
        });
        std::fs::write(dir.path().join("daemon.log"), log).expect("write log");
        let original = Path::new("/tmp/itd-original"); // tmp-hygiene: allow — path arithmetic only, never touched

        let report = retained_dir_report("some_test", original, dir.path());
        assert!(report.contains("(test `some_test`)"), "{report}");
        assert!(
            report.contains(&format!("retained: {}\n", dir.path().display())),
            "{report}"
        );
        assert!(report.contains("original: /tmp/itd-original\n"), "{report}");
        assert!(
            report.contains(&format!(
                "--- daemon log tail ({}, 50 earlier lines omitted) ---\n",
                dir.path().join("daemon.log").display()
            )),
            "{report}"
        );
        let emitted: Vec<&str> = report.lines().filter(|l| l.starts_with("line ")).collect();
        assert_eq!(emitted.len(), RETAINED_LOG_TAIL_LINES, "{report}");
        assert_eq!(emitted.first().copied(), Some("line 51"));
        assert_eq!(
            emitted.last().copied(),
            Some(format!("line {total}").as_str())
        );

        std::fs::remove_file(dir.path().join("daemon.log")).expect("remove log");
        let report = retained_dir_report("some_test", original, dir.path());
        assert!(
            report.ends_with("(no daemon.log in retained dir)\n"),
            "{report}"
        );
    }

    #[test]
    fn suppressed_caught_panic_preserves_successful_drop_policy() {
        with_retention_test_root(&std::env::temp_dir(), |base| {
            let (original, retained) = on_fresh_thread(move || {
                let dir = test_tempdir_in(base.to_str().expect("UTF-8 temp root"), "itd-retain-");
                let original = dir.path().to_path_buf();
                std::fs::write(original.join("daemon.log"), "successful-owner-evidence")
                    .expect("write owned evidence");
                {
                    let _suppress = suppress_failure_retention();
                    caught_panic();
                }
                assert!(original.is_dir(), "caught panic leaves original untouched");
                let retained = retained_path_for(&original);
                assert!(!retained.exists(), "suppression must not rename the dir");
                drop(dir);
                (original, retained)
            });
            assert!(
                !retained.exists(),
                "successful drop does not retain a failure"
            );
            if keep_tmp_requested() {
                assert!(original.is_dir(), "KEEP_TMP keeps successful dirs too");
                assert_eq!(
                    std::fs::read_to_string(original.join("daemon.log")).unwrap(),
                    "successful-owner-evidence"
                );
                std::fs::remove_dir_all(&original).expect("clean up owned kept dir");
            }
            assert!(!original.exists(), "owned original removed after teardown");
        });
    }

    #[test]
    fn suppressed_thread_keeps_normal_cleanup_on_caught_panic() {
        with_retention_test_root(&std::env::temp_dir(), |base| {
            let (original, retained) = on_fresh_thread(move || {
                let dir = test_tempdir_in(base.to_str().expect("UTF-8 temp root"), "itd-retain-");
                std::fs::write(dir.path().join("daemon.log"), "suppression-owner-evidence")
                    .expect("write owned evidence");
                let original = dir.path().to_path_buf();
                {
                    let _suppress = suppress_failure_retention();
                    caught_panic();
                }
                assert!(original.is_dir(), "suppressed: dir untouched by the hook");
                caught_panic();
                if keep_tmp_requested() {
                    assert!(original.is_dir(), "KEEP_TMP keeps the dir in place");
                    assert!(
                        !retained_path_for(&original).exists(),
                        "KEEP_TMP does not rename the dir after suppression"
                    );
                } else {
                    assert!(
                        !original.exists(),
                        "retention is back once the guard is dropped"
                    );
                }
                (original.clone(), retained_path_for(&original))
            });
            if keep_tmp_requested() {
                assert!(original.is_dir(), "KEEP_TMP preserves the owned original");
                assert!(!retained.exists(), "KEEP_TMP must not also rename the dir");
                assert_eq!(
                    std::fs::read_to_string(original.join("daemon.log")).unwrap(),
                    "suppression-owner-evidence"
                );
                std::fs::remove_dir_all(&original).expect("clean up owned kept dir");
                assert!(!original.exists(), "explicit owned teardown completed");
                return;
            }
            assert!(retained.is_dir(), "renamed by the post-guard panic");
            assert_eq!(
                std::fs::read_to_string(retained.join("daemon.log")).unwrap(),
                "suppression-owner-evidence"
            );
            std::fs::remove_dir_all(&retained).expect("clean up retained dir");
            assert!(!retained.exists(), "explicit owned teardown completed");
        });
    }

    #[test]
    fn real_failure_inside_suppression_window_still_retains() {
        with_retention_test_root(&std::env::temp_dir(), |base| {
            let (tx, rx) = std::sync::mpsc::channel();
            let outcome = std::thread::spawn(move || {
                let dir = test_tempdir_in(base.to_str().expect("UTF-8 temp root"), "itd-retain-");
                std::fs::write(dir.path().join("daemon.log"), "suppression-owner-evidence")
                    .expect("write owned evidence");
                let original = dir.path().to_path_buf();
                tx.send((original.clone(), retained_path_for(&original)))
                    .expect("send paths");
                let _suppress = suppress_failure_retention();
                caught_panic();
                assert!(original.is_dir(), "caught panic under the guard: untouched");
                panic!("intentional: uncaught failure while suppressed");
            })
            .join();
            assert!(outcome.is_err(), "thread must have failed");
            let (original, retained) = rx.recv().expect("paths");
            if keep_tmp_requested() {
                assert!(original.is_dir(), "KEEP_TMP preserves the owned original");
                assert!(!retained.exists(), "KEEP_TMP must not also rename the dir");
                assert_eq!(
                    std::fs::read_to_string(original.join("daemon.log")).unwrap(),
                    "suppression-owner-evidence"
                );
                std::fs::remove_dir_all(&original).expect("clean up owned kept dir");
                assert!(!original.exists(), "explicit owned teardown completed");
                return;
            }
            assert!(!original.exists(), "original swept after retention");
            assert!(
                retained.is_dir(),
                "guard dropped during unwinding retained {}",
                retained.display()
            );
            assert_eq!(
                std::fs::read_to_string(retained.join("daemon.log")).unwrap(),
                "suppression-owner-evidence"
            );
            std::fs::remove_dir_all(&retained).expect("clean up retained dir");
            assert!(!retained.exists(), "explicit owned teardown completed");
        });
    }

    #[test]
    fn sibling_thread_panic_does_not_retain_my_dir() {
        with_retention_test_root(&std::env::temp_dir(), |base| {
            let (original, retained) = on_fresh_thread(move || {
                let dir = test_tempdir_in(base.to_str().expect("UTF-8 temp root"), "itd-retain-");
                let original = dir.path().to_path_buf();
                on_fresh_thread(caught_panic);
                assert!(
                    original.is_dir(),
                    "another thread's panic leaves my dir alone"
                );
                (original.clone(), retained_path_for(&original))
            });
            if keep_tmp_requested() {
                let _ = std::fs::remove_dir_all(&original);
            }
            assert!(
                !retained.exists(),
                "retention is scoped to the panicking thread"
            );
        });
    }

    /// A synthetic `agent.getConversation` page whose `user` row carries the
    /// given `author`; the assistant row has none (as served).
    fn conversation_page(author: &serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "agentId": "agent-1",
            "messages": [
                {
                    "id": "user-msg-1",
                    "agentId": "agent-1",
                    "seq": 1,
                    "role": "user",
                    "contentBlocks": [{ "id": "user-msg-1:0", "type": "text", "text": "hello" }],
                    "author": author,
                    "timestamp": "2026-09-22T00:00:00Z",
                },
                {
                    "id": "asst-msg-1",
                    "agentId": "agent-1",
                    "seq": 2,
                    "role": "assistant",
                    "contentBlocks": [{ "id": "blk-1", "type": "text", "text": "hi" }],
                    "timestamp": "2026-09-22T00:00:01Z",
                },
            ],
            "truncated": false,
            "totalMessages": 2,
            "nextToken": null,
            "turnInFlight": false,
            "lastStreamActivityAt": null,
        })
    }

    #[test]
    fn conversation_fingerprint_ignores_author_hydration() {
        let before = conversation_page(&serde_json::json!({
            "principalId": "prin-1",
            "login": null,
            "displayName": null,
            "avatarUrl": null,
        }));
        let after = conversation_page(&serde_json::json!({
            "principalId": "prin-1",
            "login": "octocat",
            "displayName": "The Octocat",
            "avatarUrl": "https://avatars.example/octocat",
        }));
        assert_ne!(before, after, "the raw payloads differ in author");
        let (fp_before, fp_after) = (
            conversation_fingerprint(&before),
            conversation_fingerprint(&after),
        );
        assert_eq!(
            fp_before,
            fp_after,
            "author hydration must not change the fingerprint:\n{}",
            fingerprint_diff(&fp_before, &fp_after)
        );
        assert!(fingerprint_diff(&fp_before, &fp_after).is_empty());
        assert!(
            fp_before
                .iter()
                .all(|row| row.get("author").is_none() && row.get("agentId").is_none()),
            "fingerprint rows carry only identity fields: {fp_before:?}"
        );
    }

    #[test]
    fn conversation_fingerprint_detects_appended_message() {
        let before = conversation_page(&serde_json::Value::Null);
        let mut after = before.clone();
        after["messages"]
            .as_array_mut()
            .expect("messages")
            .push(serde_json::json!({
                "id": "user-msg-2",
                "agentId": "agent-1",
                "seq": 3,
                "role": "user",
                "contentBlocks": [{ "id": "user-msg-2:0", "type": "text", "text": "wake" }],
                "timestamp": "2026-09-22T00:00:02Z",
            }));
        after["totalMessages"] = serde_json::json!(3);
        let (fp_before, fp_after) = (
            conversation_fingerprint(&before),
            conversation_fingerprint(&after),
        );
        assert_ne!(
            fp_before, fp_after,
            "an appended row must change the fingerprint"
        );
        let diff = fingerprint_diff(&fp_before, &fp_after);
        assert!(
            diff.starts_with("row 2 added: ") && diff.contains("user-msg-2"),
            "diff names the appended row: {diff}"
        );
    }

    #[test]
    fn conversation_fingerprint_detects_changed_content_blocks() {
        let before = conversation_page(&serde_json::Value::Null);
        let mut after = before.clone();
        after["messages"][1]["contentBlocks"] =
            serde_json::json!([{ "id": "blk-1", "type": "text", "text": "edited" }]);
        let (fp_before, fp_after) = (
            conversation_fingerprint(&before),
            conversation_fingerprint(&after),
        );
        assert_ne!(
            fp_before, fp_after,
            "changed contentBlocks under the same ids must change the fingerprint"
        );
        let diff = fingerprint_diff(&fp_before, &fp_after);
        assert!(
            diff.starts_with("row 1 changed:") && diff.contains("edited"),
            "diff names the changed row: {diff}"
        );
        assert!(
            !diff.contains("row 0"),
            "unchanged rows are not listed: {diff}"
        );
    }
}
