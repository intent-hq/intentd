//! Streaming / interactive process exec for `host.execStream` (PROTOCOL §5.14).
//!
//! `host.exec` is one-shot and buffers stdio; a streaming FE surface (e.g.
//! `augment-cli`'s newline-delimited JSON chat) needs live `stdout` / `stderr`
//! chunks plus a `stdin` channel that neither `host.exec` nor the PTY-mangling
//! `terminal.*` nor the workspace-scoped `script.*` fit. This module mirrors
//! `git.clone`'s streaming shape (`{ requestId }` up front + `host:exec:*` bus
//! frames + terminal `host:exec:exit`, §5.6 / §6.5) while reusing every
//! `host_exec` guarantee: argv-only (no shell), workspace-containment on `cwd`,
//! process-group leader + `kill_on_drop`, PATH enrichment, and secret-safety
//! (env values never logged or streamed — only `stdout`/`stderr`/exit metadata
//! cross the wire).

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use base64::Engine as _;
use intent_core::events::{HOST_EXEC_EXIT, HOST_EXEC_STDERR, HOST_EXEC_STDOUT};
use intent_core::{now_iso, WorkspaceApi, WorkspaceId};
use intent_store::NewEvent;
use serde_json::{json, Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::events::EventBus;
use crate::host_exec::{
    self, build_command, HostExecArgs, HostExecError, HostExecErrorKind, INVALID_PARAMS,
};
use crate::system_actor;

/// Grace period between SIGTERM and SIGKILL when reaping a cancelled / timed-out
/// stream, mirroring [`host_exec`]'s constant so both surfaces settle helper
/// subprocesses the same way.
#[cfg(unix)]
const TERM_GRACE: Duration = Duration::from_millis(500);

/// Chunk size for reads off the child's stdout/stderr pipes. Small enough that
/// interactive output surfaces promptly; large enough that a chatty child does
/// not saturate the bus with tiny frames.
const READ_BUF_SIZE: usize = 4096;

/// Capacity of the per-stream stdin mpsc. Small: a follow-up `write` blocks in
/// the caller only if the child is slow to drain — this backpressure is what we
/// want.
const STDIN_QUEUE_CAP: usize = 32;

/// The `-32602` message prefix of an `eof` write to a stream on the
/// workspace's home.
pub const HOME_EXEC_EOF_UNSUPPORTED: &str = "home-exec-eof-unsupported";

/// How long a home stream that was cancelled or timed out waits for its
/// machine to report the process's end before it ends here anyway.
const HOME_KILL_WAIT: Duration = Duration::from_secs(30);

/// [`HOME_KILL_WAIT`] at shutdown, which must not wait on a machine that
/// is away.
const HOME_KILL_WAIT_AT_SHUTDOWN: Duration = Duration::from_millis(500);

fn kill_wait() -> Duration {
    if registry().inner.lock().expect("registry poisoned").closed {
        HOME_KILL_WAIT_AT_SHUTDOWN
    } else {
        HOME_KILL_WAIT
    }
}

/// Parsed `host.execStream` params: the shared exec fields (validated by
/// [`host_exec::parse_args`]) plus the streaming-only `requestId` / initial
/// `stdin` payload.
#[derive(Debug)]
pub struct HostExecStreamArgs {
    /// Shared exec fields (command, args, cwd, env, `timeout_ms`, `workspace_id`).
    pub common: HostExecArgs,
    /// Caller-supplied correlation id; a fresh `hexec-<uuid>` is minted when
    /// absent so the response always carries a `requestId` echoable back on
    /// follow-up `host.execStream.write` / `host.execStream.cancel`.
    pub request_id: Option<String>,
    /// Optional initial stdin payload, written to the child before the reader
    /// tasks start. Encoded either as a plain UTF-8 string (`stdin: "hi\n"`) or
    /// as a base64 blob under `stdinBase64` for binary payloads.
    pub stdin: Option<Vec<u8>>,
}

/// Parse a JSON-RPC params object into [`HostExecStreamArgs`]. Layers the
/// streaming-only fields on top of [`host_exec::parse_args`] so validation is
/// identical to the one-shot surface.
///
/// # Errors
///
/// Returns an invalid-params `HostExecError` when parameters are missing or malformed (e.g. both `stdin` and `stdinBase64` are set).
pub fn parse_args(params: &Map<String, Value>) -> Result<HostExecStreamArgs, HostExecError> {
    let common = host_exec::parse_args(params)?;
    let request_id = params
        .get("requestId")
        .and_then(Value::as_str)
        .map(str::to_string)
        .filter(|s| !s.is_empty());
    let stdin = match (params.get("stdin"), params.get("stdinBase64")) {
        (None | Some(Value::Null), None | Some(Value::Null)) => None,
        (Some(text), None | Some(Value::Null)) => match text {
            Value::String(s) => Some(s.as_bytes().to_vec()),
            _ => {
                return Err(HostExecError {
                    data: None,
                    code: INVALID_PARAMS,
                    message: "Invalid parameter: stdin must be a string".to_string(),
                    kind: HostExecErrorKind::Failure,
                });
            }
        },
        (None | Some(Value::Null), Some(b64)) => match b64 {
            Value::String(s) => Some(decode_base64_field(s, "stdinBase64")?),
            _ => {
                return Err(HostExecError {
                    data: None,
                    code: INVALID_PARAMS,
                    message: "Invalid parameter: stdinBase64 must be a string".to_string(),
                    kind: HostExecErrorKind::Failure,
                });
            }
        },
        (Some(_), Some(_)) => {
            return Err(HostExecError {
                data: None,
                code: INVALID_PARAMS,
                message: "Invalid parameter: pass either stdin or stdinBase64, not both"
                    .to_string(),
                kind: HostExecErrorKind::Failure,
            });
        }
    };
    Ok(HostExecStreamArgs {
        common,
        request_id,
        stdin,
    })
}

/// Decode a base64 field or return a `-32602` with the field name. Uses the
/// same STANDARD alphabet as `terminal:data.chunk` so payloads round-trip.
fn decode_base64_field(s: &str, field: &str) -> Result<Vec<u8>, HostExecError> {
    base64::engine::general_purpose::STANDARD
        .decode(s.as_bytes())
        .map_err(|_| HostExecError {
            data: None,
            code: INVALID_PARAMS,
            message: format!("Invalid parameter: {field} is not valid base64"),
            kind: HostExecErrorKind::Failure,
        })
}

/// Per-stream handle held by [`HostExecStreamRegistry`]. The cancel token is
/// polled by the wait task so `host.execStream.cancel` reaps the whole
/// process group.
struct StreamHandle {
    stdin: StreamStdin,
    cancel_token: Arc<AtomicBool>,
}

/// Where a stream's stdin goes.
#[derive(Clone)]
enum StreamStdin {
    /// A local child: the forwarder task drains this sender into its pipe.
    Local(mpsc::Sender<StdinMsg>),
    /// A process on the workspace's home: each write goes to its machine
    /// at once (so a write while the machine is away fails as itself, and
    /// later ones still go), and its stdin cannot be closed.
    Home(Arc<dyn crate::feature_api::feature_ports::HomeExecControl>),
}

/// Stdin control channel messages. `Data` is written verbatim to the child;
/// `Close` drops the child's stdin end so a `cat` / `augment-cli` reading to EOF
/// finishes cleanly.
enum StdinMsg {
    Data(Vec<u8>),
    Close,
}

#[derive(Default)]
struct RegistryState {
    streams: HashMap<String, StreamHandle>,
    closed: bool,
}

/// Process-wide registry of live [`host.execStream`] jobs, keyed by
/// `requestId`. Cheap to clone (shares the inner map). Held in a global
/// [`OnceLock`] so the transport fast-path can drive `write` / `cancel`
/// without threading state through every layer.
#[derive(Clone, Default)]
pub struct HostExecStreamRegistry {
    inner: Arc<Mutex<RegistryState>>,
    terminal_tasks: Arc<tokio::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl HostExecStreamRegistry {
    /// Empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Fence late starts and signal existing streams before draining RPCs.
    /// Blocked stdin senders then wake as their child is reaped.
    ///
    /// # Panics
    /// Panics if the registry mutex is poisoned.
    pub fn begin_shutdown(&self) {
        let mut state = self.inner.lock().expect("registry poisoned");
        state.closed = true;
        for handle in state.streams.values() {
            handle.cancel_token.store(true, Ordering::SeqCst);
        }
    }

    /// Cancel all streams and join their durable terminal publications. Call
    /// [`Self::begin_shutdown`] before draining requests that may await stdin.
    ///
    /// # Errors
    /// Returns an error if a terminal writer panicked or was cancelled.
    ///
    /// # Panics
    /// Panics if the registry mutex is poisoned.
    pub async fn shutdown(&self) -> Result<(), HostExecError> {
        self.begin_shutdown();
        let mut tasks = self.terminal_tasks.lock().await;
        while let Some(task) = tasks.last_mut() {
            let result = task.await;
            tasks.pop();
            result.map_err(|error| HostExecError {
                data: None,
                code: -32603,
                message: format!("host.execStream terminal writer failed: {error}"),
                kind: HostExecErrorKind::Failure,
            })?;
        }
        Ok(())
    }

    /// Number of live streams (test/diagnostics use).
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().expect("registry poisoned").streams.len()
    }

    /// Whether the registry has no live streams.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn remove(&self, request_id: &str) {
        self.inner
            .lock()
            .expect("registry poisoned")
            .streams
            .remove(request_id);
    }

    /// Send a stdin chunk to the running stream. `eof=true` closes the child's
    /// stdin after the (possibly empty) payload so a reader-to-EOF exits.
    /// Returns `Err(-32603)` for an unknown / already-finished `requestId` so
    /// the wire surface can surface a clear "no such stream" error.
    ///
    /// # Errors
    ///
    /// Returns a `HostExecError` when the stream is unknown, its stdin is not writable, or the stream has already closed.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    pub async fn write(
        &self,
        request_id: &str,
        data: Option<Vec<u8>>,
        eof: bool,
    ) -> Result<(), HostExecError> {
        let sender = {
            let map = self.inner.lock().expect("registry poisoned");
            if map.closed {
                return Err(HostExecError {
                    data: None,
                    code: -32603,
                    message: "daemon is shutting down".into(),
                    kind: HostExecErrorKind::ShuttingDown,
                });
            }
            map.streams.get(request_id).map(|h| h.stdin.clone())
        };
        let sender = match sender.ok_or_else(|| HostExecError {
            data: None,
            code: -32603,
            message: format!("unknown host.execStream requestId: {request_id}"),
            kind: HostExecErrorKind::Failure,
        })? {
            StreamStdin::Local(sender) => sender,
            StreamStdin::Home(control) => return write_home(&control, data, eof),
        };
        if let Some(bytes) = data {
            if !bytes.is_empty() {
                let send = sender.send(StdinMsg::Data(bytes));
                #[cfg(debug_assertions)]
                let send = {
                    let mut send = Box::pin(send);
                    let mut reported = false;
                    std::future::poll_fn(move |cx| {
                        let result = std::future::Future::poll(send.as_mut(), cx);
                        if result.is_pending()
                            && !reported
                            && std::env::var_os("INTENTD_TEST_EXEC_STREAM_WRITE_PENDING").is_some()
                        {
                            reported = true;
                            tracing::info!(request_id, "host.execStream stdin send pending");
                        }
                        result
                    })
                };
                send.await.map_err(|_| HostExecError {
                    data: None,
                    code: -32603,
                    message: format!("host.execStream {request_id} stdin closed"),
                    kind: HostExecErrorKind::Failure,
                })?;
            }
        }
        if eof {
            let send = sender.send(StdinMsg::Close);
            #[cfg(debug_assertions)]
            let send = {
                let mut send = Box::pin(send);
                let mut reported = false;
                std::future::poll_fn(move |cx| {
                    let result = std::future::Future::poll(send.as_mut(), cx);
                    if result.is_pending()
                        && !reported
                        && std::env::var_os("INTENTD_TEST_EXEC_STREAM_WRITE_PENDING").is_some()
                    {
                        reported = true;
                        tracing::info!(request_id, "host.execStream stdin EOF send pending");
                    }
                    result
                })
            };
            let _ = send.await;
        }
        Ok(())
    }

    /// Signal cancellation. Returns `true` when a live stream was flipped,
    /// `false` for an unknown / already-finished id (still surfaces `ok:true`
    /// on the wire so the surface is idempotent).
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned (a prior panic while holding the lock).
    #[must_use]
    pub fn cancel(&self, request_id: &str) -> bool {
        let map = self.inner.lock().expect("registry poisoned");
        match map.streams.get(request_id) {
            Some(handle) => {
                handle.cancel_token.store(true, Ordering::SeqCst);
                // Drop the stdin sender's clone on the caller side; the
                // forwarder task's copy still lives so the wait path can close
                // stdin during reap.
                true
            }
            None => false,
        }
    }
}

/// Process-wide singleton so the transport fast-path can reach the same
/// registry the spawn path populated.
static REGISTRY: OnceLock<HostExecStreamRegistry> = OnceLock::new();

/// Borrow the process-wide registry (lazy-initialized).
pub fn registry() -> &'static HostExecStreamRegistry {
    REGISTRY.get_or_init(HostExecStreamRegistry::new)
}

/// Mint a fresh `requestId` for streams that omit one.
#[must_use]
pub fn mint_request_id() -> String {
    format!("hexec-{}", uuid::Uuid::new_v4())
}

/// Validate + spawn a streaming exec: returns the `requestId` once the child is
/// live and the reader/stdin/wait tasks are running. Errors from validation or
/// spawn are returned to the caller (mapped to `-32602` / `-32603`); once the
/// child is up, all further outcomes surface on `host:exec:exit`.
///
/// # Errors
///
/// Returns a `HostExecError` if shutdown has begun, the request ID is already live,
/// `cwd` cannot be resolved, or spawning fails.
///
/// # Panics
/// Panics if the registry mutex is poisoned.
pub async fn start_stream(
    api: &dyn WorkspaceApi,
    bus: EventBus,
    args: HostExecStreamArgs,
) -> Result<String, HostExecError> {
    // After any route to a machine home: a cloud tenant runs nothing on the
    // server host, and a self-hosted orchestrator refuses pod-local execution
    // unless `INTENTD_ORCHESTRATOR_ALLOW_HEAD_EXECUTION=1` is set.
    if api.tenant_kind().is_cloud() {
        return Err(HostExecError::cloud_managed("host.execStream"));
    }
    if !api.host_isolation_policy().allow_head_execution {
        return Err(HostExecError::orchestrator_mode("host.execStream"));
    }
    if registry().inner.lock().expect("registry poisoned").closed {
        return Err(HostExecError {
            data: None,
            code: -32603,
            message: "daemon is shutting down".into(),
            kind: HostExecErrorKind::ShuttingDown,
        });
    }
    let HostExecStreamArgs {
        common,
        request_id,
        stdin,
    } = args;

    // Resolve `cwd` inside the workspace root (reuses the `host_exec` guard
    // via a public helper so the two surfaces stay bit-identical).
    let cwd_resolved = match (common.cwd.as_deref(), common.workspace_id.as_deref()) {
        (Some(cwd), Some(ws_id)) => {
            Some(host_exec::resolve_cwd_within_workspace(api, ws_id, cwd, None).await?)
        }
        // No explicit `cwd` but a workspace caller: default to the workspace
        // root (monorepo#3231), same as the one-shot surface.
        (None, Some(ws_id)) => host_exec::default_cwd_for_workspace(api, ws_id).await,
        _ => None,
    };

    let request_id = request_id.unwrap_or_else(mint_request_id);
    let workspace_id = common.workspace_id.as_deref().map_or_else(
        || WorkspaceId::from_string(String::new()),
        WorkspaceId::from,
    );

    // The shutdown fence and spawn/publication share this short critical
    // section. Cwd resolution above may finish after request admission closed.
    // Acquire the async task-list lock before any physical child effect; there
    // is no await between the fence check and terminal-owner registration.
    let mut tasks = registry().terminal_tasks.lock().await;
    let mut admission = registry().inner.lock().expect("registry poisoned");
    if admission.closed {
        return Err(HostExecError {
            data: None,
            code: -32603,
            message: "daemon is shutting down".into(),
            kind: HostExecErrorKind::ShuttingDown,
        });
    }
    // A live ID owns its cancellation handle until terminal publication. Never
    // displace it: shutdown must be able to cancel every admitted child.
    if admission.streams.contains_key(&request_id) {
        return Err(HostExecError {
            data: None,
            code: INVALID_PARAMS,
            message: "host.execStream requestId is already active".into(),
            kind: HostExecErrorKind::Failure,
        });
    }
    // Spawn with piped stdin so follow-up writes reach the child.
    let mut cmd = build_command(&common, cwd_resolved.as_deref());
    cmd.stdin(Stdio::piped());
    let leaf = host_exec::host_exec_workload().apply_tokio(&mut cmd);
    let mut child = cmd.spawn().map_err(|e| HostExecError {
        data: None,
        code: -32603,
        message: format!("spawn failed: {}: {e}", common.command),
        kind: HostExecErrorKind::Failure,
    })?;

    let pid = child.id();
    let child_stdin = child.stdin.take();
    let child_stdout = child.stdout.take();
    let child_stderr = child.stderr.take();

    let (stdin_tx, mut stdin_rx) = mpsc::channel::<StdinMsg>(STDIN_QUEUE_CAP);
    let cancel_token = Arc::new(AtomicBool::new(false));

    // Seed with the initial stdin payload BEFORE registering, so a fast
    // subscriber does not observe an empty stream.
    if let Some(seed) = stdin {
        if !seed.is_empty() {
            let _ = stdin_tx.try_send(StdinMsg::Data(seed));
        }
    }

    admission.streams.insert(
        request_id.clone(),
        StreamHandle {
            stdin: StreamStdin::Local(stdin_tx),
            cancel_token: cancel_token.clone(),
        },
    );

    // Stdin forwarder: drain `stdin_rx` into the child. Exits on `Close` or
    // channel close; a write error also ends the task (child likely gone).
    if let Some(mut stdin_pipe) = child_stdin {
        intent_core::spawn_daemon(async move {
            while let Some(msg) = stdin_rx.recv().await {
                match msg {
                    StdinMsg::Data(bytes) => {
                        if stdin_pipe.write_all(&bytes).await.is_err() {
                            break;
                        }
                        let _ = stdin_pipe.flush().await;
                    }
                    StdinMsg::Close => break,
                }
            }
            // Dropping `stdin_pipe` closes the child's stdin end.
        });
    }

    // Reader tasks: publish base64 chunks per event type as they arrive.
    if let Some(reader) = child_stdout {
        spawn_reader(
            bus.clone(),
            workspace_id.clone(),
            request_id.clone(),
            reader,
            HOST_EXEC_STDOUT,
        );
    }
    if let Some(reader) = child_stderr {
        spawn_reader(
            bus.clone(),
            workspace_id.clone(),
            request_id.clone(),
            reader,
            HOST_EXEC_STDERR,
        );
    }

    // Wait task: watches for exit, timeout, and cancellation. Reaps the whole
    // process group and publishes the terminal `host:exec:exit` frame.
    let bus_wait = bus.clone();
    let ws_wait = workspace_id.clone();
    let req_wait = request_id.clone();
    let timeout_ms = common.timeout_ms;
    let terminal = intent_core::spawn_daemon(async move {
        run_wait_loop(
            bus_wait,
            ws_wait,
            req_wait,
            child,
            (pid, leaf),
            cancel_token,
            timeout_ms,
        )
        .await;
    });

    tasks.retain(|task| !task.is_finished());
    tasks.push(terminal);
    drop(admission);

    Ok(request_id)
}

/// Spawn a per-pipe reader that chunks bytes into base64 and broadcasts them as
/// `event_type` frames until the pipe closes. Chunks are transient
/// (broadcast-only, never persisted — same path as `chat:stream:delta`):
/// streamed output is consumed live by the correlated subscriber and has no
/// event-table readback, so a chatty child must not serialize behind a durable
/// `SQLite` commit per chunk. The terminal `host:exec:exit` stays durable but is
/// published from [`run_wait_loop`] — a different task from these readers — so
/// unlike the terminal/script paths there is no exit-never-overtakes-data
/// guarantee: `child.wait()` can return while a pipe still holds unread bytes,
/// and the exit frame may precede trailing chunks (pre-existing behavior).
fn spawn_reader<R>(
    bus: EventBus,
    workspace_id: WorkspaceId,
    request_id: String,
    mut reader: R,
    event_type: &'static str,
) where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    intent_core::spawn_daemon(async move {
        let mut buf = vec![0u8; READ_BUF_SIZE];
        loop {
            match reader.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let chunk = base64::engine::general_purpose::STANDARD.encode(&buf[..n]);
                    let ev = chunk_event(&workspace_id, &request_id, event_type, &chunk);
                    let _ = bus.publish_transient(&ev);
                }
            }
        }
    });
}

/// Wait for the child, honoring `timeoutMs` and cancellation. On any terminal
/// outcome publishes one `host:exec:exit` and unregisters the stream.
async fn run_wait_loop(
    bus: EventBus,
    workspace_id: WorkspaceId,
    request_id: String,
    mut child: tokio::process::Child,
    (pid, leaf): (Option<u32>, Option<intent_core::workload::Leaf>),
    cancel_token: Arc<AtomicBool>,
    timeout_ms: Option<u64>,
) {
    let deadline = timeout_ms.map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
    let mut timed_out = false;
    let mut cancelled = false;

    let status = loop {
        // Fast-path exit check.
        if cancel_token.load(Ordering::SeqCst) {
            cancelled = true;
            reap_child_group(&mut child, pid).await;
            if let Some(leaf) = &leaf {
                leaf.kill();
            }
            break child.wait().await;
        }
        if let Some(dl) = deadline {
            if tokio::time::Instant::now() >= dl {
                timed_out = true;
                reap_child_group(&mut child, pid).await;
                if let Some(leaf) = &leaf {
                    leaf.kill();
                }
                break child.wait().await;
            }
        }
        // Poll every 100ms so a cancel / timeout is observed promptly without
        // burning a task on a tight loop.
        let poll = Duration::from_millis(100);
        if let Ok(status) = tokio::time::timeout(poll, child.wait()).await {
            break status;
        }
    };

    let exit_code = status
        .as_ref()
        .ok()
        .and_then(std::process::ExitStatus::code)
        .map(i64::from);
    let ok = matches!(
        status.as_ref().ok().map(std::process::ExitStatus::success),
        Some(true)
    );

    let mut data = json!({
        "requestId": &request_id,
        "ok": ok,
    });
    if let Some(code) = exit_code {
        data["exitCode"] = json!(code);
    }
    if timed_out {
        data["timedOut"] = json!(true);
    }
    if cancelled {
        data["cancelled"] = json!(true);
    }
    if let Some(reason) = host_exec::memory_limit_reason(ok, leaf.as_ref()) {
        data["exitReason"] = json!(reason);
    }

    let ev = NewEvent {
        workspace_id,
        timestamp: now_iso(),
        event_type: HOST_EXEC_EXIT.to_string(),
        actor: system_actor(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    };
    if let Err(e) = bus.publish(&ev).await {
        tracing::warn!(error = %e, "failed to publish host:exec:exit");
    }
    registry().remove(&request_id);
    // Prevent unused-var lints on the caller side.
    let _ = pid;
}

/// Reap the whole process group: SIGTERM → grace → SIGKILL, mirroring
/// `host_exec::run`'s reap so helper subprocesses do not survive a
/// cancel/timeout. Descendants that escaped into their OWN process groups
/// survive the group kill, so they are snapshotted before signalling and
/// swept afterwards (`intent_acp::descendant_sweep`).
#[cfg_attr(not(unix), expect(clippy::unused_async))] // only the unix arm awaits
async fn reap_child_group(child: &mut tokio::process::Child, pid: Option<u32>) {
    #[cfg(unix)]
    {
        if let Some(pid) = pid {
            let descendants = intent_acp::descendant_pids(pid).await;
            kill_group(pid, nix::sys::signal::Signal::SIGTERM);
            tokio::time::sleep(TERM_GRACE).await;
            if !matches!(child.try_wait(), Ok(Some(_))) {
                kill_group(pid, nix::sys::signal::Signal::SIGKILL);
            }
            intent_acp::sweep_escaped_descendants(&descendants).await;
            return;
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
    let _ = child.start_kill();
}

#[cfg(unix)]
fn kill_group(pid: u32, sig: nix::sys::signal::Signal) {
    use nix::sys::signal::killpg;
    use nix::unistd::Pid;
    let _ = killpg(Pid::from_raw(pid.cast_signed()), sig);
}

/// `command` and `args` as one shell command line that runs them as given,
/// in place of the shell (`exec`): each word single-quoted, with a quote
/// or backslash written outside the quotes so POSIX shells and fish read
/// it the same.
pub(crate) fn shell_command(command: &str, args: &[String]) -> String {
    let mut line = String::from("exec");
    for word in std::iter::once(command).chain(args.iter().map(String::as_str)) {
        line.push_str(" '");
        for c in word.chars() {
            match c {
                '\'' => line.push_str("'\\''"),
                '\\' => line.push_str("'\\\\'"),
                c => line.push(c),
            }
        }
        line.push('\'');
    }
    line
}

/// Start a streaming exec on the workspace's home (node-link.md § Files and
/// git on the home, point 4): an exec-mode `ptyOpen` through the remote
/// launch port, registered like a local stream so `host.execStream.write`
/// and `.cancel` reach it. `cwd` is relative to the home checkout. Its
/// output and end are published as a local stream's are, the end after all
/// output.
///
/// # Errors
///
/// `InvalidParams` for a `requestId` already live; `home-unavailable` when
/// the home's machine cannot run it; internal when shutting down.
///
/// # Panics
/// Panics if the registry mutex is poisoned.
pub(crate) async fn start_home_stream(
    svc: &crate::Services,
    bus: EventBus,
    workspace_id: &WorkspaceId,
    args: HostExecStreamArgs,
    cwd: Option<String>,
) -> intent_core::Result<String> {
    use crate::feature_api::feature_ports::HomeExecOpen;
    let HostExecStreamArgs {
        common,
        request_id,
        stdin,
    } = args;
    let request_id = request_id.unwrap_or_else(mint_request_id);
    let admit = || -> intent_core::Result<()> {
        let admission = registry().inner.lock().expect("registry poisoned");
        if admission.closed {
            return Err(intent_core::Error::Internal(
                "daemon is shutting down".into(),
            ));
        }
        if admission.streams.contains_key(&request_id) {
            return Err(intent_core::Error::InvalidParams(
                "host.execStream requestId is already active".into(),
            ));
        }
        Ok(())
    };
    admit()?;
    let open = HomeExecOpen {
        cwd,
        command: shell_command(&common.command, &common.args),
        env: common.env.into_iter().collect(),
    };
    let exec = svc
        .feature_remote_launch_port()
        .open_home_exec(svc, workspace_id, open)
        .await?
        .ok_or_else(|| {
            intent_core::Error::Internal("the workspace's home is not on a machine".into())
        })?;
    // The initial stdin goes out right behind the `ptyOpen`, ahead of any
    // write a client sends once the stream is registered.
    if let Some(seed) = stdin.filter(|seed| !seed.is_empty()) {
        if let Err(error) = exec.control.write(&seed) {
            exec.control.kill();
            return Err(intent_core::Error::Internal(error.to_string()));
        }
    }
    let cancel_token = Arc::new(AtomicBool::new(false));
    let mut tasks = registry().terminal_tasks.lock().await;
    {
        // Checked again: the open awaited, and shutdown or another stream
        // with this id may have come meanwhile.
        if let Err(error) = admit() {
            exec.control.kill();
            return Err(error);
        }
        registry()
            .inner
            .lock()
            .expect("registry poisoned")
            .streams
            .insert(
                request_id.clone(),
                StreamHandle {
                    stdin: StreamStdin::Home(exec.control.clone()),
                    cancel_token: cancel_token.clone(),
                },
            );
    }
    let terminal = intent_core::spawn_daemon(run_home_wait(
        bus,
        workspace_id.clone(),
        request_id.clone(),
        exec,
        cancel_token,
        common.timeout_ms,
    ));
    tasks.retain(|task| !task.is_finished());
    tasks.push(terminal);
    Ok(request_id)
}

/// A `host.execStream.write` to a process on the workspace's home.
fn write_home(
    control: &Arc<dyn crate::feature_api::feature_ports::HomeExecControl>,
    data: Option<Vec<u8>>,
    eof: bool,
) -> Result<(), HostExecError> {
    if eof {
        return Err(HostExecError {
            data: None,
            code: INVALID_PARAMS,
            message: format!(
                "{HOME_EXEC_EOF_UNSUPPORTED}: the stdin of a process on the workspace's home cannot be closed; nothing was written"
            ),
            kind: HostExecErrorKind::Failure,
        });
    }
    match data {
        Some(bytes) if !bytes.is_empty() => control
            .write(&bytes)
            .map_err(|error| home_write_error(&error)),
        _ => Ok(()),
    }
}

/// A failed write to a process on the home: a `home-unavailable` keeps its
/// documented `data` (nodes.md "Workspace homes": every home call fails with
/// `data.code: "home-unavailable"`).
fn home_write_error(error: &std::io::Error) -> HostExecError {
    let failure = error
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<intent_core::Error>());
    if let Some(intent_core::Error::RemoteMachine(failure)) = failure {
        return HostExecError {
            code: -32603,
            message: failure.message.clone(),
            data: Some(failure.data.clone()),
            kind: HostExecErrorKind::Failure,
        };
    }
    HostExecError {
        data: None,
        code: -32603,
        message: error.to_string(),
        kind: HostExecErrorKind::Failure,
    }
}

/// Publish a home stream's output until its end, ending it on the machine
/// at a cancel or its `timeoutMs`; then publish its one `host:exec:exit`.
async fn run_home_wait(
    bus: EventBus,
    workspace_id: WorkspaceId,
    request_id: String,
    exec: crate::feature_api::feature_ports::HomeExec,
    cancel_token: Arc<AtomicBool>,
    timeout_ms: Option<u64>,
) {
    use crate::feature_api::feature_ports::HomeExecEvent;
    let crate::feature_api::feature_ports::HomeExec {
        mut events,
        control,
    } = exec;
    let deadline = timeout_ms.map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
    let mut timed_out = false;
    let mut cancelled = false;
    let mut killed_at: Option<tokio::time::Instant> = None;
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let (exit_code, error, exit_reason) = loop {
        tokio::select! {
            event = events.recv() => match event {
                Some(HomeExecEvent::Output { stderr, bytes }) => {
                    let kind = if stderr { HOST_EXEC_STDERR } else { HOST_EXEC_STDOUT };
                    let chunk = base64::engine::general_purpose::STANDARD.encode(&bytes);
                    let _ = bus.publish_transient(&chunk_event(&workspace_id, &request_id, kind, &chunk));
                }
                Some(HomeExecEvent::Exited { exit_code, error, exit_reason }) => break (exit_code, error, exit_reason),
                None => break (None, Some("the home's process was dropped".to_owned()), None),
            },
            _ = tick.tick() => {
                let now = tokio::time::Instant::now();
                match killed_at {
                    None if cancel_token.load(Ordering::SeqCst) => {
                        cancelled = true;
                        control.kill();
                        killed_at = Some(now);
                    }
                    None if deadline.is_some_and(|deadline| now >= deadline) => {
                        timed_out = true;
                        control.kill();
                        killed_at = Some(now);
                    }
                    // The machine ends it after its next bind; this
                    // stream ends here now, at once when shutting down.
                    Some(at) if now.duration_since(at) >= kill_wait() => break (None, None, None),
                    _ => {}
                }
            }
        }
    };
    if let (Some(error), None) = (&error, exit_code) {
        let line = format!("intent: {error}\n");
        let chunk = base64::engine::general_purpose::STANDARD.encode(line.as_bytes());
        let _ = bus.publish_transient(&chunk_event(
            &workspace_id,
            &request_id,
            HOST_EXEC_STDERR,
            &chunk,
        ));
    }
    // The machine reports a process ended by a signal as -1: no exit code.
    let exit_code = exit_code.filter(|code| *code >= 0);
    let mut data = json!({
        "requestId": &request_id,
        "ok": exit_code == Some(0) && !cancelled && !timed_out,
    });
    if let Some(code) = exit_code {
        data["exitCode"] = json!(code);
    }
    if timed_out {
        data["timedOut"] = json!(true);
    }
    if cancelled {
        data["cancelled"] = json!(true);
    }
    if let Some(reason) = exit_reason.filter(|_| exit_code != Some(0)) {
        data["exitReason"] = json!(reason);
    }
    let ev = NewEvent {
        workspace_id,
        timestamp: now_iso(),
        event_type: HOST_EXEC_EXIT.to_string(),
        actor: system_actor(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data,
    };
    if let Err(e) = bus.publish(&ev).await {
        tracing::warn!(error = %e, "failed to publish host:exec:exit");
    }
    registry().remove(&request_id);
}

/// Build a `host:exec:{stdout,stderr}` event with the base64 chunk payload.
fn chunk_event(
    workspace_id: &WorkspaceId,
    request_id: &str,
    event_type: &'static str,
    chunk_b64: &str,
) -> NewEvent {
    NewEvent {
        workspace_id: workspace_id.clone(),
        timestamp: now_iso(),
        event_type: event_type.to_string(),
        actor: system_actor(),
        session_id: None,
        correlation_id: None,
        parent_event_id: None,
        metadata: None,
        data: json!({
            "requestId": request_id,
            "chunk": chunk_b64,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A write to a home process whose machine is away keeps the
    /// documented `home-unavailable` data; any other failure has none.
    #[test]
    fn a_home_write_failure_keeps_its_error_data() {
        let data = json!({ "code": "home-unavailable", "name": "Machine A", "retryable": true });
        let failure = std::io::Error::other(intent_core::Error::remote_machine(
            true,
            "Home Machine A is unavailable.",
            data.clone(),
        ));
        let error = home_write_error(&failure);
        assert_eq!(
            (error.code, error.message.as_str(), error.data),
            (-32603, "Home Machine A is unavailable.", Some(data))
        );
        let error = home_write_error(&std::io::Error::other("the terminal is closed"));
        assert_eq!(
            (error.code, error.message.as_str(), error.data),
            (-32603, "the terminal is closed", None)
        );
    }

    /// A shell runs the quoted line as the argv it came from, whatever the
    /// words hold.
    #[cfg(unix)]
    #[test]
    fn a_home_stream_command_line_runs_its_argv_as_given() {
        let args: Vec<String> = [
            "%s|",
            "plain",
            "it's",
            r"back\slash",
            r"\'mixed'\",
            "$HOME `id` $(id) ; && * ~",
            "two  spaces\nnewline",
            "",
        ]
        .map(str::to_owned)
        .into();
        let line = shell_command("printf", &args);
        assert!(line.starts_with("exec 'printf' "), "{line}");
        for shell in ["/bin/sh", "bash", "zsh", "fish"] {
            if !shell.starts_with('/') && intent_providers::resolve_on_path(shell).is_none() {
                continue;
            }
            let out = std::process::Command::new(shell)
                .args(["-c", &line])
                .output()
                .unwrap();
            assert!(out.status.success(), "{shell}: {out:?}");
            let expected = args[1..].join("|") + "|";
            assert_eq!(String::from_utf8_lossy(&out.stdout), expected, "{shell}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_joins_terminal_publication_racing_cancel_and_exit() {
        let tmp = crate::test_support::test_tempdir("intentd-stream-shutdown-");
        let store = intent_store::Store::open(&tmp.path().join("store.db"))
            .await
            .unwrap();
        let services = crate::Services::new_isolated(store.clone());
        let bus = EventBus::new(store.clone());
        let args = parse_args(&map(&json!({"command":"cat"}))).unwrap();
        let id = start_stream(&services, bus.clone(), args).await.unwrap();
        let held = store.write_pool().acquire().await.unwrap();
        let eof = registry().write(&id, None, true);
        let cancel = async {
            let _ = registry().cancel(&id);
        };
        let _ = tokio::join!(eof, cancel);
        let shutdown = registry().shutdown();
        tokio::pin!(shutdown);
        tokio::select! {
            biased;
            result = &mut shutdown => panic!("terminal persistence passed held connection: {result:?}"),
            () = std::future::ready(()) => {}
        }
        drop(held);
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(10)),
            shutdown,
        )
        .await
        .unwrap()
        .unwrap();
        bus.shutdown().await.unwrap();
        let rows = store
            .query_events(&intent_store::EventQuery::default())
            .await
            .unwrap();
        let exits = rows
            .iter()
            .filter(|event| event.event_type == HOST_EXEC_EXIT && event.data["requestId"] == id)
            .collect::<Vec<_>>();
        assert_eq!(
            exits.len(),
            1,
            "exactly one durable exit must precede store close"
        );
        assert!(registry().is_empty());
        store.close().await;
    }

    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn shutdown_refuses_start_held_in_workspace_lookup() {
        use std::future::{poll_fn, Future};
        use std::task::Poll;
        let tmp = crate::test_support::test_tempdir("stream-late-cwd");
        let store = intent_store::Store::open(&tmp.path().join("store.db"))
            .await
            .unwrap();
        let services = crate::Services::new_with_file_secrets(
            store.clone(),
            intent_core::FileSecretStore::with_path(tmp.path().join("secrets.json")),
        );
        let bus = EventBus::new(store.clone());
        let mut readers = Vec::new();
        for _ in 0..store.read_pool().options().get_max_connections() {
            readers.push(store.read_pool().acquire().await.unwrap());
        }
        let args = parse_args(&map(&json!({"command":"sleep", "args":["600"],
            "workspaceId":"held-workspace"})))
        .unwrap();
        let start = start_stream(&services, bus.clone(), args);
        tokio::pin!(start);
        assert!(
            poll_fn(|cx| Poll::Ready(start.as_mut().poll(cx).is_pending())).await,
            "actual workspace lookup must be waiting for the held read pool"
        );
        assert!(registry().is_empty());
        registry().shutdown().await.unwrap();
        drop(readers);
        let result = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            start,
        )
        .await
        .unwrap();
        // Reap a baseline late spawn before reporting the failed refusal.
        registry().shutdown().await.unwrap();
        assert!(
            result.is_err(),
            "late workspace resolution spawned after shutdown: {result:?}"
        );
        let refused = start_stream(
            &services,
            bus.clone(),
            parse_args(&map(&json!({
                "command":"must-not-spawn-after-stream-shutdown"
            })))
            .unwrap(),
        )
        .await
        .unwrap_err();
        assert!(refused.message.contains("shutting down"));
        assert!(registry().is_empty());
        bus.shutdown().await.unwrap();
        store.close().await;
        let reopened = intent_store::Store::open(&tmp.path().join("store.db"))
            .await
            .unwrap();
        assert!(reopened
            .query_events(&intent_store::EventQuery::default())
            .await
            .unwrap()
            .is_empty());
        reopened.close().await;
    }

    #[cfg(unix)]
    #[intent_test_macros::daemon_test]
    async fn duplicate_live_id_preserves_original_shutdown_owner() {
        let tmp = crate::test_support::test_tempdir("stream-duplicate-id");
        let db = tmp.path().join("store.db");
        let store = intent_store::Store::open(&db).await.unwrap();
        let services = crate::Services::new_with_file_secrets(
            store.clone(),
            intent_core::FileSecretStore::with_path(tmp.path().join("secrets.json")),
        );
        let bus = EventBus::new(store.clone());
        let pid_path = tmp.path().join("original.pid");
        let duplicate_path = tmp.path().join("duplicate-started");
        let id = "duplicate-live";
        let args = parse_args(&map(&json!({
            "requestId": id, "command": "sh",
            "args": ["-c", "echo $$ > \"$1\"; exec sleep 600", "sh", pid_path]
        })))
        .unwrap();
        start_stream(&services, bus.clone(), args).await.unwrap();
        let pid: i32 = tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            async {
                loop {
                    if let Ok(contents) = std::fs::read_to_string(&pid_path) {
                        if let Ok(pid) = contents.trim().parse() {
                            break pid;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .unwrap();
        struct Cleanup(i32);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = nix::sys::signal::killpg(
                    nix::unistd::Pid::from_raw(self.0),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
        }
        let _cleanup = Cleanup(pid);
        let original_cancel = registry().inner.lock().unwrap().streams[id]
            .cancel_token
            .clone();
        let duplicate = start_stream(
            &services,
            bus.clone(),
            parse_args(&map(&json!({
                "requestId": id, "command": "sh",
                "args": ["-c", "echo started > \"$1\"", "sh", duplicate_path]
            })))
            .unwrap(),
        )
        .await;
        let original_retained = registry()
            .inner
            .lock()
            .unwrap()
            .streams
            .get(id)
            .is_some_and(|handle| Arc::ptr_eq(&handle.cancel_token, &original_cancel));
        // Clean up both baseline children before reporting the failed rejection.
        // The corrected path must rely exclusively on registry shutdown.
        if duplicate.is_ok() {
            original_cancel.store(true, Ordering::SeqCst);
        }
        tokio::time::timeout(
            intentd_test_support::test_timeout(Duration::from_secs(5)),
            registry().shutdown(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            duplicate.is_err(),
            "duplicate live id spawned: {duplicate:?}"
        );
        let error = duplicate.unwrap_err();
        assert_eq!(error.code, INVALID_PARAMS);
        assert!(error.message.contains("already active"));
        assert!(original_retained, "duplicate displaced the original owner");
        assert!(!duplicate_path.exists(), "rejected child executed");
        assert_eq!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
            Err(nix::errno::Errno::ESRCH)
        );
        assert!(registry().is_empty());
        bus.shutdown().await.unwrap();
        store.close().await;
        let reopened = intent_store::Store::open(&db).await.unwrap();
        let events = reopened
            .query_events(&intent_store::EventQuery::default())
            .await
            .unwrap();
        let exits: Vec<_> = events
            .iter()
            .filter(|event| event.event_type == HOST_EXEC_EXIT && event.data["requestId"] == id)
            .collect();
        assert_eq!(exits.len(), 1);
        assert_eq!(exits[0].data["cancelled"], true);
        reopened.close().await;
    }

    fn map(v: &Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    #[test]
    fn parse_args_defaults_no_stdin_no_request_id() {
        let a = parse_args(&map(&json!({ "command": "echo" }))).unwrap();
        assert!(a.request_id.is_none());
        assert!(a.stdin.is_none());
    }

    #[test]
    fn parse_args_accepts_utf8_stdin() {
        let a = parse_args(&map(&json!({ "command": "cat", "stdin": "hello\n" }))).unwrap();
        assert_eq!(a.stdin.as_deref(), Some(b"hello\n".as_slice()));
    }

    #[test]
    fn parse_args_accepts_base64_stdin() {
        let a = parse_args(&map(
            &json!({ "command": "cat", "stdinBase64": "aGVsbG8K" }),
        ))
        .unwrap();
        assert_eq!(a.stdin.as_deref(), Some(b"hello\n".as_slice()));
    }

    #[test]
    fn parse_args_rejects_both_stdin_forms() {
        let err = parse_args(&map(
            &json!({ "command": "cat", "stdin": "x", "stdinBase64": "eA==" }),
        ))
        .unwrap_err();
        assert_eq!(err.code, INVALID_PARAMS);
    }

    #[test]
    fn parse_args_rejects_non_string_stdin() {
        let err = parse_args(&map(&json!({ "command": "cat", "stdin": 42 }))).unwrap_err();
        assert_eq!(err.code, INVALID_PARAMS);
    }

    #[test]
    fn parse_args_caps_timeout_via_host_exec() {
        use crate::host_exec::MAX_TIMEOUT_MS;
        let a = parse_args(&map(&json!({
            "command": "sleep",
            "timeoutMs": MAX_TIMEOUT_MS + 1_000,
        })))
        .unwrap();
        assert_eq!(a.common.timeout_ms, Some(MAX_TIMEOUT_MS));
    }

    #[test]
    fn mint_request_id_is_prefixed_and_unique() {
        let a = mint_request_id();
        let b = mint_request_id();
        assert!(a.starts_with("hexec-"));
        assert_ne!(a, b);
    }

    #[test]
    fn registry_cancel_unknown_is_false() {
        let r = HostExecStreamRegistry::new();
        assert!(!r.cancel("nope"));
    }
}
